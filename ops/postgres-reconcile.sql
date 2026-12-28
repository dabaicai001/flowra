-- Optional maintenance operation for an explicitly selected, isolated mirror.
-- Run as the maintenance role. Never grant repair to the CDC reader.
BEGIN;
CREATE FUNCTION flowra_cdc.reconcile(mirror regclass, expected_generation bigint,
    expected_next bigint, confirmation text DEFAULT NULL)
RETURNS jsonb LANGUAGE plpgsql SECURITY INVOKER
SET search_path=pg_catalog SET lock_timeout='5s' AS $$
DECLARE
    src regclass;
    pinned_shape jsonb;
    predicate text;
    report jsonb;
    token text;
    n bigint;
BEGIN
    IF current_setting('transaction_isolation') <> 'read committed'
       OR mirror IS NULL OR expected_generation IS NULL OR expected_next IS NULL THEN
        RAISE EXCEPTION 'read committed and explicit mirror/generation/offset required';
    END IF;
    SELECT f.relation,f.shape INTO STRICT src,pinned_shape FROM flowra_cdc.feed f;
    IF src=mirror OR NOT EXISTS (SELECT FROM pg_class c JOIN pg_namespace ns
        ON ns.oid=c.relnamespace WHERE c.oid=mirror AND c.relkind='r'
        AND ns.nspname NOT IN ('flowra_cdc','flowra_io','pg_catalog')) THEN
        RAISE EXCEPTION 'isolated mirror required';
    END IF;
    -- Freeze both sides before reading the feed position or deriving a token.
    EXECUTE format('LOCK TABLE %s, %s IN SHARE ROW EXCLUSIVE MODE',src,mirror);
    IF NOT EXISTS (SELECT FROM flowra_cdc.status WHERE valid
        AND generation=expected_generation AND next_seq=expected_next)
       OR NOT EXISTS (SELECT FROM flowra_cdc.feed WHERE relation=src AND feed.shape=pinned_shape) THEN
        RAISE EXCEPTION 'stale CDC position';
    END IF;
    IF flowra_cdc.signature(mirror) IS DISTINCT FROM pinned_shape
       OR EXISTS (SELECT FROM pg_trigger WHERE tgrelid=mirror)
       OR EXISTS (SELECT FROM pg_rewrite WHERE ev_class=mirror)
       OR EXISTS (SELECT FROM pg_constraint WHERE contype='f' AND mirror IN (conrelid,confrelid))
       OR EXISTS (SELECT FROM pg_attribute WHERE attrelid=mirror AND attnum>0
           AND (attgenerated<>'' OR attidentity<>'' OR attisdropped OR atttypid NOT IN
           (16,17,20,21,23,25,700,701,1042,1043,1082,1083,1114,1184,1700,2950,3802))) THEN
        RAISE EXCEPTION 'incompatible or non-isolated mirror';
    END IF;
    EXECUTE format('SELECT greatest((SELECT count(*) FROM (SELECT FROM %s LIMIT 100001) a),
        (SELECT count(*) FROM (SELECT FROM %s LIMIT 100001) b))',src,mirror) INTO n;
    IF n>100000 THEN RAISE EXCEPTION 'reconciliation limit exceeded'; END IF;
    SELECT string_agg(format('s.%1$I=d.%1$I',a.attname),' AND ' ORDER BY a.attnum)
      INTO predicate FROM pg_attribute a JOIN pg_index i ON i.indrelid=a.attrelid
      WHERE a.attrelid=src AND i.indisprimary AND a.attnum=ANY(i.indkey[0:i.indnkeyatts-1]);
    IF predicate IS NULL THEN RAISE EXCEPTION 'missing primary key'; END IF;
    EXECUTE format($query$
      WITH comparison AS (
        SELECT s.tableoid IS NULL AS extra, d.tableoid IS NULL AS missing,
               sha256(record_send(s)) AS a, sha256(record_send(d)) AS b
        FROM %s s FULL JOIN %s d ON %s
      )
      SELECT jsonb_build_object(
        'missing',count(*) FILTER (WHERE missing),
        'extra',count(*) FILTER (WHERE extra),
        'different',count(*) FILTER (WHERE NOT extra AND NOT missing AND a<>b),
        'source',encode(sha256(coalesce(string_agg(a,''::bytea ORDER BY a),''::bytea)),'hex'),
        'mirror',encode(sha256(coalesce(string_agg(b,''::bytea ORDER BY b),''::bytea)),'hex'))
      FROM comparison
    $query$,src,mirror,predicate) INTO report;
    token:=encode(sha256(convert_to(jsonb_build_array(current_database(),current_user,
        src::oid,mirror::oid,pinned_shape,expected_generation,expected_next,report)::text,'UTF8')),'hex');
    IF confirmation IS NULL THEN
        RETURN report || jsonb_build_object('confirmation',token,'applied',false);
    END IF;
    IF confirmation<>token THEN RAISE EXCEPTION 'stale reconciliation confirmation'; END IF;
    -- Isolated mirror only. Never update the source or skip CDC records.
    EXECUTE format('DELETE FROM %s d WHERE NOT EXISTS
        (SELECT FROM %s s WHERE %s AND record_send(s)=record_send(d))',mirror,src,predicate);
    EXECUTE format('INSERT INTO %s SELECT s.* FROM %s s WHERE NOT EXISTS
        (SELECT FROM %s d WHERE %s)',mirror,src,mirror,predicate);
    EXECUTE format('SELECT count(*) FROM %s s FULL JOIN %s d ON %s
        WHERE s.tableoid IS NULL OR d.tableoid IS NULL OR record_send(s)<>record_send(d)',
        src,mirror,predicate) INTO n;
    IF n<>0 THEN RAISE EXCEPTION 'repair verification failed'; END IF;
    RAISE LOG 'CDC mirror repair requested by % source % mirror % generation % next %',
        session_user,src,mirror,expected_generation,expected_next;
    RETURN report || jsonb_build_object('applied',true,'remaining',n);
END $$;
REVOKE ALL ON FUNCTION flowra_cdc.reconcile(regclass,bigint,bigint,text) FROM PUBLIC;
COMMIT;
