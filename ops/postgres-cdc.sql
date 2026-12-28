-- psql -X --set ON_ERROR_STOP=1 --set source=public.orders -f ops/postgres-cdc.sql
-- One ordinary table per database. Requires its owner, a PK, no RLS or inheritance.
-- Establish the boundary under the same write lock as the trigger installation.
BEGIN;
SET LOCAL lock_timeout='5s';
SET LOCAL search_path=pg_catalog;
CREATE SCHEMA flowra_cdc;
CREATE TABLE flowra_cdc.feed (
    singleton boolean PRIMARY KEY CHECK (singleton),
    relation regclass NOT NULL,
    shape jsonb NOT NULL,
    floor_seq bigint NOT NULL DEFAULT 0,
    next_seq bigint NOT NULL DEFAULT 0 CHECK (next_seq BETWEEN floor_seq AND floor_seq+100000)
);
CREATE TABLE flowra_cdc.changes (
    seq bigint PRIMARY KEY,
    event jsonb NOT NULL CHECK (octet_length(event::text)<=8192)
);
CREATE FUNCTION flowra_cdc.signature(tab regclass) RETURNS jsonb LANGUAGE sql STABLE
SET search_path=pg_catalog AS $$
    SELECT jsonb_agg(jsonb_build_array(a.attnum,a.attname,a.atttypid,a.atttypmod,a.attnotnull,
      a.attcollation,a.attgenerated,i.indkey::text) ORDER BY a.attnum)
    FROM pg_attribute a JOIN pg_class c ON c.oid=a.attrelid
    JOIN pg_index i ON i.indrelid=c.oid AND i.indisprimary
    WHERE a.attrelid=tab AND a.attnum>0 AND NOT a.attisdropped
      AND c.relkind='r' AND c.relpersistence='p' AND NOT c.relrowsecurity
      AND NOT EXISTS(SELECT FROM pg_inherits WHERE inhparent=c.oid OR inhrelid=c.oid)
$$;
CREATE FUNCTION flowra_cdc.record() RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER
SET search_path=pg_catalog SET timezone='UTC' SET datestyle='ISO, YMD' AS $$
DECLARE n bigint;
BEGIN
    IF TG_OP='TRUNCATE' THEN RAISE EXCEPTION 'rebase required'; END IF;
    -- The counter and change belong to the source transaction. Rollback
    -- releases the number. Writers cannot publish a sequence out of order.
    UPDATE flowra_cdc.feed SET next_seq=next_seq+1
      WHERE relation=TG_RELID AND shape=flowra_cdc.signature(TG_RELID)
      RETURNING next_seq-1 INTO STRICT n;
    INSERT INTO flowra_cdc.changes VALUES(n,jsonb_build_object(
        'op',TG_OP,'before',to_jsonb(OLD),'after',to_jsonb(NEW),'tx',pg_current_xact_id()::text));
    RETURN NULL;
END $$;
REVOKE ALL ON FUNCTION flowra_cdc.record() FROM PUBLIC;
SELECT set_config('flowra.source', :'source', true);
SET LOCAL timezone='UTC';
SET LOCAL datestyle='ISO, YMD';
DO $$
DECLARE tab regclass:=current_setting('flowra.source')::regclass;
DECLARE keys text;
BEGIN
    EXECUTE format('LOCK TABLE %s IN SHARE ROW EXCLUSIVE MODE',tab);
    INSERT INTO flowra_cdc.feed(singleton,relation,shape) VALUES(true,tab,flowra_cdc.signature(tab));
    SELECT string_agg(format('s.%I',a.attname),',' ORDER BY a.attnum) INTO STRICT keys
    FROM pg_attribute a JOIN pg_index i ON i.indrelid=a.attrelid AND i.indisprimary
    WHERE a.attrelid=tab AND a.attnum=ANY(i.indkey);
    EXECUTE format('CREATE TRIGGER flowra_event AFTER INSERT OR UPDATE OR DELETE ON %s
                    FOR EACH ROW EXECUTE FUNCTION flowra_cdc.record()',tab);
    EXECUTE format('CREATE TRIGGER flowra_truncate BEFORE TRUNCATE ON %s
                    FOR EACH STATEMENT EXECUTE FUNCTION flowra_cdc.record()',tab);
    EXECUTE format('INSERT INTO flowra_cdc.changes SELECT row_number() OVER (ORDER BY %s)-1,
      jsonb_build_object(''op'',''SNAPSHOT'',''before'',NULL,''after'',to_jsonb(s)) FROM %s s LIMIT 100001',keys,tab);
    UPDATE flowra_cdc.feed SET next_seq=(SELECT count(*) FROM flowra_cdc.changes);
END $$;
CREATE VIEW flowra_cdc.status AS
    SELECT shape=flowra_cdc.signature(relation)
      AND (SELECT count(*) FROM pg_trigger WHERE tgrelid=relation AND tgenabled IN ('O','A')
        AND tgfoid='flowra_cdc.record()'::regprocedure AND tgname IN ('flowra_event','flowra_truncate'))=2
      AS valid, floor_seq, next_seq FROM flowra_cdc.feed;
-- Operator action after a reviewed schema change: take a fresh snapshot of the
-- source table into the same ordered change feed and raise floor_seq. Readers
-- below the new floor get offset_gap and must restart from the new snapshot;
-- already-numbered changes below the floor stay untouched as audit evidence.
CREATE FUNCTION flowra_cdc.rebase(target regclass) RETURNS jsonb LANGUAGE plpgsql SECURITY DEFINER
SET search_path=pg_catalog SET timezone='UTC' SET datestyle='ISO, YMD' AS $$
DECLARE
    floor_value bigint;
    row_count bigint;
    keys text;
    new_shape jsonb;
BEGIN
    PERFORM 1 FROM flowra_cdc.feed WHERE relation=target FOR UPDATE;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'no flowra CDC feed for this relation';
    END IF;
    EXECUTE format('LOCK TABLE %s IN SHARE ROW EXCLUSIVE MODE', target);
    new_shape := flowra_cdc.signature(target);
    IF new_shape IS NULL THEN
        RAISE EXCEPTION 'source table is not supported for CDC';
    END IF;
    SELECT string_agg(format('s.%I',a.attname),',' ORDER BY a.attnum) INTO STRICT keys
    FROM pg_attribute a JOIN pg_index i ON i.indrelid=a.attrelid AND i.indisprimary
    WHERE a.attrelid=target AND a.attnum=ANY(i.indkey);
    IF (SELECT count(*) FROM pg_trigger WHERE tgrelid=target AND tgenabled IN ('O','A')
        AND tgfoid='flowra_cdc.record()'::regprocedure AND tgname IN ('flowra_event','flowra_truncate')) <> 2 THEN
        RAISE EXCEPTION 'CDC triggers are incomplete; reinstall flowra_event and flowra_truncate first';
    END IF;
    SELECT next_seq INTO floor_value FROM flowra_cdc.feed WHERE relation=target;
    EXECUTE format('SELECT count(*) FROM %s', target) INTO row_count;
    IF row_count > 100000 THEN
        RAISE EXCEPTION 'snapshot exceeds 100000 rows';
    END IF;
    EXECUTE format('INSERT INTO flowra_cdc.changes(seq,event) SELECT %s + row_number() OVER (ORDER BY %s)-1,
        jsonb_build_object(''op'',''SNAPSHOT'',''before'',NULL,''after'',to_jsonb(s)) FROM %s s',
        floor_value, keys, target);
    UPDATE flowra_cdc.feed SET shape=new_shape, floor_seq=floor_value, next_seq=floor_value+row_count
    WHERE relation=target;
    RETURN jsonb_build_object('floorSeq', floor_value, 'nextSeq', floor_value+row_count, 'rows', row_count);
END $$;
REVOKE ALL ON FUNCTION flowra_cdc.rebase(regclass) FROM PUBLIC;
COMMIT;
