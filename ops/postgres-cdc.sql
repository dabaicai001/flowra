-- psql -X --set ON_ERROR_STOP=1 --set source=public.orders -f ops/postgres-cdc.sql
-- One ordinary table per database. Requires its owner, a PK, no RLS or inheritance.
-- Establish the boundary under the same write lock as the trigger installation.
BEGIN;
SET LOCAL lock_timeout='5s';
SET LOCAL search_path=pg_catalog;
\if :{?upgrade_capacity}
\else
\set upgrade_capacity false
\endif
\if :upgrade_capacity
DO $$
DECLARE tab regclass;
BEGIN
    SELECT relation INTO STRICT tab FROM flowra_cdc.feed;
    EXECUTE format('LOCK TABLE %s IN SHARE ROW EXCLUSIVE MODE',tab);
END $$;
LOCK TABLE flowra_cdc.feed,flowra_cdc.changes IN ACCESS EXCLUSIVE MODE;
\else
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
\endif
-- v1 enforced a single 100000-event window for both snapshot and live DML.
-- Preserve all sequence numbers and derive the initial boundary on upgrades.
ALTER TABLE flowra_cdc.feed
    ADD COLUMN snapshot_end bigint,
    ADD COLUMN generation bigint NOT NULL DEFAULT 1,
    ADD COLUMN max_changes integer NOT NULL DEFAULT 100000 CHECK (max_changes BETWEEN 1 AND 100000);
UPDATE flowra_cdc.feed f SET snapshot_end=coalesce(
    (SELECT min(seq) FROM flowra_cdc.changes
     WHERE seq>=f.floor_seq AND event->>'op'<>'SNAPSHOT'),f.next_seq);
ALTER TABLE flowra_cdc.feed
    ALTER COLUMN snapshot_end SET NOT NULL,
    DROP CONSTRAINT feed_check,
    ADD CONSTRAINT feed_capacity CHECK (
        floor_seq>=0 AND next_seq>=floor_seq AND snapshot_end<=next_seq
        AND snapshot_end-floor_seq<=100000
        AND next_seq-greatest(floor_seq,snapshot_end)<=max_changes);
CREATE OR REPLACE VIEW flowra_cdc.status AS
    SELECT shape=flowra_cdc.signature(relation)
      AND (SELECT count(*) FROM pg_trigger WHERE tgrelid=relation AND tgenabled IN ('O','A')
        AND tgfoid='flowra_cdc.record()'::regprocedure AND tgname IN ('flowra_event','flowra_truncate'))=2
      AS valid, floor_seq, next_seq, generation, snapshot_end, max_changes,
      max_changes-(next_seq-greatest(floor_seq,snapshot_end)) AS remaining_changes
      FROM flowra_cdc.feed;

-- p_next is the exclusive low watermark confirmed by ALL consumers and
-- recovery points. The source plugin has no permission to advance it.
CREATE FUNCTION flowra_cdc.release_prefix(p_generation bigint, p_floor bigint,
    p_next bigint) RETURNS bigint LANGUAGE plpgsql SECURITY DEFINER
SET search_path=pg_catalog AS $$
DECLARE removed bigint;
BEGIN
    UPDATE flowra_cdc.feed SET floor_seq=p_next
      WHERE generation=p_generation AND floor_seq=p_floor AND p_next BETWEEN floor_seq AND next_seq;
    IF NOT FOUND THEN RAISE EXCEPTION 'invalid or stale CDC retention boundary'; END IF;
    DELETE FROM flowra_cdc.changes WHERE seq<p_next;
    GET DIAGNOSTICS removed = ROW_COUNT;
    RAISE LOG 'CDC retirement requested by % generation % floor % next % rows %',
        session_user,p_generation,p_floor,p_next,removed;
    RETURN removed;
END $$;
REVOKE ALL ON FUNCTION flowra_cdc.release_prefix(bigint,bigint,bigint) FROM PUBLIC;
-- Operator action after a reviewed schema change: take a fresh snapshot of the
-- source table into the same ordered change feed and raise floor_seq. Readers
-- below the new floor get offset_gap and must restart from the new snapshot;
-- already-numbered changes below the floor stay untouched as audit evidence.
CREATE OR REPLACE FUNCTION flowra_cdc.rebase(target regclass) RETURNS jsonb LANGUAGE plpgsql SECURITY DEFINER
SET search_path=pg_catalog SET timezone='UTC' SET datestyle='ISO, YMD' AS $$
DECLARE
    floor_value bigint;
    row_count bigint;
    keys text;
    new_shape jsonb;
BEGIN
    -- Use the same lock order as source writes (relation, then feed).
    IF NOT EXISTS (SELECT FROM flowra_cdc.feed WHERE relation=target) THEN
        RAISE EXCEPTION 'no flowra CDC feed for this relation';
    END IF;
    EXECUTE format('LOCK TABLE %s IN SHARE ROW EXCLUSIVE MODE', target);
    PERFORM 1 FROM flowra_cdc.feed WHERE relation=target FOR UPDATE;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'no flowra CDC feed for this relation';
    END IF;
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
    -- Keep at most one previous generation. Never evict it implicitly.
    IF EXISTS (SELECT FROM flowra_cdc.changes
               WHERE seq < (SELECT floor_seq FROM flowra_cdc.feed)) THEN
        RAISE EXCEPTION 'archive and release previous CDC generation before rebase';
    END IF;
    SELECT next_seq INTO floor_value FROM flowra_cdc.feed WHERE relation=target;
    EXECUTE format('SELECT count(*) FROM %s', target) INTO row_count;
    IF row_count > 100000 THEN
        RAISE EXCEPTION 'snapshot exceeds 100000 rows';
    END IF;
    EXECUTE format('INSERT INTO flowra_cdc.changes(seq,event) SELECT %s + row_number() OVER (ORDER BY %s)-1,
        jsonb_build_object(''op'',''SNAPSHOT'',''before'',NULL,''after'',to_jsonb(s)) FROM %s s',
        floor_value, keys, target);
    UPDATE flowra_cdc.feed SET shape=new_shape, generation=generation+1,
      floor_seq=floor_value, snapshot_end=floor_value+row_count, next_seq=floor_value+row_count
    WHERE relation=target;
    RETURN jsonb_build_object('floorSeq', floor_value, 'nextSeq', floor_value+row_count, 'rows', row_count);
END $$;
REVOKE ALL ON FUNCTION flowra_cdc.rebase(regclass) FROM PUBLIC;
COMMIT;
