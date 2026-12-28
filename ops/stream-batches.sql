-- Run once in an isolated shared PostgreSQL database, as the schema owner.
-- Grant writers SELECT, INSERT and sinks SELECT only. Never grant DELETE to plugins.
BEGIN;
SET LOCAL lock_timeout='5s';
SET LOCAL search_path=pg_catalog;
\if :{?upgrade_capacity}
\else
\set upgrade_capacity false
\endif
\if :upgrade_capacity
LOCK TABLE flowra_io.batches IN ACCESS EXCLUSIVE MODE;
DROP TRIGGER limit_batches ON flowra_io.batches;
\else
CREATE SCHEMA flowra_io;
CREATE TABLE flowra_io.batches (
    stream text NOT NULL CHECK (stream ~ '^[A-Za-z0-9_]{1,63}$'),
    handle text NOT NULL CHECK (handle ~ '^[a-f0-9]{32}$'),
    digest text NOT NULL CHECK (digest ~ '^[a-f0-9]{64}$' AND left(digest,32)=handle),
    body text NOT NULL CHECK (octet_length(body) BETWEEN 1 AND 4194304),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY(stream,handle)
);
\endif
-- The identity distinguishes a later restaging of the same immutable handle.
ALTER TABLE flowra_io.batches ADD COLUMN staging_id bigint GENERATED ALWAYS AS IDENTITY;
CREATE TABLE flowra_io.reservations (
    stream text PRIMARY KEY CHECK (stream ~ '^[A-Za-z0-9_]{1,63}$'),
    slots integer NOT NULL CHECK (slots BETWEEN 1 AND 1024)
);
CREATE TABLE flowra_io.quota (
    singleton boolean PRIMARY KEY CHECK (singleton),
    revision bigint NOT NULL DEFAULT 0
);
INSERT INTO flowra_io.quota(singleton) VALUES(true);
CREATE VIEW flowra_io.capacity AS
    SELECT stream, coalesce(used,0) AS used, coalesce(slots,0) AS reserved,
           greatest(used,slots) AS charged
    FROM (SELECT stream,count(*) AS used FROM flowra_io.batches GROUP BY stream) b
    FULL JOIN flowra_io.reservations USING(stream);

CREATE OR REPLACE FUNCTION flowra_io.limit_batches() RETURNS trigger LANGUAGE plpgsql
SECURITY DEFINER SET search_path = pg_catalog AS $$
DECLARE total bigint;
BEGIN
    -- Serialize admission across streams. At repeatable read, a stale writer
    -- must get a serialization failure instead of admitting from an old snapshot.
    UPDATE flowra_io.quota SET revision=revision+1 WHERE singleton;
    IF NOT FOUND THEN RAISE EXCEPTION 'missing staging quota'; END IF;
    SELECT sum(charged) INTO total FROM flowra_io.capacity;
    IF total > 1024 THEN
        RAISE EXCEPTION 'staging quota exceeded' USING ERRCODE='P1024';
    END IF;
    RETURN NULL;
END $$;
CREATE TRIGGER limit_batches AFTER INSERT OR UPDATE ON flowra_io.batches
FOR EACH STATEMENT EXECUTE FUNCTION flowra_io.limit_batches();
CREATE TRIGGER limit_reservations AFTER INSERT OR UPDATE ON flowra_io.reservations
FOR EACH STATEMENT EXECUTE FUNCTION flowra_io.limit_batches();

-- Only a retention operator may attest that all users have released a batch.
-- No privileges on this function for reader/writer plugins.
CREATE FUNCTION flowra_io.release_batch(p_stream text, p_handle text, p_digest text,
    p_staging_id bigint) RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER
SET search_path=pg_catalog AS $$
BEGIN
    DELETE FROM flowra_io.batches
    WHERE stream=p_stream AND handle=p_handle AND digest=p_digest AND staging_id=p_staging_id;
    IF FOUND THEN
        RAISE LOG 'staging retirement requested by % staging_id %', session_user,p_staging_id;
        RETURN true;
    END IF;
    RETURN false;
END $$;
REVOKE ALL ON FUNCTION flowra_io.release_batch(text,text,text,bigint) FROM PUBLIC;
COMMIT;
