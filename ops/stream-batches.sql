-- Run once in an isolated shared PostgreSQL database, as the schema owner.
-- Grant writers SELECT, INSERT and sinks SELECT only. Never grant DELETE to plugins.
BEGIN;
CREATE SCHEMA flowra_io;
CREATE TABLE flowra_io.batches (
    stream text NOT NULL CHECK (stream ~ '^[A-Za-z0-9_]{1,63}$'),
    handle text NOT NULL CHECK (handle ~ '^[a-f0-9]{32}$'),
    digest text NOT NULL CHECK (digest ~ '^[a-f0-9]{64}$' AND left(digest,32)=handle),
    body text NOT NULL CHECK (octet_length(body) BETWEEN 1 AND 4194304),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY(stream,handle)
);
CREATE FUNCTION flowra_io.limit_batches() RETURNS trigger LANGUAGE plpgsql
SET search_path = pg_catalog AS $$
BEGIN
    PERFORM pg_advisory_xact_lock(76761241);
    IF EXISTS (SELECT FROM flowra_io.batches OFFSET 1024) THEN
        RAISE EXCEPTION 'staging quota exceeded';
    END IF;
    RETURN NULL;
END $$;
CREATE TRIGGER limit_batches AFTER INSERT ON flowra_io.batches
FOR EACH STATEMENT EXECUTE FUNCTION flowra_io.limit_batches();
COMMIT;
