-- Install once after stream-batches.sql in the shared staging database.
-- Keep DDL and retirement rights separate from the native Worker role.
BEGIN;
SET LOCAL lock_timeout='5s';
CREATE TABLE flowra_io.stream_runs (
    stream text PRIMARY KEY CHECK (stream ~ '^[A-Za-z0-9_]{1,63}$'),
    revision bigint NOT NULL CHECK (revision>=0),
    body text NOT NULL CHECK (octet_length(body) BETWEEN 1 AND 16777216),
    digest text NOT NULL CHECK (digest ~ '^[0-9a-f]{64}$'),
    changed_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE TABLE flowra_io.stream_outputs (
    stream text NOT NULL REFERENCES flowra_io.stream_runs(stream),
    first_seq bigint NOT NULL CHECK (first_seq>=0),
    next_seq bigint NOT NULL CHECK (next_seq>first_seq),
    handle text NOT NULL,
    PRIMARY KEY(stream,first_seq),
    UNIQUE(stream,handle),
    FOREIGN KEY(stream,handle) REFERENCES flowra_io.batches(stream,handle) ON DELETE RESTRICT
);
CREATE VIEW flowra_io.stream_progress AS
    SELECT stream, revision, changed_at, body::jsonb->'epoch' AS generation,
           body::jsonb->'next' AS next_offset, body::jsonb->'units' AS units,
           body::jsonb->'paused' AS paused, body::jsonb->'target' AS pending_units,
           body::jsonb->'sent' AS staged_rows,
           (SELECT count(*) FROM flowra_io.stream_outputs o WHERE o.stream=r.stream) AS outstanding
    FROM flowra_io.stream_runs r;

-- Trusted retention operator only, after durable target verification and
-- release of all external references. A stale acknowledgement is a no-op.
CREATE FUNCTION flowra_io.confirm_output(p_stream text,p_first bigint,p_handle text,
    p_digest text,p_staging_id bigint) RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER
SET search_path=pg_catalog AS $$
BEGIN
    DELETE FROM flowra_io.stream_outputs
        WHERE stream=p_stream AND first_seq=p_first AND handle=p_handle
        AND first_seq=(SELECT min(first_seq) FROM flowra_io.stream_outputs WHERE stream=p_stream);
    IF NOT FOUND THEN RETURN false; END IF;
    IF NOT flowra_io.release_batch(p_stream,p_handle,p_digest,p_staging_id) THEN
        RAISE EXCEPTION 'stale output acknowledgement';
    END IF;
    RETURN true;
END $$;
REVOKE ALL ON FUNCTION flowra_io.confirm_output(text,bigint,text,text,bigint) FROM PUBLIC;
COMMIT;
