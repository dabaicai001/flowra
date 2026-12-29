-- Run as the staging owner. Provision exactly one row per authorized stream.
-- Separate grants for source and sink, see docs/kafka-export.md.
BEGIN;
CREATE SCHEMA IF NOT EXISTS flowra_io;
CREATE TABLE flowra_io.export_heads (
    stream text PRIMARY KEY CHECK (stream ~ '^[a-zA-Z0-9_]{1,63}$'),
    sync_id text NOT NULL UNIQUE,
    binding text,
    pending text CHECK (pending ~ '^[a-f0-9]{32}$'),
    origin text,
    head text CHECK (head ~ '^[a-f0-9]{32}$'),
    seq bigint NOT NULL DEFAULT 0 CHECK (seq >= 0),
    attempt bigint NOT NULL DEFAULT 0,
    next_seq bigint NOT NULL DEFAULT 0 CHECK (next_seq >= 0),
    result jsonb CHECK (octet_length(result::text) < 4096),
    CHECK ((seq=0 AND head IS NULL AND result IS NULL) OR
           (seq>0 AND head IS NOT NULL AND result IS NOT NULL AND binding IS NOT NULL))
);
CREATE TABLE flowra_io.export_pages (
    stream text PRIMARY KEY REFERENCES flowra_io.export_heads(stream),
    body text NOT NULL CHECK (octet_length(body) <= 4194304)
);
COMMIT;
