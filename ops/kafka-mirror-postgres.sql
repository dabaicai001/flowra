BEGIN;
CREATE SCHEMA IF NOT EXISTS flowra_io;
CREATE TABLE flowra_io.mirror_offsets (
  stream text PRIMARY KEY, next_offset bigint NOT NULL DEFAULT 0,
  batch_seq bigint NOT NULL DEFAULT 0, row_seq bigint NOT NULL DEFAULT -1,
  part int NOT NULL DEFAULT 0, binding text, last_handle text
);
CREATE TABLE flowra_io.mirror_rows (
  stream text NOT NULL, row_key text COLLATE "C" NOT NULL,
  document jsonb NOT NULL, PRIMARY KEY(stream,row_key)
);
COMMIT;
