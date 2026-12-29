CREATE TABLE flowra_mirror_offsets (
  stream VARBINARY(63) PRIMARY KEY, next_offset BIGINT NOT NULL DEFAULT 0,
  batch_seq BIGINT NOT NULL DEFAULT 0, row_seq BIGINT NOT NULL DEFAULT -1,
  part INT NOT NULL DEFAULT 0, binding VARBINARY(64), last_handle VARBINARY(32)
) ENGINE=InnoDB;
CREATE TABLE flowra_mirror_rows (
  stream VARBINARY(63) NOT NULL, row_key VARBINARY(2048) NOT NULL,
  document JSON NOT NULL, PRIMARY KEY(stream,row_key)
) ENGINE=InnoDB;
