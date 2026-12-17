CREATE TABLE IF NOT EXISTS monitors (
  code       TEXT    NOT NULL,
  monitor    INTEGER NOT NULL,
  first_seen BIGINT  NOT NULL,
  last_seen  BIGINT  NOT NULL,
  bytes      BIGINT  NOT NULL,
  PRIMARY KEY (code, monitor)
);

CREATE INDEX IF NOT EXISTS monitors_last_seen ON monitors (last_seen DESC);