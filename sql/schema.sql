CREATE TABLE IF NOT EXISTS wiki_window_counts (
  window_start timestamptz NOT NULL,
  wiki         text        NOT NULL,
  type         text        NOT NULL,
  events       bigint      NOT NULL,
  bot_events   bigint      NOT NULL,
  bytes_delta  bigint      NOT NULL,
  PRIMARY KEY (window_start, wiki, type)
);
CREATE INDEX IF NOT EXISTS idx_wwc_start ON wiki_window_counts (window_start DESC);
