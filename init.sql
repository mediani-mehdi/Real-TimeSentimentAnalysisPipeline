CREATE TABLE IF NOT EXISTS messages (
    id          TEXT PRIMARY KEY,
    raw_text    TEXT NOT NULL,
    polarity_score DOUBLE PRECISION NOT NULL,
    z_score     DOUBLE PRECISION NOT NULL,
    timestamp   TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_messages_timestamp ON messages (timestamp DESC);
CREATE INDEX IF NOT EXISTS idx_messages_polarity  ON messages (polarity_score);