CREATE TABLE IF NOT EXISTS schema_migrations (
    version INTEGER PRIMARY KEY
);

CREATE TABLE IF NOT EXISTS jobs (
    id UUID PRIMARY KEY,
    owner TEXT NOT NULL,
    idem_key TEXT NOT NULL,
    room_id TEXT NOT NULL,
    start_at TEXT NOT NULL,
    end_at TEXT NOT NULL,
    state TEXT NOT NULL,
    interval_start TEXT,
    interval_end TEXT,
    error_json JSONB,
    UNIQUE (owner, idem_key)
);

INSERT INTO schema_migrations(version) VALUES (1) ON CONFLICT (version) DO NOTHING;
