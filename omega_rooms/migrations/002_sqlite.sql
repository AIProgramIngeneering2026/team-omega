CREATE TABLE IF NOT EXISTS job_advice (
    id TEXT PRIMARY KEY,
    job_id TEXT NOT NULL UNIQUE REFERENCES jobs(id) ON DELETE CASCADE,
    action TEXT NOT NULL CHECK (length(trim(action)) > 0),
    reason TEXT NOT NULL CHECK (length(trim(reason)) > 0),
    evidence_json TEXT NOT NULL,
    confidence REAL NOT NULL CHECK (confidence >= 0 AND confidence <= 1),
    created_at TEXT NOT NULL,
    decision TEXT CHECK (decision IN ('accept', 'reject')),
    decision_comment TEXT,
    decided_at TEXT,
    CHECK (
        (decision IS NULL AND decision_comment IS NULL AND decided_at IS NULL)
        OR
        (decision IS NOT NULL AND decision_comment IS NOT NULL
            AND length(trim(decision_comment)) > 0 AND decided_at IS NOT NULL)
    )
);

INSERT OR IGNORE INTO schema_migrations(version) VALUES (2);
