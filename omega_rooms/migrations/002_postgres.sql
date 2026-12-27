CREATE TABLE IF NOT EXISTS job_advice (
    id UUID PRIMARY KEY,
    job_id UUID NOT NULL UNIQUE REFERENCES jobs(id) ON DELETE CASCADE,
    action TEXT NOT NULL CHECK (length(btrim(action)) > 0),
    reason TEXT NOT NULL CHECK (length(btrim(reason)) > 0),
    evidence_json JSONB NOT NULL CHECK (jsonb_typeof(evidence_json) = 'array'),
    confidence DOUBLE PRECISION NOT NULL CHECK (confidence >= 0 AND confidence <= 1),
    created_at TIMESTAMPTZ NOT NULL,
    decision TEXT CHECK (decision IN ('accept', 'reject')),
    decision_comment TEXT,
    decided_at TIMESTAMPTZ,
    CHECK (
        (decision IS NULL AND decision_comment IS NULL AND decided_at IS NULL)
        OR
        (decision IS NOT NULL AND decision_comment IS NOT NULL
            AND length(btrim(decision_comment)) > 0 AND decided_at IS NOT NULL)
    )
);

INSERT INTO schema_migrations(version) VALUES (2) ON CONFLICT (version) DO NOTHING;
