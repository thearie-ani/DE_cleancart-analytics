-- Step 2: audit tables (run logs, quality checks, rejected + separated rows)

CREATE TABLE IF NOT EXISTS audit.etl_runs (
    run_id             VARCHAR(64) PRIMARY KEY,
    dataset_id         VARCHAR(64) NOT NULL,
    source_filename    TEXT,
    file_sha256        CHAR(64),
    airflow_dag_run_id TEXT,
    status             VARCHAR(10) NOT NULL DEFAULT 'RUNNING'
                       CHECK (status IN ('RUNNING','SUCCESS','FAILED')),
    started_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    finished_at        TIMESTAMPTZ,
    raw_rows           BIGINT,
    kept_rows          BIGINT,
    separated_returns  BIGINT,
    separated_fees     BIGINT,
    rejected_rows      BIGINT,
    flagged_outliers   BIGINT,
    error_message      TEXT
);

CREATE TABLE IF NOT EXISTS audit.quality_checks (
    check_id       SERIAL PRIMARY KEY,
    run_id         VARCHAR(64) NOT NULL REFERENCES audit.etl_runs(run_id) ON DELETE CASCADE,
    check_name     TEXT        NOT NULL,
    expected_value TEXT,
    actual_value   TEXT,
    passed         BOOLEAN     NOT NULL,
    details        TEXT,
    checked_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS audit.rejected_rows (
    id               BIGSERIAL PRIMARY KEY,
    run_id           VARCHAR(64) NOT NULL REFERENCES audit.etl_runs(run_id) ON DELETE CASCADE,
    rejection_reason TEXT        NOT NULL,
    payload          JSONB       NOT NULL
);

CREATE TABLE IF NOT EXISTS audit.separated_records (
    id          BIGSERIAL PRIMARY KEY,
    run_id      VARCHAR(64) NOT NULL REFERENCES audit.etl_runs(run_id) ON DELETE CASCADE,
    record_type VARCHAR(10) NOT NULL CHECK (record_type IN ('RETURN','FEE')),
    payload     JSONB       NOT NULL
);

CREATE INDEX IF NOT EXISTS ix_quality_run   ON audit.quality_checks(run_id);
CREATE INDEX IF NOT EXISTS ix_rejected_run  ON audit.rejected_rows(run_id);
CREATE INDEX IF NOT EXISTS ix_separated_run ON audit.separated_records(run_id);
