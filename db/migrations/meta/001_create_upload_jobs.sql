CREATE TABLE IF NOT EXISTS upload_jobs (
    id                 UUID         PRIMARY KEY,
    original_filename  TEXT         NOT NULL,
    gcs_bucket         TEXT         NOT NULL,
    gcs_object         TEXT         NOT NULL,
    file_size_bytes    BIGINT       NOT NULL,
    checksum_sha256    CHAR(64)     NOT NULL,
    status             VARCHAR(20)  NOT NULL DEFAULT 'queued'
                                    CHECK (status IN ('queued', 'processing', 'completed', 'failed')),
    attempts           INT          NOT NULL DEFAULT 0,
    max_attempts       INT          NOT NULL DEFAULT 3,
    run_after          TIMESTAMPTZ  NOT NULL DEFAULT now(),
    locked_by          TEXT,
    locked_at          TIMESTAMPTZ,
    total_rows         INT          NOT NULL DEFAULT 0,
    valid_rows         INT          NOT NULL DEFAULT 0,
    rejected_rows      INT          NOT NULL DEFAULT 0,
    inserted_rows      INT          NOT NULL DEFAULT 0,
    updated_rows       INT          NOT NULL DEFAULT 0,
    last_error         TEXT,
    created_at         TIMESTAMPTZ  NOT NULL DEFAULT now(),
    started_at         TIMESTAMPTZ,
    completed_at       TIMESTAMPTZ,
    updated_at         TIMESTAMPTZ  NOT NULL DEFAULT now()
);

CREATE UNIQUE INDEX IF NOT EXISTS ux_upload_jobs_active_checksum
    ON upload_jobs (checksum_sha256)
    WHERE status <> 'failed';

CREATE INDEX IF NOT EXISTS idx_upload_jobs_pickup
    ON upload_jobs (status, run_after, created_at);

CREATE TABLE IF NOT EXISTS rejected_rows (
    id           BIGSERIAL    PRIMARY KEY,
    job_id       UUID         NOT NULL REFERENCES upload_jobs (id) ON DELETE CASCADE,
    line_number  INT          NOT NULL,
    raw_data     JSONB,
    errors       JSONB        NOT NULL,
    created_at   TIMESTAMPTZ  NOT NULL DEFAULT now(),
    UNIQUE (job_id, line_number)
);
