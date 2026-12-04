CREATE TABLE IF NOT EXISTS workflow_run (
    id uuid PRIMARY KEY,
    retry_of uuid REFERENCES workflow_run(id),
    created_at timestamptz NOT NULL,
    status text NOT NULL CHECK (status IN ('PENDING','RUNNING','COMPLETED','FAILED')),
    next_check timestamptz,
    document jsonb NOT NULL
);
CREATE INDEX IF NOT EXISTS workflow_due ON workflow_run (next_check, id) WHERE next_check IS NOT NULL;
CREATE INDEX IF NOT EXISTS workflow_list ON workflow_run (created_at DESC, id DESC);
