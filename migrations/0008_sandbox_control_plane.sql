\set ON_ERROR_STOP on

BEGIN ISOLATION LEVEL READ COMMITTED;

SELECT pg_advisory_xact_lock(1702389103, 1);
SELECT NOT EXISTS (
    SELECT 1 FROM execnook_schema_migrations WHERE version = 8
) AS apply_migration
\gset

\if :apply_migration
CREATE TABLE worker_nodes (
    id text PRIMARY KEY CHECK (id <> ''),
    disk_id text NOT NULL CHECK (disk_id <> ''),
    accepting boolean NOT NULL DEFAULT false,
    lease_until timestamptz NOT NULL,
    cpu_millicores bigint NOT NULL CHECK (cpu_millicores >= 0),
    memory_bytes bigint NOT NULL CHECK (memory_bytes >= 0),
    workspace_bytes bigint NOT NULL CHECK (workspace_bytes >= 0),
    pids_limit bigint NOT NULL CHECK (pids_limit >= 0)
);

ALTER TABLE sandboxes
    ADD COLUMN worker_id text REFERENCES worker_nodes (id),
    ADD COLUMN idle_ttl_seconds integer CHECK (idle_ttl_seconds > 0),
    ADD COLUMN cleanup_status text NOT NULL DEFAULT 'pending'
        CHECK (cleanup_status IN ('pending', 'running', 'complete', 'failed'));
UPDATE sandboxes SET cleanup_status = 'complete' WHERE state = 'deleted';

CREATE INDEX sandboxes_worker_live_idx ON sandboxes (worker_id)
    WHERE state <> 'deleted';
CREATE INDEX sandboxes_hard_expiry_idx ON sandboxes (hard_expires_at)
    WHERE state IN ('creating', 'ready');
CREATE INDEX sandboxes_idle_expiry_idx ON sandboxes (idle_expires_at)
    WHERE state = 'ready';

CREATE TABLE sandbox_renew_keys (
    project_id text NOT NULL,
    key_hash bytea NOT NULL CHECK (octet_length(key_hash) = 32),
    sandbox_id text NOT NULL,
    ttl_seconds integer NOT NULL CHECK (ttl_seconds > 0),
    response jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT statement_timestamp(),
    PRIMARY KEY (project_id, key_hash),
    FOREIGN KEY (project_id, sandbox_id) REFERENCES sandboxes (project_id, id)
);

INSERT INTO execnook_schema_migrations (version) VALUES (8);
\endif

COMMIT;
