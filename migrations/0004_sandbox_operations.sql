\set ON_ERROR_STOP on

BEGIN ISOLATION LEVEL READ COMMITTED;

SELECT pg_advisory_xact_lock(1702389103, 1);

SELECT NOT EXISTS (
    SELECT 1 FROM execnook_schema_migrations WHERE version = 4
) AS apply_migration
\gset

\if :apply_migration
ALTER TABLE sandboxes ADD COLUMN operation_sequence bigint NOT NULL DEFAULT 0
    CHECK (operation_sequence >= 0);

CREATE TABLE sandbox_operations (
    project_id text NOT NULL,
    sandbox_id text NOT NULL,
    id text NOT NULL CHECK (id <> ''),
    kind text NOT NULL CHECK (kind <> ''),
    sequence bigint NOT NULL CHECK (sequence > 0),
    attempt_version bigint NOT NULL DEFAULT 0 CHECK (attempt_version >= 0),
    result text CHECK (result IN ('succeeded', 'failed', 'interrupted')),
    PRIMARY KEY (project_id, id),
    UNIQUE (project_id, sandbox_id, sequence),
    FOREIGN KEY (project_id, sandbox_id) REFERENCES sandboxes (project_id, id)
);

CREATE TABLE operation_attempts (
    project_id text NOT NULL,
    operation_id text NOT NULL,
    version bigint NOT NULL CHECK (version > 0),
    worker_id text NOT NULL CHECK (worker_id <> ''),
    lease_expires_at timestamptz NOT NULL,
    result text CHECK (result IN ('succeeded', 'failed', 'interrupted')),
    finished_at timestamptz,
    CHECK ((result IS NULL) = (finished_at IS NULL)),
    PRIMARY KEY (project_id, operation_id, version),
    FOREIGN KEY (project_id, operation_id) REFERENCES sandbox_operations (project_id, id)
);

INSERT INTO execnook_schema_migrations (version) VALUES (4);
\endif

COMMIT;
