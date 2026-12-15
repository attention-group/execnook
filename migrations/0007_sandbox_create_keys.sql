\set ON_ERROR_STOP on

BEGIN ISOLATION LEVEL READ COMMITTED;

SELECT pg_advisory_xact_lock(1702389103, 1);

SELECT NOT EXISTS (
    SELECT 1 FROM execnook_schema_migrations WHERE version = 7
) AS apply_migration
\gset

\if :apply_migration
CREATE TABLE sandbox_create_keys (
    project_id text NOT NULL,
    key_hash bytea NOT NULL CHECK (octet_length(key_hash) = 32),
    request_hash bytea NOT NULL CHECK (octet_length(request_hash) = 32),
    sandbox_id text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (project_id, key_hash),
    FOREIGN KEY (project_id, sandbox_id) REFERENCES sandboxes (project_id, id)
        DEFERRABLE INITIALLY DEFERRED
);

INSERT INTO execnook_schema_migrations (version) VALUES (7);
\endif

COMMIT;
