\set ON_ERROR_STOP on

BEGIN ISOLATION LEVEL READ COMMITTED;

SELECT pg_advisory_xact_lock(1702389103, 1);
SELECT NOT EXISTS (
    SELECT 1 FROM execnook_schema_migrations WHERE version = 9
) AS apply_migration
\gset

\if :apply_migration
CREATE TABLE worker_credentials (
    digest bytea PRIMARY KEY CHECK (octet_length(digest) = 32),
    worker_id text NOT NULL CHECK (char_length(worker_id) BETWEEN 1 AND 128),
    expires_at timestamptz NOT NULL,
    revoked_at timestamptz
);

ALTER TABLE worker_nodes
    ADD COLUMN instance_id uuid,
    ADD COLUMN session_id uuid,
    ADD COLUMN health text NOT NULL DEFAULT 'reconciling'
        CHECK (health IN ('reconciling', 'ready', 'unhealthy')),
    ADD COLUMN last_sequence bigint NOT NULL DEFAULT 0 CHECK (last_sequence >= 0),
    ADD COLUMN draining boolean NOT NULL DEFAULT false,
    ADD CONSTRAINT worker_nodes_session_pair CHECK ((instance_id IS NULL) = (session_id IS NULL));

CREATE TABLE worker_instances (
    worker_id text NOT NULL REFERENCES worker_nodes (id),
    instance_id uuid NOT NULL,
    PRIMARY KEY (worker_id, instance_id)
);

INSERT INTO execnook_schema_migrations (version) VALUES (9);
\endif

COMMIT;
