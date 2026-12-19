\set ON_ERROR_STOP on

BEGIN ISOLATION LEVEL READ COMMITTED;

SELECT pg_advisory_xact_lock(1702389103, 1);

SELECT NOT EXISTS (
    SELECT 1 FROM execnook_schema_migrations WHERE version = 12
) AS apply_migration
\gset

\if :apply_migration
CREATE TABLE uploads (
    project_id text NOT NULL,
    sandbox_id text NOT NULL,
    id text NOT NULL,
    path text NOT NULL CHECK (path <> ''),
    kind text NOT NULL CHECK (kind IN ('file', 'archive')),
    size_bytes bigint NOT NULL CHECK (size_bytes >= 0),
    sha256 text NOT NULL CHECK (sha256 ~ '^[0-9a-f]{64}$'),
    status text NOT NULL DEFAULT 'reserved' CHECK (status IN ('reserved', 'expired')),
    expires_at timestamptz NOT NULL,
    key_hash bytea CHECK (octet_length(key_hash) = 32),
    PRIMARY KEY (project_id, id),
    UNIQUE (project_id, key_hash),
    FOREIGN KEY (project_id, sandbox_id) REFERENCES sandboxes (project_id, id)
);

CREATE INDEX uploads_reserved_expiry ON uploads (expires_at, project_id, id) WHERE status = 'reserved';

INSERT INTO execnook_schema_migrations (version) VALUES (12);
\endif

COMMIT;
