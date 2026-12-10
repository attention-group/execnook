\set ON_ERROR_STOP on

BEGIN ISOLATION LEVEL READ COMMITTED;

SELECT pg_advisory_xact_lock(1702389103, 1);

SELECT NOT EXISTS (
    SELECT 1 FROM execnook_schema_migrations WHERE version = 3
) AS apply_migration
\gset

\if :apply_migration
CREATE TABLE project_service_tokens (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    project_id text NOT NULL REFERENCES projects (id),
    digest bytea NOT NULL CHECK (octet_length(digest) = 32),
    scopes text[] NOT NULL CHECK (
        cardinality(scopes) > 0
        AND array_position(scopes, NULL) IS NULL
        AND scopes <@ ARRAY['execute', 'files', 'artifacts:read', 'audit:read']::text[]
    ),
    expires_at timestamptz NOT NULL,
    revoked_at timestamptz,
    UNIQUE (project_id, digest)
);

INSERT INTO execnook_schema_migrations (version) VALUES (3);
\endif

COMMIT;
