\set ON_ERROR_STOP on

BEGIN ISOLATION LEVEL READ COMMITTED;

SELECT pg_advisory_xact_lock(1702389103, 1);

SELECT NOT EXISTS (
    SELECT 1 FROM execnook_schema_migrations WHERE version = 2
) AS apply_migration
\gset

\if :apply_migration
CREATE TABLE project_members (
    project_id text NOT NULL REFERENCES projects (id),
    principal_id text NOT NULL CHECK (principal_id <> ''),
    role text NOT NULL CHECK (role IN ('member', 'admin', 'owner')),
    PRIMARY KEY (project_id, principal_id)
);

INSERT INTO execnook_schema_migrations (version) VALUES (2);
\endif

COMMIT;
