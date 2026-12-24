\set ON_ERROR_STOP on

BEGIN ISOLATION LEVEL READ COMMITTED;
SELECT pg_advisory_xact_lock(1702389103,1);
SELECT NOT EXISTS (SELECT 1 FROM execnook_schema_migrations WHERE version=20) AS apply_migration
\gset

\if :apply_migration
ALTER TABLE project_service_tokens DROP CONSTRAINT project_service_tokens_scopes_check,
    ADD CONSTRAINT project_service_tokens_scopes_check CHECK (
        cardinality(scopes) > 0
        AND array_position(scopes, NULL) IS NULL
        AND scopes <@ ARRAY['execute', 'files', 'artifacts:read', 'audit:read', 'usage:read']::text[]
    );
INSERT INTO execnook_schema_migrations (version) VALUES (20);
\endif
COMMIT;
