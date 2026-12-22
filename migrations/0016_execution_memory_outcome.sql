\set ON_ERROR_STOP on

BEGIN ISOLATION LEVEL READ COMMITTED;
SELECT pg_advisory_xact_lock(1702389103, 1);
SELECT NOT EXISTS (SELECT 1 FROM execnook_schema_migrations WHERE version=16) AS apply_migration
\gset

\if :apply_migration
ALTER TABLE execution_requests DROP CONSTRAINT execution_requests_reason_check,
    ADD CHECK (reason IN ('user_exit','platform_error','workspace_error','out_of_memory','timeout','canceled','result_unknown'));
INSERT INTO execnook_schema_migrations (version) VALUES (16);
\endif
COMMIT;
