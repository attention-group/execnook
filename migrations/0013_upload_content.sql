\set ON_ERROR_STOP on

BEGIN ISOLATION LEVEL READ COMMITTED;
SELECT pg_advisory_xact_lock(1702389103, 1);
SELECT NOT EXISTS (
    SELECT 1 FROM execnook_schema_migrations WHERE version = 13
) AS apply_migration
\gset

\if :apply_migration
ALTER TABLE uploads ADD COLUMN object_key text UNIQUE,
    DROP CONSTRAINT uploads_status_check,
    ADD CHECK (status IN ('reserved', 'received', 'expired')),
    ADD CHECK (status <> 'received' OR object_key IS NOT NULL),
    ADD CHECK (status <> 'expired' OR object_key IS NULL);

INSERT INTO execnook_schema_migrations (version) VALUES (13);
\endif
COMMIT;
