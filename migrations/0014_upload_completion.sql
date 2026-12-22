\set ON_ERROR_STOP on

BEGIN ISOLATION LEVEL READ COMMITTED;
SELECT pg_advisory_xact_lock(1702389103, 1);
SELECT NOT EXISTS (
    SELECT 1 FROM execnook_schema_migrations WHERE version = 14
) AS apply_migration
\gset

\if :apply_migration
ALTER TABLE uploads ADD COLUMN operation_id text,
    DROP CONSTRAINT uploads_status_check,
    ADD CHECK (status IN ('reserved', 'received', 'completed', 'expired')),
    ADD CHECK ((status = 'completed') = (operation_id IS NOT NULL)),
    ADD CHECK (operation_id IS NULL OR object_key IS NOT NULL),
    ADD UNIQUE (project_id, operation_id),
    ADD FOREIGN KEY (project_id, operation_id) REFERENCES sandbox_operations (project_id, id);

INSERT INTO execnook_schema_migrations (version) VALUES (14);
\endif
COMMIT;
