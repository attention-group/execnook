\set ON_ERROR_STOP on

BEGIN ISOLATION LEVEL READ COMMITTED;
SELECT pg_advisory_xact_lock(1702389103,1);
SELECT NOT EXISTS (SELECT 1 FROM execnook_schema_migrations WHERE version=22) AS apply_migration
\gset

\if :apply_migration
ALTER TABLE projects ADD COLUMN audit_window_days integer NOT NULL DEFAULT 30
    CHECK (audit_window_days BETWEEN 1 AND 3650);
CREATE INDEX file_audit_events_time ON file_audit_events (project_id,occurred_at DESC,id DESC);
CREATE INDEX template_approval_events_time ON template_approval_events (project_id,at DESC,id DESC);

INSERT INTO execnook_schema_migrations (version) VALUES (22);
\endif
COMMIT;
