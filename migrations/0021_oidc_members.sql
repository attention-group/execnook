\set ON_ERROR_STOP on

BEGIN ISOLATION LEVEL READ COMMITTED;
SELECT pg_advisory_xact_lock(1702389103,1);
SELECT NOT EXISTS (SELECT 1 FROM execnook_schema_migrations WHERE version=21) AS apply_migration
\gset

\if :apply_migration
CREATE TABLE project_oidc_members (
    project_id text NOT NULL,
    issuer text NOT NULL CHECK (issuer <> ''),
    subject text NOT NULL CHECK (subject <> ''),
    principal_id text NOT NULL,
    PRIMARY KEY (project_id, issuer, subject),
    FOREIGN KEY (project_id, principal_id) REFERENCES project_members (project_id, principal_id) ON DELETE CASCADE
);
ALTER TABLE file_audit_events DROP CONSTRAINT file_audit_events_actor_kind_check,
    ADD CONSTRAINT file_audit_events_actor_kind_check CHECK (actor_kind IN ('worker','service_token','system','user'));
INSERT INTO execnook_schema_migrations (version) VALUES (21);
\endif
COMMIT;
