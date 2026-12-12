\set ON_ERROR_STOP on

BEGIN ISOLATION LEVEL READ COMMITTED;

SELECT pg_advisory_xact_lock(1702389103, 1);

SELECT NOT EXISTS (
    SELECT 1 FROM execnook_schema_migrations WHERE version = 5
) AS apply_migration
\gset

\if :apply_migration
CREATE TABLE project_quota_limits (
    project_id text NOT NULL REFERENCES projects (id),
    resource text NOT NULL CHECK (resource <> ''),
    maximum bigint NOT NULL CHECK (maximum >= 0),
    used bigint NOT NULL DEFAULT 0 CHECK (used >= 0),
    PRIMARY KEY (project_id, resource)
);

CREATE TABLE usage_reservations (
    project_id text NOT NULL,
    resource text NOT NULL,
    id text NOT NULL CHECK (id <> ''),
    amount bigint NOT NULL CHECK (amount > 0),
    PRIMARY KEY (project_id, resource, id),
    FOREIGN KEY (project_id, resource) REFERENCES project_quota_limits (project_id, resource)
);

INSERT INTO execnook_schema_migrations (version) VALUES (5);
\endif

COMMIT;
