\set ON_ERROR_STOP on

BEGIN ISOLATION LEVEL READ COMMITTED;

-- Serialize ExecNook migrations within this database, including first install.
SELECT pg_advisory_xact_lock(1702389103, 1);

CREATE TABLE IF NOT EXISTS execnook_schema_migrations (
    version integer PRIMARY KEY,
    applied_at timestamptz NOT NULL DEFAULT now()
);

SELECT NOT EXISTS (
    SELECT 1 FROM execnook_schema_migrations WHERE version = 1
) AS apply_migration
\gset

\if :apply_migration
CREATE TABLE projects (
    id text PRIMARY KEY CHECK (id <> ''),
    name text NOT NULL CHECK (name <> ''),
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE template_versions (
    project_id text NOT NULL REFERENCES projects (id),
    id text NOT NULL CHECK (id <> ''),
    image_ref text NOT NULL CHECK (image_ref <> ''),
    PRIMARY KEY (project_id, id)
);

CREATE TABLE sandboxes (
    project_id text NOT NULL REFERENCES projects (id),
    id text NOT NULL CHECK (id <> ''),
    template_version_id text NOT NULL,
    state text NOT NULL DEFAULT 'creating'
        CHECK (state IN ('creating', 'ready', 'failed', 'lost', 'deleting', 'deleted')),
    state_version bigint NOT NULL DEFAULT 0 CHECK (state_version >= 0),
    cancellation_pending boolean NOT NULL DEFAULT false,
    cpu_millicores integer NOT NULL CHECK (cpu_millicores > 0),
    memory_bytes bigint NOT NULL CHECK (memory_bytes > 0),
    workspace_bytes bigint NOT NULL CHECK (workspace_bytes > 0),
    pids_limit integer NOT NULL CHECK (pids_limit > 0),
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (project_id, id),
    FOREIGN KEY (project_id, template_version_id)
        REFERENCES template_versions (project_id, id)
);

INSERT INTO execnook_schema_migrations (version) VALUES (1);
\endif

COMMIT;
