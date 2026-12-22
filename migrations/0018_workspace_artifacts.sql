\set ON_ERROR_STOP on

BEGIN ISOLATION LEVEL READ COMMITTED;
SELECT pg_advisory_xact_lock(1702389103,1);
SELECT NOT EXISTS (SELECT 1 FROM execnook_schema_migrations WHERE version=18) AS apply_migration
\gset

\if :apply_migration
CREATE TABLE export_requests (
    project_id text NOT NULL,
    id text NOT NULL,
    artifact_id text NOT NULL UNIQUE,
    path text NOT NULL CHECK (path<>''),
    kind text NOT NULL CHECK (kind IN ('file','archive')),
    key_hash bytea CHECK (octet_length(key_hash)=32),
    object_key text UNIQUE,
    size_bytes bigint CHECK (size_bytes>=0),
    sha256 text CHECK (sha256 ~ '^[0-9a-f]{64}$'),
    PRIMARY KEY (project_id,id),
    FOREIGN KEY (project_id,id) REFERENCES sandbox_operations(project_id,id),
    UNIQUE (project_id,key_hash),
    CHECK ((object_key IS NULL)=(size_bytes IS NULL) AND (object_key IS NULL)=(sha256 IS NULL))
);

CREATE TABLE artifacts (
    project_id text NOT NULL,
    id text NOT NULL,
    operation_id text NOT NULL,
    expires_at timestamptz NOT NULL,
    PRIMARY KEY (project_id,id),
    FOREIGN KEY (project_id,operation_id) REFERENCES export_requests(project_id,id),
    UNIQUE (project_id,operation_id)
);
CREATE INDEX artifacts_expiry ON artifacts (expires_at,project_id,id);

INSERT INTO execnook_schema_migrations (version) VALUES (18);
\endif
COMMIT;
