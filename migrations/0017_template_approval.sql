\set ON_ERROR_STOP on

BEGIN ISOLATION LEVEL READ COMMITTED;
SELECT pg_advisory_xact_lock(1702389103,1);
SELECT NOT EXISTS (SELECT 1 FROM execnook_schema_migrations WHERE version=17) AS apply_migration
\gset

\if :apply_migration
ALTER TABLE template_versions ADD COLUMN approval_state text NOT NULL DEFAULT 'approved'
    CHECK (approval_state IN ('pending','approved','disabled','revoked'));
ALTER TABLE template_versions ALTER COLUMN approval_state SET DEFAULT 'pending';
CREATE INDEX template_versions_admin_lookup ON template_versions (id,project_id);

CREATE TABLE template_operator_credentials (
    digest bytea PRIMARY KEY CHECK (octet_length(digest)=32),
    principal_id text NOT NULL CHECK (principal_id<>''),
    expires_at timestamptz NOT NULL,
    revoked_at timestamptz
);

-- Only the trusted image-verification component records admission evidence.
CREATE TABLE template_admissions (
    project_id text NOT NULL,
    version_id text NOT NULL,
    image_ref text NOT NULL CHECK (image_ref ~ '^[^[:space:]@]+@sha256:[0-9a-f]{64}$'),
    verifier text NOT NULL CHECK (verifier<>''),
    evidence_sha256 text NOT NULL CHECK (evidence_sha256 ~ '^[0-9a-f]{64}$'),
    verified_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (project_id,version_id),
    FOREIGN KEY (project_id,version_id) REFERENCES template_versions(project_id,id)
);

CREATE TABLE template_approval_events (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    project_id text NOT NULL,
    version_id text NOT NULL,
    principal_id text NOT NULL,
    action text NOT NULL CHECK (action IN ('approve','disable','revoke')),
    prior_state text NOT NULL CHECK (prior_state IN ('pending','approved','disabled','revoked')),
    reason text NOT NULL,
    at timestamptz NOT NULL DEFAULT clock_timestamp(),
    FOREIGN KEY (project_id,version_id) REFERENCES template_versions(project_id,id)
);
CREATE INDEX template_approval_events_version ON template_approval_events (project_id,version_id,id DESC);

INSERT INTO execnook_schema_migrations (version) VALUES (17);
\endif
COMMIT;
