\set ON_ERROR_STOP on

BEGIN ISOLATION LEVEL READ COMMITTED;

SELECT pg_advisory_xact_lock(1702389103, 1);

SELECT NOT EXISTS (
    SELECT 1 FROM execnook_schema_migrations WHERE version = 6
) AS apply_migration
\gset

\if :apply_migration
ALTER TABLE sandboxes
    ADD COLUMN hard_expires_at timestamptz,
    ADD COLUMN idle_expires_at timestamptz,
    ADD CONSTRAINT sandboxes_idle_within_lifetime CHECK (
        idle_expires_at IS NULL OR (hard_expires_at IS NOT NULL AND idle_expires_at <= hard_expires_at)
    );

INSERT INTO execnook_schema_migrations (version) VALUES (6);
\endif

COMMIT;
