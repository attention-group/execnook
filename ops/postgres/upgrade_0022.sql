\set ON_ERROR_STOP on

-- Run in a dedicated psql connection. Hold the same lock across the
-- preflight and the versioned migration's own transaction.
SET lock_timeout = '5s';
DO $$
BEGIN
    IF NOT pg_try_advisory_lock(1702389103, 1) THEN
        RAISE EXCEPTION 'another migration is running';
    END IF;
    IF NOT EXISTS (
        SELECT FROM execnook_schema_migrations
        HAVING min(version) = 1 AND max(version) IN (21,22) AND count(*) = max(version)
    ) THEN
        RAISE EXCEPTION 'expected the complete 0001..0021 or 0001..0022 migration history';
    END IF;
    IF to_regclass('project_oidc_members') IS NULL THEN
        RAISE EXCEPTION 'missing OIDC membership table from 0021';
    END IF;
END $$;

\ir ../../migrations/0022_audit_visibility.sql
\ir check_schema_0022.sql
SELECT pg_advisory_unlock(1702389103, 1);
