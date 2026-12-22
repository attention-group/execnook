\set ON_ERROR_STOP on

BEGIN ISOLATION LEVEL READ COMMITTED;
SELECT pg_advisory_xact_lock(1702389103, 1);
SELECT NOT EXISTS (
    SELECT 1 FROM execnook_schema_migrations WHERE version = 15
) AS apply_migration
\gset

\if :apply_migration
ALTER TABLE execution_requests ADD COLUMN started_at timestamptz,
    ADD COLUMN finished_at timestamptz,
    ADD COLUMN terminal_status text CHECK (terminal_status IN ('succeeded','failed','timed_out','canceled','interrupted')),
    ADD COLUMN reason text CHECK (reason IN ('user_exit','platform_error','workspace_error','timeout','canceled','result_unknown')),
    ADD COLUMN exit_code integer CHECK (exit_code >= 0),
    ADD COLUMN log_status text NOT NULL DEFAULT 'pending' CHECK (log_status IN ('pending','complete','truncated','interrupted')),
    ADD COLUMN cancel_requested boolean NOT NULL DEFAULT false,
    ADD CHECK ((terminal_status IS NULL) = (finished_at IS NULL)),
    ADD CHECK (started_at IS NULL OR finished_at IS NULL OR started_at <= finished_at),
    ADD CHECK (terminal_status IS NULL OR terminal_status = 'succeeded' OR reason IS NOT NULL),
    ADD CHECK (terminal_status IS DISTINCT FROM 'succeeded' OR
        (reason IS NULL AND exit_code IS NOT DISTINCT FROM 0 AND started_at IS NOT NULL)),
    ADD CHECK (reason IS DISTINCT FROM 'user_exit' OR
        (terminal_status IS NOT DISTINCT FROM 'failed' AND exit_code IS NOT NULL AND exit_code > 0 AND started_at IS NOT NULL));

CREATE INDEX execution_requests_deadline ON execution_requests (deadline, project_id, id) WHERE terminal_status IS NULL;

INSERT INTO execnook_schema_migrations (version) VALUES (15);
\endif
COMMIT;
