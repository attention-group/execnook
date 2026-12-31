\set ON_ERROR_STOP on

-- The operator must keep writers and collectors stopped throughout recovery.
BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;
SET LOCAL lock_timeout = '5s';
DO $$
BEGIN
    IF NOT pg_try_advisory_xact_lock_shared(1702389103, 1) THEN
        RAISE EXCEPTION 'another migration is running';
    END IF;
END $$;
\ir check_schema_0022.sql

-- Compare these totals with the snapshot taken while the source was quiesced.
SELECT (SELECT count(*) FROM projects) AS projects,
       (SELECT count(*) FROM sandboxes) AS sandboxes,
       (SELECT count(*) FROM sandbox_operations) AS operations,
       (SELECT count(*) FROM execution_requests) AS executions,
       (SELECT count(*) FROM file_audit_events) AS file_events,
       (SELECT count(*) FROM template_approval_events) AS template_events,
       (SELECT count(*) FROM uploads WHERE object_key IS NOT NULL) AS uploads,
       (SELECT count(*) FROM artifacts) AS artifacts,
       (SELECT count(*) FROM project_members) AS members,
       (SELECT count(*) FROM project_oidc_members) AS oidc_members,
       (SELECT count(*) FROM usage_reservations) AS reservations;

-- Report project and resource identifiers only. Never repair balances, assume
-- an unacknowledged command succeeded, or enqueue a replacement attempt.
DO $$
DECLARE
    issue record;
    blockers bigint := 0;
BEGIN
    FOR issue IN
        WITH reserved AS (
            SELECT project_id, resource, sum(amount) AS total
            FROM usage_reservations GROUP BY project_id, resource
        )
        SELECT 'quota_mismatch' AS problem, q.project_id, q.resource AS resource_id
        FROM project_quota_limits q LEFT JOIN reserved r USING (project_id, resource)
        WHERE q.used <> coalesce(r.total, 0)
        UNION ALL
        SELECT 'worker_active', NULL, id FROM worker_nodes
        WHERE accepting OR (session_id IS NOT NULL AND lease_until > transaction_timestamp())
        UNION ALL
        SELECT 'unresolved_attempt', o.project_id, o.id
        FROM sandbox_operations o
        LEFT JOIN operation_attempts a
            ON (a.project_id,a.operation_id,a.version) = (o.project_id,o.id,o.attempt_version)
        WHERE o.attempt_version > 0 AND (
            a.version IS NULL OR a.result IS NULL OR a.result IS DISTINCT FROM o.result
        )
        UNION ALL
        SELECT 'orphan_attempt', a.project_id, a.operation_id
        FROM operation_attempts a JOIN sandbox_operations o
            ON (o.project_id,o.id) = (a.project_id,a.operation_id)
        WHERE a.version > o.attempt_version OR (a.version < o.attempt_version AND a.result IS NULL)
        UNION ALL
        SELECT 'unknown_execution', coalesce(o.project_id,e.project_id), coalesce(o.id,e.id)
        FROM sandbox_operations o FULL JOIN execution_requests e USING (project_id,id)
        WHERE (o.kind = 'execute' OR e.id IS NOT NULL) AND (
            o.kind IS DISTINCT FROM 'execute' OR e.id IS NULL OR e.reason = 'result_unknown'
            OR (e.started_at IS NOT NULL AND o.result IS NULL)
            OR o.result IS DISTINCT FROM CASE e.terminal_status
                WHEN 'succeeded' THEN 'succeeded'
                WHEN 'failed' THEN 'failed'
                WHEN 'timed_out' THEN 'interrupted'
                WHEN 'canceled' THEN 'interrupted'
                WHEN 'interrupted' THEN 'interrupted' END
        )
        UNION ALL
        SELECT 'artifact_mismatch', a.project_id, a.id
        FROM artifacts a
        JOIN export_requests e ON (e.project_id,e.id) = (a.project_id,a.operation_id)
        JOIN sandbox_operations o ON (o.project_id,o.id) = (e.project_id,e.id)
        WHERE e.artifact_id <> a.id OR e.object_key IS NULL OR o.kind <> 'export'
           OR o.result IS DISTINCT FROM 'succeeded'
        UNION ALL
        SELECT 'upload_mismatch', u.project_id, u.id
        FROM uploads u JOIN sandbox_operations o
            ON (o.project_id,o.id) = (u.project_id,u.operation_id)
        WHERE o.kind <> 'import' OR o.sandbox_id <> u.sandbox_id
        ORDER BY 1,2,3
    LOOP
        blockers := blockers + 1;
        RAISE WARNING '% project=% resource=%', issue.problem, issue.project_id, issue.resource_id;
    END LOOP;
    IF blockers > 0 THEN
        RAISE EXCEPTION 'restore reconciliation found % blockers', blockers;
    END IF;
END $$;
COMMIT;
