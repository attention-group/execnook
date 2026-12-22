\set ON_ERROR_STOP on

BEGIN ISOLATION LEVEL READ COMMITTED;
SELECT pg_advisory_xact_lock(1702389103,1);
SELECT NOT EXISTS (SELECT 1 FROM execnook_schema_migrations WHERE version=19) AS apply_migration
\gset

\if :apply_migration
CREATE TABLE file_audit_events (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    project_id text NOT NULL REFERENCES projects(id),
    occurred_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    action text NOT NULL CHECK (action IN ('import','export','download')),
    result text NOT NULL CHECK (result IN ('succeeded','failed','interrupted')),
    actor_kind text NOT NULL CHECK (actor_kind IN ('worker','service_token','system')),
    actor_id text NOT NULL,
    sandbox_id text NOT NULL,
    operation_id text NOT NULL,
    artifact_id text,
    attempt_version bigint,
    request_id text,
    UNIQUE (project_id,request_id)
);
CREATE INDEX file_audit_events_project_position ON file_audit_events (project_id,id);
CREATE INDEX file_audit_events_operation ON file_audit_events (project_id,operation_id,id);

CREATE FUNCTION record_file_operation_audit() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    worker text;
    planned_artifact text;
BEGIN
    SELECT worker_id INTO worker FROM operation_attempts
    WHERE (project_id,operation_id,version)=(NEW.project_id,NEW.id,NEW.attempt_version);
    IF NEW.kind='export' THEN
        SELECT artifact_id INTO planned_artifact FROM export_requests
        WHERE (project_id,id)=(NEW.project_id,NEW.id);
    END IF;
    INSERT INTO file_audit_events (
        project_id,action,result,actor_kind,actor_id,sandbox_id,operation_id,artifact_id,attempt_version
    ) VALUES (
        NEW.project_id,NEW.kind,NEW.result,CASE WHEN worker IS NULL THEN 'system' ELSE 'worker' END,
        COALESCE(worker,'control_plane'),NEW.sandbox_id,NEW.id,planned_artifact,NULLIF(NEW.attempt_version,0)
    );
    RETURN NULL;
END;
$$;
CREATE TRIGGER record_file_operation_audit
AFTER UPDATE OF result ON sandbox_operations
FOR EACH ROW WHEN (OLD.result IS NULL AND NEW.result IS NOT NULL AND NEW.kind IN ('import','export'))
EXECUTE FUNCTION record_file_operation_audit();

INSERT INTO execnook_schema_migrations (version) VALUES (19);
\endif
COMMIT;
