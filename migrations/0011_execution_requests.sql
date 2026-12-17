\set ON_ERROR_STOP on

BEGIN ISOLATION LEVEL READ COMMITTED;

SELECT pg_advisory_xact_lock(1702389103, 1);

SELECT NOT EXISTS (
    SELECT 1 FROM execnook_schema_migrations WHERE version = 11
) AS apply_migration
\gset

\if :apply_migration
ALTER TABLE template_versions
    ADD COLUMN execution_timeout_seconds integer NOT NULL DEFAULT 300
        CHECK (execution_timeout_seconds BETWEEN 1 AND 28800),
    ADD COLUMN execution_env_allowlist text[] NOT NULL DEFAULT '{}'
        CHECK (array_position(execution_env_allowlist, NULL) IS NULL);

CREATE FUNCTION enforce_template_execution_policy_immutability() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF ROW(NEW.execution_timeout_seconds, NEW.execution_env_allowlist)
       IS DISTINCT FROM ROW(OLD.execution_timeout_seconds, OLD.execution_env_allowlist) THEN
        RAISE EXCEPTION 'template execution policy is immutable' USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER template_execution_policy_immutability
    BEFORE UPDATE ON template_versions
    FOR EACH ROW EXECUTE FUNCTION enforce_template_execution_policy_immutability();

CREATE TABLE execution_requests (
    project_id text NOT NULL,
    id text NOT NULL,
    input jsonb NOT NULL,
    timeout_seconds integer NOT NULL CHECK (timeout_seconds BETWEEN 1 AND 28800),
    deadline timestamptz NOT NULL,
    key_hash bytea CHECK (octet_length(key_hash) = 32),
    request_hash bytea CHECK (octet_length(request_hash) = 32),
    CHECK ((key_hash IS NULL) = (request_hash IS NULL)),
    PRIMARY KEY (project_id, id),
    UNIQUE (project_id, key_hash),
    FOREIGN KEY (project_id, id) REFERENCES sandbox_operations (project_id, id)
);

INSERT INTO execnook_schema_migrations (version) VALUES (11);
\endif

COMMIT;
