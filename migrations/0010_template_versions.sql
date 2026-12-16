\set ON_ERROR_STOP on

BEGIN ISOLATION LEVEL READ COMMITTED;

SELECT pg_advisory_xact_lock(1702389103, 1);

SELECT NOT EXISTS (
    SELECT 1 FROM execnook_schema_migrations WHERE version = 10
) AS apply_migration
\gset

\if :apply_migration
ALTER TABLE template_versions
    ADD COLUMN name text,
    ADD COLUMN version text,
    ADD COLUMN cpu_millicores integer NOT NULL DEFAULT 1000 CHECK (cpu_millicores > 0),
    ADD COLUMN memory_bytes bigint NOT NULL DEFAULT 2147483648 CHECK (memory_bytes > 0),
    ADD COLUMN workspace_bytes bigint NOT NULL DEFAULT 2147483648 CHECK (workspace_bytes > 0),
    ADD COLUMN pids_limit integer NOT NULL DEFAULT 256 CHECK (pids_limit > 0),
    ADD CONSTRAINT template_version_identity UNIQUE (project_id, name, version),
    ADD CONSTRAINT template_version_manifest CHECK (
        (name IS NULL AND version IS NULL) OR
        (name IS NOT NULL AND version IS NOT NULL AND btrim(name) <> '' AND btrim(version) <> ''
         AND image_ref ~ '^[^[:space:]@]+@sha256:[0-9a-f]{64}$')
    );

CREATE FUNCTION enforce_template_version_immutability() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    -- Existing rows predate digest pinning and retain their foreign-key identity.
    IF TG_OP = 'INSERT' THEN
        IF NEW.name IS NULL OR NEW.version IS NULL THEN
            RAISE EXCEPTION 'new template versions require a name and version' USING ERRCODE = '23514';
        END IF;
        RETURN NEW;
    END IF;
    IF TG_OP = 'UPDATE' AND
       ROW(NEW.project_id, NEW.id, NEW.name, NEW.version, NEW.image_ref, NEW.cpu_millicores,
           NEW.memory_bytes, NEW.workspace_bytes, NEW.pids_limit)
       IS NOT DISTINCT FROM
       ROW(OLD.project_id, OLD.id, OLD.name, OLD.version, OLD.image_ref, OLD.cpu_millicores,
           OLD.memory_bytes, OLD.workspace_bytes, OLD.pids_limit) THEN
        RETURN NEW;
    END IF;
    RAISE EXCEPTION 'template versions are immutable' USING ERRCODE = '23514';
END;
$$;

CREATE TRIGGER template_version_immutability
    BEFORE INSERT OR UPDATE OR DELETE ON template_versions
    FOR EACH ROW EXECUTE FUNCTION enforce_template_version_immutability();

INSERT INTO execnook_schema_migrations (version) VALUES (10);
\endif

COMMIT;
