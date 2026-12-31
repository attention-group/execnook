\set ON_ERROR_STOP on

-- Also used by the restore check, which runs in a read-only snapshot.
DO $$
BEGIN
    IF (SELECT array_agg(version ORDER BY version) FROM execnook_schema_migrations)
        IS DISTINCT FROM ARRAY(SELECT generate_series(1,22)) THEN
        RAISE EXCEPTION 'expected exactly migrations 0001..0022';
    END IF;
    IF NOT EXISTS (
        SELECT FROM pg_attribute
        WHERE attrelid = 'projects'::regclass AND attname = 'audit_window_days'
          AND atttypid = 'integer'::regtype AND attnotnull AND atthasdef AND NOT attisdropped
    ) OR (SELECT count(*) FROM pg_index
          WHERE (indrelid, indexrelid) IN (
              ('file_audit_events'::regclass, 'file_audit_events_time'::regclass),
              ('template_approval_events'::regclass, 'template_approval_events_time'::regclass)
          ) AND indisvalid AND indisready) <> 2 THEN
        RAISE EXCEPTION 'incomplete audit schema for 0022';
    END IF;
END $$;
