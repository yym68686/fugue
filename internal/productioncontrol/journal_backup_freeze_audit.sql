DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_catalog.pg_constraint
        WHERE conrelid='fugue_control.audit'::pg_catalog.regclass AND conname='audit_event_kind_v4') THEN
        ALTER TABLE fugue_control.audit DROP CONSTRAINT audit_event_kind_v3;
        ALTER TABLE fugue_control.audit ADD CONSTRAINT audit_event_kind_v4 CHECK (kind IN (
            'intent.recorded', 'approval.recorded', 'execution.claimed', 'execution.launched', 'execution.completed',
            'topology.participation_activated', 'maintenance.backup_frozen'
        ));
    END IF;
END;
$$;
