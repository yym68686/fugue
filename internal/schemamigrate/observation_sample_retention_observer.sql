SELECT NOT pg_catalog.pg_is_in_recovery()
  AND control.system_identifier::text = $1
  AND pg_catalog.current_database() = $2
  AND current_user = $3 AND session_user = current_user
  AND r.rolcanlogin AND NOT (r.rolsuper OR r.rolcreatedb OR r.rolcreaterole OR r.rolbypassrls OR r.rolreplication)
  AND NOT EXISTS (SELECT FROM pg_catalog.pg_auth_members m WHERE m.member=r.oid OR m.roleid=r.oid)
  AND NOT pg_catalog.has_schema_privilege(r.oid,'fugue_observation_maintenance','CREATE')
  AND NOT pg_catalog.has_schema_privilege(r.oid,'public','CREATE')
  AND EXISTS (
    SELECT FROM pg_catalog.pg_class v JOIN pg_catalog.pg_roles o ON o.oid=v.relowner
    WHERE v.oid=pg_catalog.to_regclass('fugue_observation_maintenance.sample_worker_progress') AND v.relkind='v' AND o.rolsuper)
  AND (
    SELECT pg_catalog.count(*)=2 FROM pg_catalog.pg_proc p JOIN pg_catalog.pg_roles o ON o.oid=p.proowner
    WHERE o.rolsuper AND (p.oid=pg_catalog.to_regprocedure(
      'fugue_observation_maintenance.prune_samples_v1(text,boolean,integer,integer,integer)') AND p.prosecdef
      OR p.oid=pg_catalog.to_regprocedure(
      'fugue_observation_maintenance.fence_legacy_sample_delete_v1()') AND NOT p.prosecdef))
  AND NOT EXISTS (
    SELECT FROM pg_catalog.pg_proc p JOIN pg_catalog.pg_namespace n ON n.oid=p.pronamespace
    WHERE n.nspname='fugue_observation_maintenance'
      AND (p.proowner=r.oid OR pg_catalog.has_function_privilege(r.oid,p.oid,'EXECUTE')))
  AND NOT EXISTS (
    SELECT FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
    WHERE c.relkind IN ('r','p','v') AND (n.nspname='fugue_observation_maintenance'
        OR (n.nspname='public' AND c.relname IN ('fugue_meta','fugue_edge_network_samples',
          'fugue_edge_performance_samples','fugue_resource_usage_samples')))
      AND (c.relowner=r.oid OR pg_catalog.has_any_column_privilege(r.oid,c.oid,'INSERT,UPDATE')
        OR pg_catalog.has_table_privilege(r.oid,c.oid,'DELETE,TRUNCATE,TRIGGER')))
FROM pg_catalog.pg_roles r CROSS JOIN pg_catalog.pg_control_system() control WHERE r.rolname=current_user
