// Package backupacl identifies the read-only export grants created by
// scripts/provision_backup_execution_source.py. Installers still check
// ownership, object shape, function ACLs and column grants themselves.
package backupacl

// Source is a CTE for the snapshot in which the object ACL is checked.
// No login is created, adopted, granted access or modified by the query.
const Source = `backup_reader AS (
    SELECT r.oid FROM pg_catalog.pg_roles r
    JOIN pg_catalog.pg_db_role_setting s ON s.setrole=r.oid
    JOIN pg_catalog.pg_database db ON db.oid=s.setdatabase
    WHERE db.datname=current_database() AND 'default_transaction_read_only=on'=ANY(s.setconfig)
      AND r.rolname='fugue_backup_execution_source' AND r.rolcanlogin AND r.rolconnlimit=4
      AND shobj_description(r.oid,'pg_authid') ~ '^fugue[.]backup-execution-source/v1:[a-f0-9]{8}(-[a-f0-9]{4}){3}-[a-f0-9]{12}$'
      AND NOT (r.rolinherit OR r.rolsuper OR r.rolcreatedb OR r.rolcreaterole OR r.rolbypassrls OR r.rolreplication)
      AND NOT EXISTS (SELECT FROM pg_catalog.pg_auth_members m WHERE r.oid IN (m.roleid,m.member))
      AND NOT has_database_privilege(r.oid,db.oid,'CREATE')
      AND NOT EXISTS (
        SELECT FROM pg_catalog.pg_namespace n
        WHERE n.nspname NOT LIKE 'pg_temp_%' AND n.nspname NOT LIKE 'pg_toast_temp_%'
          AND has_schema_privilege(r.oid,n.oid,'CREATE')
      )
)`

// Both predicates apply to a single expanded ACL entry. In particular,
// USAGE on a namespace never permits EXECUTE on any of its routines.
const UnexpectedNamespaceGrant = `acl.grantee<>n.nspowner AND NOT EXISTS (
    SELECT FROM backup_reader WHERE oid=acl.grantee AND acl.grantor=n.nspowner
        AND acl.privilege_type='USAGE' AND NOT acl.is_grantable
)`

const UnexpectedTableGrant = `acl.grantee<>c.relowner AND NOT EXISTS (
    SELECT FROM backup_reader WHERE oid=acl.grantee AND acl.grantor=c.relowner
        AND acl.privilege_type='SELECT' AND NOT acl.is_grantable
)`
