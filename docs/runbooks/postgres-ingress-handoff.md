# Restore managed PostgreSQL ingress

Use a platform administrator credential and identify the owning app and project by ID. The preview uses live cluster policies. Missing grants indicate which platform functions lack a verifiable ingress allowance. Test connectivity separately.

```sh
fugue admin db isolation show "$app" --project "$project" --json
```

Review the external policy name, cluster UID and `restore_scope` before approving. The standard policy admits managed applications in the same workspace, the database's own pods and specific platform components. PostgreSQL authentication continues to apply. During handoff, Kubernetes combines the old and new ingress grants. The new access can take effect as soon as the controller stages the replacement.

```sh
fugue admin db isolation restore "$app" --project "$project" --policy "$policy" --confirm "$digest"
```

`delete-policy` is an alias for `restore`. One standalone ingress policy selecting only the active database is eligible. Holds, foreign ownership, conflicting policies, mixed egress rules and changes to the confirmed version block deletion. Review a new preview after any change. The controller checks the audit authorization for ten minutes, stages the replacement, reads back the exact rules and rechecks ownership and holds before conditional removal. If the client disconnects, use `show` to observe progress. A pending response records authorization only. The managed state requires verified platform rules and no cluster-specific external policy.

```sh
fugue app db query "$app" --project "$project" --sql 'SELECT 1 AS ok' --max-rows 1 --json
fugue app backup status "$app" --project "$project" --json
```

If an earlier project move left the existing application database backup policy under the previous project, verify the same tenant, app, service and database before reconciling. This separate operation preserves the existing schedule, backend, retention and history. An overdue enabled policy can run on the next scheduler pass. Verify the new run and artifact.

```sh
fugue admin backup reconcile-project "$app" --project "$project" --policy "$backup_policy_id" --previous-project "$old_project_id"
```
