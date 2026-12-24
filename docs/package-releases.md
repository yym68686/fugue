# Project software releases

A project can build downloadable files without deploying a service. Open the project and select **Builds and releases**. Enqueue a repository, full commit SHA, increasing version and targets. Manual publication is the default. The project API stores the latest 30 records in its view and keeps version reservations until project deletion. Each project has one active software version. App deployments and traffic policies are independent.

## Execution and storage

Install Node 24 and Git on dedicated workers. Launch `node scripts/package-worker.mjs /etc/build/worker.json` under an OS service manager. Use `--once` for one poll. One process handles one role, branch and project. Configure a local bare mirror, updated from the trusted branch. A public HTTPS mirror can set `sync` to true to fetch the same branch from its pinned GitHub origin. For private projects keep the read-only Git sync credentials in a separate service. Supply the worker's own `FUGUE_PACKAGE_TOKEN` via the service manager. Never embed credentials in URLs or JSON.

Example project configuration

```json
{
  "api": "https://api.example.org",
  "project": "project_example",
  "repository": "example/tool",
  "branch": "main",
  "mirror": "/srv/mirrors/tool.git",
  "target": "watch",
  "targets": ["linux-x64", "windows-x64", "darwin-arm64"],
  "firstVersion": "1.0.0",
  "automatic": false
}
```

* The optional watch process checks branch head once a minute with a tenant key holding project.write. Seed firstVersion from the next unreserved release. It coalesces intermediate pushes while a build is active. A manual enqueue or an external Git integration can select a filtered commit and own version calculation instead. Use only one scheduler per project.
* Use one configuration per build target and another for publish. Replace target with the exact native OS and architecture or publish. Add `"recipe": ["/opt/recipes/run"]` and `"origins": ["https://staging.example.org", "https://downloads.example.org"]`. Use absolute executable and mirror paths on each OS. The platform operator provisions a separate tenant key per role with only `package.worker:<project_id>:<target>` scope. Never provision platform credentials on workers. Keep signing and upload authority off build hosts.
* A build recipe runs in a temporary directory containing job.json and source.tar. The archive is made from the requested commit after checking ancestry. Use a disposable sandbox for untrusted source, with native tests, no host mounts, credentials or control API access. The sandbox boundary and resource quotas are the responsibility of the installed recipe. Write immutable files to your own HTTPS artifact store, then emit artifacts.json as an array of name, size, sha256 and url objects. Use ordinary HTTPS paths with no query, userinfo or fragment. Files must be accessible from the relevant hosts. The control plane stores metadata only. Configure retention and network access on the artifact store. Raw command output stays off the API.
* The publish process checks its configured target set, downloads build inputs into inputs/ and verifies lengths and digests. It never runs scripts from the source archive. Install the reviewed publication recipe separately and restrict its signing identity, origin allowlist and outbound network. Verify project provenance, the expected branch, existing tags and version reservations before signing. Reconcile or reserve the version atomically, upload immutable files, verify them and switch the signed manifest last. Return final artifacts.json including every input name, size and digest. Do not republish or downgrade a later version. The worker reads the files back before reporting success.

## Operations

GET and POST `/v1/projects/{id}/package-releases` list records and manage releases. POST the worker protocol to the worker subresource. A five-minute lease renews every minute. An interrupted worker cannot commit after expiry. Check the node and external effects before retrying an expired attempt. Retry preserves successes, version, commit and input hashes. A started publication blocks cancellation. Reconcile under the same reservation and signing record, then retry only after confirming the previous writer is stopped. To revert a distributed desktop build, enqueue the previous known-good source under a higher version. No client is silently downgraded. If an external file is missing, restore the identical bytes before resuming.

Run `node --test scripts/package-worker.test.mjs` for worker checks. Run the API isolation tests with the disposable PostgreSQL fixture described by make test-postgres.
