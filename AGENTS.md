# Agent Notes

## 工程任务执行原则

- 以最终业务目标为导向，而不是以完成代码修改、测试通过或发布成功为导向。
- 修改代码前，先理解完整的端到端执行链路、状态转换和依赖关系，定位根因，避免逐个修补症状。
- 优先通过简化现有设计、消除不必要的约束和重复逻辑解决问题，而不是不断增加特殊处理和新的抽象。不得削弱必要的安全保障。
- 不要把生产环境当作调试器。尽可能在本地复现完整问题，并提前验证后续状态转换，而不是每次发布后才发现下一个问题。
- 同一目标连续两次修复或发布失败后，暂停进一步发布，重新审视根因、架构和原有假设。没有新的证据和实质不同的解决方案，不得继续尝试。
- 不要重复执行信息增量为零的操作。等待异步任务时采用低频、有限的状态检查，仅在关键状态发生变化时执行下游验证。
- 明确区分系统缺陷、正常等待、外部依赖和目标本身不可满足的情况。不要通过持续修改代码解决非代码问题。
- 当修复范围持续扩大、复杂度持续增加时，主动退一步审视整体设计，判断是否应该重构或删除导致问题的机制。
- 如果目标在当前约束下无法实现，明确指出矛盾、已有证据和可选方案，不要无限重试，也不要虚报完成。

## Complexity and Maintainability

- 以降低理解、修改、验证和排查成本为目标，不把代码行数、文件数或函数数作为独立目标。
- 增加抽象前，说明它隐藏了什么复杂度、消除了哪些重复决策、调用者因此少掌握了什么。没有明确收益时采用直接实现。
- 同一业务规则保留一个权威实现。执行、诊断、预览和恢复共享必要的事实和判断，并验证相同输入下的结论一致。
- 不通过解析用户提示、错误或日志文案决定持久化状态、重试、调度、资源归属或恢复行为。
- 不为缩短代码引入复杂布尔表达式、多层否定、非必要泛型、闭包或隐式参数协议。
- 测试明确表达业务条件、预期结果和失败原因，不追求压缩断言或测试行数。
- 按业务知识、状态所有权和变化原因划分模块，避免机械拆分文件。只有一个明确实现的简单逻辑不预设通用框架、插件注册表或多层接口。
- 重构时清理被替代的旧规则和调用路径。必要的独立验证、事务保护、执行身份检查、权限隔离和数据安全机制必须保留。
- 大范围机械压缩与业务行为变更分开进行。
- 新增状态、字段、阶段或恢复机制前，先检查已有机制能否合并或删除，写清谁负责、如何进入和退出、重启后依据什么恢复。
- 生产故障尽可能提供通用的本地场景，覆盖故障、修复后的下一次状态转换和最终完成条件。
- 新增可能阻止业务完成的判断时，由拥有该规则的模块同时提供结构化原因、事实、证据时间和下一步。诊断复用业务决策，执行端独立核验身份、权限和证据。
- 保留兼容路径时注明依赖它的消费者和退出条件。能删除旧路径时一并清理测试、文档和入口。

## Control Plane Updates

- Do not use `./scripts/install_fugue_ha.sh` to update the existing remote Fugue control plane for normal code changes or verification.
- For this repository, every production component update must go through `git push` to `main` with a declarative component intent. API, Controller, Schema, Guardian, telemetry, fixed-slot Workers, host qualification and Fleet transitions are owned exclusively by the native publisher in deploy/native. Other component lanes retain their declared writer.
- Do not bypass the normal deployment path with manual reinstall or upgrade commands unless the user explicitly asks for that recovery path.
- Use one writer per component. Never submit a native release through an Actions runner.
- Fugue is operated by one owner. Do not design an Edge/DNS release or recovery that requires a second human, a second account, or an independent environment reviewer. An unmerged proposal is not production policy. If such a proposal conflicts with the owner's operating model, replace the design; do not ask the owner to recruit a reviewer or change repository governance to satisfy it.
- Owner authorization answers who may request a change, not whether it is safe to apply. The ordinary release lane must still verify the exact release and live predecessor, preserve existing connections and check the actual outcome. Report a missing technical capability or failed check by name; do not relabel it as missing human permission. Never synthesize an approval, signature, or runtime receipt.
- Do not build images locally and then transfer them to control-plane or cluster nodes over `ssh`, `scp`, `rsync`, `ctr`, `docker save/load`, or similar direct image copy methods.
- Do not patch live control-plane Deployments by hand with ad-hoc image tags when the intended change can be released through the normal workflow.
- If an emergency investigation requires SSH access, keep it read-only by default; only perform manual remote recovery when the user explicitly asks for that exception.
- If an emergency incident requires a temporary manual hotfix on a live control-plane node, backport the same change into this repository immediately and treat the owning declarative publisher as the required durable follow-up before calling the rollout complete.

## General Design Constraints

- Do not add project-specific code paths, heuristics, adapters, conditionals, or migration logic keyed to a particular project name, repository name, slug, hostname, or demo fixture.
- Do not hardcode any user/project/repository-specific names to make one import path, template, manifest, or deployment succeed.
- Do not hardcode specific startup commands, entrypoint strings, filenames, ports, dependency names, or directory names just to make one uploaded project or one failing app deploy successfully.
- Zero-config detection and auto-repair behavior must be derived from generic runtime metadata, explicit configuration, or reusable language/framework rules; never from a named project, a copied incident sample, or a single user's repository layout.
- When behavior needs to vary, express it through explicit schema, configuration, generic metadata, or reusable adapters rather than matching a specific project.
- If an existing implementation appears to require a one-off workaround for a named project, stop and redesign it into a general mechanism before merging.
- The same rule applies to tests and fixtures: avoid embedding real user identifiers, app names, repository names, upload folder names, or one-off startup files from production incidents unless the test is explicitly documenting a stable public compatibility contract. Prefer neutral synthetic fixtures that exercise the generalized rule instead of replaying a single customer's project shape.

## Platform and User Responsibilities

- Fugue is responsible for platform correctness, not an implicit guarantee of tenant workload availability or high availability. Correctness includes faithfully executing authorized intent, maintaining consistent operation and resource state, preserving data safety, reporting failures accurately, and billing according to the resource contract.
- Users choose their availability requirements and pay for the resources they authorize: replica counts, deployment locations, standby capacity, data replication, failover targets, and resource budgets. High availability is an explicit user choice with metered resource costs; do not silently provide or assume additional capacity on the user's behalf.
- Recovery must stay within the user's configured placement, replica, storage, resource, and spending constraints. Do not add replicas, reserve standby resources, expand deployment regions, or provision replacement capacity beyond those constraints merely to keep a workload available. A configured recovery policy provides standing authorization within its bounds; it does not authorize unrelated resource expansion.
- Distinguish the normal lifecycle of an authorized resource from high availability. Restarting or replacing a terminated instance to maintain the declared replica count can be ordinary lifecycle management, without promising uninterrupted service. Define waiting, restart, replacement, failover, and permitted transient resource overlap in the resource lifecycle contract; do not invent those policies during an incident.
- An unreachable node is an unknown execution state, not proof that its processes have stopped. Preserve workload identity, storage ownership, and single-writer guarantees where required. Replacement or migration must honor the applicable fencing and isolation requirements; lack of a high-availability purchase never excuses unsafe concurrent writers or data corruption.
- When no authorized recovery path is available, expose the unavailable, blocked, or waiting state and its reason, and wait for the resource to recover or for user action. Keep Fugue itself stable while the workload remains unavailable; do not mask that condition by making availability or spending decisions for the user.
- Platform reconciliation must remain bounded during workload failures: prevent duplicate actionable operations, repeated creation of equivalent failed operations, and retry storms through appropriate deduplication, backoff, and state-change handling. Pending replacements, terminating instances, and prolonged node outages are conditions the platform must handle correctly regardless of the workload's availability policy.
- Meter actual resource consumption according to the documented billing contract, including any user-authorized high-availability resources. A control-plane object or attempted recovery is not by itself proof of consumed billable capacity. Do not conceal additional consumption or introduce unapproved charges through recovery automation.
- Fix platform correctness defects independently of availability policy changes. A bug fix must not silently change replica counts, placement, failover behavior, capacity reservations, or billing semantics to make a failing scenario appear available.

## API Contract Rules

- Fugue now follows an OpenAPI-first workflow. The single source of truth for the HTTP API is `openapi/openapi.yaml`.
- Do not treat `internal/api/server.go`, README tables, frontend fetch shapes, or tests as the authoritative API definition.
- Generated files are derived artifacts and must not be edited by hand:
  - `internal/api/routes_gen.go`
  - `internal/apispec/spec_gen.go`
- Route registration is generated from the OpenAPI contract. Do not re-introduce manual route registration blocks in `internal/api/server.go` or elsewhere.
- The runtime-served API contract endpoints are:
  - `GET /openapi.yaml`
  - `GET /openapi.json`
  - `GET /docs`
- The generator entrypoint is `cmd/fugue-openapi-gen`.
- `internal/apispec/spec.go` is the `go generate` entrypoint for the contract pipeline.

## API Change Workflow

- Every API addition, removal, rename, auth change, request shape change, response shape change, content-type change, or path/method change must start in `openapi/openapi.yaml`.
- After editing the OpenAPI contract, regenerate artifacts before touching handler wiring:
  - `make generate-openapi`
  - or `go generate ./internal/apispec`
- If the contract changes, ensure the generated route file and embedded spec are updated in the same change.
- Never hand-edit generated route patterns to “quick-fix” a mismatch. Fix the contract, then regenerate.
- If a new operation is added to the contract, it must include:
  - a unique `operationId`
  - `x-fugue-handler`
  - the correct security scheme
  - request/response metadata that matches the actual handler behavior
- If a handler behavior changes but the contract is not updated, that is a bug.
- If the contract changes but tests still only assert old README text or ad-hoc JSON bodies, update the tests to validate the contract-aligned behavior.

## Frontend Consumer Sync

- `fugue-web` now vendors this contract into:
  - `/Users/yanyuming/Downloads/GitHub/fugue-web/openapi/fugue.yaml`
  - `/Users/yanyuming/Downloads/GitHub/fugue-web/lib/fugue/openapi.generated.ts`
- When an API change affects frontend-consumed endpoints, the cross-repo follow-up is part of the same task, not optional cleanup.
- After `make generate-openapi` and `make test` pass here, update the sibling frontend repo with:
  - `npm run openapi:sync`
  - `npm run openapi:generate`
  - `npm run contract:check`
- Do not tell the frontend to hand-maintain duplicated request/response types when the contract can be generated.
- Do not hand-edit `fugue-web/lib/fugue/openapi.generated.ts`; regenerate it from `openapi/openapi.yaml`.

## API Review Expectations

- Review API changes in this order:
  1. `openapi/openapi.yaml`
  2. generated artifacts
  3. handler implementation
  4. tests
  5. README / docs summaries
- Prefer tightening OpenAPI schemas over leaving generic `object` placeholders when the request/response shape is known.
- Do not add new undocumented auth modes, query params, or body fields “temporarily”.
- When changing an endpoint used by `fugue-web`, update the consumer in the same overall task or call out the cross-repo follow-up explicitly.
- `fugue-web` CI now checks contract drift against this repo's `main` branch contract through `.github/workflows/contract-drift.yml`; if a backend contract change would break that check, treat it as a real compatibility issue that must be resolved, not bypassed.

## Verification

- For release work, lead each update with the observed change in production state (or explicitly say that none changed). Separate intent saved, build, component rollout, consumer selection, and real dispatch/withdrawal. Do not substitute a lower stage for the requested outcome.
- Record the first unsatisfied transition, the evidence or input that could change it, and the next executable action. If the blocker, inputs, and available action are unchanged, do not rerun the same publication, CI, or full probe matrix or report it as progress. Continue required monitoring with bounded, read-only observations; report new state or an actionable blocker.
- Before a production push, state which observable production fact the exact release should change and how to verify it. After deployment, check that prediction against the exact revision and current serving or consumer evidence. If the push only adds a prerequisite or diagnosis, do not predict production traffic will change.

- `make test` must pass for API changes.
- `make test` already includes the generated-artifact drift check; if it fails, regenerate instead of bypassing the check.
