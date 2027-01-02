# control-plane-api Specification

## Purpose
TBD - created by archiving change add-control-plane. Update Purpose after archive.
## Requirements
### Requirement: Unified control HTTP server

The system SHALL serve health checks and control-plane routes from one configurable HTTP server and SHALL report listener binding failures to the Engine startup path. The server SHALL enforce a per-request timeout on control routes: a dispatched request whose handler does not produce a response within the bound SHALL be terminated with a standard error-envelope response carrying a stable timeout code, so a slow or stalled handler cannot hold server resources indefinitely. The bound covers handler execution only — from request dispatch to response production; it does not terminate response bodies that have already started streaming (the SSE event routes continue streaming after their headers are produced), and it does not bound the HTTP/1 header-read phase on the listener, which predates request dispatch. Bounding the header-read phase is a listener/proxy-level concern outside this middleware: deployments that require it SHALL enforce it with a reverse proxy or a listener with a header-read timeout; the engine documents this dependency rather than claiming coverage it does not implement.

#### Scenario: Server starts with configured address

- **WHEN** the Engine starts with control HTTP enabled and an available address
- **THEN** health routes and `/api/v1` routes are reachable on that address

#### Scenario: Server bind fails

- **WHEN** the configured address cannot be bound
- **THEN** Engine startup returns an error instead of reporting readiness or panicking in a detached task

#### Scenario: Request exceeds the timeout bound

- **WHEN** a control-route handler does not produce a response within the per-request timeout
- **THEN** the server responds with a non-2xx status whose body is the standard error envelope with a stable timeout code, and the connection is not left holding handler resources beyond the bound

#### Scenario: Streaming response is not cut by the timeout

- **WHEN** a handler produces its response within the bound and the body streams afterwards (for example the SSE event routes)
- **THEN** the body continues streaming without a server-side cut from this middleware

### Requirement: Versioned system and Stream APIs
The system SHALL expose `GET /api/v1/system`, `GET /api/v1/status`, `GET /api/v1/streams`, and `GET /api/v1/streams/{id}` with JSON responses containing stable Stream IDs, lifecycle state, timestamps, errors, and available metrics.

#### Scenario: List running Streams
- **WHEN** a client requests `GET /api/v1/streams`
- **THEN** the response includes every configured Stream exactly once with its current state

#### Scenario: Unknown Stream
- **WHEN** a client requests a Stream ID that is not registered
- **THEN** the API returns HTTP 404 with the standard error envelope

### Requirement: Component and schema discovery
The system SHALL expose registered component metadata and the generated full Engine configuration JSON Schema through versioned API endpoints.

#### Scenario: Discover components
- **WHEN** a client requests the component catalogue
- **THEN** the response groups registered input, output, processor, buffer, and codec metadata with descriptions, schemas, and examples when available

#### Scenario: Retrieve configuration schema
- **WHEN** a client requests the Engine schema
- **THEN** the response contains the same registered-component-aware schema used by the CLI schema command

### Requirement: Standard API errors

Control API failures SHALL use a consistent JSON error envelope containing an error code, human-readable message, and optional field or Stream ID context. A failed conditional write, such as a generation or version conflict, SHALL return a non-2xx conflict status carrying the expected and observed values, and SHALL NOT be reported as a generic invalid request.

#### Scenario: Invalid request

- **WHEN** a client submits an invalid Stream ID or malformed request body
- **THEN** the response contains a non-2xx status and the standard error envelope

#### Scenario: Concurrent mutation conflicts with a conditional write

- **WHEN** a request carrying an expected generation targets a resource whose generation has since advanced
- **THEN** the response is a precondition-failed envelope naming the expected and observed generation, and the stored resource keeps the newer state

### Requirement: Job upgrade and rollback SHALL fence the whole written record

A Job upgrade or rollback SHALL write the Job through a conditional update that fences the generation the handler read, and SHALL NOT write the recovery/checkpoint pointer, which is owned by the checkpoint path: a checkpoint moves it without bumping the generation, so a handler copying its earlier read back would regress recovery to a pointer retention may already have deleted. The version and spec a rollback restores SHALL be written, and artifact selection SHALL filter recovery candidates by job version and state format so a pointer the restored version cannot use is reported instead of silently ignored.

#### Scenario: A checkpoint lands during a rollback

- **WHEN** a checkpoint report moves the Job's recovery pointer after a rollback handler read the Job and before it writes
- **THEN** the conditional write leaves the newer pointer untouched, and the Job's recovery selection never regresses to the pointer the handler read

#### Scenario: Concurrent desired-state change

- **WHEN** a desired-state change bumps the Job's generation between a rollback handler's read and its write
- **THEN** the write fails with a conflict, the newer desired state is kept, and the operator can retry against the fresh generation

### Requirement: Upgrade and rollback SHALL validate state compatibility equally

An upgrade and a rollback SHALL both validate the selected artifact's state format against the Job's declared state format before accepting the request, and SHALL reject an incompatible target with an explicit error. A rollback SHALL NOT be accepted when the target version's state format the Job cannot restore.

#### Scenario: Rollback to an incompatible state format

- **WHEN** an operator requests a rollback to a Job version whose declared state format differs from the artifact the Job would restore
- **THEN** the API rejects the request with the state-format incompatibility error and leaves the Job unchanged, instead of accepting it and degrading to a stateless restart

#### Scenario: Rollback to a compatible state format

- **WHEN** the requested target version declares the same state format as the Job's current artifact
- **THEN** the rollback is accepted and the Job's recovery selection uses the restored version's spec

### Requirement: Atomic job upgrade mode and orchestration conflicts
The job upgrade endpoint SHALL accept an atomic mode that performs savepoint, version commit, and recovery start as one supervised orchestration, returning 202 with an orchestration id and phase, plus endpoints to read one orchestration's status and to invoke its actions (pause, resume, cancel, rollback). While an orchestration is non-terminal for a Job, job-level mutations — desired-state changes, job actions, and further upgrades — SHALL be rejected with `orchestration_in_progress`, without affecting the running orchestration. The existing stopped-mode upgrade and rollback contracts SHALL remain available and unchanged.

#### Scenario: Atomic upgrade is initiated
- **WHEN** the operator POSTs an atomic-mode upgrade for a running Job that passes validation and exclusivity
- **THEN** the response is 202 carrying the orchestration id and current phase, and the stop-the-world preconditions do not apply to this mode

#### Scenario: Desired-state change conflicts with an active orchestration
- **WHEN** the operator PUTs a desired-state change for a Job with a non-terminal orchestration
- **THEN** the request fails with `orchestration_in_progress` and the orchestration continues unaffected

#### Scenario: Orchestration status and actions are addressable
- **WHEN** the operator GETs the orchestration status or POSTs an action for it
- **THEN** the status exposes phase, savepoint reference, deadline, and last error, and actions follow terminal-state rejection and paused-only resume rules

#### Scenario: Stopped-mode upgrade is unchanged
- **WHEN** the operator POSTs a stopped-mode upgrade without an active orchestration
- **THEN** the request is governed by the existing stopped-and-converged preconditions and fencing behavior

### Requirement: hub_problem SHALL 映射存储故障为服务端错误

`hub_problem` 的 HTTP 状态映射 SHALL 把存储层故障（`StorageUnavailable`、`Storage(_)`）映射为 503 `storage_unavailable`（服务端问题，可重试），而非 400 `agent_request_rejected`（客户端问题）；`GenerationConflict` SHALL 映射为 409 `generation_conflict`（语义冲突）。

#### Scenario: 存储故障返回 503

- **WHEN** hub_problem 收到 StorageUnavailable 或 Storage(_) 错误
- **THEN** 响应状态码为 503，错误码为 "storage_unavailable"

#### Scenario: 世代冲突返回 409

- **WHEN** hub_problem 收到 GenerationConflict 错误
- **THEN** 响应状态码为 409，错误码为 "generation_conflict"

### Requirement: ${file:} 引用 SHALL 限制为绝对路径且不含遍历

`${file:path}` 的路径解析 SHALL 拒绝包含 `..` 组件的路径（防止目录遍历）与相对路径（防止依赖 CWD 的不确定行为）；仅接受不含 `..` 的绝对路径。拒绝时错误信息 SHALL NOT 回显文件路径或内容。

#### Scenario: 合法绝对路径通过

- **WHEN** ${file:/etc/app/secrets.txt} 引用被解析
- **THEN** 文件内容被读取并替换引用

#### Scenario: 含 .. 的路径被拒绝

- **WHEN** ${file:/etc/../etc/shadow} 引用被解析
- **THEN** 解析以显式错误失败（错误不回显路径）

#### Scenario: 相对路径被拒绝

- **WHEN** ${file:~/.ssh/id_rsa} 或 ${file:relative/path} 引用被解析
- **THEN** 解析以显式错误失败

### Requirement: Server module reorganization SHALL preserve the API surface and agent entry points
控制面服务端内部模块结构的重组（handler 按路由域拆分到 `api/`、Agent 按关注点拆分到 `agent/`）SHALL 保持对外行为与公共入口不变：`router`/`hub_router`/`observability_router`/`serve`/`serve_hub` 与 `agent::run` 等公共函数的路径与签名 SHALL 不因内部重组而变化，全部路由（本地 API 与 Hub API）的 HTTP 契约 SHALL 原样保持，Agent 命令分发的字符串协议 SHALL 逐字不变。

#### Scenario: handler 拆分后路由契约不变
- **WHEN** lib.rs 中的 handler 被重组进 `api/` 子模块
- **THEN** 本地控制面 API 与 Hub API 的全部路由路径、方法、请求/响应形状与鉴权行为不变，既有 API 契约测试全部通过

#### Scenario: Agent 拆分后命令协议不变
- **WHEN** agent.rs 被重组进 `agent/` 目录模块
- **THEN** Hub 下发的字符串命令（job_start/job_stop/job_checkpoint/validate_configuration 等）的匹配与执行语义逐字不变

### Requirement: System identity echoes the authenticated principal

The `/system` endpoint on both the Hub plane and the local plane SHALL include an optional `principal` object `{ id, roles, actions }` describing the principal authenticated for the current request, where `actions` lists the operator actions the principal's role(s) authorize at the role level (the echo carries no resource context, so it cannot precompute per-resource decisions). Requests without valid credentials on a plane that requires them SHALL be rejected with 401 before any identity is echoed; when a response is nevertheless produced without a resolvable principal, the field SHALL be null-shaped (`principal: null`) rather than omitted. The field SHALL be additive: consumers that do not know it MUST be able to ignore it without behavior change.

#### Scenario: Structured credential session

- **WHEN** a request authenticates with a structured operator credential holding the viewer role
- **THEN** `/system` echoes that credential's principal id, the viewer role, and exactly the actions the viewer role authorizes

#### Scenario: Unauthenticated probe

- **WHEN** `/system` is requested without valid credentials on a plane that requires them
- **THEN** the request is rejected with 401 and no identity is disclosed

#### Scenario: Echo and enforcement share the role predicate

- **WHEN** an echoed `actions` list includes an action
- **THEN** the role-level authorization of a mutation requiring that action resolves through the same role predicate the echo used, and every mutation additionally enforces resource scopes server-side, so a scoped credential may echo an action yet still be denied on a resource outside its scope

### Requirement: Job pause and resume SHALL be addressable API mutations

Job pause and resume SHALL be exposed as authorized lifecycle mutations returning the updated Job record, and the Job desired-state mutation SHALL accept `paused` in addition to `running` and `stopped` (Job creation SHALL continue to accept only `running` and `stopped`). While a pause phase is in flight or paused, upgrade creation SHALL be rejected with a stable `job_paused` problem code for both the atomic and stopped modes, and while a non-terminal upgrade orchestration owns the Job, pause and resume SHALL be rejected with the existing `orchestration_in_progress` problem code. Rejections SHALL use stable problem codes so clients can distinguish `job_not_running`, `pause_in_progress`, `job_already_paused`, `pause_not_paused`, `pause_requires_recovery_policy`, `job_paused`, and `orchestration_in_progress`.

#### Scenario: Pause is accepted for a running Job

- **WHEN** an authorized operator submits a pause mutation for a converged running Job
- **THEN** the API returns `202` with the updated Job record carrying the pause phase

#### Scenario: Resume requires the paused phase

- **WHEN** an operator submits a resume mutation for a Job that is not paused
- **THEN** the API returns `409 pause_not_paused` and the Job is unchanged

#### Scenario: Desired-state mutation accepts paused

- **WHEN** an authorized operator writes `{"state":"paused"}` to the Job desired-state resource
- **THEN** the mutation behaves exactly like the pause mutation

#### Scenario: Paused Job cannot be upgraded

- **WHEN** an operator submits an atomic or stopped-mode upgrade for a paused or pausing Job
- **THEN** the API returns `409 job_paused` and neither the Job nor its pause artifact changes

### Requirement: 错误信封完整性与 422 收编

Control Plane API SHALL 保证**全部错误响应为同构 JSON 信封**（含 `code`、人话 `message`、body 内 `correlation_id`）：

- **422 收编**：axum extractor 拒绝产生的 422 SHALL 由 correlation_middleware 统一包入标准 `ApiError` JSON 信封（`code=invalid_request`，serde 定位信息保留进 message；body 内 `correlation_id` 与 header 同值）——SHALL NOT 再出现 text/plain 裸 422（修体检 P1-4）；
- **code 名实相符**：body 反序列化错误的 code SHALL 为 `invalid_request`（原 `invalid_query` 名实不符纠偏）；
- **资源缺失语义**：`POST /api/v1/configuration/rollback/{version}` 对不存在版本 SHALL 返回 `404 configuration_version_not_found`（仅真正执行失败走 422/500，修体检 P1-5）——与 streams 族 `404 stream_not_found` 语义同构；
- **文案净化**：全部 API 错误 message SHALL 剥离内部错误链前缀（`Configuration error: ` / `IO error: ` 等枚举 Display 前缀与 os error 细节），SHALL NOT 向 API 消费者外泄内部错误结构（修体检 P2-5）；
- **别名完备**：`/config` 短别名族 SHALL 含 `/config/diff`（对齐 `/configuration/diff`，修体检 P2-4）。

#### Scenario: 422 收编为标准信封

- **WHEN** 对 `/api/v1/jobs` 提交合法 JSON 但缺 `spec` 字段
- **THEN** 返回 422 JSON 信封（code=invalid_request、message 含字段定位、body 内 correlation_id 与 header 同值），SHALL NOT 为 text/plain 裸响应

#### Scenario: rollback 版本缺失 404

- **WHEN** `POST /api/v1/configuration/rollback/9999`（版本不存在）
- **THEN** 返回 404 `configuration_version_not_found`，message 零内部枚举前缀与 os error 细节；版本存在但执行失败才返回 422/500

#### Scenario: diff 短别名

- **WHEN** 请求 `/api/v1/config/diff`
- **THEN** 与 `/api/v1/configuration/diff` 行为一致

