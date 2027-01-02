# agentic-ops-mcp Specification

## Purpose
TBD - created by archiving change productize-arkflow-agent-mcp. Update Purpose after archive.
## Requirements
### Requirement: 有界工具目录与默认只读姿态

ArkFlow Agent（`arkflow-agent` CLI 与 `stdio` MCP Server）SHALL 只暴露显式白名单内的具名工具，不得提供任意 HTTP、任意路径、shell 执行、凭据签发或 Agent 心跳工具。工具目录 SHALL 为：只读类 `fleet_status`、`list_nodes`、`list_jobs`、`list_approvals`、`get_operation`、`get_approval`、`get_rollout`；校验/诊断类 `validate_job`、`validate_node_config`、`diff_node_config`（只校验或只排队只读诊断命令，不改变部署配置）；以及仅在显式启用时存在的受控请求类 `request_config_approval`。SHALL NOT 存在任何审批决定（approve/decide）、配置发布、rollout 创建/回滚、Job/Stream 启停或直接写入工具。

工具响应 SHALL 只回传经过投影的 allowlist 字段（ID、状态、计数、版本观察值与警告文本），SHALL NOT 返回原始配置正文、Job 规格、计划、错误响应体或 HTTP 头；任何响应字符串中出现当前 operator token 时 SHALL 替换为 `[redacted]`。MCP 工具注解 SHALL 如实标注只读性：只读工具 `readOnlyHint=true`、`idempotentHint=true`、`destructiveHint=false`；`validate_node_config`/`diff_node_config`/`request_config_approval` 的 `readOnlyHint=false`。

#### Scenario: 默认工具目录不含受控写工具

- **WHEN** 未设置 `ARKFLOW_ALLOW_APPROVAL_REQUESTS=1` 时调用 `tools/list` 或 `arkflow-agent list`
- **THEN** 目录含 10 个工具，不含 `request_config_approval`；不含任何 approve/publish/rollback/execute 工具

#### Scenario: opt-in 后目录仅多出审批请求工具

- **WHEN** 设置 `ARKFLOW_ALLOW_APPROVAL_REQUESTS=1` 后调用 `tools/list`
- **THEN** 目录含 11 个工具，仅新增 `request_config_approval`（`readOnlyHint=false`），仍无审批决定/发布/回滚工具

#### Scenario: 只读工具投影与脱敏

- **WHEN** Hub 返回的响应字段中包含原始配置正文或当前 token
- **THEN** Agent 输出只含 allowlist 字段，token 被替换为 `[redacted]`，原始配置正文不出现

### Requirement: 受控审批请求治理边界

`request_config_approval` SHALL 仅在启动进程环境显式设置 `ARKFLOW_ALLOW_APPROVAL_REQUESTS=1` 时可用；未设置时 tools/list 不列出该工具且 CLI `call` 返回 `unknown_tool` 错误。该工具 SHALL 只向 Hub 提交一份审批请求：参数为已存在的 Hub 配置版本 ID、显式目标节点 ID 列表（1–256、无重复）与批大小（1–256）；提交前调用方（Skill/文档指引）SHALL 向操作员展示并取得对完整三元组的明确确认。批准、拒绝与发布 SHALL 由另一授权主体在 ArkFlow 内完成——Agent SHALL NOT 具备或尝试调用审批决定、直接发布或直接回滚能力。

#### Scenario: 未启用时拒绝提交

- **WHEN** 启动环境未设置 `ARKFLOW_ALLOW_APPROVAL_REQUESTS=1` 时调用 `call request_config_approval`
- **THEN** CLI 返回 `unknown_tool` 错误，不向 Hub 发起任何请求

#### Scenario: 参数非法本地拒绝

- **WHEN** 提交 `node_ids` 为空、含重复节点、超过 256 个节点，或 `batch_size=0`、或 `config_version` 含非法字符
- **THEN** 本地返回 `invalid_argument`，不向 Hub 发起请求

#### Scenario: 提交只创建请求而非发布

- **WHEN** 启用后提交合法三元组且 Hub 接受
- **THEN** 返回的 `Approval` 仅含请求元数据（request_id/status/targets/config_version_id/batch_size/requester_id 等），不表示已批准或已发布

### Requirement: 超时、模糊失败与对账幂等

Agent 的 Hub 调用 SHALL 单次尝试：不自动重试、不跟随重定向、HTTP/1.1 连接不复用；请求超时 SHALL 可配置（`ARKFLOW_TIMEOUT_SECONDS`，域 0.1–30，默认 10）。传输失败或超时 SHALL 返回 `transport_error` 并携带 `correlation_id`；任何工具 SHALL NOT 自动重发请求。对 `request_config_approval` 的模糊失败（超时、断连、回执丢失）SHALL NOT 重试，只允许通过只读工具对账：`list_approvals`（不传 status，按 page/page_size/total 翻页）→ 核对 config_version_id、完整目标集合、batch_size、requester_id 与 created_at_ms → 仅在唯一确定时用 `get_approval` 读取请求与关联 rollout_id。客户端错误 correlation_id 不能与 Hub 审批标识等同；未查完、证据不足或多个候选匹配时须报告不确定，不得任选或重发。Hub 返回的 4xx/5xx SHALL 保持为错误（不透传用户可读的内部错误正文，仅回传受限的 `code` 与状态码）。

#### Scenario: 超时后不重发

- **WHEN** `request_config_approval` 请求超时
- **THEN** 调用返回 `transport_error` 与 `correlation_id`；Hub 侧只收到一次提交，Agent 不发起第二次请求

#### Scenario: 跨状态对账

- **WHEN** 模糊失败后调用 `list_approvals`（不传 `status`，按需翻页）
- **THEN** 返回分页审批请求投影列表（含 request_id/status/targets/config_version_id/batch_size/requester_id/rollout_id/timestamps/correlation_id），可核对已获批、被拒或仍待审的请求；不能唯一辨认时报告未确认，不重发

#### Scenario: 非法状态被拒绝

- **WHEN** `list_approvals` 传入 Hub 不接受的 `status`
- **THEN** 返回 Hub 错误或 `invalid_argument`，不返回未过滤的审批列表

#### Scenario: 调用预算有界

- **WHEN** 同一 stdio 会话内在 30 秒内发起超过 30 次调用
- **THEN** 超出部分返回 `rate_limited` 结构化错误；排队中的调用被取消时不向 Hub 派发

### Requirement: 灰度收敛观测

`get_rollout` SHALL 返回 rollout 级状态（`rollout_id`、`state`、`config_version_id`、`batch_size`、`current_batch`、`total_targets`、`updated_at_ms`）与每个 target 的 `node_id`、`state`、`observed_config_version`、`updated_at_ms`。收敛判定 SHALL 为：rollout 成功且每个请求 target 的 `observed_config_version` 等于锁定版本；审批通过、请求了某版本或 rollout 已创建本身 SHALL NOT 视为收敛。结果中存在缺失或版本不匹配的 target 时 SHALL 逐条暴露（`missing`/`mismatched`），不得以汇总状态掩盖。Agent SHALL NOT 提供等待/轮询长任务工具；由调用方对 `get_rollout` 做有界轮询。

#### Scenario: 灰度第一批收敛

- **WHEN** 以 `batch_size=1`、2 个 target 的 rollout 推进到第一批已应用
- **THEN** `get_rollout` 显示 `current_batch`/`total_targets` 进度，已应用 target 的 `observed_config_version` 等于锁定版本，未应用 target 保留未匹配状态

#### Scenario: 审批通过不等于收敛

- **WHEN** 审批请求状态为 `approved` 且刚创建 rollout，但 target 尚未应用
- **THEN** `get_rollout` 中 target 的 `observed_config_version` 不等于锁定版本（或缺失），不得报告为收敛

#### Scenario: 失败 target 暴露

- **WHEN** rollout 中某 target 应用失败或超时
- **THEN** 该 target 的状态与缺失/不匹配的 `observed_config_version` 在 `get_rollout` 结果中逐条列出

### Requirement: 外部 MCP Host 验收矩阵与文档

交付 SHALL 包含一份可执行的验收矩阵（文档化并带检查项）：协议层一致性（真实 `arkflow-agent stdio` 子进程的 `initialize`/`tools/list`/`tools/call`/取消/预算错误，CI 每次 PR 运行）、真实同版本 Hub 端到端（CI 每次 PR 运行，覆盖只读、校验、诊断 operation 轮询、opt-in 审批请求、拒绝/超时、灰度收敛与对账）、外部 MCP Host 实跑（Claude Code、Cursor、Codex 的 stdio 配置形态与工具发现/调用/审批请求流程；可 headless 的主机固定版本脚本化执行，GUI-only 主机采用固定版本手工清单并记录证据）。文档站 SHALL 提供 `operate/control-plane/agentic-ops` 专题页（英文 + zh-Hans 结构对等），包含安装、环境配置、三主机接入、工具目录与权限映射、安全边界、审批与收敛观测流程、排障与端到端 runbook。

#### Scenario: 文档门禁与双语

- **WHEN** 运行文档检查与 i18n 结构对等检查
- **THEN** 新页面及其 zh-Hans 对应页存在且结构对等，导航可到达，链接与片段校验通过

#### Scenario: 主机配置形态验收

- **WHEN** 以 Claude Code、Cursor、Codex 各自的 stdio 配置形状（command/args/env）启动真实 `arkflow-agent stdio` 子进程
- **THEN** `initialize` 与 `tools/list` 成功并返回一致的工具目录，只读调用成功，未启用 opt-in 时无审批请求工具

#### Scenario: 真实同版本 Hub 端到端

- **WHEN** CI 启动同版本 Hub 并运行验收脚本
- **THEN** 只读、校验、诊断轮询、opt-in 审批请求、灰度收敛与 `list_approvals` 对账全部通过，错误路径返回预期结构化错误

