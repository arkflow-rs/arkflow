## MODIFIED Requirements

### Requirement: Hub 分发时的 secret 引用预解析

多节点部署中，Hub SHALL 在 rollout 分发构建 intent payload（以及 `stream_startup` 重放已应用配置）时，对配置 content 中的 `${secret:...}` 引用按优先级解析：① Hub Secret Store 中存在对应 secret 且目标节点在授予作用域内 → 解析到引用指定的固定版本 `${secret:NAME@VERSION}` 或最新版本；② 未固定版本且 Store 无该条目 → 回退 Hub 进程环境 `ARKFLOW_SECRET_<NAME>`；`${secret:NAME:-default}` 在无法解析（缺失、未授予、版本不存在/解密失败）时使用默认值。解析后的 payload 以 JSON 文本承载 content 且 `format` 置为 `json` 并附 `content_verbatim`（原引用文本）；content 中不含 `secret:` 引用时 payload SHALL 原样派发。Hub 存储的配置版本内容 SHALL 保持引用原文；解析 SHALL 只在派发时刻于内存中进行，结果 SHALL NOT 写回任何持久化载荷；`env:`/`file:` 引用 SHALL NOT 被预解析（节点本地语义）。解析失败（缺失、未授予、版本不存在、解密失败、存储未启用且无 env 兜底、非法名称/版本）SHALL 将该 rollout target 置为 failed（错误指明引用与原因类别，含 `secret_not_granted` 类别，不含明文），Agent SHALL NOT 收到半解析配置。

#### Scenario: 分发 payload 预解析（环境变量兜底）

- **WHEN** 配置版本 content 含 `${secret:db_pass}`，Secret Store 无该条目且 Hub 进程环境设置 `ARKFLOW_SECRET_db_pass=s3cret`，rollout 分发至节点
- **THEN** intent payload 的 content 中不含 `${secret:`，对应位置为 `s3cret`，`format` 为 `json`，审计来源为 `env`

#### Scenario: 分发 payload 从 Store 解析并记录版本

- **WHEN** Store 中 `db_pass` 最新版本为 2 且目标节点在授予范围内，配置版本 content 含 `${secret:db_pass}`
- **THEN** 派发 payload 中引用被解析为版本 2 的值，审计记录 `secret.resolve`（版本 2 与目标节点）

#### Scenario: 固定版本不回退环境变量

- **WHEN** 引用为 `${secret:db_pass@2}` 而 Store 无版本 2（环境变量中却有 `ARKFLOW_SECRET_db_pass`）
- **THEN** 解析失败（不回退 env），目标置 failed，错误含引用与版本不存在原因类别

#### Scenario: secret 未设置时目标分发失败

- **WHEN** Store 无该条目且 `ARKFLOW_SECRET_db_pass` 未设置，rollout 分发含该引用的配置（无 `:-default`）
- **THEN** 该 rollout target 置为 failed，错误指明引用，Agent 不收到半解析配置

#### Scenario: 未授予节点阻断

- **WHEN** Store 中 `db_pass` 仅授予 `node-a`，配置分发到 `node-b`
- **THEN** `node-b` 的 target 置 failed（原因类别 `secret_not_granted`），Agent 不收到任何载荷

#### Scenario: 默认值兜底

- **WHEN** 引用为 `${secret:missing:-fallback}` 且 Store 与 Hub 环境均无该 secret
- **THEN** 解析为 `fallback` 并正常派发

#### Scenario: env 引用不被预解析

- **WHEN** 配置同时含 `${secret:A}` 与 `${env:LOCAL}`
- **THEN** 分发 payload 中 `${secret:A}` 被解析，`${env:LOCAL}` 保持原样由 Agent 物化时解析

#### Scenario: 解析失败不落明文

- **WHEN** 一次派发解析失败（缺失或未授予）
- **THEN** 持久化的 config/intent/attempt 载荷保持引用原文，错误消息只含引用与原因类别，不含任何密钥值

## ADDED Requirements

### Requirement: Job 计划分发时的 secret 引用预解析

多节点部署中，Hub SHALL 在派发 `job_start`/`job_restart` 命令前（转换为 Agent 命令的派发时刻、内存中）解析载荷（含 `spec`、`plan` 与其余字段）字符串值中的 `${secret:...}` 引用：仅当目标 Job（资源 ID）存在对应 secret 的 Job 作用域授予时允许解析（按 `${secret:NAME[@VERSION][:-default]}` 规则解析到 Store 版本；Job 载荷 SHALL NOT 回退环境变量 `ARKFLOW_SECRET_*`，未授予即失败）；未授予或以任何原因解析失败 SHALL 阻断该命令（attempt/命令失败，原因类别透出，错误只含引用与原因，不含明文），SHALL NOT 发送半解析载荷。入队时持久化的 Job 版本、attempt `payload_json` 与 operation 载荷 SHALL 保持引用原文；解析结果 SHALL NOT 写回存储。Agent/Job 运行时 SHALL NOT 将解析后的密钥值写入磁盘（配置分发沿用 `content_verbatim` 语义）。解析成功与失败 SHALL 分别写 `secret.resolve`/`secret.resolve_denied` 审计（含 Job ID、目标节点、版本号或失败类别，无明文）。

#### Scenario: Job 授予后解析

- **WHEN** secret `db_pass` 授予 Job `job-a`（最新版本 3），`job-a` 的 `job_start` 载荷 operator 配置含 `${secret:db_pass}`
- **THEN** 派发给节点的载荷中该引用解析为版本 3 的值，`cp_attempts.payload_json` 仍为 `${secret:db_pass}`，审计写 `secret.resolve`（Job job-a，v3）

#### Scenario: Job 未授予阻断

- **WHEN** 同一 secret 未授予 Job `job-b`，`job-b` 的 `job_start` 载荷引用它
- **THEN** 命令/attempt 失败（`secret_not_granted`），Agent 不收到载荷，写 `secret.resolve_denied`

#### Scenario: Job 载荷不回退环境变量

- **WHEN** Job 载荷引用 `${secret:X}`，Store 有 `X` 但未授予该 Job，且 Hub 环境设置了 `ARKFLOW_SECRET_X`
- **THEN** 解析失败（不回退 env），命令被阻断

#### Scenario: 失败不发送半解析载荷

- **WHEN** Job 载荷含两个 `${secret:...}` 引用，其中一个解析失败
- **THEN** 整个命令失败，Agent 收不到任何部分解析的载荷

### Requirement: secret 引用的版本固定与解析优先级

`${secret:...}` 引用 SHALL 支持 `NAME`、`NAME:-default`、`NAME@VERSION` 与 `NAME@VERSION:-default` 形式：`NAME` SHALL 匹配 `^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$`（不含 `:`）；`VERSION` SHALL 为正整数；`:-` 之后的文本为默认值。解析优先级 SHALL 为：Secret Store（按作用域，固定版本取指定版本、未固定取最新版本）→ 仅未固定版本时回退 Hub 环境 `ARKFLOW_SECRET_<NAME>`（仅配置分发路径）→ `:-default` 默认值 → 失败。非法名称或非法版本 SHALL 作为解析失败处理（错误指明引用原文，不含明文）。解析结果中的 `${` SHALL 转义为 `$${` 以防节点侧二次解析。

#### Scenario: 名称与版本校验

- **WHEN** 引用为 `${secret:bad:name}` 或 `${secret:db@0}` 或 `${secret:db@abc}`
- **THEN** 解析失败并指明引用，目标/命令被阻断

#### Scenario: 版本固定与默认值组合

- **WHEN** 引用为 `${secret:db@2:-fallback}` 且 Store 无版本 2
- **THEN** 解析为 `fallback`；若版本 2 存在则解析为版本 2 的值

#### Scenario: 值中的引用样式不被二次解析

- **WHEN** secret 值本身包含 `${env:OTHER}` 文本
- **THEN** 派发载荷中该文本被转义为 `$${env:OTHER}`，节点物化后为字面 `${env:OTHER}`
