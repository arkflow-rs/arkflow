---
sidebar_position: 17
description: 通过外部 AI Agent 操作 ArkFlow Hub —— 安装 arkflow-agent，接入 Claude Code、Cursor 或 Codex 的 stdio MCP，区分只读巡检、会排队的诊断和显式开启的审批请求。
---

# Agentic Ops（外部 Agent 经 MCP 接入）

本地客户端提供一个**有界 stdio MCP 服务**，让外部编码 Agent（Claude Code、Cursor、
Codex）能够巡检舰队、校验配置、提交审批请求并观察 rollout 收敛。入口是
`arkflow-agent` 二进制：独立 Rust 客户端（JSON CLI + stdio MCP 适配器）,
不需要解释器、LLM Key，也不额外监听端口。

**与[内置 AI Copilot](/docs/operate/control-plane/ai-copilot) 的区别：**
Copilot 位于控制台*内部*，为人类起草提案并共享操作员会话；`arkflow-agent`
姿态相反：一个拥有独立凭据的*外部* Agent 进程，工具目录严格白名单，
**完全不能改变已部署配置** —— 它只能读取、校验，以及请求人类通过正常的
[审批门](./reconciliation.md#配置审批闸门)
完成变更。

## 安装 Agent

三种方式获取 `arkflow-agent` 二进制。从 0.8.0 起，Agent 版本始终与其随附
的 ArkFlow 发行版一致：agent 0.8.0 对接 Hub 0.8.0。

**1. 安装脚本**（Linux/macOS,x86_64/aarch64；不使用 sudo）:

```sh
# 选择提供 Agent 的发行版，先下载并检查该版本的安装脚本。
version=v0.8.0
curl -fL "https://github.com/arkflow-rs/arkflow/releases/download/$version/install.sh" -o install.sh
# 确认脚本内容后，先预览，再安装：
sh install.sh --version "$version" --dir "$HOME/.local/bin" --dry-run
sh install.sh --version "$version" --dir "$HOME/.local/bin"
```

**2. Homebrew tap**（tap 基础设施就绪时，由 release 流水线发布 formula）:

```sh
brew install arkflow-rs/tap/arkflow-agent
```

**3. 源码构建**（Cargo 支持的任意平台）:

```sh
cd tools/arkflow-agent
cargo build --locked --release
```

## 配置启动环境

Agent 从启动方（MCP Host、shell 或 CI 作业）读取四个环境变量。凭据走你的
密钥管理 —— 不要放在命令行，不要提交进 git 里的配置文件。

| 变量 | 默认 | 含义 |
| --- | --- | --- |
| `ARKFLOW_HUB_URL` | — | Hub origin，不带 `/api/v1`。HTTPS；仅 `localhost`/loopback 允许 HTTP。 |
| `ARKFLOW_TOKEN` | — | Operator bearer 凭据。最小权限即可：读取需要 `Read`，校验与审批提交需要 `Configure`/`manage_rollouts`。 |
| `ARKFLOW_TIMEOUT_SECONDS` | `10` | 单请求超时，0.1–30 s。请求单次尝试：不重试、不跟随重定向。 |
| `ARKFLOW_ALLOW_APPROVAL_REQUESTS` | 未设置 | 显式开启项。仅当设为 `1` 时 `request_config_approval` 工具才存在。 |

## 接入你的 MCP Host

三款主机都以换行分隔的 **stdio MCP** 子进程方式运行 agent（官方 Rust MCP
SDK 负责分帧与版本协商，含 `2025-11-25`）。将命令指向安装好的二进制，参数
只有一个：`stdio`。把示例中的 `/absolute/path/to/arkflow-agent` 换成实际绝对路径。
按上面的脚本安装时，在 shell 执行 `printf '%s\n' "$HOME/.local/bin/arkflow-agent"`
并复制输出；不要假定 Host 会展开 `~` 或 `$HOME`。

**Claude Code** —— 项目级 `.mcp.json`:

```json
{
  "mcpServers": {
    "arkflow": {
      "command": "/absolute/path/to/arkflow-agent",
      "args": ["stdio"],
      "env": {
        "ARKFLOW_HUB_URL": "https://hub.example.com",
        "ARKFLOW_TOKEN": "<来自你的密钥管理>"
      }
    }
  }
}
```

**Cursor** —— `~/.cursor/mcp.json`，结构相同：

```json
{
  "mcpServers": {
    "arkflow": {
      "command": "/absolute/path/to/arkflow-agent",
      "args": ["stdio"],
      "env": {
        "ARKFLOW_HUB_URL": "https://hub.example.com",
        "ARKFLOW_TOKEN": "<来自你的密钥管理>"
      }
    }
  }
}
```

**Codex** —— `~/.codex/config.toml`,TOML 表而非 JSON:

```toml
[mcp_servers.arkflow]
command = "/absolute/path/to/arkflow-agent"
args = ["stdio"]

[mcp_servers.arkflow.env]
ARKFLOW_HUB_URL = "https://hub.example.com"
ARKFLOW_TOKEN = "from-your-secret-store"
```

三种配置形状的现成 fixture（仅占位符，不含真实 token）在仓库
`tools/arkflow-agent/acceptance/` 下；Agent CI 用三种配置形状启动真实 agent 子进程验证协议；
这不是在三个 Host 应用里实测。

## 工具目录与权限映射

默认存在 10 个工具；显式开启后是 11 个。目录是严格白名单：**不存在**任何
能审批、发布、回滚、启停、执行 shell、任意 HTTP 或签发凭据的工具。

| 工具 | 读取/执行 | Hub 权限 | 注解 |
| --- | --- | --- | --- |
| `fleet_status` | Hub 状态、版本、流计数 | `node` 集合的 `Read` | 只读、幂等 |
| `list_nodes`、`list_jobs` | 一页节点 / 期望与观测到的 Job 状态 | 分别为 `node`、`job` 集合的 `Read` | 只读、幂等 |
| `list_approvals` | 一页审批请求元数据，可按状态过滤 | `Read` + `config_approval` scope | 只读、幂等 |
| `get_operation` | 一条操作回执 | 该操作 ID 或其所属节点的 `Read` | 只读、幂等 |
| `get_approval` | 一条审批请求 | 该 `config_approval` 的 `Read` | 只读、幂等 |
| `get_rollout` | 一条 rollout 及目标进度 | 该 `rollout` 的 `Read` | 只读、幂等 |
| `validate_job` | 在显式目标上校验 Job spec，不启动 | `job` 集合的 `Configure` | 只读、幂等 |
| `validate_node_config`、`diff_node_config` | 在单个节点排队**只读**诊断；经 `get_operation` 取回执 | 该节点 `configuration` 的 `Configure` | 非只读（会排队），不具破坏性 |
| `request_config_approval` *（开启项）* | 提交一份审批请求，钉住已存储的 Hub 版本、显式节点列表与批大小 | `config_approval` 集合的 `manage_rollouts` + Hub 审批策略 | 非只读，永不决定 |

响应是**投影**后的：只回传 allowlist 字段（ID、状态、计数、版本观察值、
警告文本）。原始配置正文、Job 规格、计划、错误响应体与 HTTP 头都不会跨越
边界；响应中若出现 operator token 一律替换为 `[redacted]`。

## 安全模型

- **默认不能部署或提交审批。** 巡检只读；节点校验与差异对比会创建诊断操作，但不会应用配置。
  未设 `ARKFLOW_ALLOW_APPROVAL_REQUESTS=1` 时，`tools/list` 中不存在审批请求工具。
- **只请求，永不决定。** 即使开启，agent 也只能对**已存在的 Hub 配置版本**、
  显式节点列表（1–256、去重）与批大小（1–256）提交审批请求。批准、拒绝与
  发布由*另一个主体*在 ArkFlow 内完成 —— Hub 强制审批者与提交者不同。
- **单次尝试，显式模糊。** 每次调用都是一次 HTTP 尝试，不重试、不跟随
  重定向。超时或回执丢失返回带 `correlation_id` 的 `transport_error`。
  agent(与随附的
  [skill](https://github.com/arkflow-rs/arkflow/blob/main/tools/arkflow-agent/skills/arkflow/SKILL.md))
  禁止重发模糊提交 —— 该请求可能已在 Hub 侧 pending 或 approved。
- **有界会话。** stdio 会话串行执行调用，预算为 30 次 / 30 秒；超出部分返回
  结构化 `rate_limited` 错误；排队中被取消的调用不会派发到 Hub。
- **同版本线。** agent 以独立归档
  （`arkflow-agent-<version>-<target>.tar.gz`，含校验和）随引擎发行版发布，
  `ci/release/check-version.py` 会拒绝 agent 版本与 tag 不一致的发布。

## 观察审批与 rollout

审批请求是门，不是结果。`get_approval` 显示请求状态；只有 `get_rollout`
显示部署事实，逐 target:

- rollout 进度：`state`、`batch_size`、`current_batch`、`total_targets`。
- 每个 target 的 `state` 与 **`observed_config_version`** —— 节点自报的
  正在运行的版本。
- **收敛**的定义：`rollout.state == "converged"`，**且**每个请求 target 都报告了
  钉住的版本。请求被 `approved`、rollout 已创建、或"你请求过某版本"本身
  都不构成任何证据。
- `batch_size=1` 时，第一个 target 必须在钉住版本上被观测到，rollout 才会
  推进到第二个；缺失或不匹配的 target 逐条列出，绝不用汇总状态掩盖。

## 对账一次模糊提交

提交超时或回执丢失后，用只读方式对账：

1. 调用 `list_approvals`，不传 `status`，从 `{"page":1,"page_size":25}` 开始按 `total` 翻页。请求可能已获批、被拒或过期。
2. 核对 `config_version_id`、完整目标集合、`batch_size`、提交人 `requester_id` 与提交时间 `created_at_ms`。错误里的客户端 `correlation_id` 不是 Hub 的审批标识。
3. 只有证据能唯一确定 `request_id` 时，才调 `get_approval`，拿到 `rollout_id` 后再调 `get_rollout`。证据不足、未查完或多个候选均匹配时，如实报告未确认或有歧义。**不得任选一个，也不要重发**，即使列表为空。

## 排障

| 症状 | 可能原因 | 处理 |
| --- | --- | --- |
| `transport_error` + `correlation_id` | Hub 不可达或请求超时 | 检查 `ARKFLOW_HUB_URL`；回执不明的提交只读对账，不要重发。 |
| `http_status: 401` | token 缺失/错误 | 修正启动环境；token 永不出现在输出里。 |
| `http_status: 403` | 凭据缺少相应动作（如 viewer 调诊断） | 签发具备正确动作的最小权限凭据（见[用户与凭据](/docs/operate/control-plane/users-and-credentials)）。 |
| `request_config_approval` 返回 `unknown_tool` | 启动方未设置开启项 | 在启动方设置 `ARKFLOW_ALLOW_APPROVAL_REQUESTS=1`，而不是在 agent 会话内。 |
| `rate_limited` | 30 秒内超过 30 次 stdio 调用 | 等待；预算随时间回升。 |
| `invalid_hub_response` / `response_too_large` | Hub 返回超出投影或 4 MiB 上限 | 上报；agent 永不转发原始正文。 |
| `http_status: 400`，例如 `invalid_approval_request` | Hub 拒绝了请求，例如未开启审批策略、已存版本不存在 | 查看可回传的错误码与状态码，Agent 不返回 Hub 的原始错误正文。请操作员核对策略和参数。 |

## 主机验收矩阵

Agent CI 验证 stdio 协议与配置形状，不等同于在实际 Host 应用中验证。以下固定版本主机验收尚待完成。

| 主机 | 机制 | 最近验收版本 | 发布前需补证据 |
| --- | --- | --- | --- |
| Claude Code | stdio MCP,`.mcp.json` 项目配置 | 未记录 | 固定版本 headless 实跑并保留 transcript |
| Codex | stdio MCP,`config.toml` 表 | 未记录 | 固定版本 headless 实跑并保留 transcript |
| Cursor | stdio MCP,`mcp.json` | 未记录 | 固定版本 GUI 手工清单 |

每次验收走同一条路径：工具发现与上文目录一致、只读调用成功、未开 opt-in
时不存在审批请求工具、开启后的会话只提交一份请求并由另一主体决定。

## Runbook

### Runbook 1：只读舰队巡检

```sh
arkflow-agent call fleet_status </dev/null
printf '%s\n' '{"page":1,"page_size":25}' | arkflow-agent call list_nodes
arkflow-agent call list_jobs </dev/null
```

报告实际返回的内容：舰队状态、节点状态、期望与观测的 Job 状态。区分"一页
部分数据"（`total` 大于当前页）与"全舰队"。

### Runbook 2：校验候选，再请求审批

```sh
printf '%s\n' '{"node_id":"node-a","format":"yaml","content":"streams: []"}' \
  | arkflow-agent call validate_node_config
# 轮询回执:只有 state=succeeded 且带 result 才是报告。
printf '%s\n' '{"operation_id":"op-example"}' | arkflow-agent call get_operation
# 仅在人类确认版本、目标与批大小之后:
printf '%s\n' '{"config_version":"hub-v42","node_ids":["node-a","node-b"],"batch_size":1}' \
  | arkflow-agent call request_config_approval
```

诊断不应用任何东西；校验回执不是 Hub 版本；请求不是批准。

### Runbook 3：观察 rollout 收敛并对账

```sh
printf '%s\n' '{"rollout_id":"rollout-example"}' | arkflow-agent call get_rollout
# 在截止时间内轮询。只有 rollout.state == "converged" 且每个请求节点恰好出现一次、
# observed_config_version 都等于钉住版本，才能报告成功。
# 如需查看已知获批的台账（非丢失回执的对账）：
printf '%s\n' '{"status":"approved","page":1,"page_size":25}' \
  | arkflow-agent call list_approvals
```

报告实际 rollout 状态，列出所有缺失或版本不符的目标。rollout 失败、取消或轮询到期都不等于成功，即使部分观测值匹配。

## 边界

- 仅 stdio MCP：没有 HTTP MCP 端点、没有 resources/prompts、没有长运行任务、
  没有后台轮询。由 Host 按自己的节奏轮询 `get_rollout`。
- agent 不在引擎 Cargo workspace 内，也从不发布到 crates.io
  (`publish = false`)；不构建 Windows 目标。
- Cursor 仅有 GUI，不在 CI 中自动化；其验收为固定版本手工清单。
