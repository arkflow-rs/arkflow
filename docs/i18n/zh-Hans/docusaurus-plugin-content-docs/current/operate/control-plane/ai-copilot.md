---
sidebar_position: 16
description: Hub 的 AI Copilot——能力边界、proposal-only 安全模型、配置、限额与审计。
---

# AI Copilot

Hub 自带可选的 **AI Copilot**：一个由任意 OpenAI 兼容 API 支持的聊天助手，
可以检视舰队并起草配置变更。它是 **proposal-only** 的：Copilot 绝不直接执行
变更——它产出的所有内容都以 proposal 卡片形式出现，由人工应用。

**适用场景：** 需要帮助编写流配置或 Job spec，或想要一个自然语言的舰队诊断
入口。若安全策略禁止向外部 LLM 发送舰队元数据，请跳过——它默认关闭，仅在
配置后启用。

**外部 Agent 是另一个入口：**[Agentic Ops MCP 服务](/docs/operate/control-plane/agentic-ops)让 Claude Code、Cursor、Codex 等工具用自己的最小权限凭据读取舰队、校验草稿并请求审批——默认只读，且无法部署任何东西。Copilot 不会向它们授予任何能力；接入需单独配置 Agent。

## 安全模型

- **Proposal-only。** 产出配置的工具调用会返回经过校验的 proposal
  (`stream_config` 或 `job_spec`)，在控制台渲染为卡片；应用它是另一个由人工
  确认的动作，走常规配置/rollout 路径——启用时也包括
  [审批门禁](/zh-Hans/docs/operate/control-plane/reconciliation)。
- **RBAC 范围内的工具。** 工具列表按调用者 principal 过滤：viewer 无法让
  Copilot 做 viewer 看不到的事。工具执行会在服务端再次校验 RBAC/scope;
  模型无法提权。
- **上游调用前脱敏。** 发给 LLM 的配置片段会结构性脱敏——明文凭据与 URL
  密码被打码、`Bearer` 令牌被剥离，而 `${secret:...}` / `${env:...}` /
  `${file:...}` 占位符保持原样。
- **无变更类工具。** Copilot 可以读取组件、schema、节点与诊断，可以校验
  草稿。它没有任何启动、停止或写入的工具。

## 配置

Copilot 仅限 Hub，默认关闭。在启动文件的 `ai:` 段或用 `ARKFLOW_AI_*` 环境变量
配置（[CLI 参考](/zh-Hans/docs/reference/cli)）:

| 键 | 环境变量 | 默认 | 含义 |
| --- | --- | --- | --- |
| `enabled` | `ARKFLOW_AI_ENABLED` | `false` | 总开关。 |
| `api_base` | `ARKFLOW_AI_API_BASE` | — | OpenAI 兼容 base URL。 |
| `model` | `ARKFLOW_AI_MODEL` | — | 模型名。 |
| `api_key` | `ARKFLOW_AI_API_KEY` | — | Bearer key；文件中支持 `${secret:}` 引用。 |
| `timeout_ms` | `ARKFLOW_AI_TIMEOUT_MS` | `90000` | 上游请求超时。 |
| `max_tool_rounds` | `ARKFLOW_AI_MAX_TOOL_ROUNDS` | `8` | 每次请求的工具调用轮数上限。 |
| `max_tokens` | `ARKFLOW_AI_MAX_TOKENS` | `4096` | 补全 token 上限。 |
| `requests_per_minute` | `ARKFLOW_AI_REQUESTS_PER_MINUTE` | `20` | 每 principal 聊天限流。 |
| `burst` | `ARKFLOW_AI_BURST` | `5` | 限流突发容量。 |

启动文件示例段：

```yaml validate=foreign reason="Fragment of the arkflow-server startup file (HubStartupConfig), not an engine stream config"
address: 127.0.0.1:8080
ai:
  enabled: true
  api_base: https://api.openai.com/v1
  model: gpt-4o-mini
  api_key: "${secret:OPENAI_API_KEY:-}"
  timeout_ms: 45000
  max_tool_rounds: 6
```

配置之外的硬限制：每次请求最多 40 条聊天消息、65,536 字符；工具输出被截断；
上游错误体上限 64 KiB。

## 能做什么

- 浏览[组件目录](/zh-Hans/docs/reference/component-inventory)，获取组件的
  schema 与示例。
- 检视节点、Job、流、事件与运行状态（只读）。
- 用与 `--validate` 相同的深度校验来校验草稿配置。
- 产出 **proposal 卡片**：经过校验的流配置、经过校验的 Job spec，或带参数
  跳转到正确控制台路由的诊断动作。

## 审计与可观测性

- AI 聊天请求与其产出的 proposal 属于正常审计链；身份写入与配置应用仍然是
  归因到人的动作。
- 每 principal 限流叠加在通用[限流](/zh-Hans/docs/operate/control-plane/rate-limits-and-quotas)之上。
- 上游 provider 失败以 `ai_provider_error` 响应暴露；Copilot 降级为
  「不可用」，绝不会阻塞控制面运行。

## 验证

1. 以 `ai.enabled: true` 与可达的 `api_base` 启动 Hub。
2. 打开控制台 Copilot 面板；让它描述某个组件——期望得到基于 schema 的回答。
3. 让它起草配置；期望得到标记为 validated 的 proposal 卡片，而不是已应用的
   变更。
4. 开启 `approval_required` 后应用该 proposal，确认它经过审批流程。

## 回滚

设置 `ARKFLOW_AI_ENABLED=false`（或移除 `ai:` 段）并重启 Hub。面板消失；
其他行为不变。

## 相关页面

- [控制台演练](/zh-Hans/docs/operate/control-plane/console)
- [用户与凭据](/zh-Hans/docs/operate/control-plane/users-and-credentials)
- [CLI 参考：arkflow-server](/zh-Hans/docs/reference/cli)
- [故障排查](/zh-Hans/docs/operate/troubleshooting)
