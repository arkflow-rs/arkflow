---
title: 管理节点集群
sidebar_position: 5
description: 从空白 Hub 开始，连接一个 Agent，在控制台手动发布、核对输出并回滚。
---

# 第一次在控制台发布与回滚

用一个一次性本地节点练习。发布 A 后，同一批输入应输出两行；改成 B 后只输出一行；回滚再得到原来的两行。全程不需要 Copilot。**不要在生产节点上做**：发布会替换完整的流配置。

从同一个 ArkFlow 仓库检出版本运行 Hub、Agent 和控制台。需要[源码构建环境](/zh-Hans/docs/get-started/install/)、Node.js 24.x（使用随附的 npm）、Bash、curl、jq 和 openssl，并预留本地端口 8080、5173、18991。以下除控制台命令外都在仓库根目录的同一个 Bash 终端执行。

## 1. 启动一个 Hub 和一个 Agent

只监听回环地址。令牌为本次练习随机生成，不要复制到候选配置，也不要公开或复用。

```bash validate=foreign reason="Local Hub setup"
cargo build --locked -p arkflow -p arkflow-server
BIN="$(cargo metadata --no-deps --format-version 1 | jq -r .target_directory)/debug"
LAB="$(mktemp -d)"
OP="$(openssl rand -hex 24)"
ENROLL="$(openssl rand -hex 24)"
( cd "$LAB" && exec env ARKFLOW_HUB_ADDRESS=127.0.0.1:8080 \
    ARKFLOW_HUB_STORAGE="$LAB/hub.sqlite" ARKFLOW_OPERATOR_TOKEN="$OP" \
    ARKFLOW_NODE_TOKEN="$ENROLL" "$BIN/arkflow-server" ) >"$LAB/hub.log" 2>&1 &
HUB_PID=$!
```

```bash validate=foreign reason="Create and run a local bootstrap config"
cat >"$LAB/node-a.yaml" <<'YAML'
health_check:
  enabled: false
  hub_urls: ["http://127.0.0.1:8080"]
  node_id: node-a
  observability: {enabled: false}
streams:
  - id: bootstrap
    input: {type: generate, context: '{"ready":true}', interval: 1s, batch_size: 1}
    pipeline: {processors: []}
    output: {type: drop}
YAML
( cd "$LAB" && exec env ARKFLOW_NODE_TOKEN="$ENROLL" \
    ARKFLOW_NODE_CREDENTIAL_FILE="$LAB/node-a.credential" \
    "$BIN/arkflow" --config "$LAB/node-a.yaml" ) >"$LAB/agent.log" 2>&1 &
AGENT_PID=$!
```

## 2. 打开控制台，找到节点

在另一个终端，从同一仓库根目录启动开发控制台；其 API 代理默认连接刚启动的 Hub。

```bash validate=foreign reason="Local console"
cd console
npm ci
npm run dev -- --host 127.0.0.1 --port 5173 --strictPort
```

打开 `http://127.0.0.1:5173`。若提示身份凭证，在第一个终端用 `printf '%s\n' "$OP"` 取出本次操作员令牌，只输入本地控制台。进入「总览」，展开 **node-a** 并确认在线。没有节点时先看 `"$LAB/agent.log"` 与 `"$LAB/hub.log"`；401 时检查输入的是操作员令牌，而不是 Agent 注册令牌。

<ControlPlaneScreenshot step="fleet-online" alt="总览中展开的在线节点 node-a" />

## 3. 不用 Copilot，手动发布 A 版

打开「配置」→ 选择在线的 **node-a** →「新建空白 YAML」，粘贴下面这份完整的候选配置。差异中原来的 `bootstrap` 流会被移除，这在本练习中是预期的。点击「校验」→「发布」→ 确认目标节点。有疑问可对照[逐步截图](/zh-Hans/docs/operate/control-plane/console/#publish-a-node-configuration-without-copilot)。

```yaml validate=full
streams:
  - id: first-publish
    input: {type: http, address: "127.0.0.1:18991", path: /readings}
    pipeline:
      thread_num: 1
      processors:
        - type: json_to_arrow
        - type: sql
          query: SELECT id, value FROM flow WHERE value >= 20
        - type: arrow_to_json
    output: {type: stdout}
```

在「发布」中打开此次发布详情，记下**实际生成的配置版本 ID** 为 A（不是发布记录 ID）。等 node-a 的观测配置版本与它相同、目标成功且发布已收敛，再送入样本。节点离线、等待上报或版本不一致都不算成功。

<ControlPlaneScreenshot step="rollout-ack" alt="发布详情中，节点的观测配置版本与目标一致" />

在第一个终端发送下面两条样本。请求返回成功只说明 HTTP 已接收；以 Agent 的新输出为准。若尚未看到最后一行 `[30,30]`，稍后**只重跑 `show_rows`**，不要重复发送。

```bash validate=foreign reason="Send synthetic records and inspect stdout"
send_sample() {
  first_line=$(( $(wc -l <"$LAB/agent.log") + 1 ))
  for v in 20 30; do
    curl -fsS -o /dev/null -H 'Content-Type: application/json' \
      -d "{\"id\":$v,\"value\":$v}" http://127.0.0.1:18991/readings || return 1
  done
}
show_rows() {
  tail -n "+$first_line" "$LAB/agent.log" | jq -Rc 'fromjson? | select(type=="object" and has("id") and has("value")) | [.id,.value]'
}
send_sample && show_rows
```

## 4. 对照 B 版，再回滚

再次打开「新建空白 YAML」，粘贴同一份完整配置，只把 `value >= 20` 改成 `value >= 30`。重新校验、发布并确认。记下此次生成的配置版本为 B；它应不同于 A。按上一步等待 node-a 上报 B，再执行 `send_sample && show_rows`。

在 node-a 的配置发布历史中选择**先前记下的 A 版**并回滚。确认目标节点，打开新生成的发布记录，等节点重新上报 A；再执行 `send_sample && show_rows`。参见[图解回滚](/zh-Hans/docs/operate/control-plane/reconciliation/)。

| 阶段 | node-a 上报的实际版本 | 本次输出 `[id,value]`（逐行） |
| --- | --- | --- |
| 第一次发布 | A | `[20,20]`、`[30,30]` |
| 更改阈值 | B | `[30,30]` |
| 回滚 | A | `[20,20]`、`[30,30]` |

**可选：按标签定向发布。** 若需要继续练习，在「总览」给 node-a 添加一个演示标签，再到「发布」选择记录过的 A 版和相同的标签选择器。确认匹配列表只包含 node-a，再决定是否创建发布；稍后加入的节点不会自动加入已有发布。详见[节点标签与定向](/zh-Hans/docs/operate/control-plane/node-labels-and-targeting/)。

<ControlPlaneScreenshot step="rollout-targets" alt="按标签选择目标并在发布前核对匹配的节点" />

## 5. 关闭演示环境

用 Ctrl+C 停止第二个终端的控制台。在第一个终端执行 `kill "$AGENT_PID" "$HUB_PID"`，停掉本次的两个进程。本次日志、SQLite 数据库与节点凭证留在 `"$LAB"`，不要分享此目录。多节点按标签发布请另看[节点标签与定向](/zh-Hans/docs/operate/control-plane/node-labels-and-targeting/)；生产环境请按[部署指南](/zh-Hans/docs/operate/control-plane/deploy/)配置。
