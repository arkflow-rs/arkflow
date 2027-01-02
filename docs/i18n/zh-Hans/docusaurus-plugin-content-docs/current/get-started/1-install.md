---
title: 安装
sidebar_position: 1
---

<TrackMark track="quickstart" />

# 安装

可以下载预编译 CLI、从源码构建，或运行 [Docker 镜像](../operate/docker.md)。

## 选稳定版还是 Next？

- **稳定版**：使用 [v0.8.0 发布版](https://github.com/arkflow-rs/arkflow/releases/tag/v0.8.0)，并在文档版本菜单中选择 **0.8.x**。
- **Next**：如需试用未发布的改动，在 `main` 上选择一个具体提交进行构建，记录其 SHA。

## 使用预编译 CLI

从 [v0.8.0 发布页](https://github.com/arkflow-rs/arkflow/releases/tag/v0.8.0)下载与你的系统和 CPU 匹配的归档及同名的 `.sha256` 文件。

| 平台 | 归档 |
| --- | --- |
| macOS Apple 芯片 | `arkflow-0.8.0-aarch64-apple-darwin.tar.gz` |
| macOS Intel | `arkflow-0.8.0-x86_64-apple-darwin.tar.gz` |
| Linux amd64 | `arkflow-0.8.0-x86_64-unknown-linux-gnu.tar.gz` |
| Linux arm64 | `arkflow-0.8.0-aarch64-unknown-linux-gnu.tar.gz` |

在下载目录中，将不含 `.tar.gz` 的包名赋给 `pkg`。以 Linux amd64 为例：

```bash
pkg=arkflow-0.8.0-x86_64-unknown-linux-gnu
shasum -a 256 -c "$pkg.tar.gz.sha256" &&
  tar -xzf "$pkg.tar.gz" &&
  export PATH="$PWD/$pkg:$PATH" &&
  arkflow --version
```

Linux 也可用 `sha256sum -c "$pkg.tar.gz.sha256"` 校验。无需安装 Rust 工具链，也无需在宿主机预装 Python 动态库。自 v0.8.0 起，每个归档内置 `arkflow`、`arkflow-server` 以及位于 `python/` 目录下的可搬迁 CPython 与 PyArrow 运行时；请保持 `python/` 与二进制位于同一目录（通过符号链接调用时会按真实二进制路径自动定位）。Linux 归档已剥离 DWARF 调试信息以减小体积，运行仍需兼容的 glibc。如果程序无法启动，建议改用 [Docker 镜像](../operate/docker.md) 或在本机从源码构建。

### 安装 `arkflow-agent`（MCP / CLI）

若需从外部编码 Agent（Claude Code、Cursor、Codex）或 CLI 脚本操作 ArkFlow Hub，请安装与 Hub 版本匹配（`0.8.0`）的独立 `arkflow-agent` 二进制。

**安装脚本**（Linux/macOS，x86_64/aarch64；不使用 sudo——请先下载检视脚本再执行）：

```sh
version=v0.8.0
curl -fL "https://github.com/arkflow-rs/arkflow/releases/download/$version/install.sh" -o install.sh
sh install.sh --version "$version" --dir "$HOME/.local/bin" --dry-run
sh install.sh --version "$version" --dir "$HOME/.local/bin"
arkflow-agent --version
```

**Homebrew tap**（tap formula 发布后可用于 macOS/Linux）：

```sh
brew install arkflow-rs/tap/arkflow-agent
```

[v0.8.0 发布页](https://github.com/arkflow-rs/arkflow/releases/tag/v0.8.0)同样附带独立的 `arkflow-agent-0.8.0-<target>.tar.gz` 归档与同名 `.sha256` 校验文件。MCP 宿主接入、所需环境变量与操作手册见 [Agentic Ops 指南](/zh-Hans/docs/operate/control-plane/agentic-ops)。

## 从源码构建稳定版 CLI

使用 Rust 1.97 或更高版本。Linux 全量构建需要 C/C++ 工具链（含 Clang 与 CMake）、`pkg-config`、`protoc`，以及 OpenSSL、SQLite、Python 和 libcurl 的开发包。发布镜像用到的 Debian 构建依赖见 [v0.8.0 Dockerfile](https://github.com/arkflow-rs/arkflow/blob/v0.8.0/docker/Dockerfile)。

```bash
git clone --branch v0.8.0 --depth 1 https://github.com/arkflow-rs/arkflow.git
cd arkflow
cargo build --locked --release -p arkflow
export PATH="$PWD/target/release:$PATH"
arkflow --version
```

如果要构建未发布版本，先切换到选定的提交，并把 `git rev-parse HEAD` 的结果记入部署记录。

## 用四阶段管道验收

从[终端快速上手](./2-quickstart.md#run-the-same-filter-from-a-terminal)复制 `readings-sql.yaml`。在保存该文件的目录中运行：

```bash
arkflow --config readings-sql.yaml --validate
arkflow --config readings-sql.yaml
```

过滤后应只输出 `north` 和 `south`，不输出 `west`。按 Ctrl+C 停止。校验以你安装的二进制检查配置，但不能确认消息代理可连通、存储目录有权限，或结果能送达真实目标。容器用法见 [Docker 指南](../operate/docker.md)。

## 生产部署形态

### 构建 profile（特性门禁）

连接器家族由 Cargo 特性控制。默认构建启用全部家族；最小构建只编译核心引擎加轻量组件集——适合自定义镜像和边缘部署。

用 `-p arkflow` 只选 CLI 包。省略它，Cargo 还会构建 Python 包，并在共享插件中启用该包需要的 VRL 和向量功能。

| 特性 | 组件 |
| --- | --- |
| `connectors-sql` | `sql` 输入/输出（DuckDB、Ballista、MySQL/PostgreSQL/SQLite 表提供者） |
| `connectors-kafka` | `kafka` 输入/输出 |
| `connectors-python` | `python` 处理器 |
| `connectors-mongodb` | `mongodb` 输出 |
| `connectors-pulsar` | `pulsar` 输入/输出 |
| `connectors-hdfs` | `file` 输入的 `hdfs` 对象存储 |
| `connectors-mqtt` | `mqtt` 输入/输出 |
| `connectors-nats` | `nats` 输入/输出 |
| `connectors-amqp09` | `amqp09`（RabbitMQ）输入/输出 |
| `connectors-iceberg` | `iceberg`（Apache Iceberg）输出 |
| `connectors-redis` | `redis` 输入/输出/临时表 |
| `connectors-websocket` | `websocket` 输入 |
| `connectors-modbus` | `modbus` 输入 |
| `ai-vector` | `embedding` / `llm` / `vector_search` / `milvus_search` / `pgvector_search` 处理器，`qdrant` / `milvus` / `pgvector` 输出 |
| `processors-vrl` | `vrl` 处理器 |
| `codecs-protobuf` | `protobuf` / `schema_registry` 编解码器，`arrow_to_protobuf` / `protobuf_to_arrow` 处理器 |

```bash
# 默认构建：全部家族启用（与不带特性层的构建行为一致）
cargo build --release -p arkflow

# 最小构建：只含核心引擎 + 轻量组件。
# cargo 特性是叠加式的，engine-minimal 必须与 --no-default-features
# 连用才会真正裁掉东西。
cargo build --release -p arkflow --no-default-features --features engine-minimal

# 最小构建加一个家族
cargo build --release -p arkflow --no-default-features --features engine-minimal,connectors-kafka
```

无论特性如何设置都始终编译在内的组件：`file` / `generate` / `http` / `memory` / `multiple_inputs` 输入，`drop` / `http` / `influxdb` / `stdout` 输出，`lookup` / `batch` / `arrow_to_json` / `json_to_arrow` / `sql` 处理器，所有缓冲，以及 `json` / `debezium_json` 编解码器。在裁掉某家族的构建里，引用其类型的配置会在校验时报错并指名缺失的特性，例如 `Unknown input type: kafka (requires the 'connectors-kafka' feature)`。

### 容器镜像

引擎镜像发布了 `linux/amd64` 和 `linux/arm64` 两种架构：

```bash
docker pull ghcr.io/arkflow-rs/arkflow:v0.8.0
```

Docker 或 Kubernetes 上的部署——WAL/状态的卷挂载、健康检查、资源限制——见 [Docker](/zh-Hans/docs/operate/docker) 与 [Kubernetes](/zh-Hans/docs/operate/kubernetes)。从源码构建时，为 release 链接留足内存和磁盘；调试引擎本身请用 debug 构建。

### 组件发现与 schema

每个已注册组件及其完整配置 schema 都可离线查询——既支撑编辑器自动补全，也省去翻文档的往返：

```bash
# 列出所有输入 / 输出 / 处理器 / 缓冲 / 编解码器
arkflow components list
arkflow components list --kind input

# 打印单个组件的配置 schema（文本或 JSON）
arkflow components show input kafka
arkflow components show processor sql --format json

# 输出整个引擎配置的完整 JSON Schema
arkflow schema > arkflow.schema.json
```

把生成的 schema 指给你的编辑器 YAML language server，即可获得字段级补全与校验。

## 安装期三个高频故障与修复

**一、`cargo build` 期间报 `linker: No such file or directory`。**
全新容器或精简镜像缺少 C 工具链；构建需要链接器和 OpenSSL/libcurl 头文件。安装发行版 Rust 指南里点名的系统包（Debian 上是 `build-essential pkg-config libssl-dev`），或者干脆不玩源码构建——直接拉已发布的镜像。

**二、校验时报 `Unknown input type: kafka (requires the 'connectors-kafka' feature)`。**
二进制是用 `--no-default-features --features engine-minimal` 构建的，而配置引用了被门禁的组件。重建时加上该家族（`--features engine-minimal,connectors-kafka`）或改用默认构建。错误信息会指名特性——没有暗门。

**三、首次运行报 `port is already in use`。**
之前残留的 `arkflow` 进程（或其他服务）占着 HTTP 健康端口或某个输入的监听地址。`lsof -i :8080` 找到占用者；要么停掉它，要么挪走该流的 `address`。绑定失败会在启动时同步暴露——进程直接退出而不是半死不活地运行——所以这个故障立刻可见，不会拖到流中途。

```diff
 # config.yaml —— 流的 HTTP 输入和别的服务撞了端口
-    input:
-      type: http
-      address: "0.0.0.0:8080"
+    input:
+      type: http
+      address: "0.0.0.0:8081"
```
