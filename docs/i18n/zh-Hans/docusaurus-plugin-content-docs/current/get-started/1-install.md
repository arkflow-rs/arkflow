---
title: 安装
sidebar_position: 1
---

<TrackMark track="quickstart" />

# 安装

ArkFlow 以独立可执行程序运行。安装方式三种：使用 GitHub 发行页附带预编译包、在受支持的平台用 Cargo 从源码构建，或拉取已发布的容器镜像。本页带你拿到一个可用的二进制，用一条真实管道验证它，并覆盖生产使用的部署形态。

## 选稳定版还是 Next？

- **稳定版**：从 [GitHub 最新发布页](https://github.com/arkflow-rs/arkflow/releases/latest)选版本，并在文档版本菜单中选择对应版本。本页命令使用 `v0.7.0`。它提供 macOS 与 Linux 的预编译二进制包（见下文）、`linux/amd64` 与 `linux/arm64` 双架构引擎与 Hub server 容器镜像，以及 Python SDK wheel。
- **Next**：如需试用未发布功能，固定 `main` 上的某个提交。请记录源码提交：稳定版和预览构建的 `arkflow --version` 可能显示同一版本号。

## 安装预编译包

每个发行版都为 macOS（Apple 芯片与 Intel）和 Linux（amd64 与 arm64）发布预编译包。每个包及其 SHA-256 校验文件同名，校验文件带 `.sha256` 后缀：

| 平台 | 归档 |
| --- | --- |
| macOS Apple 芯片 | `arkflow-0.7.0-aarch64-apple-darwin.tar.gz` |
| macOS Intel | `arkflow-0.7.0-x86_64-apple-darwin.tar.gz` |
| Linux amd64 | `arkflow-0.7.0-x86_64-unknown-linux-gnu.tar.gz` |
| Linux arm64 | `arkflow-0.7.0-aarch64-unknown-linux-gnu.tar.gz` |

下载你平台对应的归档，校验校验和并解压——把文件名替换成你平台对应的名称：

```bash
VER=0.7.0
ARCH=aarch64-apple-darwin # x86_64-apple-darwin | x86_64-unknown-linux-gnu | aarch64-unknown-linux-gnu
curl -fLO "https://github.com/arkflow-rs/arkflow/releases/download/v${VER}/arkflow-${VER}-${ARCH}.tar.gz"
curl -fLO "https://github.com/arkflow-rs/arkflow/releases/download/v${VER}/arkflow-${VER}-${ARCH}.tar.gz.sha256"
shasum -a 256 -c "arkflow-${VER}-${ARCH}.tar.gz.sha256" # Linux 上用 sha256sum -c
tar -xzf "arkflow-${VER}-${ARCH}.tar.gz"
./arkflow-${VER}-${ARCH}/arkflow --version
```

每个归档内含 `arkflow` 引擎二进制与 `arkflow-server` 控制面二进制，并附 `LICENSE` 与 `README.md` 副本。

## 从源码构建稳定版 CLI

使用 Rust 1.97 或更高版本。Linux 全量构建需要 C/C++ 工具链（含 Clang 与 CMake）、`pkg-config`、`protoc`，以及 OpenSSL、SQLite、Python 和 libcurl 的开发包。发布镜像用到的 Debian 构建依赖见 [v0.7.0 Dockerfile](https://github.com/arkflow-rs/arkflow/blob/v0.7.0/docker/Dockerfile)。

```bash
git clone --branch v0.7.0 --depth 1 https://github.com/arkflow-rs/arkflow.git
cd arkflow
cargo build --locked --release -p arkflow
./target/release/arkflow --version
```

如果要构建未发布版本，先切换到选定的提交，并把 `git rev-parse HEAD` 的结果记入部署记录。

## 用四阶段管道验收

从[终端快速上手](./2-quickstart.md#run-the-same-filter-from-a-terminal)复制 `readings-sql.yaml`。在源码仓库根目录运行：

```bash
./target/release/arkflow --config readings-sql.yaml --validate
./target/release/arkflow --config readings-sql.yaml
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

镜像为 `linux/amd64` 与 `linux/arm64` 双架构发布：

```bash
docker pull ghcr.io/arkflow-rs/arkflow:v0.7.0
```

Docker 或 Kubernetes 上的部署——WAL/状态的卷挂载、健康检查、资源限制——见 [Docker](/zh-Hans/docs/operate/docker) 与 [Kubernetes](/zh-Hans/docs/operate/kubernetes)。release 构建用 fat LTO，构建需要充足的磁盘和内存（CI 为此预留了额外内存和 swap）；调试引擎本身请用 debug 构建。

### 组件发现与 schema

每个已注册组件及其完整配置 schema 都可离线查询——既支撑编辑器自动补全，也省去翻文档的往返：

```bash
# 列出所有输入 / 输出 / 处理器 / 缓冲 / 编解码器
./target/release/arkflow components list
./target/release/arkflow components list --kind input

# 打印单个组件的配置 schema（文本或 JSON）
./target/release/arkflow components show input kafka
./target/release/arkflow components show processor sql --format json

# 输出整个引擎配置的完整 JSON Schema
./target/release/arkflow schema > arkflow.schema.json
```

把生成的 schema 指给你的编辑器 YAML language server，即可获得字段级补全与校验。

## 安装期三个高频故障与修复

**一、`cargo build` 期间报 `linker: No such file or directory`。**
全新容器或精简镜像缺少 C 工具链；构建需要链接器和 OpenSSL/libcurl 头文件。安装发行版 Rust 指南里点名的系统包（Debian 上是 `build-essential pkg-config libssl-dev`），或者干脆不玩源码构建——改用预编译包或直接拉已发布的镜像。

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
