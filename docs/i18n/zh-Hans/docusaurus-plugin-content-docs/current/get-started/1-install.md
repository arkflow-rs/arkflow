---
title: 安装
sidebar_position: 1
---

<TrackMark track="quickstart" />

# 安装

ArkFlow 以独立可执行程序运行。安装方式两种：在受支持的平台用 Cargo 从源码构建，或拉取已发布的容器镜像。本页带你拿到一个可用的二进制，用一条真实管道验证它，并覆盖生产使用的部署形态。

## 各自适用的场景

**从源码构建**：想要最小的镜像、自定义特性集（见下文[构建 profile（特性门禁）](#构建-profile特性门禁)），或者参与引擎开发。使用 Rust ≥ 1.97，并根据启用的特性安装对应的原生构建依赖。Linux 全量构建需要 C/C++ 工具链（含 Clang 和 CMake）、`pkg-config`，以及 OpenSSL、SQLite、Python 和 libcurl 的开发包。容器构建使用的 Debian 软件包清单见 [Dockerfile](https://github.com/arkflow-rs/arkflow/blob/main/docker/Dockerfile)。

**用容器镜像**：适用于 Docker 或 Kubernetes。已发布镜像的标签含 `v` 前缀，例如 `ghcr.io/arkflow-rs/arkflow:v0.6.0`。该版本镜像只有 Linux amd64；ARM64 上请使用 Docker 模拟或从源码构建原生镜像。

第一次安装别想太多：一次普通的 `cargo build --release` 就给你全功能二进制。唯一要避免的习惯是生产环境用浮动标签 `:latest`——请固定 release tag（或 digest），重新部署时才不会悄悄换掉引擎。

## 最小可跑

```bash
git clone https://github.com/arkflow-rs/arkflow.git
cd arkflow
cargo build --release          # 产物在 ./target/release/arkflow
```

用下一节的示例创建 `config.yaml` 后，先校验再运行：

```bash
./target/release/arkflow --config config.yaml --validate
```

成功时静默（退出码 0）；配置有问题则打印原因并退出 1：

```text
Invalid configuration: streams[0]: Configuration error: Unknown input type: kafak
```

校验会把配置穿过真实引擎内核编译：YAML 语法、流 id 的语法与唯一性、未知组件类型、缺失必填字段、作业图引用、引擎级设置——全都在这里失败，并指名出错的流，此时还没有任何数据流动。

## 用四阶段管道验收

与[快速上手](./2-quickstart.md)中预先写好的样本不同，这里每秒生成一批数据：`generate` → `json_to_arrow` → `sql` → `stdout`。装完跑一次；能打印过滤后的行，就说明工具链、二进制、配置加载器全部正常。

```bash title="config.yaml"
cat > config.yaml <<'EOF'
logging:
  level: info
streams:
  - input:
      type: generate
      context: '{ "timestamp": 1757000000000, "value": 10, "sensor": "temp_1" }'
      interval: 1s
      batch_size: 10
    pipeline:
      processors:
        - type: json_to_arrow
        - type: sql
          query: "SELECT * FROM flow WHERE value >= 10"
    output:
      type: stdout
      codec:
        type: json
EOF
./target/release/arkflow --config config.yaml --validate
./target/release/arkflow --config config.yaml
```

按 `Ctrl+C` 停止。想对比被过滤的记录和解析失败的记录，见[快速上手](./2-quickstart.md)。

## 生产部署形态

### 构建 profile（特性门禁）

连接器家族由 cargo 特性门禁控制。默认构建启用全部家族；最小构建只编译核心引擎加轻量组件集——适合自定义镜像和边缘部署。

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
cargo build --release

# 最小构建：只含核心引擎 + 轻量组件。
# cargo 特性是叠加式的，engine-minimal 必须与 --no-default-features
# 连用才会真正裁掉东西。
cargo build --release --no-default-features --features engine-minimal

# 最小构建加一个家族
cargo build --release --no-default-features --features engine-minimal,connectors-kafka
```

无论特性如何设置都始终编译在内的组件：`file` / `generate` / `http` / `memory` / `multiple_inputs` 输入，`drop` / `http` / `influxdb` / `stdout` 输出，`lookup` / `batch` / `arrow_to_json` / `json_to_arrow` / `sql` 处理器，所有缓冲，以及 `json` / `debezium_json` 编解码器。在裁掉某家族的构建里，引用其类型的配置会在校验时报错并指名缺失的特性，例如 `Unknown input type: kafka (requires the 'connectors-kafka' feature)`。

### 容器镜像

```bash
docker pull --platform linux/amd64 ghcr.io/arkflow-rs/arkflow:v0.6.0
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
