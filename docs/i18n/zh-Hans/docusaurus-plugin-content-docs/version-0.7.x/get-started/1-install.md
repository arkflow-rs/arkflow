---
sidebar_position: 1
---

# 安装

## 使用预编译 CLI

从 [v0.7.0 发布页](https://github.com/arkflow-rs/arkflow/releases/tag/v0.7.0)下载与你的系统和 CPU 匹配的归档及同名的 `.sha256` 文件。

| 平台 | 归档 |
| --- | --- |
| macOS Apple 芯片 | `arkflow-0.7.0-aarch64-apple-darwin.tar.gz` |
| macOS Intel | `arkflow-0.7.0-x86_64-apple-darwin.tar.gz` |
| Linux amd64 | `arkflow-0.7.0-x86_64-unknown-linux-gnu.tar.gz` |
| Linux arm64 | `arkflow-0.7.0-aarch64-unknown-linux-gnu.tar.gz` |

在下载目录中，将不含 `.tar.gz` 的包名赋给 `pkg`。以 Linux amd64 为例：

```bash
pkg=arkflow-0.7.0-x86_64-unknown-linux-gnu
shasum -a 256 -c "$pkg.tar.gz.sha256" &&
  tar -xzf "$pkg.tar.gz" &&
  export PATH="$PWD/$pkg:$PATH" &&
  arkflow --version
```

Linux 也可用 `sha256sum -c "$pkg.tar.gz.sha256"` 校验。无需安装 Rust 工具链。原版 v0.7.0 归档含 `arkflow` 和 `arkflow-server`，即使不用 Python 处理器，启动时也需要与构建时匹配的 Python 动态库；Linux 还需兼容的 glibc。如果程序无法启动，建议改用 [Docker 镜像](../operate/docker.md) 或在本机从源码构建。

## 从源码构建

- **Rust ≥ 1.97**、C/C++ 工具链（含 Clang、CMake）和 `pkg-config`。
- 在 Linux 上完整构建时，还需安装 `protoc`（Debian 包名为 `protobuf-compiler`），以及 OpenSSL、SQLite、Python 和 libcurl 的开发包。Protobuf 编解码器在运行时使用 `protox`，并不代表完整构建不需要 `protoc`。

```bash
git clone --branch v0.7.0 --depth 1 https://github.com/arkflow-rs/arkflow.git
cd arkflow
cargo build --locked --release -p arkflow
export PATH="$PWD/target/release:$PATH"
arkflow --version
```

## 构建特性裁剪（feature gating）

连接器家族由 cargo feature 门控。默认构建启用全部家族；最小构建只编译核心引擎与轻量组件集——适合自定义镜像与边缘部署。

| Feature | 组件 |
| --- | --- |
| `connectors-sql` | `sql` 输入/输出（DuckDB、Ballista、MySQL/PostgreSQL/SQLite 表提供器） |
| `connectors-kafka` | `kafka` 输入/输出 |
| `connectors-python` | `python` 处理器 |
| `connectors-mongodb` | `mongodb` 输出 |
| `connectors-pulsar` | `pulsar` 输入/输出 |
| `connectors-hdfs` | `file` 输入的 `hdfs` 对象存储 |
| `connectors-mqtt` | `mqtt` 输入/输出 |
| `connectors-nats` | `nats` 输入/输出 |
| `connectors-amqp09` | `amqp09`（RabbitMQ）输入/输出 |
| `connectors-iceberg` | `iceberg`（Apache Iceberg）输出 |
| `connectors-redis` | `redis` 输入/输出/temporary |
| `connectors-websocket` | `websocket` 输入 |
| `connectors-modbus` | `modbus` 输入 |
| `ai-vector` | `embedding` / `llm` / `vector_search` / `milvus_search` / `pgvector_search` 处理器，`qdrant` / `milvus` / `pgvector` 输出 |
| `processors-vrl` | `vrl` 处理器 |
| `codecs-protobuf` | `protobuf` / `schema_registry` 编解码，`arrow_to_protobuf` / `protobuf_to_arrow` 处理器 |

```bash
# 默认构建:全部家族启用(与无 feature 层的构建行为完全一致)
cargo build --release -p arkflow

# 最小构建:仅核心引擎 + 轻量组件。
# Cargo feature 只加不减,engine-minimal 必须配合 --no-default-features 才有裁剪效果。
cargo build --release -p arkflow --no-default-features --features engine-minimal

# 最小构建加一个家族
cargo build --release -p arkflow --no-default-features --features engine-minimal,connectors-kafka
```

无论 feature 如何都始终编译：`file` / `generate` / `http` / `memory` / `multiple_inputs` 输入，`drop` / `http` / `influxdb` / `stdout` 输出，`lookup` / `batch` / `arrow_to_json` / `json_to_arrow` / `sql` 处理器，全部 buffer 类型，以及 `json` / `debezium_json` 编解码。在未启用某家族的构建中，配置引用其类型时校验会失败并指名缺失的 feature，例如 `Unknown input type: kafka (requires the 'connectors-kafka' feature)`。

## 运行

```bash
# 使用配置文件启动
arkflow --config config.yaml

# 仅校验配置,不启动引擎
arkflow --config config.yaml --validate
```

## 组件发现与 Schema

ArkFlow 提供 CLI 命令，列出所有已注册组件并打印其配置 schema。它们为编辑器自动补全提供数据，在编写配置时也非常顺手。

```bash
# 列出所有 input / output / processor / buffer / codec
arkflow components list
arkflow components list --kind input

# 查看某个组件的配置 schema(文本或 JSON)
arkflow components show input kafka
arkflow components show processor sql --format json

# 导出整个引擎配置的 JSON Schema
arkflow schema > arkflow.schema.json
```

将编辑器的 YAML language server 指向生成的 schema，即可获得字段级补全与校验。

继续阅读[快速入门](./2-quickstart.md)。
