---
sidebar_position: 9
description: 只构建你需要的连接器家族。
---

# 特性门控构建

ArkFlow 的连接器家族由 cargo feature 控制。默认构建注册所有家族,因此标准
二进制行为与以往完全一致。最小构建会移除沉重的连接器依赖,适用于受限环境、
更小的镜像和更快的启动。

Feature 是**可叠加的**:`engine-minimal` 只有在配合
`--no-default-features` 时才会移除内容,因为默认特性列表会重新启用各家族。

## 特性列表

`arkflow` 二进制与 `arkflow-plugin` 的家族特性一一对应:

| Feature | 启用内容 |
| --- | --- |
| `connectors-sql` | SQL 输入/输出、pgvector、vector search |
| `connectors-kafka` | Kafka 输入/输出与 codec |
| `connectors-python` | Python processor(PyO3) |
| `connectors-mongodb` | MongoDB 输出 |
| `connectors-pulsar` | Pulsar 输入/输出 |
| `connectors-hdfs` | HDFS 支持的 Iceberg |
| `connectors-mqtt` | MQTT 输入/输出 |
| `connectors-nats` | NATS 输入/输出(JetStream) |
| `connectors-amqp09` | AMQP 0.9.1 输入/输出 |
| `connectors-iceberg` | Iceberg 输出 |
| `connectors-redis` | Redis 输入/输出/temporary |
| `connectors-websocket` | WebSocket 输入 |
| `connectors-modbus` | Modbus 输入 |
| `ai-vector` | Embedding、LLM、vector search processor;Qdrant/Milvus 输出 |
| `processors-vrl` | VRL processor |
| `codecs-protobuf` | Protobuf codec |
| `engine-minimal` | 核心引擎加轻量组件集合 |

## 构建方式

默认构建——所有家族,与发布二进制一致:

```bash
cargo build --release -p arkflow
```

最小构建——仅核心引擎:

```bash
cargo build --release -p arkflow --no-default-features --features engine-minimal
```

选定家族——例如 Kafka 加 SQL:

```bash
cargo build --release -p arkflow --no-default-features \
  --features engine-minimal,connectors-kafka,connectors-sql
```

`arkflow-server` 具有相同的特性名;请按舰队用到的家族集合构建。

## 精简构建中的行为

引用被禁用家族的配置会在校验时失败并指明 feature,例如:

```text
Unknown input type: kafka (requires the 'connectors-kafka' feature)
```

失败发生在 `--validate` 与启动时,绝不会在成功启动后的运行中途发生。组件
清单、schema 与 `components list` 只反映编译进来的注册表,因此精简二进制
会报告更小的目录。

Python UDF 支持比较特殊:`python` processor 需要 `connectors-python`。
嵌入式 Python SDK 注入的可调用对象(`run_yaml(..., python_processors=...)`)
在不含该特性的 wheel 上也可用;YAML 中非注入的 `python` 条目则需要该特性。

## 平台与发布矩阵

发布工作流为以下目标构建 `arkflow` 与 `arkflow-server`:

| 目标 | Runner |
| --- | --- |
| `x86_64-unknown-linux-gnu` | GitHub 托管 Linux |
| `aarch64-unknown-linux-gnu` | GitHub 托管 ARM64 Linux |
| `x86_64-apple-darwin` | GitHub 托管 macOS |
| `aarch64-apple-darwin` | GitHub 托管 macOS |

发布构建启用 LTO 与 `codegen-units = 1`,因此明显慢于 debug 构建。迭代时
使用 debug 构建,发布 profile 留给打包。

CI 会编译精简特性组合,并结构化断言最小依赖树排除了每个被门控的家族,
这样新依赖无法悄悄重新启用本应可选的特性。

## 相关页面

- [安装](/zh-Hans/docs/get-started/install)
- [CLI 参考](/zh-Hans/docs/reference/cli)
- [组件目录](/zh-Hans/docs/components)
- [配置参考](/zh-Hans/docs/reference/configuration)
