# ArkFlow

[English](README.md) · 简体中文

[![Rust CI](https://github.com/arkflow-rs/arkflow/actions/workflows/rust.yml/badge.svg)](https://github.com/arkflow-rs/arkflow/actions/workflows/rust.yml)

ArkFlow 是用 Rust 编写的流处理引擎。用 YAML 定义一条管道：从 Kafka 或 MQTT 读取事件，用 SQL 处理 Apache Arrow 格式的批数据，再把结果写入数据库或另一个主题。

## 试跑一条管道

1. 打开 [SQL 快速上手](https://arkflow-rs.com/zh-Hans/docs/get-started/quickstart/#check-output)，进入教程里的浏览器示例，无需安装或注册。
2. 点**运行**。三条传感器读数中，只有 `north`（21.5）和 `south`（14.2）满足 `value >= 10`。把阈值改为 `20` 再运行，就只剩 `north`。

[在线试用](https://arkflow-rs.com/zh-Hans/playground/)处理的是内存中的数据，不会连接你的消息服务。要在本机运行相同的过滤条件，先[编译命令行程序](https://arkflow-rs.com/zh-Hans/docs/get-started/install/)，把[示例配置](https://arkflow-rs.com/zh-Hans/docs/get-started/quickstart/#run-the-same-filter-from-a-terminal)保存为 `readings-sql.yaml`，再从仓库根目录执行：

```sh
./target/release/arkflow --config readings-sql.yaml --validate &&
  ./target/release/arkflow --config readings-sql.yaml
```

## 下一步

- [选择组件](https://arkflow-rs.com/zh-Hans/docs/components/)：查配置字段和示例，包括 Debezium CDC 和 Confluent Schema Registry 编解码器。
- [故障后恢复数据](https://arkflow-rs.com/zh-Hans/docs/build/wal/)：为输入启用预写日志（WAL）。使用 Kafka 时，先看[恰好一次输出的适用范围](https://arkflow-rs.com/zh-Hans/docs/build/exactly-once/)，确认哪些输入和输出组合受支持、什么时候仍可能重复写入。
- [在控制台发布和回滚](https://arkflow-rs.com/zh-Hans/docs/get-started/control-plane-fleet/)：启动一个 Hub 和一个 Agent，在测试节点上先后发布两个版本，再核对回滚后的实际输出。

以上文档对应 `main` 分支。使用[正式发布版](https://github.com/arkflow-rs/arkflow/releases)时，请在官网版本菜单选择与之对应的文档。

<details>
<summary>查看 YAML 配置可用的组件类型名</summary>

**输入**

<!-- README_COMPONENTS:input START -->

- **消息队列** (`kafka` / `mqtt` / `nats` / `amqp09` / `pulsar`): 接收消息。
- **网络** (`http` / `websocket` / `modbus`): 读取网络消息或设备数据。
- **存储** (`file` / `redis`): 从文件或 Redis 读取。
- **SQL** (`sql`): 查询数据库。
- **测试** (`generate` / `memory`): 生成记录或提供内存样本。
- **多路输入** (`multiple_inputs`): 组合多个输入流。

<!-- README_COMPONENTS:input END -->

**处理器**

<!-- README_COMPONENTS:processor START -->

- **查询与转换** (`sql` / `vrl` / `python`): 处理批数据。
- **格式转换** (`json_to_arrow` / `arrow_to_json` / `protobuf_to_arrow` / `arrow_to_protobuf`): 在字节数据与 Arrow 批次之间转换。
- **组批** (`batch`): 将消息组成批次。
- **数据补充** (`lookup` / `embedding` / `llm`): 查找外部数据、计算向量或调用语言模型。
- **向量检索** (`vector_search` / `milvus_search` / `pgvector_search`): 检索外部向量库。

<!-- README_COMPONENTS:processor END -->

**输出**

<!-- README_COMPONENTS:output START -->

- **消息投递** (`kafka` / `mqtt` / `nats` / `amqp09` / `pulsar` / `http`): 发布或发送消息。
- **存储** (`sql` / `redis` / `mongodb` / `influxdb` / `iceberg`): 向数据库或表写入记录。
- **向量存储** (`qdrant` / `milvus` / `pgvector`): 写入向量。
- **本地** (`stdout` / `drop`): 打印或丢弃结果。

<!-- README_COMPONENTS:output END -->

**缓冲**

<!-- README_COMPONENTS:buffer START -->

- **内存** (`memory`): 编译后的 Stream 直接透传。
- **窗口** (`session_window` / `tumbling_window`): 按会话或固定时段聚合。
- **历史配置** (`sliding_window`): Stream 不接受该类型，请改用 Job 的窗口算子。

<!-- README_COMPONENTS:buffer END -->

**编解码器**

<!-- README_COMPONENTS:codec START -->

- **数据格式** (`json` / `protobuf`): 编解码消息。
- **消息封装格式** (`debezium_json` / `schema_registry`): 解码 Debezium 信封消息和 Confluent Schema Registry 消息。

<!-- README_COMPONENTS:codec END -->

**临时存储**

<!-- README_COMPONENTS:temporary START -->

- **Redis** (`redis`): 保存供查询使用的外部状态。

<!-- README_COMPONENTS:temporary END -->

</details>

## 项目

[参与贡献](https://arkflow-rs.com/zh-Hans/docs/contribute/) · [CNCF 云原生全景图条目](https://landscape.cncf.io/?item=app-definition-and-development--streaming-messaging--arkflow) · [Apache 2.0 许可证](LICENSE)

**用户：** Conalog（韩国）。若希望列入此处，可在[谁在使用 ArkFlow？](https://github.com/arkflow-rs/arkflow/issues/252)中介绍你的使用场景。
