# ArkFlow

[English](README.md) · 简体中文

[![Rust CI](https://github.com/arkflow-rs/arkflow/actions/workflows/rust.yml/badge.svg)](https://github.com/arkflow-rs/arkflow/actions/workflows/rust.yml)

**ArkFlow 是一个 Rust 流处理引擎，用来路由、过滤和转换持续到来的数据。** 用 YAML 定义输入、处理步骤和输出。可以在一个进程里运行管道，也可以用控制面管理多个节点。SQL 基于 DataFusion，在 Apache Arrow 批数据上执行。

[在线试用](https://arkflow-rs.com/zh-Hans/playground/) · [安装](https://arkflow-rs.com/zh-Hans/docs/get-started/install/) · [使用文档](https://arkflow-rs.com/zh-Hans/docs/) · [发布版本](https://github.com/arkflow-rs/arkflow/releases)

> **安装 v0.7.0？** 原版 macOS 和 Linux 预编译程序即使不运行 Python 处理器，启动时也需要与构建时匹配的 Python 动态库。Linux 还需要兼容的 glibc。如果解压后无法启动，请改用 [Docker 镜像](https://arkflow-rs.com/zh-Hans/docs/operate/docker/)，或在本机[从 v0.7.0 源码编译](https://github.com/arkflow-rs/arkflow/tree/v0.7.0)。
>
> 如果下载包内有 `python/`，安装时请**整体移动解压目录**，让 `python/` 与 `arkflow`、`arkflow-server` 保持同级，不要只把可执行文件复制到 `PATH` 中的目录。Python 处理器的依赖请用包内的 `python/bin/python3` 管理，而不是系统 Python。

## 可以用它做什么

- **清洗和分发事件。** 从 Kafka 读取订单事件，用 SQL 筛选记录、整理字段，再写到另一个主题。也可以从 MQTT 或 Modbus 采集读数，按[时间窗口](https://arkflow-rs.com/zh-Hans/docs/solutions/industrial-iot/)汇总。
- **转发数据库变更。** 解析 Debezium CDC 事件，或用对应的编解码器读取 Confluent Schema Registry 消息。[组件目录](https://arkflow-rs.com/zh-Hans/docs/components/)列出了连接器、配置字段和示例。
- **处理坏数据和故障。** 把坏记录送入[死信队列](https://arkflow-rs.com/zh-Hans/docs/build/dead-letter-queues/)排查。源端不能重放时，可以启用[预写日志（WAL）](https://arkflow-rs.com/zh-Hans/docs/build/wal/)。[恰好一次输出](https://arkflow-rs.com/zh-Hans/docs/build/exactly-once/)取决于输入和输出的组合，使用前先确认适用范围。

## 快速上手：过滤三条传感器读数

**不安装：** 打开[快速上手的 SQL 示例](https://arkflow-rs.com/zh-Hans/docs/get-started/quickstart/#check-output)，进入在线试用页，点**运行**。这是浏览器里的样本练习，不验证消息服务连接或崩溃恢复。

**在本机运行：** [编译命令行程序](https://arkflow-rs.com/zh-Hans/docs/get-started/install/)，把下面的完整配置保存为仓库根目录下的 `readings-sql.yaml`。这个例子不需要消息服务、数据库或凭据。

```yaml
streams:
  - id: readings
    input:
      type: memory
      messages:
        - '{"sensor":"north","value":21.5}'
        - '{"sensor":"west","value":9.8}'
        - '{"sensor":"south","value":14.2}'
    pipeline:
      processors:
        - type: json_to_arrow
        - type: sql
          query: "SELECT sensor, value AS reading FROM flow WHERE value >= 10"
    output:
      type: stdout
      codec:
        type: json
      append_newline: true
```

```sh
./target/release/arkflow --config readings-sql.yaml --validate &&
  ./target/release/arkflow --config readings-sql.yaml
```

终端应输出 `north`（21.5）和 `south`（14.2），顺序不限。看到结果后按 Ctrl+C 停止；把阈值改成 `20` 再运行，就只剩 `north`。[完整教程](https://arkflow-rs.com/zh-Hans/docs/get-started/quickstart/)还介绍了怎么换成自己的 JSONL，以及怎样区分「没有匹配」和「数据有误」。

## 从单机运行到管理多个节点

一台机器就能运行管道时，直接用**单机引擎**。启动前用命令行校验 YAML；如果要用容器部署，参见 [Docker 指南](https://arkflow-rs.com/zh-Hans/docs/operate/docker/)。

需要统一管理多个节点时，再加上 **Hub、Agent 和 Web 控制台**。Hub 记录目标配置，Agent 上报节点实际运行的版本。控制台可以校验候选配置、发布到节点，并查看发布记录以便回滚。

![ArkFlow 控制台：node-a 的 YAML 配置已通过校验，可以发布，右侧是节点版本和回滚记录](docs/static/img/console/workflows/config-validated-zh-light.webp)

*测试节点上的控制台实拍。此时仅通过配置校验，要等发布完成、节点回报新版本，才能确认生效。*

跟着[第一次在控制台发布与回滚](https://arkflow-rs.com/zh-Hans/docs/get-started/control-plane-fleet/)启动一个 Hub 和一个 Agent。验收时核对节点版本**和实际输出**，不要只看界面提示。架构和日常运维见[控制面指南](https://arkflow-rs.com/zh-Hans/docs/operate/control-plane/)。

## 参考与社区

- 一条输入→处理→输出的管道，从 [Stream 配置](https://arkflow-rs.com/zh-Hans/docs/build/streams/)看起；需要多输入关联或多路分支，再看 [Job DAG](https://arkflow-rs.com/zh-Hans/docs/build/jobs/)。
- 要测试崩溃后能否重放指定记录，可按[耐久管道教程](https://arkflow-rs.com/zh-Hans/docs/get-started/durable-pipeline/)做一次本地演练。

[参与贡献](https://arkflow-rs.com/zh-Hans/docs/contribute/) · [Apache 2.0 许可证](LICENSE) · [CNCF 云原生全景图条目](https://landscape.cncf.io/?item=app-definition-and-development--streaming-messaging--arkflow)

官网的 **Next** 文档跟随 `main` 分支。使用正式版时，请在版本菜单选择与发布版本对应的文档。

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
- **数据补充** (`lookup` / `text_chunk` / `embedding` / `llm`): 文本分块、查找外部数据、计算向量或调用语言模型。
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

**用户：** Conalog（韩国）。若希望列入此处，可在[谁在使用 ArkFlow？](https://github.com/arkflow-rs/arkflow/issues/252)中介绍你的使用场景。也可以加入 [Discord 社区](https://discord.gg/CwKhzb8pux)讨论。
