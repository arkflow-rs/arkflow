---
components: [protobuf]
sidebar_label: Protobuf
---

# Protobuf

Protobuf 编解码器（Codec）使用启动时加载的描述符（来自磁盘上的 `.proto` 文件、内联的 `schema_text` 或预编译的 `descriptor_base64`），在二进制 Protobuf 消息与列式 Arrow `RecordBatch` 之间相互转换。解码按配置的 `MessageDescriptor` 解析每个字节负载；编码则执行相反的过程。当输入产生原始 Protobuf（不带 Confluent schema-id 前缀）时使用它。

## 配置

| Field | Type | Required | Default | 描述 |
|-------|------|----------|---------|-------------|
| type | string | yes | — | 固定值 `"protobuf"` |
| message_type | string | yes | — | 完全限定的 Protobuf 消息类型名（包含包名），如 `com.example.User` |
| schema_text | string | 三选一 | — | 内联 `.proto` 源文本，在内存中编译，不访问文件系统，适用于浏览器 Playground 或无共享卷的镜像。优先级最高。 |
| descriptor_base64 | string | 三选一 | — | base64 编码的序列化 `FileDescriptorSet`（prost 二进制编码）。 |
| proto_inputs | array&lt;string&gt; | 三选一 | — | `.proto` 源文件路径列表（原生运行环境）。 |
| proto_includes | array&lt;string&gt; | no | — | 解析 `.proto` 文件时使用的 include 搜索路径 |

解码错误策略是 `codec` 上的引擎级 `on_error` 键——见[死信队列](/zh-Hans/docs/build/dead-letter-queues)。

## 示例

```yaml validate=fragment wrap=input
input:
  type: kafka
  brokers:
    - localhost:9092
  topics:
    - users
  consumer_group: arkflow
  start_from_latest: false
  codec:
    type: protobuf
    message_type: message.Message
    proto_inputs:
      - ./examples/message.proto
```

```yaml validate=fragment wrap=codec
codec:
  type: protobuf
  message_type: message.Message
  schema_text: 'syntax = "proto3"; package message; message Message { int64 id = 1; string name = 2; }'
```

## 说明

- 仅支持 proto3 标量字段：`bool`、`int32`/`sint32`/`sfixed32`、`int64`/`sint64`/`sfixed64`、`uint32`/`fixed32`、`uint64`/`fixed64`、`float`、`double`、`string`、`bytes` 以及 `enum`（映射为 Arrow `Int32`）。
- 不支持嵌套消息、`repeated`、`map`、`oneof` 以及 proto3 的 `optional` 字段；在编码/解码时遇到它们会返回错误。
- 解码使用 descriptor 的完整字段集对单个累积批次进行：每个解码出的字段都是 nullable，消息缺省某字段时该列直接取 `null`（不存在按消息的 schema 合并，也没有跨消息兼容性检查）。
