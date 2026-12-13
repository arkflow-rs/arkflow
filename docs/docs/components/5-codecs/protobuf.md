---
components: [protobuf]
sidebar_label: Protobuf
---

# Protobuf

The Protobuf codec converts between binary Protobuf messages and columnar Arrow `RecordBatch`es using a descriptor compiled at startup — from `.proto` files on disk, from an inline `schema_text` snippet, or from a pre-compiled `descriptor_base64` blob. Decoding parses each byte payload against the configured `MessageDescriptor`; encoding reverses the process. Use it when an input emits raw Protobuf (no Confluent schema-id prefix).

## Configuration

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| type | string | yes | — | Fixed value `"protobuf"` |
| message_type | string | yes | — | Fully qualified Protobuf message type name (including package), e.g. `com.example.User` |
| schema_text | string | one of the three schema entries | — | Inline `.proto` source text, compiled in memory (no filesystem access — e.g. the browser Playground or an image without shared volumes). Precedence over the other entries. |
| descriptor_base64 | string | one of the three schema entries | — | Base64 of a serialized `FileDescriptorSet` (prost binary encoding), pre-compiled elsewhere. |
| proto_inputs | array&lt;string&gt; | one of the three schema entries | — | List of `.proto` source file paths (native hosts). |
| proto_includes | array&lt;string&gt; | no | — | Include search paths used when parsing `.proto` files |

Exactly one schema entry is required: `schema_text` wins over `descriptor_base64`, which wins over `proto_inputs`.

The decode-error policy is the engine-level `on_error` key on `codec` — see [Dead Letter Queues](/docs/build/dead-letter-queues).

## Examples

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

## Notes

- Only proto3 scalar fields are supported: `bool`, `int32`/`sint32`/`sfixed32`, `int64`/`sint64`/`sfixed64`, `uint32`/`fixed32`, `uint64`/`fixed64`, `float`, `double`, `string`, `bytes`, and `enum` (mapped to Arrow `Int32`).
- Nested messages, `repeated`, `map`, `oneof`, and proto3 `optional` fields are **not** supported; encountering them returns an error during encoding/decoding.
- Decoding uses the descriptor's full field set against a single accumulated batch: every decoded field is nullable, and a message that omits a field simply yields `null` for that column (there is no per-message schema merge or cross-message compatibility check).
- `schema_text` compiles with the pure-Rust protox compiler fully in memory; well-known `google/protobuf/*` imports resolve from the built-in descriptor pool.
