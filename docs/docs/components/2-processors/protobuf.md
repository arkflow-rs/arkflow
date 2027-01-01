---
components: [arrow_to_protobuf, protobuf_to_arrow]
description: ArkFlow documentation page.
---

# Protobuf

The Protobuf processor converts between Apache Arrow batches and Protocol Buffers messages. It registers two processor types: `arrow_to_protobuf` serializes Arrow columns into Protobuf binary data, and `protobuf_to_arrow` decodes Protobuf binary data into an Arrow batch. The processors compile local `.proto` source files at startup; precompiled binary descriptor sets are not accepted.

## Configuration

Both types share `proto_inputs`, `proto_includes`, and `message_type`. Additional fields apply only to one direction of conversion, as noted below.

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| type | string | yes | — | `arrow_to_protobuf` \| `protobuf_to_arrow` |
| proto_inputs | array&lt;string&gt; | yes | — | Paths to `.proto` source files or directories containing them. |
| proto_includes | array&lt;string&gt; | no | — | Directories to search when resolving Protobuf imports. |
| message_type | string | yes | — | Fully qualified Protobuf message type name (e.g. `example.MyMessage`). |
| value_field | string | no | — | Name of the binary field holding Protobuf data. Applies to `protobuf_to_arrow` only; defaults to the engine default binary value field. |
| fields_to_include | array&lt;string&gt; | no | — | Restrict the columns serialized to Protobuf. Applies to `arrow_to_protobuf` only; when omitted all fields are included. |

## Examples

### Arrow to Protobuf

```yaml validate=fragment wrap=processors
- type: "arrow_to_protobuf"
  proto_inputs: ["./examples/message.proto"]
  message_type: "message.Message"
  fields_to_include:
    - "sensor"
    - "value"
```

### Protobuf to Arrow

```yaml validate=fragment wrap=processors
- type: "protobuf_to_arrow"
  proto_inputs: ["./examples/message.proto"]
  message_type: "message.Message"
```

These two steps can be used together. Only `sensor` and `value` are encoded; the omitted proto3 `timestamp` decodes as `0`. Omit `fields_to_include` to keep all three fields.

## Notes

### Data Type Mapping

Protobuf to Arrow type conversions:

| Protobuf Type | Arrow Type | Notes |
|--------------|------------|--------|
| bool | Boolean | |
| int32, sint32, sfixed32 | Int32 | |
| int64, sint64, sfixed64 | Int64 | |
| uint32, fixed32 | UInt32 | |
| uint64, fixed64 | UInt64 | |
| float | Float32 | |
| double | Float64 | |
| string | Utf8 | |
| bytes | Binary | |
| enum | Int32 | Stored as enum number |
