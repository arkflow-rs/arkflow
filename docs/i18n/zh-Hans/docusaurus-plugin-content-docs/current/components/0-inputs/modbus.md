---
components: [modbus]
sidebar_label: Modbus
---

# Modbus

Modbus 输入（Input）轮询 Modbus TCP 设备，支持四种寄存器类型：coils（线圈）、discrete_inputs（离散输入）、holding_registers（保持寄存器）和 input_registers（输入寄存器）。

## 配置

| Field | Type | Required | Default | 描述 |
|-------|------|----------|---------|-------------|
| type | string | yes | — | 常量值 `"modbus"` |
| addr | string | yes | — | Modbus TCP 服务器地址，格式为 `ip:port`——按套接字地址解析，**不接受 DNS 主机名**（如 `192.168.1.10:502`，而非 `mydevice.local:502`） |
| slave_id | integer | yes | — | Modbus 从站 ID |
| points | array&lt;object&gt; | yes | — | 每次轮询读取的数据点列表，见下表 |
| interval | duration | yes | — | 每次成功读取结束后，到下一次开始读取的等待时间，如 `1s`、`500ms`。首次读取不需要等待这个间隔。 |

### points[]

| Field | Type | Required | 描述 |
|-------|------|----------|-------------|
| type | string | yes | 寄存器类型： `coils` / `discrete_inputs` / `holding_registers` / `input_registers` |
| name | string | yes | 数据点名称，用作输出字段名 |
| address | integer | yes | 起始寄存器地址 |
| quantity | integer | yes | 连续读取的数量：线圈、离散输入按位计数；保持寄存器、输入寄存器按 16 位寄存器计数。 |

## 示例

```yaml validate=fragment wrap=input
input:
  type: "modbus"
  addr: "192.168.1.100:502"
  slave_id: 1
  interval: "1s"
  points:
    - type: "holding_registers"
      name: "temperature"
      address: 100
      quantity: 2
    - type: "coils"
      name: "status_flags"
      address: 200
      quantity: 2
```
