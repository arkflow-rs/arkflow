---
sidebar_position: 7
description: SDK 错误层级与各类错误的恢复方式。
---

# 错误

:::warning 实验性 — 任何版本都可能出现破坏性变更

请固定版本,并在升级前阅读 changelog。

:::

所有 SDK 错误都派生自 `arkflow.ArkFlowError`:

| 异常 | 抛出时机 | 典型恢复 |
| --- | --- | --- |
| `ConfigError` | 组件配置非法、当前构建缺少特性、`state_path` 不可用、pipeline 缺 source 或 sink、对内存 pipeline 调用 `to_yaml`、dict 摄入推断失败。 | 修正配置或关键字参数;缺 feature 时按指名重建。 |
| `ExecutionError` | 运行/处理失败——捕获的 Rust panic、UDF 异常(附 traceback)、引擎处理错误。 | 查看 traceback;修正 UDF 或数据。解释器不会死。 |
| `ConnectorError` | 连接/认证失败——broker 不可达、凭据错误、TLS 拒绝。 | 瞬时失败用退避重试;持续失败轮换凭据或修复 TLS。 |

```python
import arkflow
from arkflow import ArkFlowError, ConfigError, ConnectorError, ExecutionError

try:
    flow.run()
except ConfigError as error:
    ...   # 配置错误——不要原样重试
except ConnectorError as error:
    ...   # 连接/认证——退避重试或修复 endpoint
except ExecutionError as error:
    ...   # 处理失败——查看内嵌 traceback
except ArkFlowError as error:
    ...   # 兜底新错误类型
```

## 每类错误的来源

- **Builder 调用**会尽可能提前校验;大多数配置错误在第一个执行原语处以
  `ConfigError` 暴露,而不是在构造时。
- **UDF 异常**被捕获并以 `ExecutionError` 重新抛出,附带 Python traceback
  文本;Rust panic 路径变成同一个异常——进程与解释器两种情况下都存活。
- **运行中 pipeline 的连接失败**以 `ConnectorError` 暴露;持久化契约决定下次
  运行重放什么(参见[状态与恢复](/zh-Hans/docs/sdk/python/state-and-recovery))。

## 设计规则

- 引擎错误永远不会杀死 Python 解释器:panic 与 UDF traceback 在边界处捕获。
- 错误消息指名出问题的键、列或 feature;绝不会嵌入从引用解析出的 secret 值。
- 重入(在 pipeline 自己的 UDF 内运行它)是 `ExecutionError`。

## 相关页面

- [故障排查:Python SDK](/zh-Hans/docs/operate/troubleshooting#python-sdk)
- [执行生命周期](/zh-Hans/docs/sdk/python/execution-lifecycle)
- [状态与恢复](/zh-Hans/docs/sdk/python/state-and-recovery)
- [引擎错误码](/zh-Hans/docs/reference/error-codes)
