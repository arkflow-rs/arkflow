## ADDED Requirements

### Requirement: DLQ 信封 exotic 类型回退

DLQ 信封构建（`row_to_json`）对 arrow-json 写入器不支持的 Arrow 列类型（Duration/Interval 等）SHALL 降级为该列的 Arrow display 格式字符串（兑现既有源码注释声称的回退，修体检 P1-3）——**行级错误隔离 SHALL NOT 被同批 exotic 列类型击穿为 job 级失败**：包含 exotic 列的批 SHALL 正常进 DLQ 信封（该列值为字符串形式），SHALL NOT 传播为链失败。SHALL 补 Duration 与 Interval 列复现单测（既有九个 DLQ 单测全部保留为回归门槛）。DLQ sink 重试预算（尝试次数与退避封顶）SHALL 可配置（缺省维持现值），重试计数 SHALL 暴露至 metrics（修体检 P2-7）。

#### Scenario: Duration 列批正常进 DLQ

- **WHEN** 失败行所在批含 Duration 列，触发 DLQ 路由
- **THEN** DLQ 信封正常构建（Duration 列为 display 字符串）、七列信封其余字段不变、作业继续运行（SHALL NOT 链失败）

#### Scenario: 重试预算可配

- **WHEN** 配置 DLQ sink 重试预算为 5 次
- **THEN** 连续失败按预算 5 次后进入熔断/丢弃语义，重试计数可见于 metrics
