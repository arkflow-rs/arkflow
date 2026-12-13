## ADDED Requirements

### Requirement: SQL 处理器资源边界可配

`sql` 处理器 SHALL 解除资源硬编码并诚实暴露占用：

- `SessionContextPool` SHALL 可配：`pool_size`（缺省 4，向后兼容零行为变化）、`memory_limit_bytes`（DataFusion 内存上限——防大 batch + CROSS JOIN OOM；缺省不限制但文档 SHALL 标注 OOM 风险场景）、可选 `query_timeout`（超时转结构化行错误 SHALL NOT 挂死 worker）；
- 新配置均为可选键（serde default），既有配置文件零影响（component-config-honesty 诚实口径）；
- 池占用 SHALL 暴露 gauge 指标（如 `sql_pool_in_use`）至 metrics 面。

#### Scenario: 内存上限防 OOM

- **WHEN** 配置 memory_limit_bytes 后执行大 batch CROSS JOIN 超限查询
- **THEN** 返回结构化资源超限错误（行级/作业级按既有错误策略），进程 SHALL NOT 因 OOM 挂死；pool gauge 可见占用

#### Scenario: 缺省零变化

- **WHEN** 既有不含新键的 sql 配置编译运行
- **THEN** 行为与升级前一致（pool=4、无限制、无超时）
