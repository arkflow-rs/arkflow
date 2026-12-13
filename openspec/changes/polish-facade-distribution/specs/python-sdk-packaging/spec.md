## ADDED Requirements

### Requirement: arkflow-py 全链路收口

`crates/arkflow-py` SHALL 完成五项收口（experimental 定位与既有 maturin/feature 口径不变）：

1. **版本同步**：crate 版本号与 workspace 版本一致，CI SHALL 断言（漂移即红）；
2. **wheel 门禁**：`maturin build` 产出 wheel SHALL 进 CI（extension-module optional、wheel 轻量特性集既有口径保持）；
3. **类型提示完整性**：`_arkflow.pyi` SHALL 覆盖全部公开 API（mypy --strict 抽查零缺类型标注）；
4. **报错可读性**：Rust panic SHALL NOT 外泄给 Python 侧——错误 SHALL 转为含根因与修复建议的 Python 异常（如「数据类型不匹配：期望 int8 列，收到 float32——先 cast 再写入」）；
5. **零拷贝端到端示例**：Polars 与 DuckDB 从 Arrow 零拷贝读入的端到端示例 SHALL 跑通并归档输出（归档进 examples 分层结构）。

#### Scenario: 五项验收逐条

- **WHEN** CI 跑 arkflow-py 门禁并按示例复跑零拷贝端到端
- **THEN** 版本断言绿、wheel 产出、pyi 抽查零缺、异常含根因建议、示例输出归档一致
