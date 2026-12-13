## ADDED Requirements

### Requirement: 最小流宽容编译

流配置编译 SHALL 对省略的空结构字段宽容：`StreamConfig.pipeline` 字段缺省时 SHALL 视为空 pipeline（`#[serde(default)]`），`PipelineConfig.processors` 缺省时 SHALL 视为空算子列表（`#[serde(default)]`）——最小合法流（仅 name + source + sink）SHALL 编译通过，SHALL NOT 要求显式写 `pipeline: {processors: []}`（修体检 P2-2）。既有显式写法的编译行为与语义 SHALL 零变化。

#### Scenario: 最小流直过

- **WHEN** 校验仅含 name/source/sink 三段的流配置（无 pipeline 字段）
- **THEN** 编译与校验通过，等效于空 processors 管道；既有显式 pipeline 写法行为不变
