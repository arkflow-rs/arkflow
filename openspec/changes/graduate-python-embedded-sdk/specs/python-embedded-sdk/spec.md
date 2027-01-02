## ADDED Requirements

### Requirement: 稳定 API 面与兼容承诺

从发布版本 v0.8.0 起，Python SDK SHALL 提供明确的稳定 API 面清单与兼容政策：

- **稳定面**：`arkflow.__version__`（字符串，等于安装的 wheel 版本，亦即 workspace 版本）；`arkflow.Pipeline`（构造 `state_path=None`、D3 所列全部 builder 方法、执行原语 `run`/`take`/`collect`/`iter_batches`/`start_background`、`to_yaml`）；`arkflow.PipelineHandle`（`metrics()` 的既有键语义、`stop()`）；`arkflow.PyArrowBatch`（`__arrow_c_array__`/`__arrow_c_stream__`）；`arkflow.BatchIterator`（迭代协议与 `close()`）；异常层次 `ArkFlowError`/`ConfigError`/`ExecutionError`/`ConnectorError`；`arkflow.run_yaml(config, python_processors=None)`。
- **非稳定面**：以下划线开头的私有符号与 `_arkflow` 内部函数、`repr` 文本、日志与错误消息的逐字文案、`metrics()` 返回字典的未来新增键（既有键语义稳定）、扩展模块的 ABI 细节。
- **兼容政策**：稳定面在 patch 版本 SHALL NOT 发生破坏性变更；不兼容变更 SHALL 仅出现在 minor 版本并在 `CHANGELOG.md` 提供迁移说明（可行时在上一版本给出弃用告警）；新增能力遵循加法原则；已发布的错误 `code` SHALL NOT 重命名或删除。SDK 包版本 SHALL 跟随 workspace 版本。
- **毕业标记收敛**：Python 包 classifier SHALL 为 `Development Status :: 5 - Production/Stable`（不再是 Alpha/experimental），description 与 README/`lib.rs`/`.pyi` 不再标注 EXPERIMENTAL；`import arkflow` SHALL NOT 发出实验性 warning；`docs/docs/sdk/python/` 全部页面（EN + zh-Hans）不再有实验性告警，改为稳定性/版本说明；`CHANGELOG.md` 的 0.8.0 段落宣布毕业。

#### Scenario: 版本属性可用

- **WHEN** 执行 `import arkflow; arkflow.__version__`
- **THEN** 返回与 `importlib.metadata.version("arkflow")` 相同的版本字符串

#### Scenario: 导入不再告警

- **WHEN** 在全新解释器中 `import arkflow` 且不抑制 warning
- **THEN** 不产生 experimental/breaking-changes 警告

#### Scenario: wheel 元数据为稳定分类

- **WHEN** 检查构建出的 wheel 元数据
- **THEN** classifier 含 `Development Status :: 5 - Production/Stable` 且不含 Alpha；description 不含 `EXPERIMENTAL`

#### Scenario: 文档无实验告警

- **WHEN** 打开任一 `sdk/python` 文档页（EN 或 zh-Hans）
- **THEN** 页面不以 Experimental 告警开头，且包含稳定性/版本政策说明

### Requirement: 结构化 error code

SDK 抛出的每个异常实例 SHALL 带有稳定字符串属性 `code`（`str`）；`arkflow_core::Error` SHALL 提供 `code(&self) -> &'static str` 作为引擎错误码的单一事实源（穷尽 `match`，新增 `Error` 变体必须映射到 code）。异常类与既有映射保持不变（`Config`/`Serialization` → `ConfigError`；`Connection`/`Disconnection`/`Authentication` → `ConnectorError`；其余 → `ExecutionError`），消息文本与 `args[0]` 逐字不变；`code` 为附加属性。

稳定 code 集合：引擎码 `io`、`serialization`、`config`、`read`、`process`、`window_capacity`、`connection`、`disconnection`、`timeout`、`eof`、`authentication`、`rate_limit`、`input_channel_closed`、`unknown`；SDK 合成码 `invalid_argument`（Python 侧参数/调用形态不合法，如非可迭代、非可调用、空 `kind`、不可创建的 `state_path`）、`reentrant_execution`（运行中的管线内调用执行原语）、`internal_panic`（FFI 边界捕获的 Rust panic）。已发布 code SHALL NOT 重命名或删除；新 code 可加法扩展；用户自行构造的异常实例 `code` 为 `None`。文档（`docs/docs/sdk/python/errors.md` 与 `docs/docs/reference/error-codes.md`）SHALL 给出 code 表、异常类对照与恢复建议（瞬时类可重试、配置/参数类不可重试）。

#### Scenario: 引擎变体映射到 code

- **WHEN** 管线配置缺失特性（如 `from_kafka` 在无 kafka 特性的构建上）触发 `Error::Config`
- **THEN** 抛出 `ConfigError` 且 `error.code == "config"`

#### Scenario: 瞬时类连接错误可区分

- **WHEN** 运行中断连触发 `Error::Disconnection`，或限流触发 `Error::RateLimit`
- **THEN** 分别抛出 `ConnectorError`（`code == "disconnection"`）与 `ExecutionError`（`code == "rate_limit"`），调用方可按 code 区分

#### Scenario: SDK 合成码

- **WHEN** `from_iter(123)` 被调用、或在运行中的管线内调用执行原语、或 Rust panic 穿过边界
- **THEN** 分别得到 `code == "invalid_argument"`（`ConfigError`）、`code == "reentrant_execution"`（`ExecutionError`）、`code == "internal_panic"`（`ExecutionError`）

#### Scenario: 用户构造异常无 code

- **WHEN** 用户直接执行 `arkflow.ConfigError("x")`
- **THEN** 不报错且其 `code` 属性为 `None`

#### Scenario: 引擎错误码穷尽

- **WHEN** 运行 `arkflow-core` 错误码单测
- **THEN** 每个 `Error` 变体都映射到上表中的一个稳定 code；新增变体未映射会编译失败

### Requirement: Builder 扩展与通用逃逸口

`arkflow.Pipeline` SHALL 新增以下 builder 方法，参数语义与对应组件配置一致（关键字参数透传组件配置，同既有方法）：

- `vector_search(**kwargs)`：追加 `vector_search` 处理器（AI 检索）；
- `text_chunk(**kwargs)`：追加 `text_chunk` 处理器（流式文本分块，组件由 `ai-native-pipeline-primitives` 提供）；
- `to_iceberg(**kwargs)`：设置 `iceberg` 输出（Iceberg 数据湖 sink）；
- 通用逃逸口 `set_source(kind, **kwargs)`、`add_processor(kind, **kwargs)`、`set_sink(kind, **kwargs)`：`kind` 为非空字符串，配置装配为 `{"type": kind, ...kwargs}`；`set_source`/`set_sink` 沿用「后者替换前者」规则，`add_processor` 追加；`kind` 为空 SHALL 抛 `ConfigError`（`code == "invalid_argument"`）；未知或当前构建未启用的 `kind` 在执行时按既有组件校验返回 `ConfigError`（含特性提示）。

全部新方法（typed 与通用）SHALL 与既有方法共享同一草稿、校验与 `to_yaml` 导出路径：`to_yaml` 导出的 YAML 含对应 `type` 的标准配置，可被独立二进制与 `arkflow-server` 校验/消费；`from_iter` 源与无 sink 的管线仍被 `to_yaml` 拒绝；`run_yaml` 往返（导出→加载/执行）不回归。多流配置与 Job DAG SHALL NOT 进入 builder（`run_yaml` 保持受支持路径并在文档写明）。

#### Scenario: 新 typed 方法导出 YAML

- **WHEN** 构造 `Pipeline().from_kafka(...).text_chunk(field="text", chunk_size=800).embedding(...).vector_search(url="http://q:6333", collection="docs").to_iceberg(catalog={...}, namespace="ns", table="t")` 并调用 `to_yaml()`
- **THEN** 导出的 YAML 的 processors 含 `text_chunk`/`embedding`/`vector_search` 类型配置，output 为 `type: iceberg`，且通过引擎 `--validate`

#### Scenario: 通用逃逸口覆盖任意组件

- **WHEN** 使用 `set_source("http", ...)`、`add_processor("sql", query="...")`、`set_sink("stdout", codec={"type": "json"})`
- **THEN** 生成的草稿与对应 typed 方法等价，`to_yaml()` 正常导出

#### Scenario: 通用逃逸口校验

- **WHEN** 调用 `set_source("", ...)` 或 `add_processor("no_such_component")` 并执行
- **THEN** 前者抛 `ConfigError`（`code == "invalid_argument"`）；后者在执行时抛 `ConfigError`（`code == "config"`）并给出组件/特性提示

#### Scenario: 导出规则不变

- **WHEN** 对含 `from_iter` 的管线或缺少 sink 的管线调用 `to_yaml()`
- **THEN** 仍抛 `ConfigError`，不产生文件
