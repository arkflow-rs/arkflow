# text-chunking Specification

## Purpose
TBD - created by archiving change ai-native-pipeline-primitives. Update Purpose after archive.
## Requirements
### Requirement: `text_chunk` 处理器契约

`text_chunk` processor SHALL 把输入 batch 的 Utf8 文本列按行切分为多个块并展开为多行输出：对每一行输入产出 `chunk_count` 行（按输入行序、块序），所有输入列（含 `__meta_*`）原样复制到每个块行，并追加 `chunk`（Utf8，块文本）、`chunk_index`（UInt32，0 起）与 `chunk_count`（UInt32，该行总块数）列；列名可经 `chunk_field`/`index_field`/`count_field` 配置。每个块 SHALL 非空且字符数 ≤ `chunk_size`（Unicode 标量值计数，域 1..=100000，缺省 1000）；`chunk_overlap`（域 0..`chunk_size`，缺省 100）控制相邻块重叠字符数。

处理器 SHALL 支持两种策略：

- `fixed`：按字符窗口等长切分，下一块起点回退 `chunk_overlap` 字符，保证每次严格前进且不切断多字节字符；
- `recursive`（缺省）：按 `separators` 列表（缺省 `["\n\n", "\n", "。", ". ", " "]`）优先级递归切分并在 `chunk_size` 内贪心合并；单个片段超限时递归下一级分隔符；分隔符耗尽后按字符窗口硬切；最后应用 `chunk_overlap`。

处理 SHALL 无状态（纯批内转换，返回 `ProcessResult::Single`，沿用输入的 ack 结算）；不缓存跨批状态。输出行数 SHALL 受 `max_chunks_per_row`（域 1..=100000，缺省 1024）约束。

#### Scenario: 长文档切成多块并展开为多行

- **WHEN** 输入 batch 含 1 行 `text` 为 2500 字符、`chunk_size: 1000`、`chunk_overlap: 100`（`fixed`）
- **THEN** 输出恰 3 行，`chunk_index` 为 0/1/2、`chunk_count` 为 3，每块长度 ≤ 1000 且相邻块重叠 100 字符，输入列（含 `__meta_*`）逐行原样复制

#### Scenario: recursive 优先在段落/句子边界切分

- **WHEN** 输入含多个 `\n\n` 段落且每段短于 `chunk_size`
- **THEN** 块边界落在段落之间而不是硬切在词中，每块 ≤ `chunk_size`

#### Scenario: 多字节字符不被切断

- **WHEN** 输入文本含中文字符与 emoji 且长度跨越 `chunk_size` 边界
- **THEN** 所有块均为合法 UTF-8 且拼接语义完整，无字符被截断

#### Scenario: 短文本单块

- **WHEN** 输入文本长度 ≤ `chunk_size`
- **THEN** 该行产出恰 1 行，`chunk_index=0`、`chunk_count=1`

#### Scenario: 空串行被过滤

- **WHEN** 输入某行文本为空串或仅空白且 `trim: true`
- **THEN** 该行不产出任何输出行，其余行正常输出

### Requirement: `text_chunk` 行级错误与 on_error 语义

`text_chunk` SHALL 实现与 `llm` 同构的行级错误协议（`__arkflow_row_error`）：输入为 null 的文本行、或分块数超过 `max_chunks_per_row` 的行，在 `on_error: dlq|drop|error_column` 下 SHALL 标记该行而不产出其块，其余行继续处理，并由内核按策略路由/丢弃/标注；未配置策略或 `on_error: fail` 时 SHALL 返回指明行号与原因的 `Error::Process` 使整批失败。`field` 列缺失或类型不可作为 Utf8 读取 SHALL 属整批配置性失败，任何策略下返回 `Error::Process`。

构建期 SHALL 拒绝：`field` 为空、`chunk_size` 为 0 或超域、`chunk_overlap >= chunk_size`、`strategy` 非 `fixed|recursive`、`max_chunks_per_row` 为 0 或超域。

#### Scenario: null 文本行按行隔离

- **WHEN** batch 含 3 行、第 2 行文本为 null，且 `on_error: dlq`
- **THEN** 第 1、3 行正常分块输出，第 2 行被标记行级错误并路由到 DLQ，不阻断其他行

#### Scenario: 无策略时整批失败

- **WHEN** batch 含 null 文本行且未配置 `on_error`
- **THEN** 返回 `Error::Process`，错误信息含行号，不产出部分结果

#### Scenario: 超单行块数上限

- **WHEN** 某行按配置会产出超过 `max_chunks_per_row` 的块
- **THEN** 在 `on_error: dlq` 下该行标记行级错误；无策略时整批 `Error::Process`

#### Scenario: 配置非法构建期拒绝

- **WHEN** 配置 `chunk_overlap` ≥ `chunk_size` 或 `chunk_size: 0` 或未知 `strategy`
- **THEN** 组件构建返回配置错误，指明字段

### Requirement: `text_chunk` 组件注册与文档体系一致性

`text_chunk` SHALL 以该名称注册 processor builder 与 metadata schema（`components list/show/schema` 可见），归入 `ai-vector` 特性族（默认构建注册，`engine-minimal` 不注册）；SHALL 有带 `components: [text_chunk]` front matter 的文档页（EN + zh-Hans 结构对等）、双 README 组件清单条目、登记进 `example-manifest` 的示例 YAML；生成的组件 inventory 与 config schema SHALL 与注册一致（`ARKFLOW_REGENERATE_DOCS=1` 再生成，门禁全绿）。

#### Scenario: 注册与生成物一致

- **WHEN** 运行 registry 一致性、docs inventory 快照测试与 `pnpm docs:check`
- **THEN** 全部通过，无需手工编辑生成文件

#### Scenario: 特性门控

- **WHEN** 以 `--no-default-features --features engine-minimal` 构建
- **THEN** 不注册 `text_chunk`；默认构建注册 `text_chunk`

