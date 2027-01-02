---
sidebar_position: 8
description: 为 ArkFlow 贡献代码与文档——环境、组件模式、文档门禁与评审流程。
---

# 贡献指南

ArkFlow 是 Apache-2.0，欢迎各类贡献：代码、文档、示例与 issue 分诊。本页是地图；权威且被 CI 检查的规则在仓库根目录的 [`AGENTS.md`](https://github.com/arkflow-rs/arkflow/blob/main/AGENTS.md)——第一个 PR 之前先读它。

## 搭建开发环境

要求：Rust ≥ 1.97（`rust-version`）、`protoc` 在 `PATH` 上（CI 需要 protobuf 编译器）、文档/控制台需要 Node + pnpm。然后：

```bash
git clone https://github.com/arkflow-rs/arkflow.git
cd arkflow
cargo build                       # 迭代用 debug 构建——release 是 fat LTO、很慢
cargo test --workspace --all-targets   # CI 跑的就是它
cargo clippy --workspace --all-targets # 收尾前 lint
cargo fmt                              # CI 有 Rustfmt 门禁——提交前先 fmt
```

## 仓库布局

| 路径 | 那里有什么 |
| --- | --- |
| `crates/arkflow-core/` | 引擎抽象 + 统一执行内核（`src/executor/`） |
| `crates/arkflow-plugin/` | 所有组件：`input/`、`output/`、`processor/`、`buffer/`、`codec/`、`wal/` |
| `crates/arkflow/` | 二进制；`main.rs` 里的组件 `init()` 接线 |
| `crates/arkflow-server/` | 控制面（Hub–Agent） |
| `crates/arkflow-wasm/` | 浏览器 wasm 沙盒（独立嵌套 workspace） |
| `docs/` | Docusaurus 站点；`console/` 是独立的 Vite 应用 |
| `openspec/` | 规格驱动的变更流程；`specs/` 是权威记录 |

## 贡献一个组件

每种组件类型（输入、输出、处理器、缓冲、编解码器）都是同一个模式：

1. 在 `arkflow-plugin` 实现 trait + builder trait（`InputBuilder`、`ProcessorBuilder`……）。
2. 在插件的 `init()` 里 `register_*_builder()` 注册，并从 `mod.rs` 里该类型的 `init()` 接线。
3. 注册组件的 schema 元数据——手写 schema 无法漂移于 builder 反序列化的 serde 结构：`metadata_conformance.rs` 在每次 workspace 测试时检查这一点。
4. 在 `examples/` 下加一份示例 YAML，**并**注册进 `docs/reference/example-manifest.json`——示例会在 CI 里穿过真实引擎解析器深度校验。
5. 加带 `components:` front matter 的文档页、两个 README（`README.md` 与 `README_zh.md`）的组件清单条目，schema 变了就再生成清单：

```bash
ARKFLOW_REGENERATE_DOCS=1 cargo test -p arkflow-plugin --test docs_inventory_snapshot
```

第 4–5 步全部有 CI 检查（`pnpm docs:check` 对缺失的清单条目、未注册的示例、坏内链、未分类的 YAML 块都会红）。

## 贡献文档

文档与代码同库、过同一道评审。契约：

- 一页帮读者完成任务、理解行为、或查到精确参考——任务型页在开头写清前置条件。
- 每个 ` ```yaml ` 块都带分类标记（`validate=full`、`validate=fragment wrap=<kind>`、或 `validate=foreign reason="..."`）——片段穿过真实引擎解析器校验，跑不起来的片段是 CI 失败，不是排版问题。
- zh-Hans 树在结构上镜像英文树（front matter、组件归属、逐字节一致的 YAML fence）；译文可以在文字上滞后，但绝不在结构上——locale 之间的链接规则见 [DOCUMENTATION.md](https://github.com/arkflow-rs/arkflow/blob/main/docs/DOCUMENTATION.md)。

```bash
cd docs
pnpm install --frozen-lockfile
pnpm docs:check   # 与 CI 同一道门禁
pnpm build
```

## 提议大型变更

超出单个组件的行为变更走 OpenSpec 流程：带 **Non-goals** 一节的提案、受影响 spec 的 WHEN/THEN 场景，然后实现与归档。`openspec/PLANNING.md` 承载战略上下文；`openspec/specs/` 是权威的行为记录（例如，动 ack/state/recovery 代码之前先读 `input-durability`）。

## Pull Request

- 小而外科胜过大而推测——每一行改动都能追溯到要做的那个变更。
- CI 跑 workspace 测试、clippy、Rustfmt、文档门禁与 wasm 守卫；请求评审前保持分支全绿。
- 改动涉及 ack/state/recovery 时，在 PR 描述里写明覆盖它的 spec 场景。

## 评审归属

- 组件页：组件维护者 + 文档评审人。
- 概念/配置：运行时或 API 维护者。
- 部署/控制面：运维或控制面维护者。
- 发布/版本页：发布维护者。

归属不明时，向被改实现区域的维护者请求评审，并在 PR 里说清预期读者路径。

## 报告问题

一个问题一个 issue，附：可复现的配置（密钥脱敏）、命令行、观察到的与预期的行为、`arkflow --version` 输出。功能请求最好先讲用例——你想交付什么？——实现草图可以随后补。
