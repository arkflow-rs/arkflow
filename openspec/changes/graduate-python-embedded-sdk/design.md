# 设计：graduate-python-embedded-sdk

## Context

- **现有 SDK（0.7.0 起，实验性）**：`crates/arkflow-py`（PyO3 0.28 + maturin）把 `Pipeline` 草稿拼成与 YAML 等价的 JSON 并交给 `EngineConfig`/`Engine`；公开面在 `crates/arkflow-py/python/arkflow/__init__.py`（重导出 `Pipeline`/`PipelineHandle`/`PyArrowBatch`/`BatchIterator`/四类异常/`run_yaml`）与 `_arkflow.pyi`。
- **Builder 现状**：`src/pipeline.rs:129-226`：`from_iter`/`from_kafka`/`from_http`、`sql`/`map_batches`/`embedding`/`llm`、`to_qdrant`/`to_kafka`/`to_stdout`；配置由 `kwargs_to_config` 透传组件配置，`to_yaml`（:240-275）把草稿导出为可部署 YAML 并拒绝 `from_iter`/无 sink，`run_yaml`（:517-560）跑标准 YAML 并注入 `python_processors`。
- **错误现状**：`src/errors.rs` 以 `type()` 动态创建 `ArkFlowError`→`ConfigError`/`ExecutionError`/`ConnectorError`；`raise()`（:107-128）只传 `error.to_string()`；`classify()`（:92-97）按 `Error` 变体映射异常类。引擎 `Error` 枚举（`crates/arkflow-core/src/lib.rs:89-162`）有 14 个变体（含 `Config`/`Process`/`WindowCapacity`/`Connection`/`Disconnection`/`Timeout`/`RateLimit`/`Authentication`/`InputChannelClosed`/`EOF` 等），无 code 出口。
- **打包/发布现状**：
  - `crates/arkflow-py/Cargo.toml`：`arkflow-plugin` 固定启用 `engine-minimal`、`ai-vector-rustls`、`processors-vrl`；可选 `kafka = ["arkflow-plugin/connectors-kafka"]`（:51）与 `extension-module`（:47）。`pyproject.toml:34-35` 的 `[tool.maturin] features = ["extension-module"]` 未启用 `kafka`。`test_packaging_gate.py:24-40` 断言默认依赖图不含 `rdkafka` 等重量级家族；`:42-59` 断言 `--features kafka` 可解析。
  - `.github/workflows/python-wheel.yml`：仅 `linux` job（ubuntu-24.04，maturin-action，`--interpreter python3.12`，manylinux auto），上传 `wheels-linux`；顶部注释称 macOS 队列被 runner policy 取消（与 `release.yml:77-84` 现用 `macos-15`/`macos-15-intel` 构建 macOS 二进制的现状不符，需按实际可用性复核）。
  - `release.yml`：#1679 后 `wheel` job `uses: ./.github/workflows/python-wheel.yml`（:50-52），`release` job `needs: [verify-tag, build, crates-dry-run, wheel]` 并 `download-artifact` merge-multiple 后上传 `*.tar.gz` `*.whl`（:259-297）——多平台 wheel 只需在 `python-wheel.yml` 增加作业与差异化 artifact 名，上传链路无需改结构。
  - `docs/docs/sdk/python/install-and-wheels.md:16-34`：未上 PyPI；Python 3.9–3.13（wheel 只按单一解释器 3.12 构建）；Linux x86_64 only；macOS 本地构建；Windows 不支持。
- **Wave 1 依赖**：`ai-native-pipeline-primitives`（批准并计划/已实施）新增 `text_chunk` 处理器；Wave 2 实现时若已合入即可绑定 builder 方法（任务中注明依赖）。`iceberg` 输出、`vector_search` 处理器在当前 main 已存在（`connectors-iceberg` feature、`ai-vector` 家族）。

## Goals / Non-Goals

**Goals:**

- 明确「稳定」意味着什么：稳定面清单、兼容政策、`__version__`、去实验标记与文档收敛。
- 机器可读、稳定、可演进的错误码，覆盖引擎错误与 SDK 自身边界错误。
- Builder 覆盖高频链路（Kafka、AI 检索/分块、Iceberg 数据湖）并提供通用逃逸口，全部可 `to_yaml` 毕业。
- 多平台 wheel：Linux x86_64/aarch64 manylinux + macOS arm64；一套 abi3 wheel 覆盖 CPython 3.9–3.13；Kafka 与 Iceberg 特性内置。
- PyPI 可信发布的前置方案与演练（TestPyPI dry-run、twine/安装冒烟），不绕开维护者配置。

**Non-Goals:**

- Windows wheel、macOS x86_64 wheel、PyPI sdist。
- 多流/Job DAG builder、为全组件目录提供 typed 包装。
- 改变执行原语语义、Arrow 互操作/零拷贝、UDF 注入机制。
- 重命名既有 API/异常类；把错误码做成新异常层次。

## Decisions

### D1：稳定 API 面与兼容政策

**稳定面清单**（写入 spec 与 `docs/docs/sdk/python/` 的 Stability 小节）：

- `arkflow.__version__`（新，字符串，等于 wheel 版本 = workspace 版本）；
- `arkflow.Pipeline`：构造 `Pipeline(state_path=None)`；builder 方法（既有 10 个 + D3 新增）；执行原语 `run()`、`take(n)`、`collect(duration)`、`iter_batches(include_meta=False)`、`start_background()`；`to_yaml(path=None)`；
- `arkflow.PipelineHandle`：`metrics()`（字典的已有键语义稳定；可新增键）、`stop()`；
- `arkflow.PyArrowBatch`：`__arrow_c_array__`、`__arrow_c_stream__`；
- `arkflow.BatchIterator`：迭代协议 + `close()`；
- 异常层次 `ArkFlowError`/`ConfigError`/`ExecutionError`/`ConnectorError`（+ D2 的 `code` 属性）与 `arkflow.run_yaml(config, python_processors=None)`。

**非稳定面**（明确排外）：下划线私有符号与 `_arkflow` 内部函数（`_dicts_to_batch` 等）、`repr()` 文本、日志/错误消息的逐字文案、`metrics()` 未来新增键、扩展模块 `.so` 的 ABI 细节。

**兼容政策**：从 v0.8.0 起采用以下约定（ArkFlow workspace 仍是 0.x，SDK 包版本随 workspace）：PATCH 版本只做修复，不对稳定面做破坏性变更；不兼容变更必须出现在 MINOR 版本并在 `CHANGELOG.md` 给出迁移说明（可行时前一版给出弃用告警）；新增能力遵循加法原则；已发布的错误 `code` 不重命名、不删除。

**毕业标记收敛（单点清单）**：
1. `pyproject.toml`：classifier `Development Status :: 3 - Alpha` → `Development Status :: 5 - Production/Stable`；description 去掉 `(EXPERIMENTAL…)`。
2. `python/arkflow/__init__.py`：删除 `warnings.warn(...)`；新增 `__version__` 导出（来自 `_arkflow.__version__`，编译期 `env!("CARGO_PKG_VERSION")`）。
3. `crates/arkflow-py/src/lib.rs` 与 `_arkflow.pyi` 顶部实验注记改为稳定性说明。
4. 文档：`docs/docs/sdk/python/*.md` 9 页 + zh-Hans 8 页（补 overview 镜像或按现有 i18n 规则核对）删除 `:::warning Experimental`，改为 Stability/Versioning 说明；`docs/docs/get-started/python-sdk.md:19` 删除「First import emits an experimental warning — expected」；`limitations.md` 的 `Status and stabilization` 段改写为已毕业 + 兼容政策；`crates/arkflow-py/README.md` 标题与警示改写。
5. `CHANGELOG.md` 0.8.0 段落宣布 SDK 毕业（稳定面、错误码、wheel 平台）；`docs/docs/releases/0.8.0.md`（若按流程新增）包含 SDK 小节。
6. `python-sdk-packaging` 的「explicitly experimental surface」需求 MODIFIED 为稳定发布契约（见 spec delta）。

### D2：结构化 error code 模型

- **单一事实源**：在 `arkflow-core` 为 `Error` 增加 `pub fn code(&self) -> &'static str`，用穷尽 `match` 覆盖全部变体（新增变体编译期强制给码）。映射表（稳定、小写 snake_case）：

| 引擎变体 | code | 异常类 |
| --- | --- | --- |
| `Error::Config` / `Serialization` | `config` / `serialization` | `ConfigError` |
| `Error::Io` | `io` | `ExecutionError` |
| `Error::Read` | `read` | `ExecutionError` |
| `Error::Process` | `process` | `ExecutionError` |
| `Error::WindowCapacity` | `window_capacity` | `ExecutionError` |
| `Error::Connection` | `connection` | `ConnectorError` |
| `Error::Disconnection` | `disconnection` | `ConnectorError` |
| `Error::Authentication` | `authentication` | `ConnectorError` |
| `Error::Timeout` | `timeout` | `ExecutionError` |
| `Error::RateLimit` | `rate_limit` | `ExecutionError` |
| `Error::InputChannelClosed` | `input_channel_closed` | `ExecutionError` |
| `Error::EOF` | `eof` | `ExecutionError` |
| `Error::Unknown` | `unknown` | `ExecutionError` |

（注：`Serialization` 现映射为 `ConfigError`，保持既有 `classify` 行为；`WindowCapacity`/`RateLimit`/`Timeout` 等既有归入 `ExecutionError` 的变体沿用既有异常类，不改变三族分类。）

- **SDK 合成码**（SDK 侧直接构造的错误，异常类保持既有选择）：
  - `invalid_argument`：Python 侧参数不合法（如 `from_iter` 非可迭代、`map_batches` 非可调用、`state_path` 目录不可创建、`set_source`/`set_sink` 的 `kind` 为空等）——`ConfigError`；
  - `reentrant_execution`：在运行中的管线内调用执行原语（`execution.rs:48` 的重入守卫）——`ExecutionError`；
  - `internal_panic`：FFI 边界捕获的 Rust panic（`errors.rs` 的 panic 归一化）——`ExecutionError`。
- **属性机制**：异常类以 `type()` 创建时在类命名空间设 `code = None` 默认值；`errors::raise()` 在实例上 `setattr("code", code)` 后再 `PyErr::from_value`（`args[0]` 与消息文本保持逐字不变）；SDK 合成错误走 `raise_sdk(class, code, message)` 辅助。用户自行构造的异常 `code` 为 `None`。
- **稳定性与演进**：码表在文档（`errors.md` + `docs/docs/reference/error-codes.md`）公开，标注典型恢复动作（瞬时类 `connection`/`disconnection`/`timeout`/`rate_limit` 可重试；`config`/`serialization`/`invalid_argument` 重试无益）。新 code 可增；既有 code 不改名不删除；无法识别的新 code 仍可按基类捕获。
- *为什么用变体级码而不是消息分类/更细子码*：引擎的细分原因（feature 缺失、未知组件名、secret 引用失败等）目前都落在 `Error::Config(String)` 的格式化文案里，从消息提取子码脆弱且会把文案变成隐式 API；变体级码由 Rust 类型系统保证、零歧义、可穷尽测试。更细的子码可作为后续引擎侧结构化改造（把分类信息放进 `Error` 变体）再加法扩展。
- *为什么把 `code()` 放 `arkflow-core`*：引擎错误是唯一来源；SDK、CLI、服务端未来都可复用同一映射（本次只改 SDK 消费面，`arkflow-core` 只加一个纯方法，不触碰任何既有调用方）。

### D3：Builder 扩展与通用逃逸口

- **typed 方法**（参数语义与对应组件一致，`kwargs` 透传组件配置）：
  - `vector_search(**kwargs)` → processor `type: vector_search`（`ai-vector` 家族；配置同 `vector_search` 组件）。
  - `text_chunk(**kwargs)` → processor `type: text_chunk`（依赖 Wave 1 `ai-native-pipeline-primitives` 落地；若实现时该组件尚未合入 main，则在 PR 说明并后置该子项，其余不受影响）。
  - `to_iceberg(**kwargs)` → output `type: iceberg`（配置同 Iceberg 输出组件：`catalog`/`namespace`/`table`/`s3` 等；`exactly_once` 仅在 Kafka 源等有水位线的场景有意义，文档说明）。
- **通用逃逸口**：`set_source(kind, **kwargs)`、`add_processor(kind, **kwargs)`、`set_sink(kind, **kwargs)`——`kind: str` 非空，配置为 `{"type": kind, ...kwargs}`，与既有 typed 方法走同一草稿/校验/`to_yaml` 路径；`set_source`/`set_sink` 保持「后者替换前者」的既有规则，`add_processor` 追加；`kind` 未知或特性未启用时行为与 typed 方法一致（执行时 `ConfigError` 含特性提示）。typed 方法内部委托到同一装配函数，避免两套代码。
- **毕业路径**：所有新方法/通用方法生成的草稿经既有 `to_yaml` 导出（`type: iceberg`/`type: text_chunk`/`type: vector_search` 等），独立二进制与 `arkflow-server` 可直接消费；`run_yaml` 往返不回归（新增 round-trip 测试：构造含 `vector_search`/`text_chunk`/`to_iceberg` 的管线 `to_yaml` → `run_yaml` 校验/加载；`to_iceberg` 导出不与 `from_iter` 组合的合法性由既有规则保持：仅 `from_iter` 源与缺 sink 被拒绝）。
- **稳定边界**：多流配置、Job DAG、分布式 placement 仍不进入 builder（`run_yaml` 为受支持路径），在 stable 文档与 `limitations.md` 写明；不新增 stream/job 构造 API。
- *备选*：只加 typed 方法不加通用口——组件目录几十个，typed 覆盖永远滞后；通用口一次解决并让后续组件零 SDK 改动即可用。拒绝。

### D4：wheel 特性集（Kafka + Iceberg）

- `crates/arkflow-py/Cargo.toml` 新增 `iceberg = ["arkflow-plugin/connectors-iceberg"]`、`abi3-py39 = ["pyo3/abi3-py39"]`，并定义 `wheel = ["extension-module", "kafka", "iceberg", "abi3-py39"]`；`pyproject.toml` 的 `[tool.maturin] features` 改为 `["wheel"]`。
- **依赖图门禁重写**（`tests/test_packaging_gate.py`）：
  - `cargo tree -p arkflow-py --features wheel --locked` SHALL 含 `rdkafka`、`iceberg`（及 `iceberg-catalog-rest`/`iceberg-storage-opendal`），且 SHALL NOT 含 `duckdb`、`ballista`、`hdfs-native-object-store`、`pulsar`、`mongodb`、`openssl-sys`；
  - 默认（无特征）图继续断言排除全部重量级家族（保留「精简构建」路径）；`--features kafka` 可解析断言保留并扩展 `--features iceberg`。
- **构建前置**：vendored `rdkafka-sys`/`sasl2-sys` 在 manylinux 容器内需要 cmake 与 Cyrus SASL 构建工具/头文件（沿用 `release.yml:20-23` 的 `CFLAGS: -std=gnu17` 理由）；在 `python-wheel.yml` 的 manylinux 作业中通过 maturin-action 的 `before-script-linux`（或等价步骤）安装并在 PR 上固化。macOS arm64 用 `brew install cmake` 或确认 runner 预装。
- **体积预算**：spec 的 15–25 MB 目标随特性集扩大而更新——实现 PR 记录实测 wheel 体积为新基线，并设「基线 + 20%」回归上限写入门禁/文档（按平台记录）；不再宣称 15–25 MB。
- *备选*：保留瘦 wheel 并另发 `arkflow-full` 轮子——两个发行名共享同一 import 包名会冲突且 PyPI 用户困惑；单轮子内建是 Python 生态常规做法。拒绝。

### D5：多平台 wheel 与 abi3

- **平台**：Linux x86_64（manylinux，沿用 `ubuntu-24.04`）、Linux aarch64（manylinux，`ubuntu-24.04-arm` 原生 arm runner，与 `release.yml` 二进制矩阵一致）、macOS arm64（`macos-15`）。不做 Windows 与 macOS x86_64（文档写明源码构建）。
- **Python 版本**：启用 PyO3 `abi3-py39`（`arkflow-py` 特性 `abi3-py39 = ["pyo3/abi3-py39"]`，经 `wheel` 特性随 wheel 构建启用，workspace 门禁默认不启用）产出每平台单个 `cp39-abi3` wheel，覆盖 CPython 3.9–3.13；`requires-python >=3.9` 与 classifiers（3.9–3.13）保持。
  - 验证要求：同一 `cp39-abi3` wheel 在 Linux x86_64 上用 Python 3.9、3.12、3.13 各跑一遍完整 pytest（含零 `pyarrow` 环境）；aarch64 与 macOS arm64 在构建解释器外至少再选一个不同 Python 版本做安装+pytest smoke（runner 可得时 3.9 与 3.12/3.13）。
  - *备选*：逐解释器构建 5 个版本的 cp3x wheel（15 个矩阵项）——发布与验证成本线性增长、下载选择复杂；abi3 若在实现中遇到受限 API 阻塞（如某个 PyO3 调用不兼容 limited API），回退逐版本矩阵并把验证结论写进实现 PR。本设计以 abi3 为首选路径。
- **Runner 事实核对**：`python-wheel.yml` 顶部「macOS 队列会被取消」的注释来自早先 runner 策略；`release.yml:77-84` 当前在 `macos-15`/`macos-15-intel` 上构建 macOS 二进制且 v0.7.0 已发布——实施第一步先验证 `macos-15` 作业能否正常调度；若策略仍拦截 macOS 作业，则保留「macOS 本地 `maturin build`」回退并把该事实写回 spec/文档（任务中给出判定与分支）。

### D6：CI 拓扑与发布集成（尊重 #1679 结构）

- 保持 `python-wheel.yml` 为 `workflow_call` + PR 路径过滤（`crates/arkflow-py/**`、workflow 自身）的可复用工作流，不新增 tag 触发的独立发布流程；`release.yml:50-52` 的 `wheel` job 调用它，`release` job 已 `download-artifact(merge-multiple)` 并上传 `*.whl`（:259-297）——新增的每平台 artifact 自动进入 Release 资产。
- `python-wheel.yml` 作业布局：`linux-x86_64`（构建 wheel；pytest 矩阵 3.9/3.12/3.13，其中零 pyarrow 环境至少一项）、`linux-aarch64`（ubuntu-24.04-arm，构建 wheel + pytest smoke）、`macos-arm64`（macos-15，构建 wheel + pytest smoke）；artifact 名 `wheels-linux-x86_64`、`wheels-linux-aarch64`、`wheels-macos-arm64`；保留 `--locked` 构建与既有 `pytest` 行为门禁语义（workspace `cargo test` 只编译该 crate，pytest 是唯一行为门禁）。
- `release.yml` 其余 job 不变；tags 发布 0.8.0 时验证四类资产：二进制归档、wheel（三个平台）、`install.sh`（如 Wave 1 已引入）、校验文件。

### D7：PyPI 发布前置方案

- **前置（仓库维护者/主人侧）**：
  1. 核验 PyPI 项目名 `arkflow` 是否可用并认领/创建项目；若不可用，回退发行名 `arkflow-sdk`（import 名仍为 `arkflow`），需主人拍板。
  2. 配置 PyPI Trusted Publishing：Publisher=GitHub Actions，owner/repo `arkflow-rs/arkflow`，workflow `release.yml`，environment `pypi`；在 GitHub 仓库创建受保护的 `pypi` environment（人工审批规则）。
- **工作流**：
  - `release.yml` 新增 `publish-pypi` job：`needs: [release, wheel]`，仅 `push` `v*` tag 执行，`permissions: {id-token: write}`，`environment: pypi`，下载全部 wheel artifact 后经 `pypa/gh-action-pypi-publish` 发布（不持有任何长期 token）。
  - `workflow_dispatch` 的 TestPyPI 演练：独立 job/或 `publish-pypi` 的参数分支，发布到 `https://test.pypi.org/legacy/`，随后在干净 venv 中 `pip install --index-url https://test.pypi.org/simple/ --extra-index-url https://pypi.org/simple arkflow==<ver>` 并做 import+最小管线冒烟；演练不触发正式发布。
  - 发布前检查：`twine check dist/*.whl`（或等效元数据校验）；发布后校验 `pip install arkflow==<version>` 的 wheel 与 GitHub Release 资产 sha256 一致。
- **开关与失败语义**：在 Trusted Publishing 尚未配置前，`publish-pypi` 不运行（由维护者配置完成后随 0.8.0 发布启用；任务中把「配置完成」标为发布前置，不阻塞 PR 合入）；若配置缺失且 tag 发布运行该 job，按失败显式暴露（不静默跳过已承诺的发布）。

### D8：文档与示例

- 新增/更新（EN + zh-Hans 同变更）：`docs/docs/sdk/python/overview.md`（+ 补 zh-Hans 对应页或按 i18n 规则核对结构）、`install-and-wheels.md`（PyPI 安装首选、平台/Python 矩阵、内建特性 Kafka/Iceberg/AI、体积基线）、`pipeline-builder.md`（新方法 + 通用逃逸口 + 稳定边界）、`errors.md`（异常表 + code 列 + 恢复建议）、`limitations.md`、`execution-lifecycle.md`/`state-and-recovery.md`/`udf-and-arrow.md`/`graduation-to-server.md`（仅去实验警告与校订）、`errors`/`error-codes.md`（SDK 章节给出 code 与异常类对照）、`docs/docs/get-started/python-sdk.md`、`crates/arkflow-py/README.md`、`CHANGELOG.md`。
- 每页保留稳定/版本说明；`pnpm docs:check`、i18n 结构对等与链接门禁全过。

## Risks / Trade-offs

- **abi3 可行性**：PyO3 limited API 与现有扩展（`arrow-pyarrow`、PyCapsule FFI）可能在少数调用上受限；首选 abi3，若验证失败按 D5 回退逐版本矩阵（任务中先做 PoC 验证）。
- **wheel 体积与构建时长**：Kafka（vendored rdkafka/sasl2）+ Iceberg 使 wheel 显著增大、manylinux 构建需要更多系统工具；以体积基线与构建前置任务显式管理，不静默突破旧目标。
- **macOS runner 可用性**：历史 runner policy 曾取消 macOS 作业；若再现，macOS arm64 wheel 无法在 CI 产出——按 D5 的判定分支处理（保留本地构建回退与文档说明），不假装已发布。
- **PyPI 名称/可信发布依赖维护者动作**：`arkflow` 名称可能已被占用；可信发布与 `pypi` environment 需主人/维护者配置。方案把它们列为发布前置而非 PR 内自动完成；名称不可用时回退 `arkflow-sdk` 发行名需拍板。
- **稳定承诺约束演进**：宣布稳定后，builder/异常类签名与错误码的破坏性改动需要 minor bump + 迁移说明；这是毕业的代价，也是本变更明确接受的产品承诺。
- **`text_chunk` 依赖 Wave 1**：若 `ai-native-pipeline-primitives` 的 `text_chunk` 未在 Wave 2 实现前合入，`Pipeline.text_chunk` 子项后置（其余方法不受影响），避免双线耦合阻塞。
- **错误码粒度**：变体级 code 不区分「feature 缺失」与「未知组件」等细因；调用方若需更细粒度，文档给出按消息/场景的处理建议，精确子码留待引擎结构化错误改造。
