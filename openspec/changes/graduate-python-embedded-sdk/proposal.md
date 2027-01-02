# 变更提案：graduate-python-embedded-sdk（v0.8.0 Wave 2：arkflow-py 走出实验态）

## Why

`crates/arkflow-py`（`pip install arkflow` 嵌入式 Python SDK）自 0.7.0 起以「实验性」姿态发布（`openspec/specs/python-sdk-packaging` 的「explicitly experimental surface」需求），至今仍缺三块走向稳定可用的东西：

1. **实验态标记遍布全部用户可见面**：`crates/arkflow-py/pyproject.toml:12` `Development Status :: 3 - Alpha` 且 description 标注 `(EXPERIMENTAL…)`；`python/arkflow/__init__.py:48-52` 每次 `import arkflow` 发 experimental warning；`crates/arkflow-py/src/lib.rs:20` 与 `_arkflow.pyi:1-2` 带实验注记；9 页英文文档（`docs/docs/sdk/python/*.md:8`）与 8 页 zh-Hans 镜像（`…/sdk/python/*.md:8`，缺 overview 镜像）、`docs/docs/get-started/python-sdk.md:19` 与 `crates/arkflow-py/README.md:1-4` 全部以「breaking changes may land in any release」开头；`docs/docs/sdk/python/limitations.md:38-41` 写明「Stabilization will be announced in the release notes」——尚无 API 稳定面清单与兼容承诺。
2. **Builder 面覆盖窄且无通用入口**：`crates/arkflow-py/src/pipeline.rs:129-226` 只有 `from_iter`/`from_kafka`/`from_http`、`sql`/`map_batches`/`embedding`/`llm`、`to_qdrant`/`to_kafka`/`to_stdout`；`docs/docs/sdk/python/limitations.md:20-28` 明确承认其余 source/sink 无 builder 方法。高频链路直接缺件：AI 检索没有 `vector_search`、没有流式分块（Wave 1 `ai-native-pipeline-primitives` 的 `text_chunk`）、数据湖没有 Iceberg sink（`docs/docs/components/3-outputs/iceberg.md`、`examples/iceberg_output_example.yaml`）；用户想用任何其它组件只能整段 `run_yaml`，无法与 builder 混用。
3. **错误没有机器可读的稳定 code**：`crates/arkflow-py/src/errors.rs:20-26,92-97` 仅三个异常类（`ConfigError`/`ExecutionError`/`ConnectorError`），构造时只传 `error.to_string()`；引擎 `Error` 枚举（`crates/arkflow-core/src/lib.rs:89-162`）已区分 `Config`/`Connection`/`Disconnection`/`Timeout`/`RateLimit`/`Authentication`/`WindowCapacity`/`InputChannelClosed` 等变体，却没有任何稳定 code 出口；`docs/docs/reference/error-codes.md` 的「Python SDK error families」也只有异常类表。调用方只能按异常类 + 消息字符串分支。
4. **分发只有 Linux x86_64 + Python 3.12，且不在 PyPI**：`.github/workflows/python-wheel.yml:20-56` 只有一个 `linux` 作业（`ubuntu-24.04`、manylinux auto、`--interpreter python3.12`）；`docs/docs/sdk/python/install-and-wheels.md:16-34` 写明「The SDK is not published on PyPI yet」、支持矩阵仅 Linux x86_64、macOS 需本地 `maturin build`、Windows 不支持。而 `release.yml` 的 `release` 作业已统一下载全部产物并附加 `*.whl`（`:259-297`），`#1679` 已把 wheel 作业改为 `workflow_call`（`release.yml:50-52`），且 macOS 二进制现在在 `macos-15`/`macos-15-intel` 上构建（`release.yml:77-84`）——`python-wheel.yml:3-7` 顶部「macOS 队列会被 runner policy 取消」的注释与当前发布事实不符，需要按实际 runner 可用性复核。
5. **wheel 特性集与产品承诺脱节**：`[tool.maturin] features = ["extension-module"]`（`pyproject.toml:34-35`）未启用 `kafka`（`crates/arkflow-py/Cargo.toml:51` 有 `kafka` feature 但不进 wheel），已发布 wheel 上 `from_kafka`/`to_kafka` 会报 feature 缺失（`docs/docs/sdk/python/install-and-wheels.md:45-49` 的示例）；没有 `iceberg` feature；`crates/arkflow-py/tests/test_packaging_gate.py:24-40` 还把 `rdkafka` 列为「默认 wheel 依赖图禁止项」。要让 Builder 的 Kafka/AI/Iceberg 链路真正可用，必须同步改 wheel 特性集、打包门禁与构建前置。

本变更分两条清晰阶段推进：**阶段 A「API 稳定面与错误模型」**（稳定契约、错误码、builder 扩展与 `to_yaml` 毕业路径）；**阶段 B「多平台 wheel 与发布前置」**（Kafka/Iceberg 特性进 wheel、Linux x86_64/aarch64 + macOS arm64 多平台、abi3 主流 Python 版本、PyPI 可信发布前置）。

## What Changes

- **阶段 A：稳定 API 面、兼容承诺与 `__version__`**
  - 冻结稳定 API 面清单（写入 `python-embedded-sdk` spec 与文档）：`arkflow.__version__`（新增）；`Pipeline`（构造 `state_path`、既有 10 个 builder 方法 + 本变更新增方法、执行原语 `run`/`take`/`collect`/`iter_batches`/`start_background`、`to_yaml`）；`PipelineHandle`（`metrics`/`stop`）；`PyArrowBatch`（`__arrow_c_array__`/`__arrow_c_stream__`）；`BatchIterator`（迭代/`close`）；异常层次 `ArkFlowError`/`ConfigError`/`ExecutionError`/`ConnectorError`；`run_yaml`。明确非稳定面：`_arkflow` 内部函数（`_dicts_to_batch` 等）、`repr` 文本、`metrics()` 字典的未来新增键（既有键语义稳定）。
  - 兼容政策：自 v0.8.0 起稳定面在 patch 版本不做破坏性变更；不兼容变更必须 minor bump + CHANGELOG 迁移说明（可行时先给一版弃用告警）；新增能力遵循加法原则。
  - 去实验态收敛：`pyproject.toml` classifier 改 `Development Status :: 5 - Production/Stable`、description 去掉 `(EXPERIMENTAL…)`；删除 `import arkflow` 的 experimental warning；删除 9 页 EN + 8 页 zh-Hans 文档的 `:::warning Experimental`、`get-started/python-sdk.md:19` 的「experimental warning」提示与 README/`lib.rs`/`.pyi` 实验注记，替换为稳定的版本/兼容说明；`python-sdk-packaging` 的「explicitly experimental surface」需求 MODIFIED 为稳定发布契约；CHANGELOG/release notes 发布毕业公告。
  - `arkflow.__version__`：字符串常量，等于安装包版本（与 workspace 版本同步）。
- **阶段 A：结构化 error code**
  - 引擎侧新增 `arkflow_core::Error::code(&self) -> &'static str`（穷尽 `match`，新增变体必须给出 code；`arkflow-core` 为单一事实源）；SDK 侧为每个异常实例附加只读/可读 `code: str` 属性（构造时设置，`args` 与消息文本不变）：引擎码由 `Error::code()` 透传，SDK 合成码覆盖 Python 侧校验/执行边界问题。码表（稳定、加法扩展）：`io`、`serialization`、`config`、`read`、`process`、`window_capacity`、`connection`、`disconnection`、`timeout`、`eof`、`authentication`、`rate_limit`、`input_channel_closed`、`unknown`；SDK 合成：`invalid_argument`、`reentrant_execution`、`internal_panic`。已发布的 code 不重命名/不删除；新 code 可增；文档（`errors.md`、`error-codes.md`）给出码表、异常类对应与典型恢复动作（如瞬时类 `connection`/`disconnection`/`timeout`/`rate_limit` 可重试）。
- **阶段 A：Builder 扩展与通用逃逸口（含 `to_yaml` 毕业路径）**
  - 新增 typed 方法：`vector_search(**kwargs)`（AI 检索）、`text_chunk(**kwargs)`（流式分块；依赖 Wave 1 `ai-native-pipeline-primitives` 的 `text_chunk` 组件，若实现时未合入则该子项后置并在 PR 说明）、`to_iceberg(**kwargs)`（Iceberg 数据湖 sink，参数同 `iceberg` 输出组件）。
  - 新增通用逃逸口：`set_source(kind, **kwargs)`、`add_processor(kind, **kwargs)`、`set_sink(kind, **kwargs)`——把任意组件目录内的 `kind` + 配置直接编入草稿（与既有方法同一套校验/报错/`to_yaml` 路径），使 SDK 不再因某个组件没有 typed 包装而阻塞。
  - 所有新增方法 SHALL 支持 `to_yaml` 导出（导出标准 `type: <kind>` 配置，可被独立二进制/`arkflow-server` 消费）与 `run_yaml` 往返；`from_iter` 与无 sink 仍被 `to_yaml` 拒绝；多流配置与 Job DAG 仍以 `run_yaml` 为受支持路径（写入稳定边界，不扩 builder）。
- **阶段 B：wheel 特性集（Kafka + Iceberg 进 wheel）**
  - `arkflow-py` 新增 `iceberg = ["arkflow-plugin/connectors-iceberg"]`、`abi3-py39 = ["pyo3/abi3-py39"]` feature 与 `wheel = ["extension-module", "kafka", "iceberg", "abi3-py39"]` 组合 feature；`pyproject.toml [tool.maturin] features = ["wheel"]`。
  - 重写打包门禁测试：wheel 特性图（`cargo tree -p arkflow-py --features wheel --locked`）SHALL 含 `rdkafka` 与 iceberg 依赖，且仍排除 `duckdb`、`ballista`、`hdfs-native-object-store`、`pulsar`、`mongodb`、`openssl-sys`；默认（无特征）图保持精简；记录新的 wheel 体积基线（15–25 MB 目标按实测更新为新的诚实预算）。
  - 处理 manylinux 容器内 vendored rdkafka/sasl2 的构建前置（cmake、Cyrus SASL 构建工具等）并在 CI 固化；macOS/arm64 构建同法验证。
- **阶段 B：多平台 wheel 与主流 Python 版本**
  - 平台：Linux x86_64（manylinux）、Linux aarch64（manylinux，`ubuntu-24.04-arm`）、macOS arm64（`macos-15`）；采用 PyO3 `abi3-py39` 产出每平台一个 `cp39-abi3` wheel 覆盖 CPython 3.9–3.13（若 abi3 验证受阻则回退逐版本多 wheel 矩阵，结论记入实现 PR）；`requires-python >=3.9` 与 classifiers 保持 3.9–3.13。
  - `python-wheel.yml` 扩展为多平台作业（artifact 名区分 `wheels-linux-x86_64`/`wheels-linux-aarch64`/`wheels-macos-arm64`），保持 `workflow_call` 结构以便 `release.yml` 的 `release` 作业统一下载并附加全部 `*.whl`（不新增 tag 直发流程，避免与 #1679 冲突）；PR 触发仍按既有路径过滤，pytest 在 wheel 安装后的干净环境运行（含零 `pyarrow` 环境与 Python 3.9/3.12/3.13 矩阵），并移除过时的「macOS deferred」注释（改为基于当前 runner 可用性）。
- **阶段 B：PyPI 发布前置方案**
  - 仓库维护者侧配置：核验 PyPI 项目名 `arkflow` 可用性并建立 Trusted Publishing（GitHub `arkflow-rs/arkflow` + `pypi` environment）；`release.yml` 新增 tag 触发的 `publish-pypi` job（`id-token: write`、`environment: pypi` 保护规则、`pypa/gh-action-pypi-publish`，使用已下载的 wheel 产物；仅在维护者完成配置后生效）与 `workflow_dispatch` 的 TestPyPI 演练 job（发布到 TestPyPI 并从 TestPyPI 干净 venv 安装冒烟）；发布前 `twine check` 与安装冒烟；发布后校验 `pip install arkflow==<version>` 可与 GitHub Release 资产一致。
- **文档**：上述所有页面更新（EN + zh-Hans 同变更交付）；`install-and-wheels.md` 重写安装（PyPI 首选、平台/Python 矩阵、内建特性说明）；`pipeline-builder.md` 新方法表与通用方法；`errors.md` 码表；`limitations.md` 移除实验条目并更新剩余边界；`error-codes.md` 增补 SDK code 列；`README`/`CHANGELOG`（0.8.0 毕业公告）；docs-check 与 i18n 结构门禁全过。

## Capabilities

### New Capabilities

（无新能力域；扩展现有 `python-embedded-sdk` 与 `python-sdk-packaging`。）

### Modified Capabilities

- `python-embedded-sdk`: ADDED「稳定 API 面与兼容承诺」——稳定面清单、`__version__`、SemVer/弃用政策、非稳定面边界；ADDED「结构化 error code」——`.code` 属性、引擎 `Error::code()` 单一映射、SDK 合成码、码表稳定性；ADDED「Builder 扩展与通用逃逸口」——`vector_search`/`text_chunk`/`to_iceberg`、`set_source`/`add_processor`/`set_sink`、`to_yaml` 导出与 `run_yaml` 往返。
- `python-sdk-packaging`: MODIFIED「实验性发布面」→「稳定发布契约与毕业标记」；MODIFIED「轻量 wheel 特性集」→「含 Kafka 与 Iceberg 的 wheel 特性集与更新后的体积基线/排除门禁」；MODIFIED「CI 构建与附加 Python wheels」→「Linux x86_64/aarch64 + macOS arm64 多平台、abi3 覆盖 3.9–3.13、PyPI 可信发布前置」。

## Impact

- **代码**：`crates/arkflow-core/src/lib.rs`（`Error::code()` 及其单测，穷尽 match）；`crates/arkflow-py/src/errors.rs`（`.code` 属性、SDK 合成码、raise 路径）；`crates/arkflow-py/src/pipeline.rs`（新 builder 方法、通用逃逸口、`__version__`）；`crates/arkflow-py/src/lib.rs`（导出 `__version__`）；`crates/arkflow-py/python/arkflow/__init__.py`（去 warning、`__version__`、导出）；`crates/arkflow-py/python/arkflow/_arkflow.pyi`（新方法/错误 `code`/`__version__` 存根）；`crates/arkflow-py/Cargo.toml`（`iceberg`、`wheel`、`abi3-py39` 特性）；`crates/arkflow-py/pyproject.toml`（classifier、description、`features = ["wheel"]`）；`crates/arkflow-py/tests/`（新方法与错误码测试、打包门禁重写、跨 Python 版本矩阵脚本）。
- **CI / 发布**：`.github/workflows/python-wheel.yml`（多平台作业 + abi3 + 多 Python 测试矩阵 + 构建前置）；`.github/workflows/release.yml`（多平台 wheel 产物沿用统一上传；新增 `publish-pypi` 与 TestPyPI 演练作业）；`ci/release/check-version.py` 不变（wheel 版本随 workspace 版本）。
- **依赖**：无新第三方 crate（`iceberg`/`rdkafka` 已在 workspace 依赖树内，只是把既有 feature 纳入 wheel）；`pyo3` 增加 `abi3-py39` 特性（同一 crate）。
- **文档**：`docs/docs/sdk/python/*.md` 9 页 + zh-Hans、`docs/docs/get-started/python-sdk.md`（+ zh-Hans）、`docs/docs/reference/error-codes.md`、`docs/docs/reference/known-limitations.md` 的 Python SDK 行、`docs/docs/about/roadmap.md`、`crates/arkflow-py/README.md`、`CHANGELOG.md`、`README.md`/`README_zh.md`（如提及）。
- **明确不做（Non-goals）**：
  - 不做 Windows wheel（发布矩阵无 Windows runner；文档保持「从源码构建」）；不做 macOS x86_64 wheel（仅 macOS arm64，Intel 用户源码构建）。
  - 不发布 sdist 到 PyPI（PyPI 只发布 wheel；源码构建仍按仓库文档）。
  - 不把多流配置、Job DAG、分布式部署纳入 builder（`run_yaml` 保持受支持路径）；不为每个组件目录写 typed 包装（通用逃逸口覆盖）；不改变 `take`/`collect`/`iter_batches` 的采样语义与 `run()` 的交付语义。
  - 不改变 Arrow PyCapsule 互操作、零拷贝与零 `pyarrow` 要求；不改 `run_yaml` 注入机制。
  - 不重命名/不删除既有稳定 API 与异常类；不为错误码引入新的异常层次（`code` 是附加属性，异常类保持三族）。
  - 不改变 `python` UDF processor 的 YAML 契约；不把 `arkflow-py` 内置组件接入二进制注册表。
  - 不调整 `text_chunk`/`vector_search`/`iceberg` 组件自身的语义与配置（仅暴露 builder 入口）；`text_chunk` 依赖 Wave 1 实施落地，未落地时该 builder 子项后置。
