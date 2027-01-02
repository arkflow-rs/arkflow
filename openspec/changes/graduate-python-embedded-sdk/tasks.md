# Tasks：graduate-python-embedded-sdk

## Phase 0：前置核对

- [ ] 0.1 基于最新 origin/main 开工；核对 `crates/arkflow-py`（`pipeline.rs`/`errors.rs`/`lib.rs`/`__init__.py`/`_arkflow.pyi`/`pyproject.toml`/`Cargo.toml`）、`python-wheel.yml`、`release.yml`（#1679 后的 `wheel` job 与 `release` 上传）、`docs/docs/sdk/python/*` 与 zh-Hans 镜像、`test_packaging_gate.py` 现状
- [ ] 0.2 依赖与可行性前置：确认 Wave 1 `ai-native-pipeline-primitives` 的 `text_chunk`/`vector_search` 组件与 `connectors-iceberg`/`connectors-kafka` 在当前 main 的状态；确认 PyO3 `abi3-py39` 与现有 `arrow-pyarrow`/PyCapsule 代码的兼容性（最小 PoC 编译 + import + take 冒烟）
- [ ] 0.3 验证 `macos-15` runner 能否正常调度 wheel 作业（判定分支：可用→纳入 CI；仍被取消→保留本地构建回退并在文档/spec 说明）；核对 PyPI `arkflow` 项目名可用性（不可用则提请主人拍板回退发行名）

## Phase 1（阶段 A）：稳定 API 面、`__version__` 与去实验标记

- [ ] 1.1 `_arkflow`/`arkflow.__version__`：原生模块导出 `__version__`（`env!("CARGO_PKG_VERSION")`），`__init__.py` 重导出；`.pyi` 补 `__version__: str`
- [ ] 1.2 `pyproject.toml`：classifier 改 `Development Status :: 5 - Production/Stable`、description 去 `(EXPERIMENTAL…)`；`python/arkflow/__init__.py` 删除 import warning；`crates/arkflow-py/src/lib.rs` 与 `_arkflow.pyi` 顶部实验注记改为稳定性说明；`crates/arkflow-py/README.md` 更新
- [ ] 1.3 稳定面清单落地文档（`docs/docs/sdk/python/` 的 Stability/Versioning 小节与 `limitations.md`「Status and stabilization」改写），明确非稳定面；`CHANGELOG.md` 0.8.0 段落加入 SDK 毕业公告（稳定面、错误码、平台矩阵）
- [ ] 1.4 测试：`import arkflow` 不再发 warning；`__version__` 等于包版本；既有 pytest 全过

## Phase 2（阶段 A）：结构化 error code

- [ ] 2.1 `crates/arkflow-core/src/lib.rs`：`Error::code(&self) -> &'static str` 穷尽 match（`io`/`serialization`/`config`/`read`/`process`/`window_capacity`/`connection`/`disconnection`/`timeout`/`eof`/`authentication`/`rate_limit`/`input_channel_closed`/`unknown`）；`arkflow-core` 单测覆盖每个变体
- [ ] 2.2 `crates/arkflow-py/src/errors.rs`：异常类命名空间 `code = None` 默认；`raise()` 实例设置 `code`（引擎 `Error::code()` 透传）；新增 `raise_sdk(class, code, message)` 辅助；执行重入守卫/panic 归一化/参数校验等 SDK 合成错误接入 `reentrant_execution`/`internal_panic`/`invalid_argument`；`args[0]` 与消息文本保持不变
- [ ] 2.3 `_arkflow.pyi`：异常类补 `code: Optional[str]`；pytest：各异常类触发场景断言 `code`（config/process/connection/timeout/rate_limit/invalid_argument/reentrant_execution/internal_panic 等）、用户自构异常 `code is None`、既有按异常类捕获的测试不回归
- [ ] 2.4 `docs/docs/sdk/python/errors.md` 与 `docs/docs/reference/error-codes.md`：异常表增补 `code`、码表与恢复建议（瞬时类可重试 / 配置类不可重试）

## Phase 3（阶段 A）：Builder 扩展与通用逃逸口（含 `to_yaml` 毕业路径）

- [ ] 3.1 `pipeline.rs`：新增 typed 方法 `vector_search(**kwargs)`、`to_iceberg(**kwargs)`、`text_chunk(**kwargs)`（若 Wave 1 `text_chunk` 尚未合入 main，则本子项在 PR 说明后置，其余不受影响）
- [ ] 3.2 通用逃逸口 `set_source(kind, **kwargs)`、`add_processor(kind, **kwargs)`、`set_sink(kind, **kwargs)`：`kind` 非空校验；配置 `{"type": kind, ...kwargs}`；与 typed 方法共用装配函数；替换/追加规则与既有方法一致（`set_source`/`set_sink` 后者替换，`add_processor` 追加）
- [ ] 3.3 `to_yaml` 毕业覆盖：新方法与通用方法导出的 YAML 可被引擎 `--validate`/`run_yaml` 接受；`from_iter` 与无 sink 仍被拒绝；`run_yaml` 往返测试（含 `vector_search`/`text_chunk`/`to_iceberg` 静态校验；`iceberg` 配置不要求真实 catalog 即可通过 `--validate`）
- [ ] 3.4 `_arkflow.pyi` 补新方法签名；pytest：每个新方法/通用方法的草稿装配与导出的 YAML 断言、未知 `kind` 在运行时得到带 feature 提示的 `ConfigError`、`kind` 为空得 `invalid_argument`

## Phase 4（阶段 B）：wheel 特性集（Kafka + Iceberg）与打包门禁

- [ ] 4.1 `crates/arkflow-py/Cargo.toml`：新增 `iceberg = ["arkflow-plugin/connectors-iceberg"]`、`abi3-py39 = ["pyo3/abi3-py39"]`、`wheel = ["extension-module", "kafka", "iceberg", "abi3-py39"]`；`pyproject.toml` `[tool.maturin] features = ["wheel"]`
- [ ] 4.2 重写 `tests/test_packaging_gate.py`：`--features wheel` 图含 `rdkafka` 与 `iceberg` 且排除 `duckdb`/`ballista`/`hdfs-native-object-store`/`pulsar`/`mongodb`/`openssl-sys`；默认图仍排除全部重量级家族；`--features kafka`/`--features iceberg` 可解析断言
- [ ] 4.3 构建前置：manylinux 容器内安装 rdkafka/sasl2 所需构建工具（cmake、Cyrus SASL 构建依赖等，沿用 `CFLAGS=-std=gnu17` 约定）；在 `python-wheel.yml` 固化；本机验证与 CI 演练通过
- [ ] 4.4 实测 wheel 体积（三平台）记录为新基线，写入文档与打包门禁回归上限（基线 +20%）；更新 `python-sdk-packaging` 的体积预算口径
- [ ] 4.5 性能/行为回归：wheel 内 `from_kafka`/`to_kafka`/`to_iceberg`/`vector_search` 不再报 feature 缺失；pytest 全过

## Phase 5（阶段 B）：多平台 wheel、abi3 与 Python 版本矩阵

- [ ] 5.1 按 Phase 0 PoC 结论启用 `abi3-py39`（`wheel` 特性已含；或回退逐版本矩阵并在 PR 记录结论）；确认产物 tag 为 `cp39-abi3-<platform>` 且 `requires-python >=3.9` 一致
- [ ] 5.2 `python-wheel.yml` 扩展：`linux-x86_64`（manylinux）、`linux-aarch64`（`ubuntu-24.04-arm`，manylinux）、`macos-arm64`（`macos-15`）；artifact 名 `wheels-linux-x86_64`/`wheels-linux-aarch64`/`wheels-macos-arm64`；保持 `workflow_call` 与既有 PR 路径过滤；更新过时的 macOS deferred 注释
- [ ] 5.3 Python 版本测试矩阵：Linux x86_64 用同一 abi3 wheel 在 3.9/3.12/3.13 跑完整 pytest（至少一项零 `pyarrow` 环境）；aarch64 与 macOS arm64 至少一组不同版本的安装+pytest smoke
- [ ] 5.4 `release.yml` 验证：tag 流程中 `release` 作业下载全部 wheel artifact 并附加到 GitHub Release（`workflow_dispatch` 演练不创建 Release）；既有二进制归档、校验文件不回归

## Phase 6（阶段 B）：PyPI 发布前置

- [ ] 6.1 `release.yml` 新增 `publish-pypi` job：仅 tag push，`needs: [release, wheel]`，`permissions: id-token: write`，`environment: pypi`，下载 wheel 产物后用 `pypa/gh-action-pypi-publish` 发布（Trusted Publishing，无长期 token）
- [ ] 6.2 TestPyPI 演练：`workflow_dispatch` 触发发布到 `https://test.pypi.org/legacy/`，随后在干净 venv 从 TestPyPI 安装并跑 import + 最小管线冒烟；演练不创建 GitHub Release、不发布正式 PyPI
- [ ] 6.3 发布前检查：`twine check`（或等效元数据校验）接入 CI；发布后校验 PyPI wheel 与 GitHub Release 资产 sha256 一致（步骤文档化）
- [ ] 6.4 维护者前置清单文档化：PyPI 项目名 `arkflow` 认领、Trusted Publishing（`arkflow-rs/arkflow` / `release.yml` / `pypi` environment）、GitHub `pypi` environment 保护规则；PR 中标注「尚未配置时 tag 发布的失败语义」

## Phase 7：文档与本地化（EN + zh-Hans）

- [ ] 7.1 去实验警告：`docs/docs/sdk/python/*.md` 9 页 + zh-Hans 8 页（按 i18n 规则核对 overview 镜像）删除 `:::warning Experimental` 改为稳定性说明；`docs/docs/get-started/python-sdk.md:19` 删除实验告警提示
- [ ] 7.2 `install-and-wheels.md` 重写安装与矩阵（PyPI 安装、Linux x86_64/aarch64、macOS arm64、Python 3.9–3.13 via abi3、wheel 内建 Kafka/Iceberg/AI、Windows 源码构建）；`limitations.md` 更新
- [ ] 7.3 `pipeline-builder.md` 新增 typed/通用方法表与示例；`errors.md`/`error-codes.md` 码表（Phase 2 已含，校对链接）；`graduation-to-server.md`/`state-and-recovery.md`/`execution-lifecycle.md`/`udf-and-arrow.md` 校订；`README.md`/`README_zh.md` 如提及 SDK 状态则同步
- [ ] 7.4 运行 `pnpm docs:check`（含 i18n 结构对等与链接检查）

## Phase 8：门禁与交付

- [ ] 8.1 `cargo build --locked && cargo test --locked --workspace`、clippy `-D warnings`、fmt；`crates/arkflow-py` pytest 全过；`test_packaging_gate.py` 新门禁通过；`openspec validate --all --strict` 通过
- [ ] 8.2 PR 到 main（feat(py-sdk): graduate embedded Python SDK），建议按阶段 A / 阶段 B 拆两个 commit 或两个 PR，PR 描述记录 abi3 PoC 结论、wheel 体积基线、macOS runner 判定与差异点
- [ ] 8.3 实现完成后按惯例归档 openspec 变更
