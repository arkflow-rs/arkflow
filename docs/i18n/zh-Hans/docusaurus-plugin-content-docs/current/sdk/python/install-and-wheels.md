---
sidebar_position: 2
description: 安装 arkflow wheel 或从源码构建;固定版本。
---

# 安装与 wheel

:::warning 实验性 — 任何版本都可能出现破坏性变更

请固定版本,并在升级前阅读 changelog。

:::

## 从 PyPI 安装

```bash
pip install arkflow==<version>
```

该包发布原生 wheel:无需 JVM、无需集群、无需独立引擎进程。`pyarrow`
**不是**依赖——批次直接实现 Arrow PyCapsule 接口。

## 支持的平台与 Python

| 方面 | 支持 |
| --- | --- |
| Python | 3.9 – 3.13(wheel 按单一解释器版本构建;请使用匹配版本) |
| Linux | x86_64,CI 产出 manylinux wheel |
| macOS | Apple Silicon 从源码构建(CI 的 macOS 任务目前延后;本地 `maturin build` 产出相同制品) |
| Windows | 未发布;从源码构建 |

确认 pip 安装结果:

```bash
pip show arkflow
```

## wheel 上的特性可用性

连接器类型由 cargo feature 控制。wheel 携带其构建时的特性集合;引用缺失的
类型会抛出 `ConfigError` 并指明 feature,例如:

```text
Unknown input type: kafka (requires the 'connectors-kafka' feature)
```

注入的 Python 可调用对象(`run_yaml(..., python_processors=...)`)始终可用
——它们不需要 `connectors-python` 特性。YAML 中没有注入可调用对象的
`python` processor 条目则需要。

## 从源码构建

```bash
cd crates/arkflow-py
maturin develop          # 构建并安装到当前 venv
pytest tests/            # 运行 SDK 测试套件
```

`maturin develop` 链接 workspace 引擎,因此开发构建可以使用完整本地特性集。
用 `maturin build --out dist` 产出 wheel。

## 版本固定

SDK 是实验性的,务必固定:

- `requirements.txt`:`arkflow==0.6.0`(精确固定,不用 `~=` 或 `>=`)。
- 每次升级前先读 changelog 对应条目,再重新固定。

## 验证

```python
import warnings
import arkflow

# 首次导入出现实验性告警是预期行为。
print(arkflow.Pipeline().from_iter([{"v": 1}]).to_stdout().take(1))
```

预期输出:一个包含 `{"v": 1}` 的批次。导入失败时参见
[故障排查:Python SDK](/zh-Hans/docs/operate/troubleshooting#python-sdk)。

## 相关页面

- [Pipeline builder](/zh-Hans/docs/sdk/python/pipeline-builder)
- [错误](/zh-Hans/docs/sdk/python/errors)
- [限制](/zh-Hans/docs/sdk/python/limitations)
