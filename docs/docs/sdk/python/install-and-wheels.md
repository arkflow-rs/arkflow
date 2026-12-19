---
sidebar_position: 2
description: Install the arkflow wheel or build from source; pin your version.
---

# Install and wheels

:::warning Experimental — breaking changes may land in any release

Pin your version and read the changelog before upgrading.

:::

## Install a wheel

The SDK is not published on PyPI yet. Install a wheel from a trusted ArkFlow
CI artifact, or build one from source below. Activate a virtual environment
with the Python version used to build the wheel, then run:

```bash
python -m pip install ./path/to/arkflow-wheel.whl
```

The native wheel needs no JVM, cluster, or separate engine process. `pyarrow` is **not** a dependency — batches implement the Arrow
PyCapsule interface directly.

## Supported platforms and Python

| Aspect | Support |
| --- | --- |
| Python | 3.9 – 3.13 (wheels are built against one interpreter version; use the matching one) |
| Linux | x86_64, manylinux wheels from CI |
| macOS | Build from source on Apple Silicon (CI macOS jobs are currently deferred; local `maturin build` produces the same artifact) |
| Windows | Not published; build from source |

Check what pip resolved:

```bash
pip show arkflow
```

## Feature availability on wheels

Connector types are gated by cargo features. A wheel carries the feature set it
was built with; referencing a missing type raises `ConfigError` naming the
feature, e.g.:

```text
Unknown input type: kafka (requires the 'connectors-kafka' feature)
```

Injected Python callables (`run_yaml(..., python_processors=...)`) always work —
they do not need the `connectors-python` feature. A `python` processor entry in
YAML without an injected callable does.

## Build from source

Install Git, Python 3.9+ with venv, native C build tools and `protoc` on PATH.
Install Rust and Cargo with [rustup](https://rustup.rs/); check that `rustc --version`
meets `rust-version` in the root `Cargo.toml` of the revision you checked out.
From the root of that checkout, run these commands in Bash:

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install "maturin>=1.7,<2.0"
cd crates/arkflow-py
maturin develop --locked

# Optional: run the SDK test suite
python -m pip install pytest polars duckdb
python -m pytest tests/
```

A default source build uses the engine features selected by the `arkflow-py`
manifest, not every connector. To produce a wheel, run
`maturin build --locked --out dist`.

## Version pinning

Because the SDK is experimental, always pin:

- Record the source tag or commit and pin the resulting wheel artifact.
- Read the changelog entry for every upgrade before re-pinning.

## Verification

```python
import warnings
import arkflow

# An experimental warning on first import is expected.
print(arkflow.Pipeline().from_iter([{"v": 1}]).to_stdout().take(1))
```

Expected: one batch containing `{"v": 1}`. If the import fails, see
[Troubleshooting: Python SDK](/docs/operate/troubleshooting#python-sdk).

## Related pages

- [Pipeline builder](/docs/sdk/python/pipeline-builder)
- [Errors](/docs/sdk/python/errors)
- [Limitations](/docs/sdk/python/limitations)
