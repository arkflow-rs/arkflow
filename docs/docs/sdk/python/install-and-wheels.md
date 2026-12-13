---
sidebar_position: 2
description: Install the arkflow wheel or build from source; pin your version.
---

# Install and wheels

:::warning Experimental — breaking changes may land in any release

Pin your version and read the changelog before upgrading.

:::

## Install

There is **no `arkflow` package on PyPI yet**. Two real install paths exist:
build from source (works today), or take the wheel attached to an engine
GitHub Release (each release carries Linux wheels built by CI).

### From source

```bash
git clone https://github.com/arkflow-rs/arkflow.git
cd arkflow/crates/arkflow-py
maturin develop          # build + install into the active venv
pytest tests/            # run the SDK test suite
```

`maturin develop` links against the workspace engine, so the full local feature
set is available in dev builds. Use `maturin build --out dist` to produce a
wheel.

### From a GitHub Release

Engine releases attach Linux wheels to the
[release assets](https://github.com/arkflow-rs/arkflow/releases):

```bash
pip install ./arkflow-<version>-cp312-manylinux*.whl
```

Download the wheel matching your interpreter (wheels are built against one
interpreter version — use the matching one). This page will name the PyPI
package once it is published.

The wheel ships a native module: no JVM, no cluster, no separate engine
process. `pyarrow` is **not** a dependency — batches implement the Arrow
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

## Version pinning

Because the SDK is experimental, always pin:

- `requirements.txt`: `arkflow==0.6.0` (exact pin, no `~=` or `>=`) — applies
  to the distribution installed from a release wheel or a source build.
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
