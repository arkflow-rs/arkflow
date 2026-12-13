# arkflow — embedded Python SDK (EXPERIMENTAL)

> ⚠️ **Experimental**: the API may change or break in **any release** until
> stabilization is announced. Pin your version and read the changelog before
> upgrading.

Install from source (`maturin develop`; there is no `arkflow` package on PyPI
yet — release wheels ship with each GitHub Release) and run ArkFlow stream
pipelines in-process:
zero-cluster execution on the Tokio + Arrow kernel, zero-copy Arrow PyCapsule
interchange with Polars/DuckDB/PyArrow, optional single-file durable state,
and a graduation path to `arkflow-server` via YAML export.

## Development

```bash
cd crates/arkflow-py
maturin develop          # build + install into the active venv
pytest tests/
```
