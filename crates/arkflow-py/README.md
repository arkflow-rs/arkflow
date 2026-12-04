# arkflow — embedded Python SDK (EXPERIMENTAL)

> ⚠️ **Experimental**: the API may change or break in **any release** until
> stabilization is announced. Pin your version and read the changelog before
> upgrading.

`pip install arkflow` — run ArkFlow stream pipelines in-process:
zero-cluster execution on the Tokio + Arrow kernel, zero-copy Arrow PyCapsule
interchange with Polars/DuckDB/PyArrow, optional single-file durable state,
and a graduation path to `arkflow-server` via YAML export.

## Development

```bash
cd crates/arkflow-py
maturin develop          # build + install into the active venv
pytest tests/
```
