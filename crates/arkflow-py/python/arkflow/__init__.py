"""ArkFlow embedded Python SDK — **experimental**.

Run ArkFlow stream pipelines in-process ("the DuckDB of stream processing"):
zero-cluster execution on the Tokio + Arrow kernel, zero-copy Arrow PyCapsule
interchange with Polars/DuckDB/PyArrow, optional single-file durable state,
and a graduation path to ``arkflow-server`` via YAML export.

.. warning::
    Experimental: the API may change or break in **any release** until
    stabilization is announced. Pin your version and read the changelog
    before upgrading.
"""

import atexit as _atexit
import warnings as _warnings

# Importing the native module registers the SDK-internal components
# (`py_iter`, `py_collect`, `py_udf`) and the plugin registry exactly once
# per process.
from arkflow import _arkflow as _native

# Re-export the public surface onto the package namespace.
from arkflow._arkflow import (
    ArkFlowError,
    BatchIterator,
    ConfigError,
    ConnectorError,
    ExecutionError,
    Pipeline,
    PipelineHandle,
    run_yaml,
)

_atexit.register(_native._shutdown_runtime)

__all__ = [
    "_native",
    "ArkFlowError",
    "BatchIterator",
    "ConfigError",
    "ConnectorError",
    "ExecutionError",
    "Pipeline",
    "PipelineHandle",
    "run_yaml",
]

_warnings.warn(
    "arkflow is experimental: the API may change or break in any release. "
    "Pin your version and read the changelog before upgrading.",
    stacklevel=2,
)
