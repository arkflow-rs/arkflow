"""Type stubs for the ArkFlow native extension module (EXPERIMENTAL — the
API may change or break in any release until stabilization is announced)."""

from typing import Any, Dict, List, Optional, Tuple

__experimental__: bool

class ArkFlowError(Exception):
    """Base class for all ArkFlow SDK errors."""

class ConfigError(ArkFlowError):
    """Configuration/compilation failures (invalid component config,
    feature-gated type on this build, unusable state_path, ...)."""

class ExecutionError(ArkFlowError):
    """Runtime/processing failures, including captured Rust panics and
    Python UDF exceptions (the traceback text is included)."""

class ConnectorError(ArkFlowError):
    """Connection/authentication failures (broker down, bad credentials)."""

class PyArrowBatch:
    """An Arrow batch exported through the PyCapsule interface (both
    ``__arrow_c_array__`` and ``__arrow_c_stream__``). Consumable by
    Polars (``polars.DataFrame(batch)``), DuckDB
    (``duckdb.sql("... FROM batch")``), and pyarrow — ``pyarrow`` itself is
    never required."""

    def __arrow_c_array__(self, *args: Any, **kwargs: Any) -> Tuple[Any, Any]: ...
    def __arrow_c_stream__(self, requested_schema: Any = None) -> Any: ...

class BatchIterator:
    """Lazy iterator over output batches. Abandoning the iterator cancels
    the pipeline; each ``__next__`` releases the GIL and honors
    ``KeyboardInterrupt``."""

    def __iter__(self) -> "BatchIterator": ...
    def __next__(self) -> Optional[PyArrowBatch]: ...
    def close(self) -> None: ...

class Pipeline:
    """Stream pipeline builder (EXPERIMENTAL). ``state_path`` selects
    persistence: ``None`` → ephemeral; a local path → durable embedded state
    root; an ``s3://`` URI → S3 WAL persistence."""

    def __init__(self, state_path: Optional[str] = None) -> None: ...
    def from_iter(self, iterable: Any) -> Pipeline: ...
    def from_kafka(self, **kwargs: Any) -> Pipeline: ...
    def from_http(self, **kwargs: Any) -> Pipeline: ...
    def sql(self, query: str) -> Pipeline: ...
    def map_batches(self, callable: Any) -> Pipeline: ...
    def embedding(self, **kwargs: Any) -> Pipeline: ...
    def llm(self, **kwargs: Any) -> Pipeline: ...
    def to_qdrant(self, **kwargs: Any) -> Pipeline: ...
    def to_kafka(self, **kwargs: Any) -> Pipeline: ...
    def to_stdout(self) -> Pipeline: ...
    def run(self) -> None:
        """Execute to EOS or Ctrl-C (graceful cancel on SIGINT). Blocking;
        the GIL is released for the wait."""
    def take(self, n: int) -> List[PyArrowBatch]:
        """Bounded sampling: up to ``n`` batches. Sampling semantics —
        offsets are NOT rewound; only ``run()`` delivers end-to-end."""
    def collect(self, duration: float) -> List[PyArrowBatch]:
        """Bounded sampling for at most ``duration`` seconds."""
    def iter_batches(self, include_meta: bool = False) -> BatchIterator: ...
    def start_background(self) -> "PipelineHandle":
        """Non-blocking start. Ctrl-C does not reach background pipelines —
        use ``stop()``."""
    def to_yaml(self, path: Optional[str] = None) -> Optional[str]:
        """Export deployment-ready YAML. Rejects pipelines with in-memory
        sources or no sink (``ConfigError``)."""

class PipelineHandle:
    def metrics(self) -> Dict[str, Any]:
        """Last metrics snapshot (valid after ``stop()`` too)."""
    def stop(self) -> None:
        """Graceful stop (idempotent)."""

def run_yaml(
    config: str,
    python_processors: Optional[Dict[str, Any]] = None,
) -> None:
    """Run a standard ArkFlow YAML config (path or YAML string) in-process.
    ``python_processors`` maps ``python`` processor ``function`` names to
    local callables (injected before registry lookup)."""

def _debug_panic() -> None: ...
def _shutdown_runtime() -> None: ...
def _dicts_to_batch(rows: List[Dict[str, Any]]) -> PyArrowBatch: ...
def _capsules_to_batch(schema_capsule: Any, array_capsule: Any) -> PyArrowBatch: ...
def _batch_capsules(batch: PyArrowBatch) -> Tuple[Any, Any]: ...
