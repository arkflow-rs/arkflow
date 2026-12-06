# python-arrow-interop Specification

## Purpose
TBD - created by archiving change add-python-embedded-sdk. Update Purpose after archive.
## Requirements
### Requirement: SDK batches SHALL implement the Arrow PyCapsule Interface
Every batch the SDK yields (`iter_batches()`, `take()`, `collect()`) SHALL expose **both** `__arrow_c_stream__` (returning a `PyCapsule` carrying an `ArrowArrayStream`) and `__arrow_c_array__` (returning the standard `(schema_capsule, array_capsule)` pair of `PyCapsule` objects carrying an Arrow `ArrowSchema` and `ArrowArray`) in the Arrow C Data Interface format produced by the engine's Arrow version. The stream method is the entry point DuckDB's replacement scan looks for; the array method is the per-batch convenience consumers such as polars accept. The wrapper SHALL be self-describing (schema travels with the batch) and SHALL remain valid while any exported capsule is alive.

#### Scenario: Capsule interface present
- **WHEN** Python code calls `batch.__arrow_c_array__()` and `batch.__arrow_c_stream__()`
- **THEN** it receives the documented capsule tuples, each element a `PyCapsule` named per the Arrow PyCapsule Interface specification

#### Scenario: Capsules stay valid after the wrapper is dropped
- **WHEN** a consumer releases the SDK wrapper object while retaining the returned capsules and reads them afterward
- **THEN** the Arrow data is still readable (lifetime is tied to the capsules, not the wrapper)

#### Scenario: A batch yields exactly one batch through the stream
- **WHEN** a consumer reads an SDK batch through `__arrow_c_stream__` to exhaustion
- **THEN** exactly one record batch is produced and then the stream ends

### Requirement: Interop SHALL work without pyarrow installed
Polars and DuckDB SHALL be able to consume SDK batches directly in a Python environment where `pyarrow` is not installed: `polars.DataFrame(batch)` SHALL produce a DataFrame with the batch's columns and rows, and `duckdb.sql("... FROM batch")` SHALL scan the batch through its stream capsule. The stream capsule SHALL be named `arrow_array_stream` — the legacy name DuckDB's replacement scan looks for and the name pyarrow itself produces (not the `arrow_c_stream` spelling from the interface spec). Polars' generic capsule path (`polars.from_arrow` on a non-pyarrow producer) yields a single Arrow entity (a struct Series); DataFrame construction goes through `polars.DataFrame` — both calls SHALL work without `pyarrow`. The SDK SHALL NOT import `pyarrow` at runtime; `pyarrow` interop works only when the consumer itself uses it.

#### Scenario: Polars consumes a batch without pyarrow
- **WHEN** `polars.DataFrame(batch)` is called in an environment without `pyarrow`
- **THEN** a DataFrame is produced with the batch's columns and rows (and `polars.from_arrow(batch)` yields the batch as a struct Series)

#### Scenario: DuckDB queries a batch without pyarrow
- **WHEN** `duckdb.sql("SELECT count(*) FROM batch")` is called in an environment without `pyarrow`, on a DuckDB version that honors stream capsules
- **THEN** DuckDB scans the batch through its `__arrow_c_stream__` and returns the correct count

#### Scenario: pyarrow round-trip when present
- **WHEN** `pyarrow` consumes the exported capsules in an environment with `pyarrow`
- **THEN** the reconstructed `RecordBatch` matches the SDK batch's schema and contents

### Requirement: Batch interchange SHALL be zero-copy
Passing an SDK batch to a PyCapsule consumer SHALL NOT copy column buffers or serialize through an intermediate representation: the Arrow buffers the engine produced are handed over by reference. A conversion that must copy (e.g. `list[dict]` → Arrow on input) SHALL copy only at SDK ingestion boundaries, never on the yield path.

#### Scenario: Pass-through preserves buffer identity
- **WHEN** a `pyarrow.RecordBatch` with a binary column is passed through `from_iter` with no transforms and read back via `iter_batches()` in an environment with `pyarrow`
- **THEN** the memory addresses of that column's buffers in the read-back batch equal the input's (the same buffers are handed over, not re-serialized)

#### Scenario: Repeated export of one batch shares buffers
- **WHEN** the same SDK batch is exported twice through `__arrow_c_array__`
- **THEN** both exports report the same buffer addresses (no copy between exports)

### Requirement: Yielded batches SHALL hide engine-internal columns by default
Batches yielded to Python SHALL NOT contain the engine's internal `__meta_*` metadata columns (`__meta_source`, `__meta_partition`, `__meta_offset`, …) unless the caller explicitly opts in (`iter_batches(include_meta=True)` and the equivalent on `take`/`collect`). Column removal SHALL be zero-copy (a projection, not a rebuild).

#### Scenario: Internal columns are hidden
- **WHEN** a pipeline with an input that attaches `__meta_*` columns yields a batch through `iter_batches()`
- **THEN** the batch's schema contains only user-data columns

#### Scenario: Internal columns are available on request
- **WHEN** the same pipeline yields through `iter_batches(include_meta=True)`
- **THEN** the batch carries the `__meta_*` columns the engine attached, and their buffers are the engine's own (no rebuild)

