# browser-replay Specification

## Purpose
TBD - created by archiving change extend-playground-replay. Update Purpose after archive.
## Requirements
### Requirement: Declare and enforce component support

The browser MUST distinguish executable, structural-only and rejected
components by kind and name. Structural-only stages SHALL NOT execute.

#### Scenario: A native component is nested in a local source

- **WHEN** a multiple_inputs declaration contains a configured Kafka input
- **THEN** validation identifies the execution blocker, graph export remains available, and execution returns UNSUPPORTED_OPERATOR without contacting a broker.

#### Scenario: A processor lacks a required option

- **WHEN** a batch declaration has no count
- **THEN** its real builder rejects configuration before replay.

### Requirement: Bounded local playback

Replay MUST drain buffered stages upstream first, keep malformed rows out of
clean output, and report both rows and deliveries. Every execution SHALL
use fresh state and retain the existing sandbox ceilings.

#### Scenario: Input ends before a batch is full

- **WHEN** five clean rows reach a count-two batch followed by an encoder
- **THEN** all five output rows appear in three deliveries.

#### Scenario: An ephemeral window finishes

- **WHEN** a local session or tumbling buffer reaches end of input
- **THEN** the kernel window drains through subsequent processors before the run succeeds.

### Requirement: Truthful Playground

The site MUST isolate execution in a Worker, exclude JSON Lines overrides
from shared links and verify all sample outcomes with the Wasm engine.

#### Scenario: Browser-only validation

- **WHEN** a sample can compile a graph but cannot execute
- **THEN** the UI explicitly labels that boundary and does not show output from an earlier sample.

### Requirement: Single-table SQL subset

The SQL processor SHALL execute only a completely consumed single-table
plan (projection, simple predicate, grouped reductions or bounded inner
equijoin) against a local Arrow batch.
The support matrix MUST distinguish this subset from full SQL execution.

#### Scenario: Local readings

- **WHEN** a query selects two columns with an alias and filters values >= 10
- **THEN** the surviving rows and column names match native DataFusion.

#### Scenario: Native SQL

- **WHEN** a query uses a distinct aggregate, another statement or external tables
- **THEN** graph inspection remains available but the browser produces no rows.

#### Scenario: Bounded aggregation and self-join

- **WHEN** a three-row batch with equal non-null keys is joined to itself
- **THEN** the nine pairs are returned, and an expansion beyond 10,000
  pairs is rejected before materialization.
- **WHEN** a count query receives three deliveries of two, two and one rows
- **THEN** the counts are two, two and one; no cross-batch state is carried.

