# Purpose

Define the user-journey content ArkFlow documentation must provide: tutorials from install to a durable pipeline, task how-to guides, and end-to-end cases backed by CI-validated examples.
## Requirements
### Requirement: The manual SHALL provide a tutorial path from install to a durable pipeline
The documentation SHALL include a tutorial path that takes a new user from
installation through a first running pipeline to a pipeline with WAL-backed
durability. Each tutorial SHALL be task-oriented, runnable end to end with
commands and complete configuration, and SHALL state the observable outcome
the reader verifies at each step.

#### Scenario: A new user completes the tutorial path
- **WHEN** a reader follows the tutorials in order, copying commands and
  configuration as written
- **THEN** each tutorial ends in a stated, verifiable running state (output
  visible, durability behavior demonstrated) without requiring knowledge from
  component reference pages

#### Scenario: A tutorial configuration is invalid
- **WHEN** a tutorial's YAML configuration is validated by the example
  validation gate
- **THEN** an invalid configuration fails CI with the tutorial page and
  example file identified

### Requirement: The manual SHALL cover common tasks as how-to guides
The documentation SHALL include task-oriented how-to guides for the common
scenarios: consuming Kafka and writing to SQL, CDC ingestion with Debezium
and the Schema Registry codec, windowed aggregation, HTTP ingestion, and
rolling out jobs through the control plane. Each guide SHALL identify
prerequisites, provide complete commands and configuration, state the
expected result, and link to related concept and reference pages.

#### Scenario: A user performs Kafka-to-SQL delivery
- **WHEN** a reader follows the Kafka-to-SQL how-to guide
- **THEN** the guide provides a complete, validated pipeline configuration
  and the expected sink behavior, without requiring the reader to assemble
  configuration from component reference pages

#### Scenario: A guide skips prerequisites
- **WHEN** any how-to guide is reviewed
- **THEN** it lists its prerequisites (running services, versions, prior
  tutorials) before the first command

### Requirement: End-to-end cases SHALL be backed by validated examples
The documentation SHALL include end-to-end case studies, each backed by a
YAML file under `examples/` registered in
`docs/reference/example-manifest.json`. Each case page SHALL link its example
file, describe the scenario's source and sink, and state the expected data
flow and outcome. Case examples participate in the offline example-validation
gate.

#### Scenario: A case example is missing from the manifest
- **WHEN** a case page references an `examples/` file that is not registered
  in the example manifest
- **THEN** the documentation check fails naming the unregistered example

#### Scenario: A reader reproduces a case
- **WHEN** a reader runs a case's example configuration against the case's
  stated prerequisites
- **THEN** the observed data flow matches the case page's stated outcome

### Requirement: The manual SHALL provide symptom-oriented troubleshooting and FAQ guidance

The documentation SHALL include a troubleshooting section organized by observable symptom, not by component. Each entry SHALL state the symptom or log signature, the diagnosis command or query, the resolution steps, and links to related pages. The section SHALL cover at least: startup and configuration parsing failures, local and S3 WAL failures, checkpoint/recovery failures, backpressure and latency, connector authentication and TLS, control-plane connectivity and certificates, and Python SDK import or runtime failures. A frequently-asked-questions page SHALL cover installation, versioning, performance, and control-plane questions.

#### Scenario: An operator diagnoses an S3 WAL failure

- **WHEN** an operator searches the troubleshooting section for a WAL upload error
- **THEN** the section provides the matching log signature, the diagnostic commands, the credential/bucket checks to perform, and links to the WAL and deployment pages

#### Scenario: A new user finds an install failure

- **WHEN** a new user's first install or configuration fails and they open the FAQ
- **THEN** the FAQ lists the failure class with a resolution and a link to the relevant get-started or configuration page

### Requirement: The manual SHALL cover task patterns for SQL, replay/backfill, comparison/migration, and SDK/fleet tutorials

The documentation SHALL include task guides for: SQL patterns (deduplication, top-N per key, sessionization, slowly-changing dimensions, temporal joins, late data), replay and backfill by offset or time range, comparison with Flink, Kafka Streams, Kafka Connect, and Vector, migration from Kafka Connect and Flink SQL, a Python SDK tutorial, a control-plane fleet tutorial, and a distributed-job tutorial. Each guide SHALL list prerequisites, provide complete commands or configuration, state the expected outcome, and link to related concept and reference pages.

#### Scenario: A user runs a deduplication query

- **WHEN** a reader follows the SQL deduplication cookbook page
- **THEN** the page provides a complete query, sample input and output, and a registered example manifest entry

#### Scenario: A user migrates from Kafka Connect

- **WHEN** a reader opens the Kafka Connect migration guide
- **THEN** the guide maps connectors to ArkFlow components, provides a converted configuration, and states the verification steps and unsupported cases

#### Scenario: A user replays historical data

- **WHEN** a reader follows the replay/backfill guide
- **THEN** the guide states how to select offsets or a time range, the downstream idempotency assumptions, the verification steps, and the cost considerations

### Requirement: The manual SHALL provide production readiness and reference companion pages

The documentation SHALL include a production readiness checklist covering deployment, security, observability, backup and recovery, capacity, and upgrade, with each item linked to its detailed page. It SHALL also include an error-code reference (engine errors, API problem types, control-plane errors, and SDK errors), a glossary, and a consolidated known-limitations page that aggregates component-level unsupported cases with version boundaries and alternatives.

#### Scenario: An operator prepares for production

- **WHEN** an operator opens the production readiness checklist
- **THEN** each checklist item links to an actionable page and states the evidence or verification that satisfies it

#### Scenario: A user hits an error code

- **WHEN** a user looks up an error code in the reference
- **THEN** the entry states its meaning, the likely causes, the remediation, and related pages

### Requirement: The Python SDK reference SHALL be a structured section

The documentation SHALL provide a Python SDK section with separate pages for overview, installation and wheels, the pipeline builder, execution lifecycle, UDF and Arrow interchange, state and recovery, errors, graduation to arkflow-server, and limitations. Each page SHALL carry the experimental warning, runnable examples, and links to the corresponding API surface.

#### Scenario: A Python user installs and runs a pipeline

- **WHEN** a reader follows the install and pipeline-builder pages
- **THEN** they can install a wheel for a supported platform, build a pipeline, run it, and verify the stated output without consulting component reference pages

#### Scenario: A Python user handles an SDK error

- **WHEN** a reader opens the SDK errors page
- **THEN** the page lists the error taxonomy, the triggering conditions, and the recovery guidance

### Requirement: The examples gallery SHALL be generated from the registered example manifest

The documentation SHALL include an examples gallery listing every example registered in `docs/reference/example-manifest.json`, with its description, prerequisites, run command, and expected outcome. The gallery SHALL be regenerated or validated in CI so that a newly registered example appears without a manual page edit, and an unregistered example remains a gate failure.

#### Scenario: A new example is registered

- **WHEN** a contributor adds an example to the manifest
- **THEN** the gallery lists it after regeneration and the documentation check passes

#### Scenario: An example page is missing

- **WHEN** a case page references an example that is not registered in the manifest
- **THEN** the documentation check fails naming the unregistered example

### Requirement: The manual SHALL provide AI/vector and AI Copilot task guides

The documentation SHALL include an end-to-end vector pipeline guide (embedding to qdrant, milvus, or pgvector), a semantic-search guide using vector_search or pgvector_search, documentation of vector output batch/consistency semantics, and an AI Copilot guide covering capabilities, the proposal-only safety model, configuration, limits, and audit behavior.

#### Scenario: A user builds a vector RAG pipeline

- **WHEN** a reader follows the vector pipeline recipe
- **THEN** the recipe provides a complete configuration, the expected vector-store result, and links to the vector output components

#### Scenario: An operator configures AI Copilot

- **WHEN** an operator opens the AI Copilot guide
- **THEN** the guide states the required configuration, the safety boundary that Copilot never executes mutations directly, and the audit and rate-limit behavior

