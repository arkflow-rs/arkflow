## MODIFIED Requirements

### Requirement: Pre-window failures use configured error output

When a stream has a window and an error output, processor failures before the window SHALL be routed to the configured error branch with their failed records and acknowledgement when the failing processor has no explicit policy or declares `on_error: dlq`; under `dlq` the records SHALL be wrapped in the dead-letter envelope. A pre-window processor that declares `fail`, `drop` or `error_column` SHALL NOT route to the error branch. The pipeline SHALL continue when the configured error policy permits it.

#### Scenario: Processor before window fails

- **WHEN** a pre-window processor without `on_error` rejects one delivery in a stream with `error_output`
- **THEN** the failed delivery reaches the error output and the main stream remains able to process subsequent deliveries

#### Scenario: Pre-window processor with explicit fail

- **WHEN** a pre-window processor with `on_error: fail` rejects one delivery in a stream with `error_output`
- **THEN** nothing reaches the error output and the stream fails

#### Scenario: Pre-window processor with dlq isolates the failing rows

- **WHEN** a pre-window processor with `on_error: dlq` fails on one row of a delivery in a stream with `error_output`
- **THEN** the failing row reaches the error output as an envelope row, the other rows continue toward the window, and the main stream keeps processing
