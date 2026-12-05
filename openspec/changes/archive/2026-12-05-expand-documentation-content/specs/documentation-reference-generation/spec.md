## ADDED Requirements

### Requirement: The control-plane HTTP API reference SHALL be generated from OpenAPI

The control-plane HTTP API reference SHALL be generated from a committed OpenAPI document that covers every route under the versioned control API. The repository SHALL provide a deterministic command that regenerates the document and the reference page, and CI SHALL fail when the route set exposed by the server and the OpenAPI document diverge or when the committed generated output is stale.

#### Scenario: A new endpoint is added

- **WHEN** a pull request adds or changes a control-plane route without updating the OpenAPI document
- **THEN** the documentation/API consistency check fails naming the missing or mismatched route

#### Scenario: A maintainer regenerates the reference

- **WHEN** a maintainer runs the documented generation command
- **THEN** the OpenAPI document and the API reference page are regenerated deterministically and the documentation check passes

### Requirement: Generated API artifacts SHALL be reproducible

The OpenAPI document and any page generated from it SHALL have a stable source, stable formatting, and a documented command and CI check that verify the committed artifacts match that source.

#### Scenario: A generated artifact is stale

- **WHEN** the API reference is regenerated but the committed output differs from the source
- **THEN** CI fails with the stale artifact and the regeneration command
