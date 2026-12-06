## ADDED Requirements

### Requirement: Rollout target count SHALL be bounded

`Hub::create_rollout` SHALL enforce an explicit upper bound `MAX_ROLLOUT_TARGETS` (256, matching `MAX_NODES`) on `node_ids.len()` before querying or writing durable storage. Requests exceeding `MAX_ROLLOUT_TARGETS` SHALL fail closed with `HubError::Invalid` naming the requested count and the maximum, mapped by the HTTP API to `400 Bad Request` with error code `invalid_rollout`.

#### Scenario: Oversized rollout target list is rejected

- **WHEN** a client submits a rollout with 257 distinct target node IDs
- **THEN** the API rejects the request with HTTP 400 and error code `invalid_rollout` without persisting any rollout or target rows

#### Scenario: Rollout at maximum target count is accepted

- **WHEN** a client submits a rollout for an existing configuration version with 256 distinct target node IDs
- **THEN** target-count validation passes
