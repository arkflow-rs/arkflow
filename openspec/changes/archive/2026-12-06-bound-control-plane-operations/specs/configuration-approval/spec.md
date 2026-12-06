## ADDED Requirements

### Requirement: Approval request target count SHALL be bounded

`Hub::submit_config_approval` SHALL enforce the same `MAX_ROLLOUT_TARGETS` (256) upper bound on `node_ids.len()` as direct rollout creation before writing durable storage. Requests exceeding `MAX_ROLLOUT_TARGETS` SHALL fail closed with `HubError::Invalid` naming the requested count and the maximum, mapped by the HTTP API to `400 Bad Request` with error code `invalid_approval_request`.

#### Scenario: Oversized approval target list is rejected

- **WHEN** a client submits a configuration approval request with 257 distinct target node IDs
- **THEN** the API rejects the request with HTTP 400 and error code `invalid_approval_request` without persisting an approval request
