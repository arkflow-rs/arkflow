## ADDED Requirements

### Requirement: Bounded operation eviction preserves active operations

`OperationStore` SHALL bound its retained entries around `MAX_OPERATIONS` (256) by evicting only terminal operations (`Succeeded`, `Failed`, `Cancelled`, `TimedOut`) in oldest-first completion order `(finished_at_ms.unwrap_or(created_at_ms), created_at_ms, id)`, MUST NOT evict by lexicographic ID order, and MUST NOT evict any `Queued` or `Running` operation. When active operations temporarily fill or exceed `MAX_OPERATIONS`, the store SHALL retain all active operations and reclaim excess terminal entries back to `MAX_OPERATIONS` once operations reach terminal states.

#### Scenario: Running and Queued operations survive capacity pressure

- **WHEN** `OperationStore` already holds 256 operations including an active `Running` operation and a `Queued` operation, and new operations are created
- **THEN** only the oldest terminal operations (by completion timestamp) are evicted, while the `Running` and `Queued` operations remain retrievable and mutable

#### Scenario: Terminal eviction follows completion time rather than lexicographic ID

- **WHEN** `OperationStore` contains terminal operations `op-2` (completed earlier) and `op-10` (completed later) and reaches capacity
- **THEN** `op-2` is evicted before `op-10`

### Requirement: Stale-node operation transitions SHALL be persisted

When `Hub::mark_stale` transitions active operations (`Queued`, `Dispatched`, `Acknowledged`, `Running`) of lease-expired nodes to `HubOperationState::NodeUnavailable`, the Hub SHALL persist every transitioned operation to its configured `StorageBackend` via `persist_operation` after releasing in-memory write locks, so memory and durable storage do not diverge across Hub restarts or leader failover.

#### Scenario: Hub restart preserves NodeUnavailable after mark_stale

- **WHEN** a durable Hub has a `Dispatched` or `Running` operation on a node whose lease expires, `mark_stale` runs, and a new Hub instance starts from the same database
- **THEN** the reloaded operation retains state `NodeUnavailable` with its `finished_at_ms` and error message rather than reverting to `Dispatched` or `Running`

### Requirement: Hub Job inventory SHALL be bounded

The Hub SHALL enforce an explicit upper bound `MAX_HUB_JOBS` (1024) on the number of distinct Jobs stored in the Hub. Creating a new Job when the inventory is already at `MAX_HUB_JOBS` SHALL fail closed with a capacity error; updating, upgrading, pausing, resuming, or stopping an already-existing Job SHALL remain allowed.

#### Scenario: Creating a new Job beyond capacity is rejected while updates succeed

- **WHEN** the Hub already stores `MAX_HUB_JOBS` distinct Jobs and a caller attempts to create a new distinct Job ID
- **THEN** creation is rejected with a capacity error, whereas updating an existing Job succeeds
