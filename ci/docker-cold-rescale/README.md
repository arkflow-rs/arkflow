# Cold rescale: 2 → 3 → 2

This opt-in Linux test runs the real Agent job runtime, embedded KV state,
TCP data plane and split checkpoint code with deterministic in-memory input
and output probes. It calls the Hub recovery predicate, not a Hub process.
This is a **cold restart** on one Docker host, not online migration, independent
machine failure, connector offset recovery or end-to-end exactly-once delivery.

## What must pass

* Run a 2 → 2 → 2 control and a 2 → 3 → 2 roundtrip. Every stage gets new
  containers, a new internal bridge, new private work directories on tmpfs
  and a new checkpoint volume. Only the prior aggregate manifest and its
  referenced immutable snapshots are copied into that volume. No live KV,
  staging manifests or older checkpoints move between stages.
* Before the first new input at each stage, check the restored key set, value
  and task namespace against an independent FNV-1a key-group oracle. Repeat
  after processing. Nine of 16 keys change owner in each direction.
* Feed each key from a different worker than its owner. Verify an established
  socket owned by each worker to the expected peer's data-plane listener, and
  check Docker IPs, sandboxes and network namespaces. Check the actual sink
  owner and every (key, sequence, running count) tuple. Only global arrival
  order is ignored. The two runs must both produce 31, 32, 33 rows by stage,
  96 rows in total, and six counts for every key.
* Before scaling up, retry a copy of cut 0 with one **physical snapshot**
  missing but its references intact. All three preflights and Agent starts
  must reject that specific object with no task, source read, ACK or output.
  Retry the intact cut on a fresh fleet, not the failed workers.

## Run locally

From the repository root, use a Linux x86-64 machine with Rust stable, Bash,
Python 3.10+, Docker Engine and Compose v2, and the native build dependencies. On Ubuntu 24.04 these are
`cmake clang pkg-config libsqlite3-dev libssl-dev protobuf-compiler`.
Give the script a **new** path:

~~~sh
CARGO_PROFILE_TEST_DEBUG=0 CARGO_PROFILE_DEV_DEBUG=0 CARGO_INCREMENTAL=0 \
  bash ci/docker-cold-rescale/verify.sh /tmp/arkflow-cold-check
~~~

The Docker regression runs locally, not as a GitHub Actions check.
The native CI covers the loopback and oracle, not container isolation. It checks the guard tests and Linux process
smoke, mutates evidence to test the oracle, then runs the Docker regression
with the same compiled test executable. Each container fleet must report that
exact executable SHA-256. The build context allows only the
fixture binary, launcher and Dockerfile. Workers run without root, additional
capabilities, host bind mounts, published ports or access to the Docker socket.
The host driver removes each Compose project and volume even on failure.

For a **loopback process smoke only**, build the test target and use the
executable printed by Cargo as BIN. This does not satisfy the Docker gate:

~~~sh
cargo test --locked -p arkflow-server --no-default-features \
  --features engine-minimal --lib --no-run
python3 ci/docker-cold-rescale/run.py --binary "$BIN" --out /tmp/cold-process
python3 ci/docker-cold-rescale/test_oracle.py /tmp/cold-process
~~~

Read `docker/report.json` for row-level comparisons, ownership changes,
checkpoint hashes and the rejection records. Each stage has its own
`runtime.json`, `evidence.json` and Compose log. The fixture keeps the
per-stage authentication key out of the export. A missing Docker daemon,
failed runtime isolation check or failed cleanup fails the Docker run; there
is no fallback to process mode.
