# Docker split-recovery regression

Two opt-in integration tests run a real Hub and three Agents on one Docker
runner. The four containers have distinct network namespaces and share one
private bridge and checkpoint volume. The Hub uses local SQLite; each Agent's
live KV directory is local to its container. The driver checks actual Docker
runtime information and observes the Agent-owned shuffle sockets in both
directions. It does not mount the Docker socket, publish ports, or use
privileged containers.

Both scenarios kill the original Agent process via SIGKILL, leave it stopped,
and verify the same completed checkpoint in generation 2 on the surviving
Agent and the unused replacement. The second scenario also verifies that an
interrupted pending round never produces a completed manifest. The test
oracle includes both source offsets, every output row, the three final
per-key counts, and the four expected replays per nontransactional sink.
This is not a multi-host, production-sink, or end-to-end exactly-once test.

## Running

Ordinary Rust smoke does not launch Docker. On a development computer with an
authorized Linux Docker/Compose runtime, build the native test on the current
checkout:

~~~sh
cargo test --locked -p arkflow-server --no-default-features \
  --features engine-minimal --test two_node_job_smoke --no-run
~~~

Use the executable printed by Cargo as BIN. The image expects a Linux x86-64
ELF compatible with the runtime libraries in the Dockerfile. Make a scratch
build context; do not copy repository, credential or Docker configuration.

~~~sh
set -eu
BIN=/absolute/path/to/two_node_job_smoke
context=$(mktemp -d)
cp ci/docker-split-recovery/{Dockerfile,.dockerignore,fixture.py} "$context/"
cp "$BIN" "$context/two_node_job_smoke"
docker build --tag arkflow-docker-split:local "$context"
python3 ci/docker-split-recovery/run.py --case handoff \
  --image arkflow-docker-split:local --output /absolute/new/handoff-evidence
python3 ci/docker-split-recovery/run.py --case interrupted \
  --image arkflow-docker-split:local --output /absolute/new/interrupted-evidence \
  --prefix 172.29.249
~~~

Each case gets a unique Compose project and fresh checkpoint volume. If a
private subnet is already in use, pass a different unused RFC1918 /24 prefix
(for example 172.29.247). The ports are internal. The driver removes only its
own containers, network and volume; evidence stays in the specified output
directory. It omits generated credentials from the evidence archive.

## CI behavior

The dedicated workflow runs on PRs affecting the Hub, Agent, relevant
executor/checkpoint code, or this fixture. It also supports manual dispatch,
but does not rerun automatically on every documentation change or duplicate
each merged PR with a push-triggered run. It compiles one current-checkout
binary for native smoke and both container cases. The commit, source tree,
lockfile digest and executable digest are recorded as evidence, not used as a
fixed production-source gate. Each scenario retains its driver log;
the artifact also contains Docker inspect proof and schema-versioned Rust
observations when the fixture reaches the test.
