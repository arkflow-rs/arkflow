#!/usr/bin/env bash
# Run from the repository root. A Docker failure must never become a process-only pass.
set -euo pipefail
out="${1:?pass a new evidence directory}"
fixture=ci/docker-cold-rescale
mkdir -m 0700 "$out"
context=$(mktemp -d)
trap 'rm -rf -- "$context"' EXIT
export ARKFLOW_COLD_IMAGE="arkflow-cold-rescale:local"
{
  git diff --exit-code HEAD --
  printf 'tested_commit='; git rev-parse HEAD
  printf 'tested_tree='; git rev-parse "HEAD^{tree}"
  sha256sum Cargo.lock
  rustc --version
  docker version
  docker compose version
  cargo fmt --all -- --check
} 2>&1 | tee "$out/preflight.log"
docker compose -f "$fixture/compose.yaml" config --format json > "$out/compose.json"
cargo test --locked -p arkflow-server --no-default-features --features engine-minimal \
  --lib --no-run --message-format=json-render-diagnostics > "$context/build.jsonl"
bin="$(python3 - "$context/build.jsonl" <<'PY'
import json, sys
from pathlib import Path
messages = map(json.loads, Path(sys.argv[1]).read_text().splitlines())
binary, = {m["executable"] for m in messages if m.get("reason") == "compiler-artifact"
           and m["target"]["name"] == "arkflow_server" and m.get("executable")}
print(Path(binary).resolve(strict=True))
PY
)"
sha256sum "$bin" | tee "$out/worker.sha256"
"$bin" --ignored --list | grep -Fx 'agent::cold_rescale::worker: test'
"$bin" agent::split_restore:: | tee "$out/guard.log"
grep -Eq 'test result: ok\. [1-9][0-9]* passed;' "$out/guard.log"
python3 "$fixture/run.py" --binary "$bin" --out "$out/process"
python3 "$fixture/test_oracle.py" "$out/process"
cp "$fixture"/{Dockerfile,.dockerignore,fixture.py} "$context/"
cp "$bin" "$context/arkflow_server"
docker build --tag "$ARKFLOW_COLD_IMAGE" "$context"
python3 "$fixture/run.py" --image "$ARKFLOW_COLD_IMAGE" \
  --sha256 "$(cut -d ' ' -f1 "$out/worker.sha256")" --out "$out/docker"
