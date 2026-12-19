#!/usr/bin/env bash
# Build the browser WASM sandbox (L1) and run its real-WASM smoke test.
#
# One entry point for both the CI wasm job and the docs site build (S2-B):
#   scripts/build-wasm.sh [--skip-smoke|--raw-only]
#
# Steps: wasm32 build (wasm-release profile) -> wasm-bindgen glue ->
# wasm-opt -Oz -> gzip size budget -> Node contract smoke.
#
# arkflow-wasm is a STANDALONE nested workspace (crates/arkflow-wasm/ with
# its own Cargo.lock and its own [patch.crates-io] for the arrow-ipc fork):
# every cargo invocation below runs with that directory's manifest, so the
# patch applies here and never leaks into the main workspace's
# docker/cargo-chef builds.
#
# Outputs (never committed; see .gitignore):
#   target/arkflow-wasm/pkg/       bundler-target glue + optimized .wasm   (docs site / S2-B)
#   target/arkflow-wasm/pkg-node/  nodejs-target glue                      (smoke run)
#   target/arkflow-wasm/arkflow_wasm_bg.wasm.gz (gzip -9 of the optimized module, under pkg/)
#
# Requirements: rustup target wasm32-unknown-unknown, wasm-bindgen-cli,
# wasm-opt (binaryen), node. Install locally via
# `cargo install wasm-bindgen-cli@<lock version>` and the binaryen release
# tarball, or taiki-e/install-action in CI.
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"
CRATE_DIR="$REPO_ROOT/crates/arkflow-wasm"
OUT_DIR="$CRATE_DIR/target/arkflow-wasm"
SIZE_BUDGET_BYTES=$((2 * 1024 * 1024)) # 2.0 MB gzip budget (spike measured 1.52 MB)

SKIP_SMOKE=false
[ "${1:-}" = "--skip-smoke" ] && SKIP_SMOKE=true

cd "$CRATE_DIR"
command -v wasm-bindgen >/dev/null || { echo "error: wasm-bindgen-cli is not installed" >&2; exit 1; }
command -v wasm-opt >/dev/null || { echo "error: wasm-opt (binaryen) is not installed" >&2; exit 1; }

# The wasm-bindgen CLI must match the `wasm-bindgen` crate version pinned in
# this nested workspace's Cargo.lock — the generated glue and the runtime
# macros are version-coupled.
LOCK_VERSION=$(awk '/^name = "wasm-bindgen"$/{getline; gsub(/version = "|"/, ""); print; exit}' Cargo.lock)
CLI_VERSION=$(wasm-bindgen --version | awk '{print $2}')
if [ "$LOCK_VERSION" != "$CLI_VERSION" ]; then
  echo "error: wasm-bindgen-cli ($CLI_VERSION) does not match the wasm-bindgen crate in crates/arkflow-wasm/Cargo.lock ($LOCK_VERSION)." >&2
  echo "       install wasm-bindgen-cli@$LOCK_VERSION (e.g. cargo install wasm-bindgen-cli@$LOCK_VERSION)" >&2
  exit 1
fi

echo "==> cargo build (nested workspace) --target wasm32-unknown-unknown --profile wasm-release"
cargo build --locked -p arkflow-wasm --target wasm32-unknown-unknown --profile wasm-release
# The docs build requests only the raw, up-to-date module; it makes the
# web-target glue and performs its own size and executable-preset gates.
if [ "${1:-}" = "--raw-only" ]; then
  exit 0
fi

RAW="$CRATE_DIR/target/wasm32-unknown-unknown/wasm-release/arkflow_wasm.wasm"

echo "==> wasm-bindgen glue (bundler for the docs site, nodejs for the smoke run)"
rm -rf "$OUT_DIR/pkg" "$OUT_DIR/pkg-node"
mkdir -p "$OUT_DIR"
wasm-bindgen --target bundler --out-dir "$OUT_DIR/pkg" "$RAW"
wasm-bindgen --target nodejs --out-dir "$OUT_DIR/pkg-node" "$RAW"
OPTIMIZED="$OUT_DIR/pkg/arkflow_wasm_bg.wasm"

echo "==> wasm-opt -Oz"
bash "$CRATE_DIR/scripts/optimize-wasm.sh" "$OPTIMIZED"

echo "==> gzip size budget (<= ${SIZE_BUDGET_BYTES} bytes)"
gzip -9 -kf "$OPTIMIZED"
GZ="$OPTIMIZED.gz"
GZ_SIZE=$(wc -c < "$GZ" | tr -d ' ')
RAW_SIZE=$(wc -c < "$OPTIMIZED" | tr -d ' ')
echo "    raw:   ${RAW_SIZE} bytes"
echo "    gzip:  ${GZ_SIZE} bytes"
if [ "$GZ_SIZE" -gt "$SIZE_BUDGET_BYTES" ]; then
  echo "error: wasm bundle exceeds the gzip budget (${GZ_SIZE} > ${SIZE_BUDGET_BYTES})." >&2
  echo "       The budget is the mainline regression alarm from docs/research/arkflow-wasm-spike.md." >&2
  exit 1
fi

if [ "$SKIP_SMOKE" = false ]; then
  # The Node glue loads its own, unoptimized module. Compile the actual
  # optimized bundler artifact too, without requiring its JS imports.
  node -e 'new WebAssembly.Module(require("node:fs").readFileSync(process.argv[1]))' "$OPTIMIZED"
  echo "==> Node smoke (real WASM contract)"
  node "$CRATE_DIR/ci/smoke.mjs" "$OUT_DIR/pkg-node"
fi

echo "==> OK — artifacts under $OUT_DIR (pkg/ for bundlers, arkflow_wasm_bg.wasm.gz for the size record)"
