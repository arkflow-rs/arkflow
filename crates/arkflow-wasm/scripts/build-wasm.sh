#!/usr/bin/env bash
# Build the browser WASM sandbox chunks (L1 base + L2 heavy) and run their
# real-WASM smoke tests.
#
# One entry point for both the CI wasm job and the docs site build (S2-B):
#   scripts/build-wasm.sh [--skip-smoke|--raw-only]
#
# Two artifacts from the same crate (l2-execute-contract.md §6):
#   base  (default features)  — L1 + phase-1 execute surface, ≤2.0 MB gz
#   heavy (--features phase2) — the full browser-executable surface (real
#                               DataFusion SQL / protobuf trio / event-time
#                               windows / fan-in); gzip size recorded, loaded
#                               by the docs Playground only on demand.
#
# Steps per artifact: wasm32 build (wasm-release profile) -> wasm-bindgen glue
# -> wasm-opt -Oz -> gzip size check -> Node smoke (base states / base+heavy
# states).
#
# arkflow-wasm is a STANDALONE nested workspace (crates/arkflow-wasm/ with
# its own Cargo.lock and its own [patch.crates-io] for the arrow-ipc fork):
# every cargo invocation below runs with that directory's manifest, so the
# patch applies here and never leaks into the main workspace's
# docker/cargo-chef builds.
#
# Outputs (never committed; see .gitignore):
#   target/arkflow-wasm/pkg/            bundler-target glue + optimized .wasm (base; docs site)
#   target/arkflow-wasm/pkg-node/       nodejs-target glue (base smoke run)
#   target/arkflow-wasm/pkg-heavy/      bundler-target glue (heavy; docs site)
#   target/arkflow-wasm/pkg-node-heavy/ nodejs-target glue (heavy smoke run)
#   target/arkflow-wasm/arkflow_wasm_bg.wasm.gz        gzip -9 of the optimized base module
#   target/arkflow-wasm/arkflow_wasm_heavy_bg.wasm.gz gzip -9 of the optimized heavy module
#   target/arkflow-wasm/arkflow_wasm.wasm       raw (pre-bindgen) base module snapshot
#   target/arkflow-wasm/arkflow_wasm_heavy.wasm raw (pre-bindgen) heavy module snapshot
#   (the raw snapshots feed docs/scripts/build-wasm-chunk.mjs, which re-runs
#   bindgen itself for the web-target docs glue)
#
# Requirements: rustup target wasm32-unknown-unknown, wasm-bindgen-cli,
# wasm-opt (binaryen), node. Install locally via
# `cargo install wasm-bindgen-cli@<lock version>` and the binaryen release
# tarball, or taiki-e/install-action in CI.
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"
CRATE_DIR="$REPO_ROOT/crates/arkflow-wasm"
OUT_DIR="$CRATE_DIR/target/arkflow-wasm"
BASE_BUDGET_BYTES=$((2 * 1024 * 1024)) # 2.0 MB gzip budget for the BASE chunk

SKIP_SMOKE=false
[ "${1:-}" = "--skip-smoke" ] && SKIP_SMOKE=true
RAW_ONLY=false
[ "${1:-}" = "--raw-only" ] && RAW_ONLY=true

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

# build_one <features...> -- <outdir> <pkgdir> <gzname> <smoke-flag>
build_one() {
  local features="$1" pkg="$2" gz="$3" smoke_flag="$4"

  echo "==> cargo build (nested workspace) --target wasm32-unknown-unknown --profile wasm-release ${features:+--features $features}"
  if [ -n "$features" ]; then
    cargo build --locked -p arkflow-wasm --target wasm32-unknown-unknown --profile wasm-release --features "$features"
  else
    cargo build --locked -p arkflow-wasm --target wasm32-unknown-unknown --profile wasm-release
  fi
  local RAW="$CRATE_DIR/target/wasm32-unknown-unknown/wasm-release/arkflow_wasm.wasm"

  mkdir -p "$OUT_DIR"

  # The docs build requests only the raw, up-to-date modules; it makes the
  # web-target glue itself and performs its own size and preset gates.
  if [ "$RAW_ONLY" = true ]; then
    if [ "$smoke_flag" = "" ]; then
      cp "$RAW" "$OUT_DIR/arkflow_wasm.wasm"
    else
      cp "$RAW" "$OUT_DIR/arkflow_wasm_heavy.wasm"
    fi
    return 0
  fi

  echo "==> wasm-bindgen glue (bundler for the docs site, nodejs for the smoke run)"
  rm -rf "$OUT_DIR/$pkg" "$OUT_DIR/pkg-node${smoke_flag:+-$smoke_flag}"
  wasm-bindgen --target bundler --out-dir "$OUT_DIR/$pkg" "$RAW"
  wasm-bindgen --target nodejs --out-dir "$OUT_DIR/pkg-node${smoke_flag:+-$smoke_flag}" "$RAW"
  local OPTIMIZED="$OUT_DIR/$pkg/arkflow_wasm_bg.wasm"

  echo "==> wasm-opt -Oz"
  # See scripts/optimize-wasm.sh: explicit post-MVP features matching the
  # rustc emission (Binaryen 122 + Node 20 compatibility).
  bash "$CRATE_DIR/scripts/optimize-wasm.sh" "$OPTIMIZED"

  echo "==> gzip size record"
  gzip -9 -kf "$OPTIMIZED"
  local GZ="$OPTIMIZED.gz"
  local GZ_SIZE RAW_SIZE
  GZ_SIZE=$(wc -c < "$GZ" | tr -d ' ')
  RAW_SIZE=$(wc -c < "$OPTIMIZED" | tr -d ' ')
  echo "    raw:   ${RAW_SIZE} bytes"
  echo "    gzip:  ${GZ_SIZE} bytes"
  cp "$GZ" "$OUT_DIR/$gz"
  # Snapshot the raw (pre-bindgen) module per chunk for the docs-site chunk
  # pipeline, which re-runs bindgen itself (web target + preset validation).
  if [ "$smoke_flag" = "" ]; then
    cp "$RAW" "$OUT_DIR/arkflow_wasm.wasm"
    if [ "$GZ_SIZE" -gt "$BASE_BUDGET_BYTES" ]; then
      echo "error: base wasm chunk exceeds the gzip budget (${GZ_SIZE} > ${BASE_BUDGET_BYTES})." >&2
      echo "       The budget is the mainline regression alarm from docs/research/arkflow-wasm-spike.md." >&2
      exit 1
    fi
  else
    cp "$RAW" "$OUT_DIR/arkflow_wasm_heavy.wasm"
    echo "    (heavy chunk size recorded; loaded by the docs Playground on demand only)"
  fi

  if [ "$SKIP_SMOKE" = false ]; then
    # Compile the actual optimized bundler artifact too, without requiring
    # its JS imports.
    node -e 'new WebAssembly.Module(require("node:fs").readFileSync(process.argv[1]))' "$OPTIMIZED"
    echo "==> Node smoke (${smoke_flag:+heavy + base contract states}${smoke_flag:-base contract states} on the real WASM module)"
    node "$CRATE_DIR/ci/smoke.mjs" "$OUT_DIR/pkg-node${smoke_flag:+-$smoke_flag}" ${smoke_flag:+--$smoke_flag}
  fi
}

build_one "" "pkg" "arkflow_wasm_bg.wasm.gz" ""
build_one "phase2" "pkg-heavy" "arkflow_wasm_heavy_bg.wasm.gz" "heavy"

if [ "$RAW_ONLY" = true ]; then
  echo "==> OK — raw modules under $OUT_DIR (arkflow_wasm.wasm + arkflow_wasm_heavy.wasm)"
else
  echo "==> OK — artifacts under $OUT_DIR (pkg/ + pkg-heavy/ for bundlers, *.wasm.gz for the size records)"
fi
