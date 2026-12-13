#!/usr/bin/env bash
# Optimize both the bundler artifact and the Playground's web module with
# the same baseline. The stripped Rust build has no target_features section.
# Match rustc --print cfg --target wasm32-unknown-unknown, not --all-features:
# Binaryen 122 can otherwise introduce typed function references that the
# Node 20 runtime used by the docs build cannot decode.
set -euo pipefail

module="${1:?expected a wasm-bindgen .wasm path}"
wasm-opt -Oz \
  --enable-bulk-memory \
  --enable-multivalue \
  --enable-mutable-globals \
  --enable-nontrapping-float-to-int \
  --enable-reference-types \
  --enable-sign-ext \
  "$module" -o "$module"
