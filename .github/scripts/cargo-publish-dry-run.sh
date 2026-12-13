#!/usr/bin/env bash
# Crate-packaging guard: run `cargo publish --dry-run` over the published
# crates in dependency order. Used by the per-PR CI gate (rust.yml) and the
# release workflow (release.yml) — the v0.6.0 release silently failed on a
# workspace-inheritance manifest regression for nine months because nothing
# exercised publish packaging between tags.
#
# Tolerated failure: a crate whose INTERNAL dependency version is not yet on
# crates.io cannot resolve at publish time (the packaged manifest strips path
# deps and resolves `arkflow-core = "^0.6.0"` from the registry). That state
# is inherent to a not-yet-published workspace — the maintainer publishes
# core first, then the dependents dry-run clean. The tolerance matches ONLY
# that signature: a missing version requirement (the v0.6.0 regression) or
# any other packaging failure still fails the run.
set -uo pipefail

FAILED=0
for crate in arkflow-core arkflow-plugin arkflow arkflow-server; do
  echo "=== dry-run: ${crate} ==="
  output="$(cargo publish -p "${crate}" --dry-run 2>&1)"
  status=$?
  if [ $status -ne 0 ] && printf '%s\n' "$output" | grep -q 'replaced with non-remote-registry source registry'; then
    # A dev machine with crates.io replaced by a mirror (rsproxy et al) cannot
    # dry-run publish against the replacement; retry against crates.io
    # directly. CI has no replacement and never takes this path.
    echo "crates.io is replaced by a local mirror — retrying with --registry crates-io"
    output="$(cargo publish -p "${crate}" --dry-run --registry crates-io 2>&1)"
    status=$?
  fi
  if [ $status -eq 0 ]; then
    echo "${crate}: packaged OK"
    continue
  fi
  printf '%s\n' "$output"
  if printf '%s\n' "$output" | grep -q 'failed to select a version for the requirement .arkflow-'; then
    echo "::warning::${crate}: internal dependency version not yet on crates.io — publish-time resolution needs the workspace published in dependency order (core -> plugin -> arkflow -> server). Tolerated here; manifest health is enforced by the packaging guard test."
    continue
  fi
  echo "::error::${crate}: cargo publish --dry-run failed (exit ${status})"
  FAILED=1
done

if [ $FAILED -ne 0 ]; then
  echo "crate packaging guard FAILED"
  exit 1
fi
echo "crate packaging guard PASSED"
