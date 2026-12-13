---
sidebar_position: 8
description: Contribute code and documentation to ArkFlow — environment, component pattern, docs gates, and review flow.
---

# Contribute

ArkFlow is Apache-2.0 and welcomes contributions: code, documentation,
examples, and issue triage. This page is the map; the authoritative,
CI-checked rules live in [`AGENTS.md`](https://github.com/arkflow-rs/arkflow/blob/main/AGENTS.md)
at the repository root — read it before your first PR.

## Set up a development environment

Requirements: Rust ≥ 1.97 (`rust-version`), `protoc` on `PATH` (CI requires
the protobuf compiler), Node + pnpm for the docs/console. Then:

```bash
git clone https://github.com/arkflow-rs/arkflow.git
cd arkflow
cargo build                       # debug builds for iteration — release uses fat LTO and is slow
cargo test --workspace --all-targets   # what CI runs
cargo clippy --workspace --all-targets # lint before finishing
cargo fmt                              # CI has a Rustfmt gate — fmt before committing
```

## Repository layout

| Path | What lives there |
| --- | --- |
| `crates/arkflow-core/` | Engine abstractions + the unified execution kernel (`src/executor/`) |
| `crates/arkflow-plugin/` | Every component: `input/`, `output/`, `processor/`, `buffer/`, `codec/`, `wal/` |
| `crates/arkflow/` | The binary; component `init()` wiring in `main.rs` |
| `crates/arkflow-server/` | Control plane (Hub–Agent) |
| `crates/arkflow-wasm/` | Browser wasm sandbox (standalone nested workspace) |
| `docs/` | Docusaurus site; `console/` is a separate Vite app |
| `openspec/` | Spec-driven change workflow; `specs/` are authoritative |

## Contribute a component

The same pattern for every component kind (input, output, processor,
buffer, codec):

1. Implement the trait + builder trait (`InputBuilder`, `ProcessorBuilder`, …)
   in `arkflow-plugin`.
2. Register via `register_*_builder()` in the plugin's `init()`, and wire
   that `init()` from the kind's `init()` in the plugin's `mod.rs`.
3. Register the component's schema metadata — a hand-written schema cannot
   drift from the serde struct the builder deserializes:
   `metadata_conformance.rs` checks this on every workspace test run.
4. Add an example YAML under `examples/` **and** register it in
   `docs/reference/example-manifest.json` — the example is deep-validated
   through the real engine parser in CI.
5. Add the docs page with `components:` front matter, the README bullets in
   both `README.md` and `README_zh.md`, and regenerate the inventory if the
   schema changed:

```bash
ARKFLOW_REGENERATE_DOCS=1 cargo test -p arkflow-plugin --test docs_inventory_snapshot
```

Everything in steps 4–5 is CI-checked (`pnpm docs:check` fails on a missing
inventory bullet, an unregistered example, a broken internal link, or an
unclassified YAML block).

## Contribute documentation

Documentation lives with the code and passes the same review. The contract:

- A page helps a reader complete a task, understand a behavior, or look up
  a precise reference — state prerequisites near the top of task pages.
- Every ` ```yaml ` block carries a classification marker
  (`validate=full`, `validate=fragment wrap=<kind>`, or
  `validate=foreign reason="..."`) — snippets are validated through the
  real engine parser, so a snippet that cannot run is a CI failure, not a
  cosmetic issue.
- The zh-Hans tree mirrors the English one structurally (front matter,
  ownership, byte-identical YAML fences); translations may lag prose, but
  never structure — see [DOCUMENTATION.md](https://github.com/arkflow-rs/arkflow/blob/main/docs/DOCUMENTATION.md)
  for the linking rules between locales.

```bash
cd docs
pnpm install --frozen-lockfile
pnpm docs:check   # the same gate CI runs
pnpm build
```

## Propose a large change

Behavioral changes beyond a single component go through the OpenSpec
workflow: a proposal with a **Non-goals** section, WHEN/THEN scenarios for
the affected specs, then implementation and archive. `openspec/PLANNING.md`
holds the strategy context; `openspec/specs/` is the authoritative behavior
record (for example, read `input-durability` before touching ack/state/
recovery code).

## Pull requests

- Small and surgical beats large and speculative — every changed line
  should trace to the change being made.
- CI runs the workspace tests, clippy, Rustfmt, the docs gates, and the
  wasm guard; keep the branch green before requesting review.
- If your change touches ack/state/recovery, note which spec scenarios
  cover it in the PR description.

## Review ownership

- Component pages: component maintainer and documentation reviewer.
- Concepts/configuration: runtime or API maintainer.
- Deployment/control plane: operations or control-plane maintainer.
- Release/version pages: release maintainer.

If ownership is unclear, request review from the maintainers of the changed
implementation area and explain the intended reader journey in the pull
request.

## Reporting issues

One issue per problem, with: the config that reproduces it (secrets
redacted), the command line, the observed vs expected behavior, and the
`arkflow --version` output. Feature requests work best as the use case
first — what are you trying to ship? — the implementation sketch can follow.
