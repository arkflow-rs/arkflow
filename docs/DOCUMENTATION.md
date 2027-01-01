# Documentation system

ArkFlow uses Docusaurus. The maintained documentation is organized into five
audience-facing areas: get started, build, SQL, operate, and reference, plus
a develop area for contributors. The unversioned tree is the primary site
(`lastVersion: 'current'`); released snapshots hang off `/docs/<version>` and
are switched with the version dropdown.

## Source of truth

The component reference is generated from the engine registry, not maintained by hand:

- `reference/component-inventory.json` is a **generated artifact** (format version 2) exported from the Rust component registry. Never edit it by hand.
- `static/config-schema.json` is the engine configuration JSON Schema, generated the same way and published as a site asset for [IDE auto-completion](docs/reference/ide-schema.md).
- A Rust snapshot test keeps both files in sync with the code. When the registry or schema changes, `cargo test --workspace` fails until you regenerate:

```bash
ARKFLOW_REGENERATE_DOCS=1 cargo test -p arkflow-plugin --test docs_inventory_snapshot
```

- Each page under `docs/docs/components/` declares the components it documents in front matter. A bare name takes its kind from the page's directory; use `kind/name` when a page needs to be explicit:

```yaml
---
components: [arrow_to_json, json_to_arrow]   # or: [temporary/redis]
---
```

`pnpm docs:check` validates ownership bidirectionally: an inventory entry with no declaring page is an error, and a page declaring an unknown or wrong-kind component is an error.

## Local workflow

```bash
cd docs
pnpm install --frozen-lockfile
pnpm docs:check
pnpm build
```

`docs:check` is the same command used by CI. It validates front matter, internal Markdown links, component inventory coverage against the generated registry export, example manifests, and generated-reference markers. `pnpm components:generate` regenerates the component table on `docs/reference/component-inventory.md` from the committed inventory; `pnpm components:check` verifies the table is reproducible.

Example YAML files under `examples/` that are registered in `reference/example-manifest.json` are deep-validated by a Rust workspace test (the same checks as `--validate`). An example that cannot be validated offline carries an explicit `"validate": false` entry with a reason in the manifest.

## Inline YAML blocks

Every fenced ` ```yaml ` block in the maintained tree (`docs/docs/`) carries a
classification in the fence metastring; the metastring is Docusaurus metadata
and is never rendered or copied. Both gates — `pnpm docs:check` and the Rust
snippet test (`crates/arkflow/tests/docs_snippets_validate.rs`) — enforce the
same vocabulary; an unclassified block or an unknown marker is an error.

| Marker | Meaning | Validation |
| --- | --- | --- |
| `validate=full` | Complete ArkFlow configuration | Parsed and semantically validated through the real engine config parser |
| `validate=fragment wrap=<kind>` | Snippet; a wrap template completes it | Wrapped, then validated like `full` |
| `validate=foreign reason="..."` | Non-ArkFlow YAML (k8s manifest, prometheus config, illustrative-only) | YAML well-formedness only; the reason is required |

Wrap kinds for `fragment`:

- `wrap=input` — the block carries the stream's `input:` section and merges
  over a stub (`output: {type: drop}`)
- `wrap=output` — the block carries the `output:` section (stub input is
  `input: {type: memory}`)
- `wrap=processors` — the block is the `pipeline.processors:` list, or a
  `pipeline:` mapping containing it
- `wrap=durability` / `wrap=buffer` / `wrap=stream` — the block carries
  stream-level sections (`durability:`, `buffer:`, or a hybrid like
  `temporary:` + `pipeline:`)
- `wrap=codec` — the block carries a `codec:` section; it merges under the
  stream's input
- `wrap=engine` — the block is a mapping merged into the engine root
  (`logging:`, `jobs:`, ...) alongside a minimal stream

Every wrapped snippet is validated after parsing by asserting the parsed
configuration contains the snippet at its wrap target, so a section cannot be
silently dropped by config deserialization.

If a snippet cannot pass validation (it documents an intentionally invalid
state, or depends on external resources), classify it `validate=foreign` with
a reason — silent skipping is not permitted.

```md
```yaml validate=fragment wrap=input
input:
  type: generate
  ...
```
```

## Area owners and freshness review

Each maintained area has a named owner responsible for review when a
component, configuration key, or behavior changes. The openspec change
workflow requires docs tasks to name the affected pages; reviewers route them
to the area owner. A quarterly freshness review runs
`pnpm docs:i18n-report` and triages stale or structurally drifted pages into
the owner's queue.

| Area | Pages | Owner | Escalation |
| --- | --- | --- | --- |
| Build (streams, jobs, durability) | `docs/build/**` | engine maintainers | open a `docs:` issue tagged `area/build` |
| SQL language + cookbook | `docs/sql/**` | engine maintainers | `area/sql` |
| Operate + control plane runbooks | `docs/operate/**` | control-plane maintainers | `area/operate` |
| Reference (CLI, API, configuration, compatibility) | `docs/reference/**` | control-plane maintainers | `area/reference` |
| SDK (Python) | `docs/sdk/**` | SDK maintainers | `area/sdk` |
| Concepts | `docs/concepts/**` | engine maintainers | `area/concepts` |
| Release notes | `docs/releases/**` | release manager (rotating) | `area/release` |

(Owner aliases resolve to the maintainer team in
`CODEOWNERS`/GitHub review routing; when in doubt, open the issue and let
triage assign it.)

## MDX component family (site-wide)

The S1 documentation components are registered in `src/theme/MDXComponents/`
and can be used from any `.md`/`.mdx` page without an import. Authoring
rules that keep MDX happy (JSX tags flush-left, blank lines around block
content) apply to all of them:

- `<Steps>` + `<Step title="...">` — vertical step rail for tutorials;
  numbers are derived from the child position.
- `<Tabs groupId="...">` — stock Docusaurus tabs (capsule styling); a
  `groupId` synchronizes the selection across pages.
- `<CodeGroup diff={false} focusLines={[3]}>` — multi-file code card; the
  children are ordinary fenced blocks and each fence's `title=` meta names
  its tab. `diff` highlights `+ `/`- ` line prefixes; `focusLines` washes
  the given 1-based lines. The `Try in Playground` action ships with S2.
- `<ParamField name type required default since>` — parameter definition
  card; replaces >3-column parameter table walls.
- `<HoverCard k="kafka">` — inline reference popover; `k` is a key in
  `src/data/hovercards.ts` (bilingual entries). The card body is a lazy
  chunk, so using it costs reading pages nothing upfront.
- `<Topology nodes={[...]} edgeLabels={[...]} direction?>` plus
  `<TopologyCard>/<StateDot>/<LaneBadge>` — structured diagram cards on
  the 8px dot-grid canvas; prefer these over mermaid for linear pipelines.
- `<Playground>` (S2) — embedded browser sandbox (SPEC §4.1). The child
  fenced YAML block is the initial config; the editor chunk loads when the
  shell becomes visible, the wasm engine loads on the first Run. The
  engine is the real `arkflow-wasm` L1 (validate + DAG export; `run_sample`
  always rejects). The chunk under `static/wasm/` is built at build time by
  `scripts/build-wasm-chunk.mjs` (wasm-bindgen web glue + wasm-opt); with
  the toolchain missing the build still succeeds and the Playground
  renders its honest degradation card. Sample presets live in
  `src/data/playground-presets.json` and are validated against the real
  engine on every chunk build — a failing preset fails the build.
  `<CodeGroup tryInPlayground>` adds the deep-link button (fullscreen
  `/playground#config=<base64url>`).
- `<ConceptScope concept="watermark|dlq|backpressure|exactly-once">` (S2)
  — deterministic data-flow microscope (SPEC §4.3). Scene scripts and the
  English caption/counter copy live in `src/components/mdx/conceptScenes.ts`;
  zh-Hans must cover every `af.scope.*` id in `i18n/zh-Hans/code.json`
  (CI gate). One auto-pass stops on the end state; `prefers-reduced-motion`
  never auto-plays.
  Remaining mermaid fences render in the styled frame automatically.
- `<Workbench>` + `<WorkbenchMain>` + `<WorkbenchPanel>` — the two-column
  workbench layout (SPEC §1.3). Requires front matter
  `layout: workbench` (and `hide_table_of_contents: true`); below 1200px
  the panel stacks back into the reading flow.

## Screenshots and diagrams

- Architecture, data-flow, state, and topology figures use **mermaid**, kept
  in the same page and same PR as the prose they illustrate, with a lead-in
  sentence before each figure.
- Console screenshots live under `static/img/console/<page>-<theme>.png`
  (deterministic names; one light and one dark file per workflow). Every
  image reference must carry non-empty alternative text and a caption
  stating the workflow shown — `pnpm docs:check` enforces existence and alt
  text.
- For the bilingual step-by-step operator guides, use
  `<ControlPlaneScreenshot step="…" alt="…"/>` directly after a short
  instruction. Place four real, lossless captures in
  `static/img/console/workflows/<step>-{en,zh}-{light,dark}.webp`. The component
  displays only the reader's locale and theme; clicking opens the original
  resolution. These are action-specific illustrations, not replacements for
  the existing overview gallery.
- Capture on a fresh, isolated Hub + Agent + Console with synthetic records.
  Use the real English/Chinese switch and light/dark settings; never translate
  text onto a screenshot, apply a color filter, seed a fake API response or
  show a bearer token. For publish/rollback, capture the target's observed
  version, not just an accepted toast. For credentials and webhooks, capture
  the form or metadata rather than one-time values. External IdP sign-in
  and provider responses require their own real, approved fixtures.
- **Screenshots follow the UI.** A console change that alters a screenshotted
  workflow re-shoots the affected pair in the same PR; the release checklist
  includes a screenshot review before publication.

## Change coverage

`pnpm docs:check` and the snippet tests validate structure and snippet parseability — they cannot detect a shipped feature that no page documents, or a prose assertion the implementation has superseded (e.g. a "future work" note whose feature has landed). The change workflow closes that gap: an openspec change with a user-visible surface (a new config field, a new component, changed runtime semantics) carries docs tasks covering both `docs/docs/` and the zh-Hans counterpart before it archives; stale prose found later is fixed directly under the same validation gates.

## Version policy

The unversioned `docs/docs/` tree is the next/current development documentation. Versioned trees are release snapshots and are changed only for release corrections or explicit backports; generation and ownership checks apply to the unversioned tree only. A release checklist must verify links, examples, inventory, build output, and the version dropdown before publication.

Keep `docs/published-version.json` pinned to the last verified public release while preparing a candidate. After the tag, release assets, and images are public and installable, update the pin, regenerate the homepage data, and promote the matching preview snapshot in both locales.

When a page moves, keep a redirect or compatibility stub until the route migration is announced. When a feature is unavailable in a versioned tree, add a compatibility note that points to the supported version.

## Internationalization (zh-Hans)

English is the canonical documentation locale, served at the site root. Simplified Chinese (`zh-Hans`) is a progressive translation layer under `/zh-Hans/`: untranslated routes render the English content with localized chrome, so partial coverage is a supported steady state.

- **Never translated:** versioned trees (`versioned_docs/`). Blog posts are
  translated on release announcements only. The first-mile translation set is
  `get-started/`, `getting-started/`, `concepts/`, and the core build pages
  (`build/index`, `build/architecture`, `build/streams`, `build/jobs`).
- **Old snapshots are English-first** (recorded decision, 0.7.0): zh-Hans
  ships for the current tree and 0.7.x; 0.6.x-and-older snapshots stay
  English-first and state this on the [release index](#). Translating them is
  a P2 evaluation, not a commitment.
- **Translations may lag.** English is the single upstream: when you change an English page that has a counterpart under `docs/i18n/zh-Hans/docusaurus-plugin-content-docs/current/`, update the translation in the same PR when practical, or accept that it lags. Content staleness never fails a gate; structure does (below).
- **What a translation must preserve** (enforced by `pnpm docs:check`): the English counterpart must exist at the mirrored path; front-matter identity (`id`, `slug`, `sidebar_position`, `sidebar_label`) and the `components:` list must be byte-equal to the English page; and every ` ```yaml ` fence — both the classification metastring and its content — must be byte-identical to the English fence. Only `title`, `description`, headings, and prose are the translation surface.
- **Linking rules** (a Docusaurus constraint: a localized build resolves file-relative links only within its own locale tree): in translated pages, file-relative links may only target pages that also exist in the localized tree; link untranslated pages by their locale-prefixed absolute route, e.g. `[配置参考](/zh-Hans/docs/reference/configuration)` — the route renders the English fallback content. Conversely, an English page that has no translation must NOT use file-relative links to pages that are translated; link them by their absolute route (`/docs/build/streams`) instead — `pnpm docs:check` pre-detects violations of both directions, since the localized build would otherwise fail with an unresolved-link error. Site chrome (navbar, footer, sidebar categories) is translated in `docs/i18n/zh-Hans/*.json`; config-level strings (tagline, announcement bar) live in `docs/docusaurus.config.localized.json` keyed by locale. Directory number prefixes (`0-inputs/`, `2-processors/`) are stripped from routes — absolute links must use the unprefixed path (`/zh-Hans/docs/components/outputs/qdrant`, not `/zh-Hans/docs/components/3-outputs/qdrant`).
- **Freshness report**: run `pnpm docs:i18n-report` (add `--verbose` via `node scripts/i18n-freshness-report.mjs --verbose`) to list stale-candidate translations — pages whose English source was committed more recently than their `zh-Hans` counterpart — plus coverage statistics. The report is informational only: staleness never fails a gate, per the drift policy above.

## Release checklist

- [ ] `ARKFLOW_REGENERATE_DOCS=1 cargo test -p arkflow-plugin --test docs_inventory_snapshot` is a no-op (inventory and schema asset current).
- [ ] `pnpm docs:check` passes.
- [ ] `pnpm build` passes with no new broken-link warnings.
- [ ] Quickstart and release-sensitive examples are validated by the workspace example test.
- [ ] Supported versions and version dropdown are correct.
- [ ] Console screenshots referenced by maintained pages match the released
  console UI (light/dark pairs render legibly; alt text non-empty).
- [ ] The build command, lockfile, and result are recorded in CI artifacts.
