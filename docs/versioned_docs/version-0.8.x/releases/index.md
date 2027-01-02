---
sidebar_position: 1
description: Release notes and upgrade guidance for ArkFlow.
---

# Release notes

This section tracks user-visible changes for each ArkFlow release, with the
upgrade steps and breaking changes that need action before a rollout. The
repository [CHANGELOG.md](https://github.com/arkflow-rs/arkflow/blob/main/CHANGELOG.md)
is the complete record; these pages are the task-oriented summary.

## Releases

| Version | What's new | Documentation snapshot |
| --- | --- | --- |
| [0.8.0 (current stable)](/docs/releases/0.8.0) | `arkflow-agent` MCP packages, relocatable bundled Python runtime, Linux DWARF strip, watermark end-of-input fix | [0.8.x](/docs/0.8.x/) |
| [0.7.0](/docs/releases/0.7.0) | Previous release line — fleet hardening, per-node identity, feature-gated builds, durable DLQ, Iceberg output | [0.7.x](/docs/0.7.x/) |
| 0.6.x | Previous release line | [0.6.x](/docs/0.6.x/) |
| 0.5.x | Historical | 0.5.x |
| 0.3.x | Historical | 0.3.x |
| 0.2.x | Historical | 0.2.x |

Older snapshots (0.6.x and earlier) are English-first. The current tree, 0.8.x,
and 0.7.x ship with zh-Hans translations.

## Reading a release page

Each release page states:

- **What's new** — user-visible capabilities grouped by area.
- **Breaking changes** — configuration keys, defaults, or behavior that require
  action.
- **Upgrade steps** — the supported source versions and the exact sequence.
- **Deprecations** — what still works but will be removed later.

The version dropdown switches between documentation snapshots. A page that
exists only in the current tree has not been released yet; check the release
page before relying on it.

## Related pages

- [Compatibility and upgrade matrix](/docs/reference/compatibility)
- [Versioning policy](/docs/reference/versioning)
- [Route migration map](/docs/migration/routes)
