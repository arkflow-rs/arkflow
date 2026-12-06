# Purpose

Define versioning, release, archival, compatibility, and audit rules for ArkFlow documentation.
## Requirements
### Requirement: Documentation SHALL define a version and release lifecycle
The project SHALL document which version is current, which versions remain supported, when snapshots are created, how incompatible changes are labeled, and when old versions are archived.

#### Scenario: A release is prepared
- **WHEN** maintainers prepare a release
- **THEN** the release checklist verifies current docs, version metadata, links, examples, generated references, and the version dropdown before publication.

#### Scenario: A feature is unavailable in an older version
- **WHEN** a reader views a versioned page for a release that does not support the feature
- **THEN** the page clearly states the compatibility boundary and directs the reader to the supported version or alternative.

### Requirement: Documentation releases SHALL be reproducible and auditable
The repository SHALL record the commands and inputs used to generate/validate the published docs and SHALL make the resulting version/build status visible in CI artifacts or release notes.

#### Scenario: A published site is investigated
- **WHEN** a maintainer needs to reproduce a documentation build
- **THEN** the selected version, dependency lockfile, validation command, and build result are available from repository or CI records.

### Requirement: Product versioning policy and upgrade guidance SHALL be documented

The documentation site SHALL include a versioning page (in both English and the zh-Hans tree) defining the semantic versioning commitment, what the v1.0 public surface freeze covers, and step-by-step upgrade guidance between versions. The page SHALL complement, not duplicate, the documentation snapshot compatibility page.

#### Scenario: A user upgrades a deployment

- **WHEN** a user reads the versioning page before upgrading an ArkFlow deployment
- **THEN** they find the supported upgrade path, configuration or API breaking changes to review, and pointers to the changelog

#### Scenario: The zh-Hans tree is checked

- **WHEN** the English versioning page is added or changed
- **THEN** the zh-Hans mirror page exists with equivalent content, and `pnpm docs:check` passes

### Requirement: Each release SHALL publish a documentation snapshot, What's New, and upgrade guidance

For every minor or major ArkFlow release, the documentation SHALL publish a versioned snapshot, a What's New/Release Notes page describing user-visible changes, breaking changes, and deprecations, and step-by-step upgrade guidance. The version dropdown SHALL include the new release, the Release Notes navigation SHALL link to it, and the zh-Hans locale SHALL provide an equivalent page. The release checklist SHALL verify the snapshot, links, examples, version metadata, and screenshots before publication.

#### Scenario: A v0.7.0 release is prepared

- **WHEN** maintainers prepare the v0.7.0 release
- **THEN** the version dropdown includes 0.7.x, the Release Notes page lists what's new and breaking changes, and the upgrade guide describes the steps from the previous supported version

#### Scenario: A user upgrades between versions

- **WHEN** a user reads the upgrade guide before upgrading
- **THEN** they find the supported source and target versions, the configuration and API breaking changes to review, and links to the changelog and affected pages

### Requirement: Release notes SHALL be discoverable from both navigation and the changelog

The documentation navigation and the repository changelog SHALL link to each other's release records so that a reader can move from a version entry to its detailed What's New page and back.

#### Scenario: A reader arrives from the changelog

- **WHEN** a reader follows a release entry from `CHANGELOG.md`
- **THEN** the corresponding What's New page opens and links back to the changelog entry

