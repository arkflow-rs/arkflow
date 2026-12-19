## ADDED Requirements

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
