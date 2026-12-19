## ADDED Requirements

### Requirement: New and changed maintained pages SHALL ship with zh-Hans counterparts in the same change

Every maintained page added or substantially changed by a documentation change SHALL include a zh-Hans counterpart in the same pull request. The counterpart SHALL preserve front-matter identity, heading structure, `components:` ownership, and YAML fence content. Pages outside the maintained tree or explicitly marked as generated MAY be exempt, but the exemption SHALL be recorded.

#### Scenario: A new page is added without a translation

- **WHEN** a pull request adds a maintained page but no zh-Hans counterpart
- **THEN** the documentation check fails naming the missing translation

#### Scenario: A translated page drifts structurally

- **WHEN** the English page gains a section, YAML fence, or link that the zh-Hans page lacks
- **THEN** the freshness report lists the structural mismatch for the translator

### Requirement: Translation freshness SHALL include structure parity, not only commit time

The documentation tooling SHALL report translation freshness using both commit recency and structural parity between the English source and the zh-Hans counterpart (at minimum heading count, YAML fence count, link count, and front-matter identity). The report SHALL be produced in CI as an artifact and SHALL name the affected page and the mismatched structure.

#### Scenario: A translation is old but structurally intact

- **WHEN** the English page's last commit is newer than the translation's but the structures match
- **THEN** the report lists the page as a recency candidate, not as a structural failure

#### Scenario: A translation misses a new section

- **WHEN** the English page contains a section absent from the zh-Hans page
- **THEN** the report lists the missing heading and the page for owner review
