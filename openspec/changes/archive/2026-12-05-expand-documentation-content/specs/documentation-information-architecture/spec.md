## ADDED Requirements

### Requirement: Navigation SHALL expose Concepts and Configuration groups

The documentation navigation SHALL include a Concepts group and a Configuration group as first-class reviewable groups. The Concepts group SHALL include at least event-time and watermarks, stream joins, delivery and durability, backpressure and buffering, and distributed execution. The Configuration group SHALL provide a single entry point for engine configuration, feature gating, secret references, and control-plane startup configuration. Existing `concepts/*` compatibility stubs MAY remain as redirects but SHALL NOT be the only route to concept content.

#### Scenario: A reader looks for event-time semantics

- **WHEN** a reader opens the sidebar
- **THEN** the Concepts group exposes an event-time and watermarks page that explains the semantics and links to the detailed job and distributed-job pages

#### Scenario: An operator looks for configuration guidance

- **WHEN** an operator opens the Configuration group
- **THEN** the group exposes engine configuration, feature gating, secret references, and control-plane startup configuration from one coherent path

### Requirement: Navigation SHALL expose the product overview and release notes

The documentation SHALL provide a product overview page (what ArkFlow is, why it exists, supported scenarios) and a Release Notes/What's New entry reachable from the top-level navigation. The landing page SHALL offer explicit paths for Python SDK/embedded use, vector and AI pipelines, and operator/fleet use.

#### Scenario: A visitor evaluates ArkFlow

- **WHEN** a visitor opens the documentation landing page
- **THEN** they can reach the product overview, the Python SDK path, the vector/AI path, and the fleet operator path without sidebar discovery

#### Scenario: A user checks what changed in a release

- **WHEN** a user opens the Release Notes entry from the top-level navigation
- **THEN** they see the latest release's What's New and upgrade notes and can select older releases
