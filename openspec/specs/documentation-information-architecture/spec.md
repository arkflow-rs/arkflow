# Purpose

Define the task-oriented information architecture and curated navigation for ArkFlow documentation.
## Requirements
### Requirement: Documentation SHALL provide curated task-oriented navigation
The site SHALL expose explicit, reviewable navigation groups for starting, building pipelines, understanding concepts, configuring, operating, using components/reference, and contributing.

#### Scenario: New user finds the first pipeline path
- **WHEN** a visitor opens the documentation landing page
- **THEN** the page links to installation, quickstart, configuration basics, and the next-step component/reference paths without requiring sidebar discovery.

#### Scenario: Navigation change is reviewed
- **WHEN** a document is added, removed, or renamed
- **THEN** the corresponding sidebar/redirect change is represented in version-controlled configuration and can be reviewed independently of filesystem ordering.

### Requirement: Documentation SHALL distinguish content by user intent
Each maintained page SHALL belong to a recognizable tutorial, how-to, concept, reference, operations, or contribution path, and landing pages SHALL explain the intended audience and prerequisite.

#### Scenario: Operator searches for deployment guidance
- **WHEN** an operator enters through the operations section
- **THEN** deployment, configuration, observability, troubleshooting, and recovery guidance are reachable as a coherent path.

#### Scenario: Existing path is renamed
- **WHEN** a page moves to the new information architecture
- **THEN** an internal redirect or compatibility stub preserves the old route until the documented migration policy allows removal.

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

