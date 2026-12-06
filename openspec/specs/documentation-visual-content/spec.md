# documentation-visual-content Specification

## Purpose
TBD - created by archiving change expand-documentation-content. Update Purpose after archive.
## Requirements
### Requirement: Architecture and operations topics SHALL include diagrams

Maintained pages that describe architecture, data flow, durability, state, or distributed execution SHALL include at least one diagram rendered from source (mermaid) illustrating the described flow or topology. Diagrams SHALL have a caption, SHALL render legibly in both light and dark themes, and SHALL be maintained alongside the prose they illustrate.

#### Scenario: A reader opens the architecture topic

- **WHEN** a reader opens the product overview or build architecture page
- **THEN** a diagram shows the end-to-end data flow and the page links it to the relevant concept and reference pages

#### Scenario: A diagram falls out of date

- **WHEN** a change alters a documented flow or topology
- **THEN** the affected diagram is updated in the same change and the documentation check still passes

### Requirement: Console walkthroughs SHALL include screenshots with alternative text

Pages that document the web console SHALL include screenshots for the workflows they describe, stored under `docs/static/img/console/` with deterministic names and a light/dark pair where the console supports both themes. Every screenshot SHALL have non-empty alternative text and a caption stating the workflow shown. Screenshots SHALL be updated when the corresponding console UI changes.

#### Scenario: A reader follows the console walkthrough

- **WHEN** a reader opens the console page for RBAC, pagination, events, approvals, or AI Copilot
- **THEN** each described workflow has a screenshot with alternative text and a caption

#### Scenario: A screenshot is missing or stale

- **WHEN** the documentation build checks a page that references a console screenshot
- **THEN** a missing image or empty alternative text fails the check, and the release checklist requires screenshot review

