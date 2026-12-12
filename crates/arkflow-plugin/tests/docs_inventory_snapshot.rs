/*
 *    Licensed under the Apache License, Version 2.0 (the "License");
 *    you may not use this file except in compliance with the License.
 *    You may obtain a copy of the License at
 *
 *        http://www.apache.org/licenses/LICENSE-2.0
 *
 *    Unless required by applicable law or agreed to in writing, software
 *    distributed under the License is distributed on an "AS IS" BASIS,
 *    WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *    See the License for the specific language governing permissions and
 *    limitations under the License.
 */

//! Snapshot enforcement for the generated documentation artifacts.
//!
//! `docs/reference/component-inventory.json` and
//! `docs/static/config-schema.json` must always match the live component
//! registry and engine schema. The committed files are the seam between the
//! Rust CI (code → JSON, enforced here) and the Node docs CI (JSON → pages,
//! enforced by `docs:check`), so the docs pipeline never needs a Rust
//! toolchain.
//!
//! Inventory format v3 splits each component entry into two halves:
//!
//! - **Registry-owned** (kind, name, description, config schema/example,
//!   cargo feature) — regenerated here, never hand-edited;
//! - **Editorial** (`capabilities`, `scenarios`, `aliases`, `minimal_yaml`)
//!   — maintained in the committed inventory (the single source of truth the
//!   site generator reads) and preserved verbatim by regeneration.
//!
//! Regenerate the committed artifacts with:
//!
//! ```text
//! ARKFLOW_REGENERATE_DOCS=1 cargo test -p arkflow-plugin --test docs_inventory_snapshot
//! ```

use std::path::PathBuf;

/// Guard: this test asserts the FULL component inventory (registry,
/// metadata, schemas, examples) and therefore only makes sense in a default
/// all-families build. Under a reduced feature set it would report spurious
/// drift, so refuse loudly with the fix instead (spec:
/// `build-feature-gating`, generated-artifacts determinism).
fn require_default_features() {
    // `if`+`panic!` rather than `assert!`: under a default build the cfg!
    // folds to a constant and clippy::assertions_on_constants would deny
    // assert! with a constant condition.
    if !cfg!(feature = "connectors-kafka") {
        panic!(
            "this gate asserts the full component inventory and must run with the \
             default (all families) feature set; rebuild without --no-default-features \
             (see the add-cargo-feature-gating change)"
        );
    }
}

const REGEN_ENV: &str = "ARKFLOW_REGENERATE_DOCS";
const REGEN_COMMAND: &str =
    "ARKFLOW_REGENERATE_DOCS=1 cargo test -p arkflow-plugin --test docs_inventory_snapshot";

/// Editorial inventory-v3 fields that live in the committed file instead of
/// the registry. Keep in sync with `docs/scripts/docs-check.mjs` (which
/// validates their vocabulary and completeness).
const EDITORIAL_FIELDS: &[&str] = &["capabilities", "scenarios", "aliases", "minimal_yaml"];

/// Copy the editorial v3 fields of each component from the committed
/// inventory into the freshly generated document. Components that no longer
/// exist upstream simply lose their editorial data; new components start
/// without it until the committed file documents them.
fn merge_editorial_fields(generated: &mut serde_json::Value, committed: &serde_json::Value) {
    let Some(committed_components) = committed.get("components").and_then(|c| c.as_array()) else {
        return;
    };
    let editorial: std::collections::HashMap<String, &serde_json::Value> = committed_components
        .iter()
        .filter_map(|c| {
            let kind = c.get("kind")?.as_str()?;
            let name = c.get("name")?.as_str()?;
            Some((format!("{kind}:{name}"), c))
        })
        .collect();
    let Some(components) = generated
        .get_mut("components")
        .and_then(|c| c.as_array_mut())
    else {
        return;
    };
    for component in components {
        let key = format!(
            "{}:{}",
            component
                .get("kind")
                .and_then(|k| k.as_str())
                .unwrap_or_default(),
            component
                .get("name")
                .and_then(|n| n.as_str())
                .unwrap_or_default(),
        );
        let Some(committed_component) = editorial.get(&key) else {
            continue;
        };
        let Some(object) = component.as_object_mut() else {
            continue;
        };
        for field in EDITORIAL_FIELDS {
            if let Some(value) = committed_component.get(*field) {
                object.insert((*field).to_string(), value.clone());
            }
        }
    }
}

fn docs_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../docs")
        .canonicalize()
        .expect("docs directory exists next to the workspace")
}

fn serialize(value: &serde_json::Value) -> String {
    let mut pretty = serde_json::to_string_pretty(value).expect("values serialize");
    pretty.push('\n');
    pretty
}

#[test]
fn committed_docs_artifacts_match_the_registry() {
    require_default_features();
    arkflow_plugin::initialize().expect("the built-in component catalogue registers");

    // The committed inventory is read (when present) so its editorial v3
    // fields survive regeneration; the schema artifact is pure registry
    // output and never merges. A committed file that cannot be read back or
    // parsed must abort regeneration — silently skipping preservation would
    // overwrite every capability/scenario/alias/fragment in one go.
    let mut inventory = arkflow_core::component::export_registry();
    let committed_path = docs_root().join("reference/component-inventory.json");
    match std::fs::read_to_string(&committed_path) {
        Ok(committed) => {
            let committed_value: serde_json::Value = serde_json::from_str(&committed)
                .unwrap_or_else(|error| {
                    panic!(
                        "the committed inventory does not parse ({error}); regenerating now would \
                     lose all editorial v3 fields — fix reference/component-inventory.json first"
                    )
                });
            merge_editorial_fields(&mut inventory, &committed_value);
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            // First-time generation: nothing committed to preserve.
        }
        Err(error) => panic!(
            "cannot read the committed inventory ({error}); regenerating now would lose all \
             editorial v3 fields"
        ),
    }

    let artifacts = [
        (
            docs_root().join("reference/component-inventory.json"),
            serialize(&inventory),
            "component inventory",
        ),
        (
            docs_root().join("static/config-schema.json"),
            serialize(&arkflow_core::component::build_config_schema()),
            "engine configuration schema",
        ),
    ];

    if std::env::var(REGEN_ENV).ok().as_deref() == Some("1") {
        for (path, content, label) in &artifacts {
            if let Some(parent) = path.parent() {
                std::fs::create_dir_all(parent).expect("target directory is creatable");
            }
            std::fs::write(path, content).unwrap_or_else(|e| panic!("cannot write {label}: {e}"));
            println!("regenerated {}", path.display());
        }
        return;
    }

    let mut stale = Vec::new();
    for (path, content, label) in &artifacts {
        match std::fs::read_to_string(path) {
            Ok(committed) if committed == *content => {}
            Ok(_) => stale.push(format!(
                "- {} ({}) does not match the live registry",
                path.display(),
                label
            )),
            Err(e) => stale.push(format!(
                "- {} ({}) cannot be read: {}",
                path.display(),
                label,
                e
            )),
        }
    }

    assert!(
        stale.is_empty(),
        "documentation artifacts are stale:\n{}\nRegenerate with: {}",
        stale.join("\n"),
        REGEN_COMMAND
    );
}
