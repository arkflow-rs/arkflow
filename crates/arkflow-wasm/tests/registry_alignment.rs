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

//! Playground whitelist ↔ generated component inventory alignment (v3).
//!
//! `docs/reference/component-inventory.json` is generated from the real
//! plugin registry, so this test is the drift alarm: the sandbox may only
//! advertise components that actually exist in the engine, under the same
//! kind. Failure here means the whitelist was edited by hand out of sync
//! with the registry.

use std::path::Path;

use arkflow_wasm::registry::{advertised_components, PLAYGROUND_COMPONENTS};
use serde_json::Value;

#[test]
fn whitelist_matches_the_component_inventory() {
    let manifest = env!("CARGO_MANIFEST_DIR");
    let inventory_path = Path::new(manifest)
        .join("../../docs/reference/component-inventory.json")
        .canonicalize()
        .expect("inventory path resolves");
    let inventory: Value =
        serde_json::from_str(&std::fs::read_to_string(&inventory_path).expect("inventory exists"))
            .expect("inventory is valid JSON");
    assert_eq!(
        inventory["version"], 3,
        "inventory schema version changed; revisit the whitelist contract"
    );

    let components = inventory["components"]
        .as_array()
        .expect("components array");
    let find = |kind: &str, name: &str| {
        components
            .iter()
            .find(|component| component["kind"] == kind && component["name"] == name)
    };

    let streamed = components
        .iter()
        .filter(|component| component["kind"] != "temporary")
        .count();
    assert_eq!(streamed, PLAYGROUND_COMPONENTS.len());
    for entry in PLAYGROUND_COMPONENTS {
        let kind = serde_json::to_value(entry.kind)
            .ok()
            .and_then(|value| value.as_str().map(str::to_owned))
            .expect("ComponentKind serializes to the inventory kind strings");
        assert!(
            find(&kind, entry.name).is_some(),
            "whitelisted {}.{} does not exist in component-inventory.json (v3) — \
             the sandbox must not advertise components the engine lacks",
            kind,
            entry.name
        );
    }

    // Nothing hidden: the advertised list must be the full whitelist.
    let advertised = advertised_components();
    assert_eq!(advertised.len(), PLAYGROUND_COMPONENTS.len());
    let by_kind = |kind: &str, name: &str| {
        advertised
            .iter()
            .find(|item| item["kind"] == kind && item["name"] == name)
            .unwrap()["support"]
            .clone()
    };
    assert_eq!(by_kind("input", "memory"), "execute");
    assert_eq!(by_kind("buffer", "memory"), "execute");
    assert_eq!(by_kind("codec", "debezium_json"), "execute");
    assert_eq!(by_kind("processor", "batch"), "execute");
    // Base build: the bounded sandbox SQL subset. Heavy build (phase2): the
    // real DataFusion processor, so full execute. Both labels must hold —
    // the test runs against either feature set.
    let expected_sql_support = if cfg!(feature = "phase2") {
        "execute"
    } else {
        "subset"
    };
    assert_eq!(by_kind("processor", "sql"), expected_sql_support);
    let expected_protobuf_support = if cfg!(feature = "phase2") {
        "execute"
    } else {
        "structure"
    };
    assert_eq!(
        by_kind("processor", "protobuf_to_arrow"),
        expected_protobuf_support
    );
    assert_eq!(by_kind("codec", "protobuf"), expected_protobuf_support);
    assert_eq!(by_kind("input", "sql"), "structure");
    assert_eq!(by_kind("output", "sql"), "structure");
    assert_eq!(by_kind("buffer", "sliding_window"), "rejected");
    assert_eq!(by_kind("input", "kafka"), "structure");
}

#[test]
fn deprecated_entries_are_explicit_and_at_least_one_exists() {
    // The deprecated-rejection smoke state depends on the registry carrying
    // at least one deprecated entry; adding more is fine (each one is an
    // intentional declaration), losing all of them breaks the contract.
    let deprecated: Vec<_> = PLAYGROUND_COMPONENTS
        .iter()
        .filter(|entry| entry.deprecated)
        .collect();
    assert!(
        !deprecated.is_empty(),
        "the deprecated-rejection contract needs at least one deprecated entry"
    );
    assert!(deprecated.iter().all(|entry| !entry.name.is_empty()));
}
