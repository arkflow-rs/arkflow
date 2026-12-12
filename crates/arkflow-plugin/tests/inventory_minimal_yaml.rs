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

//! Engine-level validation of the committed inventory's editorial
//! `minimal_yaml` fragments (inventory format v3, see
//! `docs_inventory_snapshot.rs` for the registry/editorial split).
//!
//! `pnpm docs:check` already validates every fragment against the generated
//! JSON Schema offline; this test runs the same fragments through the REAL
//! engine parser and semantic validation, so the homepage's component
//! preview can never display a fragment the engine would reject. The wrap
//! rules here must stay in sync with `wrapFragmentIntoStream` in
//! `docs/scripts/docs-check.mjs`.

use arkflow_core::config::EngineConfig;
use serde_json::{json, Value};

fn repo_root() -> std::path::PathBuf {
    std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()
        .expect("repository root resolves")
}

/// Same sandbox pattern as `crates/arkflow/tests/docs_snippets_validate.rs`:
/// fragments reference auxiliary files relative to the repository root
/// (e.g. `examples/message.proto`, exactly how users run the binary after a
/// clone), so the engine-validation step runs with the repository root as
/// cwd — mirrored through symlinks so shared state paths stay isolated from
/// concurrently running test binaries.
#[cfg(unix)]
fn sandboxed_repo_root() -> std::path::PathBuf {
    use std::os::unix::fs::symlink;

    let root = repo_root();
    let sandbox = tempfile::tempdir().expect("sandbox tempdir");
    for entry in std::fs::read_dir(&root).expect("repository root is readable") {
        let entry = entry.expect("directory entry is readable");
        if entry.file_name() == "data" {
            continue;
        }
        symlink(entry.path(), sandbox.path().join(entry.file_name()))
            .unwrap_or_else(|error| panic!("cannot mirror {}: {error}", entry.path().display()));
    }
    sandbox.keep()
}

/// Directory symlinks need elevated privileges on Windows; run from the
/// real repository root there (same fallback as docs_snippets_validate.rs).
#[cfg(not(unix))]
fn sandboxed_repo_root() -> std::path::PathBuf {
    repo_root()
}

/// Minimal kafka input used as the carrier for codec fragments (the
/// documented way a codec reaches a stream).
fn kafka_input() -> Value {
    json!({
        "type": "kafka",
        "brokers": ["localhost:9092"],
        "topics": ["events"],
        "consumer_group": "arkflow",
    })
}

/// Wrap one fragment into a full engine config document (the JSON twin of
/// docs-check.mjs's wrapFragmentIntoStream; fragments are plain YAML, so
/// they deserialize straight into JSON values).
fn wrap_fragment(kind: &str, fragment: &Value) -> Result<Value, String> {
    let mut entry = serde_json::Map::new();
    match kind {
        "codec" => {
            let mut input = kafka_input();
            let map = fragment
                .as_object()
                .ok_or_else(|| "codec fragment must be a codec: mapping".to_string())?;
            for (key, value) in map {
                input[key.as_str()] = value.clone();
            }
            entry.insert("input".to_string(), input);
        }
        _ => {
            let map = fragment
                .as_object()
                .ok_or_else(|| "fragment must be a mapping of stream keys".to_string())?;
            for (key, value) in map {
                if key == "processors" {
                    entry.insert("pipeline".to_string(), json!({ "processors": value }));
                } else {
                    entry.insert(key.clone(), value.clone());
                }
            }
        }
    }
    if !entry.contains_key("input") {
        entry.insert("input".to_string(), json!({ "type": "memory" }));
    }
    if !entry.contains_key("output") {
        entry.insert("output".to_string(), json!({ "type": "stdout" }));
    }
    if !entry.contains_key("pipeline") {
        entry.insert("pipeline".to_string(), json!({ "processors": [] }));
    }

    Ok(json!({
        "logging": { "level": "info" },
        "streams": [entry],
    }))
}

// #[tokio::test], not #[test]: the SQL-family fragments construct sqlx
// pools during engine validation, and sqlx requires an active Tokio context
// (same reason docs_snippets_validate.rs is async).
#[tokio::test]
async fn inventory_minimal_yaml_fragments_parse_and_validate() {
    // Same full-registry guard as the snapshot test: the fragments only make
    // sense against the complete component catalogue.
    if !cfg!(feature = "connectors-kafka") {
        panic!(
            "this gate validates the full component inventory and must run with the \
             default (all families) feature set"
        );
    }
    arkflow_plugin::initialize().expect("the built-in component catalogue registers");

    // Auxiliary-file references inside fragments resolve relative to the
    // repository root (see sandboxed_repo_root); the inventory itself is
    // read by absolute path so the chdir cannot matter.
    std::env::set_current_dir(sandboxed_repo_root())
        .expect("chdir to the sandboxed repository root");

    let raw = std::fs::read_to_string(repo_root().join("docs/reference/component-inventory.json"))
        .expect("committed inventory exists");
    let inventory: Value = serde_json::from_str(&raw).expect("inventory parses");
    assert_eq!(inventory["version"], 3, "inventory format v3");

    let components = inventory["components"]
        .as_array()
        .expect("components array");
    assert!(!components.is_empty(), "inventory is not empty");

    let mut checked = 0usize;
    for component in components {
        let kind = component["kind"].as_str().expect("component kind");
        let name = component["name"].as_str().expect("component name");
        let yaml_text = component["minimal_yaml"]
            .as_str()
            .unwrap_or_else(|| panic!("component {kind}/{name} is missing minimal_yaml"));

        // A displayable fragment must validate anywhere, so every secret
        // reference it embeds needs an environment-independent default
        // (`${env:VAR:-}`); a bare `${env:VAR}` would make the engine's
        // secret resolution depend on the machine (CI regression: milvus).
        let mut rest = yaml_text;
        while let Some(start) = rest.find("${") {
            let end = rest[start..]
                .find('}')
                .unwrap_or_else(|| panic!("unterminated secret reference in {kind}/{name}"))
                + start;
            let reference = &rest[start..=end];
            assert!(
                reference.starts_with("${env:") && reference.contains(":-"),
                "fragment for {kind}/{name} embeds a secret reference without an \
                 environment-independent default: {reference}"
            );
            rest = &rest[end + 1..];
        }

        let fragment: Value = serde_yaml::from_str(yaml_text)
            .unwrap_or_else(|e| panic!("fragment for {kind}/{name} does not parse as YAML: {e}"));
        let document = wrap_fragment(kind, &fragment)
            .unwrap_or_else(|e| panic!("fragment for {kind}/{name} cannot be wrapped: {e}"));
        let document_text = serde_yaml::to_string(&document).expect("wrapped document serializes");

        let config = EngineConfig::from_yaml_str(&document_text).unwrap_or_else(|e| {
            panic!(
                "fragment for {kind}/{name} produced an invalid config: {e}\n--- document ---\n{document_text}"
            )
        });
        config
            .stream_ids()
            .unwrap_or_else(|e| panic!("fragment for {kind}/{name} failed stream validation: {e}"));

        // Components without `stream_ok` are legacy, Job-DAG-only types
        // (sliding_window is the only one). Their fragments exist to
        // document the legacy fields — the component reference page states
        // plainly that Stream compilation rejects them — so the engine must
        // refuse the fragment AND the refusal must carry the migration
        // guidance. Anything else would either display an illegal form as
        // runnable or break the documented migration path.
        let stream_ok = component["capabilities"]
            .as_array()
            .map(|capabilities| {
                capabilities
                    .iter()
                    .any(|capability| capability.as_str() == Some("stream_ok"))
            })
            .unwrap_or(true);
        let validation = arkflow_core::configuration::validate_config(&config);
        if !stream_ok {
            assert!(
                !validation.valid,
                "legacy fragment for {kind}/{name} must be rejected in Stream configs\n--- document ---\n{document_text}",
            );
            assert!(
                validation.errors.iter().any(|issue| {
                    let message = &issue.message;
                    message.contains("sliding") || message.contains("Job")
                }),
                "the rejection must carry the migration guidance, got: {:?}",
                validation.errors
            );
            checked += 1;
            continue;
        }
        assert!(
            validation.valid,
            "fragment for {kind}/{name} failed engine validation: {:?}\n--- document ---\n{document_text}",
            validation.errors
        );
        checked += 1;
    }
    assert_eq!(
        checked,
        components.len(),
        "every inventory component carries a validated fragment",
    );
}
