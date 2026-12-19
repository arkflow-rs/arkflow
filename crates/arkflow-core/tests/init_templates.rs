//! Template/example drift gate for `arkflow init` (polish-cli-dx-dlq).
//!
//! The init template bodies are byte-identical mirrors of the governed
//! examples (the user-manual-coverage domain's single source of truth).
//! `examples/` stays authoritative: any edit there must be mirrored into
//! `crates/arkflow-core/src/cli/templates/` (or vice versa, consciously),
//! and this gate makes a silent divergence impossible. Without it the
//! packaged `arkflow` binary would scaffold configs that drifted from the
//! documented examples.

use arkflow_core::cli::init::TEMPLATES;

#[test]
fn init_templates_mirror_the_governed_examples() {
    let manifest_dir = env!("CARGO_MANIFEST_DIR");
    let examples = std::path::Path::new(manifest_dir).join("../../examples");
    let expected: &[(&str, &str)] = &[
        ("quickstart", "generate_example.yaml"),
        ("cdc", "cdc_debezium.yaml"),
        ("iot-window", "case_telemetry_windows.yaml"),
        ("dlq", "dlq_structured_example.yaml"),
    ];
    assert_eq!(TEMPLATES.len(), expected.len(), "template set changed");
    for (index, template) in TEMPLATES.iter().enumerate() {
        let (template_name, example_name) = expected[index];
        assert_eq!(template.name, template_name);
        let example_path = examples.join(example_name);
        let example = std::fs::read_to_string(&example_path).unwrap_or_else(|error| {
            panic!(
                "cannot read governed example {}: {error}",
                example_path.display()
            )
        });
        assert_eq!(
            template.body, example,
            "template '{}' drifted from examples/{example_name}; keep the two in sync \
             (examples/ is the single source of truth)",
            template.name
        );
    }
}
