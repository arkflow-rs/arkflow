//! Publish-manifest guard (polish-release-hotpath).
//!
//! The v0.6.0 release failed to package `arkflow-plugin` because its
//! workspace-inherited internal dependency carried no `version` requirement —
//! `cargo publish` strips path deps and then demands a registry version. That
//! regression sat in the workspace for months because nothing between tags
//! exercised the publish path. This test is the deterministic, registry-free
//! half of the guard (the CI `cargo publish --dry-run` job is the other half):
//!
//! 1. every published crate's `[workspace.dependencies]` entry must carry a
//!    version requirement equal to the workspace version (a drift here would
//!    otherwise be silently tolerated by the dry-run's "not yet published"
//!    classification);
//! 2. no member manifest may reference a published internal crate inline
//!    (`path` without `workspace = true`) — that is exactly the shape that
//!    produces "does not specify a version" at publish time.

use std::path::Path;

/// The crates that publish to crates.io, in dependency order.
const PUBLISHED_CRATES: [&str; 3] = ["arkflow-core", "arkflow-plugin", "arkflow-server"];

fn repo_root() -> &'static Path {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .ancestors()
        .nth(2)
        .expect("test lives at crates/<name>/tests")
}

fn read(path: &Path) -> String {
    std::fs::read_to_string(path)
        .unwrap_or_else(|error| panic!("cannot read {}: {error}", path.display()))
}

#[test]
fn internal_workspace_dependencies_carry_the_workspace_version() {
    let root = repo_root().join("Cargo.toml");
    let manifest = read(&root);
    let parsed: toml::Table = toml::from_str(&manifest).expect("root Cargo.toml parses as TOML");

    let workspace = parsed
        .get("workspace")
        .and_then(|w| w.as_table())
        .expect("[workspace] table");
    let workspace_version = workspace
        .get("package")
        .and_then(|p| p.get("version"))
        .and_then(|v| v.as_str())
        .expect("[workspace.package] version")
        .to_string();

    let dependencies = workspace
        .get("dependencies")
        .and_then(|d| d.as_table())
        .expect("[workspace.dependencies]");

    for crate_name in PUBLISHED_CRATES {
        let entry = dependencies
            .get(crate_name)
            .unwrap_or_else(|| panic!("[workspace.dependencies] is missing `{crate_name}`"));
        let version = entry
            .get("version")
            .and_then(|v| v.as_str())
            .unwrap_or_else(|| {
                panic!(
                    "`{crate_name}` in [workspace.dependencies] has no `version` requirement — \
                     `cargo publish` fails its dependents with 'does not specify a version' \
                     (the v0.6.0 release failure)"
                )
            });
        assert_eq!(
            version, workspace_version,
            "`{crate_name}` version requirement drifts from [workspace.package] version — \
             bump them together or the publish dry-run cannot resolve the dependency"
        );
    }
}

#[test]
fn member_manifests_reference_published_crates_through_the_workspace() {
    let root = repo_root();
    for member in [
        "arkflow-core",
        "arkflow-plugin",
        "arkflow-server",
        "arkflow",
    ] {
        let manifest = read(&root.join(format!("crates/{member}/Cargo.toml")));
        for crate_name in PUBLISHED_CRATES {
            // Any direct edge on a published crate must go through
            // [workspace.dependencies]; an inline path dep without a version
            // is the publish-time failure shape.
            for line in manifest.lines() {
                let line = line.trim();
                if !(line.starts_with(&format!("{crate_name} ="))
                    || line.starts_with(&format!("{crate_name}=")))
                {
                    continue;
                }
                assert!(
                    line.contains("workspace = true"),
                    "`crates/{member}/Cargo.toml` declares `{crate_name}` inline \
                     (`{line}`) — reference it through the workspace so the \
                     publish manifest carries a version requirement"
                );
            }
        }
    }
}
