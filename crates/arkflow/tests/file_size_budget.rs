//! File-size budget gate over workspace Rust sources.
//!
//! Production files are capped at 2000 lines, test files at 3500. A file over
//! budget fails this test unless it is grandfathered in
//! `file_size_budget_manifest.json` (workspace-relative paths, one-line
//! `reason`). Shrinking a grandfathered file? Delete its entry. Adding a new
//! oversized file? Paste the JSON entry this test prints, and fill in a
//! reason. Threshold rationale: openspec change `slim-oversized-files`,
//! design.md D2.

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};

const PRODUCTION_BUDGET: usize = 2000;
const TEST_BUDGET: usize = 3500;
const MANIFEST_PATH: &str = "crates/arkflow/tests/file_size_budget_manifest.json";

#[derive(serde::Deserialize)]
struct ManifestEntry {
    path: String,
    #[serde(default)]
    reason: String,
}

fn workspace_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .ancestors()
        .nth(2)
        .expect("crates/arkflow is two levels below the workspace root")
        .to_path_buf()
}

/// Deterministic path-only classification: a file is a test file when its stem
/// is `tests` or ends with `_tests`, or when any directory component between
/// the source root and the file is named `tests`.
///
/// Takes a workspace-relative path so checkout ancestors (e.g. a checkout
/// under `/tmp/tests/arkflow`) cannot influence the classification.
fn is_test_file(path: &Path) -> bool {
    let stem = path.file_stem().and_then(|s| s.to_str()).unwrap_or("");
    if stem == "tests" || stem.ends_with("_tests") {
        return true;
    }
    path.parent()
        .map(|dir| dir.components().any(|c| c.as_os_str() == "tests"))
        .unwrap_or(false)
}

fn collect_rs_files(dir: &Path, out: &mut Vec<PathBuf>) {
    let mut entries: Vec<PathBuf> = fs::read_dir(dir)
        .unwrap_or_else(|e| panic!("read_dir {} failed: {e}", dir.display()))
        .map(|e| e.expect("dir entry").path())
        .collect();
    entries.sort();
    for path in entries {
        if path.is_dir() {
            collect_rs_files(&path, out);
        } else if path.extension().and_then(|e| e.to_str()) == Some("rs") {
            out.push(path);
        }
    }
}

fn count_lines(path: &Path) -> usize {
    fs::read_to_string(path)
        .unwrap_or_else(|e| panic!("read {} failed: {e}", path.display()))
        .lines()
        .count()
}

#[test]
fn file_size_budgets_are_respected() {
    let root = workspace_root();

    let mut files = Vec::new();
    let mut crates: Vec<PathBuf> = fs::read_dir(root.join("crates"))
        .expect("workspace has a crates/ directory")
        .map(|e| e.expect("crate entry").path())
        .filter(|p| p.is_dir())
        .collect();
    crates.sort();
    for crate_dir in crates {
        for sub in ["src", "tests"] {
            let dir = crate_dir.join(sub);
            if dir.is_dir() {
                collect_rs_files(&dir, &mut files);
            }
        }
    }
    assert!(
        !files.is_empty(),
        "no rust sources found under crates/*/{{src,tests}}"
    );

    let manifest_file = root.join(MANIFEST_PATH);
    let manifest_text = fs::read_to_string(&manifest_file).unwrap_or_else(|e| {
        panic!(
            "read grandfather manifest {} failed: {e}",
            manifest_file.display()
        )
    });
    let entries: Vec<ManifestEntry> =
        serde_json::from_str(&manifest_text).expect("grandfather manifest JSON parses");
    let grandfathered: BTreeSet<&str> = entries.iter().map(|e| e.path.as_str()).collect();

    let mut problems = String::new();

    let stale: Vec<&ManifestEntry> = entries
        .iter()
        .filter(|e| !root.join(&e.path).is_file())
        .collect();
    if !stale.is_empty() {
        problems.push_str("\nstale grandfather entries (paths no longer exist; delete them):\n");
        for e in &stale {
            problems.push_str(&format!("  - {} (reason was: {})\n", e.path, e.reason));
        }
    }

    let mut violations: Vec<(String, usize, usize)> = Vec::new();
    for file in &files {
        let rel = file
            .strip_prefix(&root)
            .expect("collected files live under the workspace root")
            .to_string_lossy()
            .replace('\\', "/");
        let budget = if is_test_file(Path::new(rel.as_str())) {
            TEST_BUDGET
        } else {
            PRODUCTION_BUDGET
        };
        let lines = count_lines(file);
        if lines > budget && !grandfathered.contains(rel.as_str()) {
            violations.push((rel, lines, budget));
        }
    }
    if !violations.is_empty() {
        violations.sort();
        problems.push_str(
            "\nfiles over budget (grandfather them by pasting into \
            file_size_budget_manifest.json, or shrink the file):\n",
        );
        for (path, lines, budget) in &violations {
            problems.push_str(&format!("  - {path}: {lines} lines (budget {budget})\n"));
        }
        problems.push_str("\nready-to-paste entries:\n");
        for (path, _, _) in &violations {
            problems.push_str(&format!(
                "    {{ \"path\": \"{path}\", \"reason\": \"\" }},\n"
            ));
        }
    }

    assert!(
        problems.is_empty(),
        "file-size budget gate failed:{problems}"
    );
}
