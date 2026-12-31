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

//! `arkflow init` — scaffold a runnable config from a built-in template.
//!
//! The template bodies are byte-identical mirrors of the governed examples
//! under `examples/` (the user-manual-coverage domain's single source of
//! truth); a workspace test (`init_templates.rs`) fails the build if a
//! mirror drifts, so there is never a second, silently diverging copy.

use crate::Error;
use clap::ArgMatches;
use std::path::Path;

/// One scaffold template: its name, the YAML body, and what the generated
/// config needs to actually run (for the honest next-steps message).
pub struct Template {
    pub name: &'static str,
    pub body: &'static str,
    /// Human note about external services the template needs at run time.
    pub external: Option<&'static str>,
}

pub const TEMPLATES: &[Template] = &[
    Template {
        name: "quickstart",
        body: include_str!("templates/quickstart.yaml"),
        external: None,
    },
    Template {
        name: "cdc",
        body: include_str!("templates/cdc.yaml"),
        external: Some(
            "Kafka + Debezium (the topic must exist and be fed by a Debezium connector)",
        ),
    },
    Template {
        name: "iot-window",
        body: include_str!("templates/iot-window.yaml"),
        external: None,
    },
    Template {
        name: "dlq",
        body: include_str!("templates/dlq.yaml"),
        external: Some("Kafka (the `orders` topic must exist)"),
    },
];

/// What `scaffold` produced.
#[derive(Debug, Clone, PartialEq)]
pub enum ScaffoldOutcome {
    /// No template named: the catalog is the answer.
    Catalog,
    /// The template was written to `path`; `requires` names the external
    /// services a real run needs (honest next-steps line).
    Created {
        path: String,
        requires: Option<&'static str>,
    },
}

/// The core of `arkflow init [template] [--dir <dir>]`: write the template
/// (or return the catalog) without overwriting existing files.
pub fn scaffold(template: Option<&str>, dir: &str) -> Result<ScaffoldOutcome, Error> {
    let Some(template_name) = template else {
        return Ok(ScaffoldOutcome::Catalog);
    };
    let template = TEMPLATES
        .iter()
        .find(|candidate| candidate.name == template_name)
        .ok_or_else(|| {
            Error::Config(format!(
                "unknown template '{}'; available templates: {}",
                template_name,
                template_names().join(", ")
            ))
        })?;
    let target = Path::new(dir).join(format!("{}.yaml", template.name));
    if target.exists() {
        return Err(Error::Config(format!(
            "refusing to overwrite '{}'; remove it or pass --dir",
            target.display()
        )));
    }
    if let Some(parent) = target.parent() {
        std::fs::create_dir_all(parent)?;
    }
    std::fs::write(&target, template.body)?;
    Ok(ScaffoldOutcome::Created {
        path: target.display().to_string(),
        requires: template.external,
    })
}

pub fn template_names() -> Vec<&'static str> {
    TEMPLATES.iter().map(|template| template.name).collect()
}

/// Display one path argument for the suggested shell command. Preserve the
/// familiar unquoted form for simple paths; use POSIX shell quoting on Unix
/// and PowerShell quoting on Windows for paths such as "sample plans".
fn command_path(path: &str) -> String {
    // A leading dash in a relative directory is a path, not a CLI option.
    let prefix = if path.starts_with('-') { "./" } else { "" };
    if path
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || b"/._-".contains(&b))
    {
        return format!("{prefix}{path}");
    }
    #[cfg(windows)]
    let quoted = path.replace('\'', "''");
    #[cfg(not(windows))]
    let quoted = path.replace('\'', "'\\''");
    format!("'{prefix}{quoted}'")
}

/// The clap-facing handler: runs [`scaffold`] and prints the human result.
pub(crate) fn handle_init(matches: &ArgMatches) -> Result<i32, Box<dyn std::error::Error>> {
    let dir = matches
        .get_one::<String>("dir")
        .map(String::as_str)
        .unwrap_or(".");
    match scaffold(
        matches.get_one::<String>("template").map(String::as_str),
        dir,
    )? {
        ScaffoldOutcome::Catalog => {
            println!("Available templates:");
            for template in TEMPLATES {
                println!(
                    "  {:<12} {}",
                    template.name,
                    if template.external.is_some() {
                        "(requires external services at run time)"
                    } else {
                        "(zero external dependencies)"
                    }
                );
            }
            println!("\nUsage: arkflow init <template> [--dir <directory>]");
        }
        ScaffoldOutcome::Created { path, requires } => {
            println!("Created {path}");
            let path = command_path(&path);
            println!("Next steps:");
            println!("  arkflow --config {path} --validate");
            match requires {
                Some(note) => println!("  arkflow --config {path}   # requires {note}"),
                None => println!("  arkflow --config {path}"),
            }
        }
    }
    Ok(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn suggested_commands_keep_the_config_path_in_one_argument() {
        assert_eq!(command_path("demo/quickstart.yaml"), "demo/quickstart.yaml");
        assert_eq!(
            command_path("sample plans/quickstart.yaml"),
            "'sample plans/quickstart.yaml'"
        );
        assert_eq!(
            command_path("-trial/quickstart.yaml"),
            "./-trial/quickstart.yaml"
        );
        assert_eq!(
            command_path("-sample plans/quickstart.yaml"),
            "'./-sample plans/quickstart.yaml'"
        );
        #[cfg(not(windows))]
        assert_eq!(command_path("O'Brien/demo.yaml"), "'O'\\''Brien/demo.yaml'");
        #[cfg(windows)]
        assert_eq!(command_path("O'Brien/demo.yaml"), "'O''Brien/demo.yaml'");
    }

    #[test]
    fn scaffold_writes_the_template_and_refuses_to_overwrite() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("quickstart.yaml");
        let outcome = scaffold(Some("quickstart"), dir.path().to_str().unwrap()).unwrap();
        assert_eq!(
            outcome,
            ScaffoldOutcome::Created {
                path: path.display().to_string(),
                requires: None,
            }
        );
        assert!(path.exists());
        // The written body parses as a configuration document.
        let content = std::fs::read_to_string(&path).unwrap();
        crate::config::EngineConfig::from_yaml_str(&content).unwrap();
        // A second run must refuse.
        let err = scaffold(Some("quickstart"), dir.path().to_str().unwrap()).unwrap_err();
        assert!(err.to_string().contains("refusing to overwrite"), "{err}");
        // An unknown template names the catalog.
        let err = scaffold(Some("nope"), dir.path().to_str().unwrap()).unwrap_err();
        assert!(err.to_string().contains("available templates"), "{err}");
        // No template returns the catalog.
        assert_eq!(scaffold(None, ".").unwrap(), ScaffoldOutcome::Catalog);
    }
}
