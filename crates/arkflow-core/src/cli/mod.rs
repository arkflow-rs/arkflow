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

use crate::component::{self, ComponentKind};
use crate::config::{EngineConfig, LoggingConfig, TracingConfig};
use crate::engine::Engine;
use clap::{Arg, ArgMatches, Command};
use std::process;
use tracing::{info, Level};
use tracing_subscriber::filter::LevelFilter;
use tracing_subscriber::fmt;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;
use tracing_subscriber::{EnvFilter, Layer};

pub mod diagnostics;
pub mod init;
pub mod signal;
pub mod test_engine;
use diagnostics::render_config_diagnostics;
pub use test_engine::{run_test, StreamTestReport, TestDlqEntry};

#[derive(Default)]
pub struct Cli {
    pub config: Option<EngineConfig>,
}

/// Outcome of command-line parsing: `Run` continues into [`Cli::run`];
/// `Exit(code)` marks a subcommand result or a config failure that already
/// printed its message and wants the process to stop with that code.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ParseOutcome {
    Run,
    Exit(i32),
}

/// The clap command tree, shared by parsing and `completions` generation.
fn build_cli_command() -> Command {
    Command::new("arkflow")
            .version(env!("CARGO_PKG_VERSION"))
            .author("chenquan")
            .about("High-performance Rust stream processing engine, providing powerful data stream processing capabilities, supporting multiple input/output sources and processors.")
            .subcommand(
                Command::new("components")
                    .about("Discover registered components and their configuration schemas.")
                    .subcommand(
                        Command::new("list")
                            .about("List every registered component, grouped by kind.")
                            .arg(
                                Arg::new("kind")
                                    .long("kind")
                                    .short('k')
                                    .value_name("KIND")
                                    .help("Filter by component kind: input, output, processor, buffer, codec, temporary."),
                            )
                            .arg(
                                Arg::new("format")
                                    .long("format")
                                    .short('f')
                                    .value_name("FORMAT")
                                    .value_parser(["text", "json"])
                                    .default_value("text")
                                    .help("Output format: text or json."),
                            ),
                    )
                    .subcommand(
                        Command::new("show")
                            .about("Print the configuration schema for a specific component.")
                            .arg(
                                Arg::new("kind")
                                    .value_name("KIND")
                                    .required(true)
                                    .help("Component kind: input, output, processor, buffer, codec, temporary."),
                            )
                            .arg(
                                Arg::new("name")
                                    .value_name("NAME")
                                    .required(true)
                                    .help("Registered component type name."),
                            )
                            .arg(
                                Arg::new("format")
                                    .long("format")
                                    .short('f')
                                    .value_name("FORMAT")
                                    .value_parser(["text", "json"])
                                    .default_value("text")
                                    .help("Output format: text or json."),
                            ),
                    ),
            )
            .subcommand(
                Command::new("schema")
                    .about("Print the JSON Schema for the engine configuration (useful for IDE auto-completion)."),
            )
            .subcommand(
                Command::new("init")
                    .about("Scaffold a runnable config from a built-in template.")
                    .arg(
                        Arg::new("template")
                            .value_name("TEMPLATE")
                            .help("Template name: quickstart, cdc, iot-window, dlq. Omit to list templates."),
                    )
                    .arg(
                        Arg::new("dir")
                            .long("dir")
                            .value_name("DIR")
                            .help("Target directory for the generated config (default: current directory)."),
                    ),
            )
            .subcommand(
                Command::new("test")
                    .about("Trial-run one stream in memory against a JSONL sample; no external services are touched.")
                    .arg(
                        Arg::new("config")
                            .short('c')
                            .long("config")
                            .value_name("FILE")
                            .help("Config path. Use '-' to read the config from stdin (YAML).")
                            .required(true),
                    )
                    .arg(
                        Arg::new("input")
                            .long("input")
                            .value_name("FILE")
                            .help("JSONL sample file that replaces the stream's source (e.g. samples.jsonl)."),
                    )
                    .arg(
                        Arg::new("format")
                            .long("format")
                            .value_name("FORMAT")
                            .value_parser(["text", "json"])
                            .default_value("text")
                            .help("Trial report format: text or json."),
                    )
                    .arg(
                        Arg::new("max-rows")
                            .long("max-rows")
                            .value_name("N")
                            .default_value("20")
                            .help("Cap on captured output rows."),
                    ),
            )
            .subcommand(
                Command::new("completions")
                    .about("Print a shell completion script for arkflow.")
                    .arg(
                        Arg::new("shell")
                            .value_name("SHELL")
                            .required(true)
                            .help("Target shell: zsh, bash, or fish."),
                    ),
            )
            .arg(
                Arg::new("config")
                    .short('c')
                    .long("config")
                    .value_name("FILE")
                    .help("Specify the profile path. Use '-' to read the profile from stdin (YAML).")
                    .required(false),
            )
            .arg(
                Arg::new("validate")
                    .short('v')
                    .long("validate")
                    .help("Only the profile is verified, not the engine is started.")
                    .action(clap::ArgAction::SetTrue),
            )
            .arg(
                Arg::new("dry_run")
                    .long("dry-run")
                    .help("Compile only: print the compiled DAG summary (nodes/edges/types) without running.")
                    .action(clap::ArgAction::SetTrue),
            )
}

impl Cli {
    pub fn config(&self) -> Option<EngineConfig> {
        self.config.clone()
    }

    pub fn parse(&mut self) -> Result<(), Box<dyn std::error::Error>> {
        let argv: Vec<String> = std::env::args().skip(1).collect();
        match self.parse_from(argv) {
            Ok(ParseOutcome::Run) => Ok(()),
            Ok(ParseOutcome::Exit(code)) => process::exit(code),
            // clap errors (bad flags) keep clap's own usage output + exit 2.
            Err(e) if e.is::<clap::Error>() => e.downcast_ref::<clap::Error>().unwrap().exit(),
            Err(e) => Err(e),
        }
    }

    /// Testable core of [`Cli::parse`]: identical logic, but the argument
    /// vector is passed explicitly and exits surface as [`ParseOutcome`]
    /// instead of terminating the process.
    pub fn parse_from(
        &mut self,
        argv: impl IntoIterator<Item = String>,
    ) -> Result<ParseOutcome, Box<dyn std::error::Error>> {
        self.parse_from_with_reader(argv, &mut std::io::stdin())
    }

    /// Variant of [`Cli::parse_from`] that takes the stdin reader explicitly
    /// so `--config -` (read the profile from stdin) is unit-testable without
    /// touching the process's real stdin.
    pub fn parse_from_with_reader(
        &mut self,
        argv: impl IntoIterator<Item = String>,
        reader: &mut impl std::io::Read,
    ) -> Result<ParseOutcome, Box<dyn std::error::Error>> {
        let matches = build_cli_command()
            .try_get_matches_from(std::iter::once("arkflow".to_string()).chain(argv))?;

        // Dispatch subcommands that don't require a config file.
        match matches.subcommand() {
            Some(("components", sub)) => {
                handle_components_subcommand(sub)?;
                return Ok(ParseOutcome::Exit(0));
            }
            Some(("schema", _)) => {
                let schema = component::build_config_schema();
                println!("{}", serde_json::to_string_pretty(&schema)?);
                return Ok(ParseOutcome::Exit(0));
            }
            Some(("init", sub)) => {
                let code = init::handle_init(sub)?;
                return Ok(ParseOutcome::Exit(code));
            }
            Some(("test", sub)) => {
                let code = handle_test_subcommand(sub, reader)?;
                return Ok(ParseOutcome::Exit(code));
            }
            Some(("completions", sub)) => {
                handle_completions_subcommand(sub)?;
                return Ok(ParseOutcome::Exit(0));
            }
            _ => {}
        }

        // Get the profile path; required when not running a subcommand.
        let Some(config_path) = matches.get_one::<String>("config") else {
            return Err(Box::new(Error::Config(
                "missing --config <FILE> (or run a subcommand: components, schema, init, test, \
                 completions)"
                    .to_string(),
            )));
        };

        // Load the profile from the path, or from stdin when it is "-".
        // Errors go to stderr (P1-1): CI convention captures stderr to
        // detect failure, so stdout must stay clean of them.
        let config = match Cli::load_config(config_path, reader) {
            Ok(config) => config,
            Err(e) => {
                let rendered = render_config_diagnostics(config_path, &e.to_string());
                eprintln!("{rendered}");
                return Ok(ParseOutcome::Exit(1));
            }
        };

        // Deep validation: stream ids and declared Job specs (graph checks,
        // duplicate ids, operator references) beyond deserialization.
        if let Err(e) = config.stream_ids() {
            eprintln!("Invalid configuration: {}", e);
            return Ok(ParseOutcome::Exit(1));
        }
        if let Err(e) = config.job_specs() {
            eprintln!("Invalid configuration: {}", e);
            return Ok(ParseOutcome::Exit(1));
        }
        let validation = crate::configuration::validate_config(&config);
        if !validation.valid {
            for issue in &validation.errors {
                let rendered = render_config_diagnostics(
                    config_path,
                    &format!("{}: {}", issue.path, issue.message),
                );
                eprintln!("{rendered}");
            }
            return Ok(ParseOutcome::Exit(1));
        }

        // If you just verify the configuration, exit it — visibly (P1-2):
        // success and failure paths print symmetric, distinguishable
        // results. The stdout marker is the contract; the logging
        // subscriber stays untouched here (a parse must not install
        // process-global state on embedders, and the binary installs it
        // right after parsing for the run path).
        if matches.get_flag("validate") {
            println!("OK: config is valid");
            return Ok(ParseOutcome::Run);
        }
        // `--dry-run` compiles only: the DAG summary proves the config
        // compiles without running anything.
        if matches.get_flag("dry_run") {
            print_dry_run_summary(&config)?;
            return Ok(ParseOutcome::Exit(0));
        }
        self.config = Some(config);
        Ok(ParseOutcome::Run)
    }

    /// Load the engine profile from `path`. The pseudo-path `-` reads YAML
    /// from `reader` (the process stdin in production, an injected buffer in
    /// tests); anything else is treated as a file path.
    fn load_config(
        path: &str,
        reader: &mut impl std::io::Read,
    ) -> Result<EngineConfig, crate::Error> {
        if path == "-" {
            let mut content = String::new();
            reader.read_to_string(&mut content).map_err(|e| {
                crate::Error::Config(format!("Unable to read configuration from stdin: {}", e))
            })?;
            return EngineConfig::from_yaml_str(&content);
        }
        EngineConfig::from_file(path)
    }

    pub async fn run(&self) -> Result<(), Box<dyn std::error::Error>> {
        // `--validate` (and the subcommands handled inside `parse`) return
        // without loading a config, so the engine should not be started.
        let Some(config) = self.config.clone() else {
            return Ok(());
        };
        // Initialize the logging system
        init_logging(&config);
        let engine = Engine::new(config);
        engine.run().await?;
        Ok(())
    }
}

fn handle_components_subcommand(matches: &ArgMatches) -> Result<(), Box<dyn std::error::Error>> {
    match matches.subcommand() {
        Some(("list", sub)) => {
            let filter: Option<ComponentKind> = sub
                .get_one::<String>("kind")
                .map(|k| k.parse())
                .transpose()?;
            let format = sub
                .get_one::<String>("format")
                .map(|s| s.as_str())
                .unwrap_or("text");
            if format == "json" {
                print_component_list_json(filter)?;
            } else {
                print_component_list(filter);
            }
            Ok(())
        }
        Some(("show", sub)) => {
            let kind: ComponentKind = sub.get_one::<String>("kind").unwrap().parse()?;
            let name = sub.get_one::<String>("name").unwrap();
            let format = sub
                .get_one::<String>("format")
                .map(|s| s.as_str())
                .unwrap_or("text");
            print_component_details(kind, name, format)
        }
        _ => {
            // `arkflow components` with no subcommand behaves like
            // `arkflow components list` to keep the UX forgiving.
            print_component_list(None);
            Ok(())
        }
    }
}

/// `arkflow test`: load + deep-validate the config, run the stream in
/// memory, and print the captured rows, dead letters, and honest skips.
fn handle_test_subcommand(
    matches: &ArgMatches,
    reader: &mut impl std::io::Read,
) -> Result<i32, Box<dyn std::error::Error>> {
    let config_path = matches
        .get_one::<String>("config")
        .expect("clap marks --config required");
    let config = match Cli::load_config(config_path, reader) {
        Ok(config) => config,
        Err(e) => {
            let rendered = render_config_diagnostics(config_path, &e.to_string());
            eprintln!("{rendered}");
            return Ok(1);
        }
    };
    let validation = crate::configuration::validate_config(&config);
    if !validation.valid {
        for issue in &validation.errors {
            let rendered = render_config_diagnostics(
                config_path,
                &format!("{}: {}", issue.path, issue.message),
            );
            eprintln!("{rendered}");
        }
        return Ok(1);
    }
    let max_rows = matches
        .get_one::<String>("max-rows")
        .and_then(|value| value.parse::<usize>().ok())
        .ok_or_else(|| {
            crate::Error::Config("--max-rows must be a non-negative integer".to_string())
        })?;
    let input = matches
        .get_one::<String>("input")
        .map(std::fs::read_to_string)
        .transpose()
        .map_err(|error| crate::Error::Config(format!("cannot read --input sample: {error}")))?;

    let run = || test_engine::run_test(&config, input.as_deref(), max_rows);
    // The native binary dispatches this synchronous command inside #[tokio::main].
    // A nested plain executor cannot return a SQL cooperative yield to its
    // outer Tokio task. Mark only this command as blocking so SQL can progress.
    #[cfg(not(target_family = "wasm"))]
    let reports = if tokio::runtime::Handle::try_current()
        .is_ok_and(|h| h.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread)
    {
        tokio::task::block_in_place(run)
    } else {
        run()
    }?;
    #[cfg(target_family = "wasm")]
    let reports = run()?;
    // A fatal run still carries a partial report. Keep its captured rows
    // visible, but don't let a failed trial pass an automated check.
    let json = matches
        .get_one::<String>("format")
        .is_some_and(|value| value == "json");
    if json {
        print_test_report_json(&reports, max_rows)?;
    }
    let mut exit_code = 0;
    for report in &reports {
        if !json {
            print_test_report(report);
        }
        if let Some(error) = &report.error {
            eprintln!("error: stream {}: {error}", report.stream_id);
            exit_code = 1;
        }
    }
    Ok(exit_code)
}

/// Keep one versioned JSON document on stdout, including on a reported trial
/// failure. Borrow captured data instead of duplicating potentially large rows.
fn print_test_report_json(
    reports: &[StreamTestReport],
    max_rows: usize,
) -> Result<(), Box<dyn std::error::Error>> {
    use std::io::Write;

    #[derive(serde::Serialize)]
    struct Stream<'a> {
        #[serde(flatten)]
        report: &'a StreamTestReport,
        sampled_rows: usize,
        partial: bool,
    }

    #[derive(serde::Serialize)]
    struct Trial<'a> {
        schema_version: u8,
        max_rows: usize,
        streams: Vec<Stream<'a>>,
    }

    let streams = reports
        .iter()
        .map(|report| Stream {
            report,
            sampled_rows: report.outputs.len(),
            partial: report.error.is_some(),
        })
        .collect();
    let mut stdout = std::io::stdout().lock();
    serde_json::to_writer(
        &mut stdout,
        &Trial {
            schema_version: 1,
            max_rows,
            streams,
        },
    )?;
    writeln!(stdout)?;
    Ok(())
}

fn print_test_report(report: &StreamTestReport) {
    println!(
        "stream {}: {} row(s) in, {} out, {} dead-lettered",
        report.stream_id,
        report.rows_in,
        report.rows_out,
        report.dlq.len()
    );
    if report.error.is_some() {
        println!("  partial results: trial stopped before completion");
    }
    if report.truncated {
        println!(
            "  output sample: {} of {} rows (truncated)",
            report.outputs.len(),
            report.rows_out
        );
    }
    for line in &report.outputs {
        println!("  out: {line}");
    }
    for entry in &report.dlq {
        println!(
            "  dlq: [{}] {}: {} | payload {}{}",
            entry.code,
            entry.stage,
            entry.message,
            entry.payload,
            if entry.truncated { " (truncated)" } else { "" }
        );
    }
    for skip in &report.skipped {
        println!("  {skip}");
    }
}

/// `arkflow completions <shell>`: emit the shell completion script. The
/// spec'd surface is exactly zsh/bash/fish, so anything else is a usage
/// error (clap_complete itself would happily generate more).
fn handle_completions_subcommand(matches: &ArgMatches) -> Result<(), Box<dyn std::error::Error>> {
    use clap_complete::Shell;
    let shell = matches
        .get_one::<String>("shell")
        .ok_or_else(|| crate::Error::Config("missing shell".to_string()))?;
    let shell = match shell.as_str() {
        "zsh" => Shell::Zsh,
        "bash" => Shell::Bash,
        "fish" => Shell::Fish,
        other => {
            return Err(Box::new(crate::Error::Config(format!(
                "unknown shell '{other}'; supported: zsh, bash, fish"
            ))));
        }
    };
    let mut command = build_cli_command();
    clap_complete::generate(shell, &mut command, "arkflow", &mut std::io::stdout());
    Ok(())
}

/// `--dry-run`: compile every stream and job and print the DAG summary.
/// Compilation only — nothing connects, nothing runs.
fn print_dry_run_summary(config: &EngineConfig) -> Result<(), Box<dyn std::error::Error>> {
    let specs = crate::executor::stream_compiler::compile_engine_streams(config)?;
    let job_specs = config.job_specs()?;
    println!(
        "dry-run: config compiles ({} stream(s), {} job(s))",
        specs.len(),
        job_specs.len()
    );
    for spec in &specs {
        println!("stream {}:", spec.id.as_str());
        print_spec_dag(spec);
    }
    for spec in job_specs {
        println!("job {}:", spec.id.as_str());
        print_spec_dag(spec);
    }
    Ok(())
}

fn print_spec_dag(spec: &crate::job::JobSpec) {
    let mut nodes = Vec::new();
    for operator in &spec.operators {
        let detail = operator
            .config
            .get("type")
            .and_then(serde_json::Value::as_str)
            .map(|type_name| type_name.to_string())
            .unwrap_or_else(|| format!("{:?}", operator.kind).to_lowercase());
        nodes.push(format!("{}[{}]", operator.id, detail));
    }
    println!("  nodes: {}", nodes.join(", "));
    let edges: Vec<String> = spec
        .edges
        .iter()
        .map(|edge| format!("{} -> {}", edge.from, edge.to))
        .collect();
    if edges.is_empty() {
        println!("  edges: (none)");
    } else {
        println!("  edges: {}", edges.join(", "));
    }
    for source in &spec.sources {
        println!("  source: {} ({})", source.operator_id, source.input_type);
    }
    for sink in &spec.sinks {
        if sink.operator_id == "error-sink" {
            continue;
        }
        println!("  sink: {} ({})", sink.operator_id, sink.output_type);
    }
}

fn print_component_list(filter: Option<ComponentKind>) {
    let entries: Vec<(ComponentKind, _)> = match filter {
        Some(kind) => component::list_components_by_kind(kind)
            .into_iter()
            .map(|m| (kind, m))
            .collect(),
        None => component::list_components(),
    };

    if entries.is_empty() {
        println!("No components registered.");
        return;
    }

    let mut current_kind: Option<ComponentKind> = None;
    let name_width = entries
        .iter()
        .map(|(_, m)| m.name.len())
        .max()
        .unwrap_or(0)
        .max(4);

    for (kind, metadata) in &entries {
        if current_kind != Some(*kind) {
            if current_kind.is_some() {
                println!();
            }
            println!("{}:", kind);
            current_kind = Some(*kind);
        }
        println!(
            "  {:<width$}  {}",
            metadata.name,
            metadata.description,
            width = name_width
        );
    }
}

fn print_component_list_json(
    filter: Option<ComponentKind>,
) -> Result<(), Box<dyn std::error::Error>> {
    let mut payload = component::export_registry();
    if let Some(kind) = filter {
        if let Some(components) = payload.get_mut("components").and_then(|c| c.as_array_mut()) {
            components.retain(|c| c["kind"].as_str() == Some(kind.as_str()));
        }
    }
    println!("{}", serde_json::to_string_pretty(&payload)?);
    Ok(())
}

fn print_component_details(
    kind: ComponentKind,
    name: &str,
    format: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    let metadata = component::get_component_metadata(kind, name).ok_or_else(|| {
        let known: Vec<String> = component::list_components_by_kind(kind)
            .into_iter()
            .map(|m| m.name.clone())
            .collect();
        let available = if known.is_empty() {
            " (no components are registered for this kind)".to_string()
        } else {
            format!(". Available {} types: {}", kind, known.join(", "))
        };
        Error::Config(format!("Unknown {} type: {}{}", kind, name, available))
    })?;

    match format {
        "json" => {
            let payload = serde_json::json!({
                "kind": kind,
                "name": metadata.name,
                "description": metadata.description,
                "config_optional": metadata.config_optional,
                "config_schema": metadata.config_schema,
                "config_example": metadata.config_example,
            });
            println!("{}", serde_json::to_string_pretty(&payload)?);
        }
        _ => {
            println!("{}: {}", metadata.name, metadata.description);
            println!("kind: {}", kind);
            println!(
                "config_optional: {}",
                if metadata.config_optional {
                    "yes"
                } else {
                    "no"
                }
            );
            if let Some(example) = &metadata.config_example {
                println!("\nExample:");
                println!("{}", serde_json::to_string_pretty(example)?);
            }
            println!("\nConfig schema:");
            println!("{}", serde_json::to_string_pretty(&metadata.config_schema)?);
        }
    }
    Ok(())
}

use crate::Error;
pub fn init_logging(config: &EngineConfig) {
    init_logging_from(&config.logging, &config.node.observability.tracing);
}

/// The effective event filter: `RUST_LOG` EnvFilter directives when set and
/// parseable, otherwise the static `logging.level`. An enum rather than a
/// generic parameter: `LevelFilter` and `EnvFilter` implement `Layer<S>` for
/// any subscriber, but `Filter` alone has no blanket `Layer` impl to chain
/// generically.
enum EffectiveFilter {
    Env(Box<EnvFilter>),
    Level(LevelFilter),
}

/// Initializes the process-global tracing subscriber from the logging and
/// OTel-tracing configuration fragments. Shared by the engine binary and the
/// `arkflow-server` Hub binary: the fmt layer reproduces the (writer x
/// format) behavior matrix, the optional OTel layer adds span export without
/// touching it.
///
/// When `RUST_LOG` is set to parseable EnvFilter directives it overrides the
/// static level; unset (or empty) keeps the configured `logging.level`, and
/// an unparsable value warns on stderr and falls back to that level.
pub fn init_logging_from(logging: &LoggingConfig, tracing_config: &TracingConfig) {
    let filter = match rust_log_filter() {
        Some(Ok(env)) => EffectiveFilter::Env(Box::new(env)),
        Some(Err(directives)) => {
            eprintln!("Ignoring invalid RUST_LOG='{directives}'; using the configured log level");
            EffectiveFilter::Level(LevelFilter::from(parse_level(&logging.level)))
        }
        None => EffectiveFilter::Level(LevelFilter::from(parse_level(&logging.level))),
    };
    build_subscriber(logging, tracing_config, filter);
}

/// Maps the configured level name to a [`Level`]; unknown names fall back to
/// `info` (the original `init_logging` behavior).
fn parse_level(level: &str) -> Level {
    match level {
        "trace" => Level::TRACE,
        "debug" => Level::DEBUG,
        "info" => Level::INFO,
        "warn" => Level::WARN,
        "error" => Level::ERROR,
        _ => Level::INFO,
    }
}

/// Reads and parses `RUST_LOG`. `None` when unset or blank; `Some(Err)`
/// carries the raw directives for the warning message.
fn rust_log_filter() -> Option<Result<EnvFilter, String>> {
    std::env::var("RUST_LOG")
        .ok()
        .filter(|value| !value.trim().is_empty())
        .map(|directives| EnvFilter::try_new(&directives).map_err(|_| directives.clone()))
}

/// Assembles the registry (fmt layer per writer/format, optional OTel layer)
/// under the given filter and installs it. The filter is composed as a
/// global layer wrapping the assembled stack — the same events/spans the
/// previous per-layer `with_filter` gated are gated identically. `try_init`
/// keeps the first subscriber when a second initialization is attempted
/// (tests, engine restart in the same process) instead of panicking.
fn build_subscriber(
    logging: &LoggingConfig,
    tracing_config: &TracingConfig,
    filter: EffectiveFilter,
) {
    // Open the log file when a path is configured; failures fall back to
    // console logging like before.
    let file = logging.file_path.as_ref().and_then(|file_path| {
        if let Some(parent) = std::path::Path::new(file_path).parent() {
            std::fs::create_dir_all(parent).ok();
        }
        match std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(file_path)
        {
            Ok(file) => {
                info!("Logging to file: {}", file_path);
                Some(std::sync::Mutex::new(file))
            }
            Err(e) => {
                eprintln!("Failed to open log file {}: {}", file_path, e);
                None
            }
        }
    });

    // ANSI colors only on a real terminal (P2-1): pipes and redirected
    // files get clean output. The console layer writes to stdout.
    let ansi = std::io::IsTerminal::is_terminal(&std::io::stdout());
    let fmt_layer: Box<dyn tracing_subscriber::Layer<tracing_subscriber::Registry> + Send + Sync> =
        match (file, logging.format) {
            (Some(writer), crate::config::LogFormat::JSON) => {
                fmt::layer().with_writer(writer).json().boxed()
            }
            (Some(writer), crate::config::LogFormat::PLAIN) => {
                fmt::layer().with_writer(writer).pretty().boxed()
            }
            (None, crate::config::LogFormat::JSON) => fmt::layer().with_ansi(ansi).json().boxed(),
            (None, crate::config::LogFormat::PLAIN) => {
                fmt::layer().with_ansi(ansi).pretty().boxed()
            }
        };

    let (otel_layer, otel_provider) = build_otel_layer(tracing_config);

    let installed = match filter {
        // The filter goes last: both concrete filter types implement
        // `Layer<S>` for any subscriber, so they wrap the assembled stack
        // globally.
        EffectiveFilter::Env(env) => tracing_subscriber::registry()
            .with(fmt_layer)
            .with(otel_layer)
            .with(env)
            .try_init(),
        EffectiveFilter::Level(level) => tracing_subscriber::registry()
            .with(fmt_layer)
            .with(otel_layer)
            .with(level)
            .try_init(),
    };
    // Install the OTel provider only when the subscriber carrying its layer
    // is the one that was actually installed. A repeated initialization
    // (tests, embedded restarts) fails `try_init`; exposing its provider
    // globally would leave the global registry and the shutdown handle
    // pointing at different providers, so buffered spans would never flush.
    if installed.is_ok() {
        if let Some(provider) = otel_provider {
            opentelemetry::global::set_tracer_provider(provider.clone());
            let _ = OTEL_PROVIDER.set(provider);
        }
    }
}

/// Builds the OTel span-export layer when tracing is enabled. Any build
/// failure is isolated: a warning is printed and `None` is returned so the
/// data plane is never affected by the export pipeline.
/// Builds the OTel layer and its provider WITHOUT installing either: the
/// caller installs the provider only after the subscriber that carries the
/// layer is the one actually installed (see [`build_subscriber`]).
#[cfg(target_family = "wasm")]
fn build_otel_layer<S>(
    _config: &crate::config::TracingConfig,
) -> (
    Option<Box<dyn tracing_subscriber::Layer<S> + Send + Sync>>,
    Option<opentelemetry_sdk::trace::SdkTracerProvider>,
)
where
    S: tracing::Subscriber + Send + Sync,
    S: for<'a> tracing_subscriber::registry::LookupSpan<'a>,
{
    // The OTLP span exporter (and its reqwest wasm-incompatible HTTP bridge)
    // stays out of wasm builds — see docs/research/arkflow-wasm-spike.md.
    (None, None)
}

#[cfg(not(target_family = "wasm"))]
fn build_otel_layer<S>(
    config: &crate::config::TracingConfig,
) -> (
    Option<Box<dyn tracing_subscriber::Layer<S> + Send + Sync>>,
    Option<opentelemetry_sdk::trace::SdkTracerProvider>,
)
where
    S: tracing::Subscriber + Send + Sync,
    S: for<'a> tracing_subscriber::registry::LookupSpan<'a>,
{
    if !config.enabled {
        return (None, None);
    }
    use opentelemetry::trace::TracerProvider as _;
    use opentelemetry_otlp::WithExportConfig;
    let exporter = opentelemetry_otlp::SpanExporter::builder()
        .with_http()
        .with_endpoint(config.endpoint.clone())
        .with_protocol(opentelemetry_otlp::Protocol::HttpJson)
        .build();
    let exporter = match exporter {
        Ok(exporter) => exporter,
        Err(error) => {
            eprintln!(
                "Failed to build the OTLP span exporter (tracing disabled): {}",
                error
            );
            return (None, None);
        }
    };
    let provider = opentelemetry_sdk::trace::SdkTracerProvider::builder()
        .with_batch_exporter(exporter)
        .with_resource(
            opentelemetry_sdk::Resource::builder()
                .with_service_name(config.service_name.clone())
                .build(),
        )
        .build();
    let tracer = provider.tracer("arkflow");
    (
        Some(tracing_opentelemetry::layer().with_tracer(tracer).boxed()),
        Some(provider),
    )
}

/// Handle to the process-global OTel tracer provider, kept so buffered spans
/// can be flushed on graceful shutdown (the global registry holds a clone).
static OTEL_PROVIDER: std::sync::OnceLock<opentelemetry_sdk::trace::SdkTracerProvider> =
    std::sync::OnceLock::new();

/// Flushes and shuts down the OTel tracer provider installed by
/// [`init_logging`]. Export failures are logged and swallowed: shutdown
/// must proceed. A no-op when tracing was never enabled.
pub fn shutdown_otel_tracing() {
    if let Some(provider) = OTEL_PROVIDER.get() {
        if let Err(error) = provider.shutdown() {
            eprintln!("Failed to shut down the OTel tracer provider cleanly: {error}");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn argv(items: &[&str]) -> Vec<String> {
        items.iter().map(|s| s.to_string()).collect()
    }

    fn write_config(dir: &tempfile::TempDir, name: &str, body: &str) -> String {
        let path = dir.path().join(name);
        std::fs::write(&path, body).unwrap();
        path.to_str().unwrap().to_string()
    }

    const MINIMAL_CONFIG: &str = "logging:\n  level: info\nstreams: []\n";

    #[test]
    fn default_cli_has_no_config_and_config_accessor_round_trips() {
        let cli = Cli::default();
        assert!(cli.config().is_none());
    }

    #[test]
    fn missing_config_without_subcommand_is_an_error() {
        let mut cli = Cli::default();
        let err = cli.parse_from(argv(&[])).unwrap_err();
        assert!(err.to_string().contains("missing --config"));
    }

    #[test]
    fn unknown_flag_surfaces_clap_error() {
        let mut cli = Cli::default();
        let err = cli
            .parse_from(argv(&["--definitely-not-a-flag"]))
            .unwrap_err();
        assert!(err.is::<clap::Error>());
    }

    #[test]
    fn config_file_that_cannot_be_read_exits_one() {
        let mut cli = Cli::default();
        let outcome = cli
            .parse_from(argv(&[
                "--config",
                "/nonexistent/arkflow/does-not-exist.yaml",
            ]))
            .unwrap();
        assert_eq!(outcome, ParseOutcome::Exit(1));
        assert!(cli.config.is_none());
    }

    #[test]
    fn valid_config_loads_and_is_retained() {
        let dir = tempfile::tempdir().unwrap();
        let path = write_config(&dir, "ok.yaml", MINIMAL_CONFIG);
        let mut cli = Cli::default();
        let outcome = cli.parse_from(argv(&["--config", &path])).unwrap();
        assert_eq!(outcome, ParseOutcome::Run);
        assert!(cli.config().is_some());
        assert!(cli.config().unwrap().streams.is_empty());
    }

    #[test]
    fn validate_flag_reports_run_without_retaining_the_config() {
        let dir = tempfile::tempdir().unwrap();
        let path = write_config(&dir, "ok.yaml", MINIMAL_CONFIG);
        let mut cli = Cli::default();
        let outcome = cli
            .parse_from(argv(&["--config", &path, "--validate"]))
            .unwrap();
        assert_eq!(outcome, ParseOutcome::Run);
        assert!(
            cli.config.is_none(),
            "--validate must not keep a config for Cli::run"
        );
    }

    #[test]
    fn malformed_yaml_exits_one() {
        let dir = tempfile::tempdir().unwrap();
        let path = write_config(&dir, "broken.yaml", "logging: [oops\nstreams: ]]");
        let mut cli = Cli::default();
        assert_eq!(
            cli.parse_from(argv(&["--config", &path])).unwrap(),
            ParseOutcome::Exit(1)
        );
    }

    #[test]
    fn config_dash_reads_yaml_from_stdin_reader() {
        let mut cli = Cli::default();
        let mut input = std::io::Cursor::new(MINIMAL_CONFIG.to_string());
        let outcome = cli
            .parse_from_with_reader(argv(&["--config", "-"]), &mut input)
            .unwrap();
        assert_eq!(outcome, ParseOutcome::Run);
        assert!(cli.config().is_some());
        assert!(cli.config().unwrap().streams.is_empty());
    }

    #[test]
    fn config_short_flag_dash_reads_stdin() {
        let mut cli = Cli::default();
        let mut input = std::io::Cursor::new(MINIMAL_CONFIG.to_string());
        let outcome = cli
            .parse_from_with_reader(argv(&["-c", "-"]), &mut input)
            .unwrap();
        assert_eq!(outcome, ParseOutcome::Run);
        assert!(cli.config().is_some());
    }

    #[test]
    fn config_dash_accepts_a_json_document() {
        // JSON is a YAML subset, so a piped JSON profile parses on stdin too.
        let mut cli = Cli::default();
        let mut input =
            std::io::Cursor::new(r#"{"logging":{"level":"info"},"streams":[]}"#.to_string());
        let outcome = cli
            .parse_from_with_reader(argv(&["--config", "-"]), &mut input)
            .unwrap();
        assert_eq!(outcome, ParseOutcome::Run);
    }

    #[test]
    fn config_dash_with_invalid_yaml_exits_one() {
        let mut cli = Cli::default();
        let mut input = std::io::Cursor::new("logging: [oops\nstreams: ]]".to_string());
        assert_eq!(
            cli.parse_from_with_reader(argv(&["--config", "-"]), &mut input)
                .unwrap(),
            ParseOutcome::Exit(1)
        );
        assert!(cli.config.is_none());
    }

    #[test]
    fn config_dash_with_empty_stdin_exits_one() {
        let mut cli = Cli::default();
        let mut input = std::io::empty();
        assert_eq!(
            cli.parse_from_with_reader(argv(&["--config", "-"]), &mut input)
                .unwrap(),
            ParseOutcome::Exit(1)
        );
        assert!(cli.config.is_none());
    }

    #[tokio::test]
    async fn run_without_config_is_a_no_op() {
        // Covers the early return in `run` when `--validate` left no config.
        Cli::default().run().await.unwrap();
    }

    #[test]
    fn schema_subcommand_exits_zero() {
        let mut cli = Cli::default();
        assert_eq!(
            cli.parse_from(argv(&["schema"])).unwrap(),
            ParseOutcome::Exit(0)
        );
        assert!(cli.config.is_none());
    }

    #[test]
    fn components_bare_invocation_lists_and_exits_zero() {
        let mut cli = Cli::default();
        assert_eq!(
            cli.parse_from(argv(&["components"])).unwrap(),
            ParseOutcome::Exit(0)
        );
    }

    #[test]
    fn components_list_text_and_json_exit_zero() {
        let mut cli = Cli::default();
        assert_eq!(
            cli.parse_from(argv(&["components", "list"])).unwrap(),
            ParseOutcome::Exit(0)
        );
        assert_eq!(
            cli.parse_from(argv(&["components", "list", "--format", "json"]))
                .unwrap(),
            ParseOutcome::Exit(0)
        );
        assert_eq!(
            cli.parse_from(argv(&["components", "list", "--kind", "input"]))
                .unwrap(),
            ParseOutcome::Exit(0)
        );
        assert_eq!(
            cli.parse_from(argv(&[
                "components",
                "list",
                "--kind",
                "input",
                "--format",
                "json"
            ]))
            .unwrap(),
            ParseOutcome::Exit(0)
        );
    }

    #[test]
    fn components_list_with_unknown_kind_is_an_error() {
        let mut cli = Cli::default();
        let err = cli
            .parse_from(argv(&["components", "list", "--kind", "not-a-kind"]))
            .unwrap_err();
        assert!(!err.to_string().is_empty());
    }

    #[test]
    fn components_show_for_unknown_type_reports_available_types() {
        let err = print_component_details(
            "not-a-kind".parse().unwrap_or(ComponentKind::Input),
            "definitely-missing",
            "text",
        )
        .unwrap_err();
        let message = err.to_string();
        assert!(message.contains("Unknown"), "{message}");
    }

    #[test]
    fn print_helpers_cover_formats_without_registered_components() {
        // With an empty registry the list prints the fallback line; the JSON
        // export still emits the envelope.
        print_component_list(None);
        print_component_list(Some(ComponentKind::Input));
        print_component_list_json(None).unwrap();
        print_component_list_json(Some(ComponentKind::Codec)).unwrap();
    }

    #[test]
    fn registered_components_render_in_list_and_details() {
        // Unique type names keep the process-global registry idempotent.
        {
            use crate::component::{ComponentKind, ComponentMetadata};
            let metadata = ComponentMetadata {
                name: "cli-test-fake".into(),
                description: "fake component for cli tests".into(),
                config_optional: true,
                config_schema: serde_json::json!({"type": "object"}),
                config_example: Some(serde_json::json!({"answer": 42})),
                codec_supported: true,
            };
            // Ignore the "already registered" error on re-runs in the same
            // process: the important part is that listing finds it.
            let _ = crate::component::register_component_metadata(ComponentKind::Input, metadata);

            print_component_list(Some(ComponentKind::Input));
            print_component_list(None);
            print_component_list_json(Some(ComponentKind::Input)).unwrap();

            print_component_details(ComponentKind::Input, "cli-test-fake", "text").unwrap();
            print_component_details(ComponentKind::Input, "cli-test-fake", "json").unwrap();
            print_component_details(ComponentKind::Input, "cli-test-fake", "unknown-format")
                .unwrap();
        }
    }

    #[test]
    fn components_show_subcommand_round_trip() {
        {
            use crate::component::{ComponentKind, ComponentMetadata};
            let metadata = ComponentMetadata {
                name: "cli-show-fake".into(),
                description: "fake component for the show subcommand".into(),
                config_optional: false,
                config_schema: serde_json::json!({"type": "object"}),
                config_example: None,
                codec_supported: true,
            };
            let _ = crate::component::register_component_metadata(ComponentKind::Buffer, metadata);
            let mut cli = Cli::default();
            assert_eq!(
                cli.parse_from(argv(&["components", "show", "buffer", "cli-show-fake"]))
                    .unwrap(),
                ParseOutcome::Exit(0)
            );
            assert_eq!(
                cli.parse_from(argv(&[
                    "components",
                    "show",
                    "buffer",
                    "cli-show-fake",
                    "--format",
                    "json"
                ]))
                .unwrap(),
                ParseOutcome::Exit(0)
            );
        }
    }

    #[test]
    fn otel_layer_is_absent_when_tracing_is_disabled() {
        let config = crate::config::TracingConfig::default();
        let (layer, provider) = build_otel_layer::<tracing_subscriber::registry::Registry>(&config);
        assert!(layer.is_none());
        assert!(provider.is_none());
    }

    #[test]
    fn shutdown_without_provider_is_a_no_op() {
        shutdown_otel_tracing();
    }

    #[test]
    fn parse_level_maps_known_names_and_falls_back_to_info() {
        assert_eq!(parse_level("trace"), Level::TRACE);
        assert_eq!(parse_level("debug"), Level::DEBUG);
        assert_eq!(parse_level("info"), Level::INFO);
        assert_eq!(parse_level("warn"), Level::WARN);
        assert_eq!(parse_level("error"), Level::ERROR);
        assert_eq!(parse_level("bogus"), Level::INFO);
    }

    #[test]
    #[serial_test::serial]
    fn rust_log_filter_parses_valid_directives() {
        std::env::set_var("RUST_LOG", "arkflow_core=debug");
        assert!(matches!(rust_log_filter(), Some(Ok(_))));
        std::env::remove_var("RUST_LOG");
    }

    #[test]
    #[serial_test::serial]
    fn rust_log_filter_flags_invalid_directives() {
        std::env::set_var("RUST_LOG", "arkflow_core=definitely_not_a_level");
        match rust_log_filter() {
            Some(Err(directives)) => {
                assert_eq!(directives, "arkflow_core=definitely_not_a_level")
            }
            other => panic!("expected Some(Err), got {other:?}"),
        }
        std::env::remove_var("RUST_LOG");
    }

    #[test]
    #[serial_test::serial]
    fn rust_log_filter_treats_blank_as_unset() {
        std::env::set_var("RUST_LOG", "   ");
        assert!(rust_log_filter().is_none());
        std::env::remove_var("RUST_LOG");
    }

    const DUPLICATE_STREAM_ID_CONFIG: &str = "logging:\n  level: info\nstreams:\n  - id: dup\n    input: {type: generate}\n    pipeline: {processors: []}\n    output: {type: stdout}\n  - id: dup\n    input: {type: generate}\n    pipeline: {processors: []}\n    output: {type: stdout}\n";

    #[test]
    fn duplicate_stream_ids_exit_one() {
        let dir = tempfile::tempdir().unwrap();
        let path = write_config(&dir, "dup-stream.yaml", DUPLICATE_STREAM_ID_CONFIG);
        let mut cli = Cli::default();
        assert_eq!(
            cli.parse_from(argv(&["--config", &path])).unwrap(),
            ParseOutcome::Exit(1)
        );
        assert!(cli.config.is_none());
    }

    const BROKEN_JOB_CONFIG: &str = "logging:\n  level: info\nstreams: []\njobs:\n  - id: broken-job\n    version: 1\n    operators:\n      - id: only\n        kind: source\n    edges:\n      - id: e1\n        from: only\n        to: ghost\n    sources:\n      - operator_id: only\n        input_type: generate\n        time:\n          mode: processing_time\n";

    #[test]
    fn invalid_job_spec_exits_one_at_job_validation() {
        let dir = tempfile::tempdir().unwrap();
        let path = write_config(&dir, "broken-job.yaml", BROKEN_JOB_CONFIG);
        let mut cli = Cli::default();
        assert_eq!(
            cli.parse_from(argv(&["--config", &path])).unwrap(),
            ParseOutcome::Exit(1)
        );
        assert!(cli.config.is_none());
    }

    const UNKNOWN_INPUT_CONFIG: &str = "logging:\n  level: info\nstreams:\n  - id: s1\n    input: {type: definitely-not-an-input}\n    pipeline: {processors: []}\n    output: {type: stdout}\n";

    #[test]
    fn unknown_input_type_fails_deep_validation_and_exits_one() {
        let dir = tempfile::tempdir().unwrap();
        let path = write_config(&dir, "unknown-input.yaml", UNKNOWN_INPUT_CONFIG);
        let mut cli = Cli::default();
        assert_eq!(
            cli.parse_from(argv(&["--config", &path])).unwrap(),
            ParseOutcome::Exit(1)
        );
        assert!(cli.config.is_none());
    }

    #[test]
    fn components_show_rejects_an_unknown_kind() {
        let mut cli = Cli::default();
        let err = cli
            .parse_from(argv(&["components", "show", "not-a-kind", "some-name"]))
            .unwrap_err();
        assert!(!err.to_string().is_empty());
    }

    #[test]
    fn components_list_renders_multiple_kinds_and_filters_the_json_export() {
        // Unique type names keep the process-global registry idempotent.
        {
            use crate::component::{ComponentKind, ComponentMetadata};
            for (kind, name) in [
                (ComponentKind::Codec, "cli-coverage-codec"),
                (ComponentKind::Temporary, "cli-coverage-temp"),
            ] {
                let _ = crate::component::register_component_metadata(
                    kind,
                    ComponentMetadata {
                        name: name.into(),
                        description: "coverage helper component".into(),
                        config_optional: false,
                        config_schema: serde_json::json!({"type": "object"}),
                        config_example: None,
                        codec_supported: true,
                    },
                );
            }

            // Two populated kinds exercise the separator between kind groups.
            print_component_list(None);
            // The JSON export filter retains only the matching kind.
            print_component_list_json(Some(ComponentKind::Codec)).unwrap();
        }
    }

    #[test]
    fn unknown_type_for_a_populated_kind_lists_available_types() {
        {
            use crate::component::{ComponentKind, ComponentMetadata};
            let _ = crate::component::register_component_metadata(
                ComponentKind::Temporary,
                ComponentMetadata {
                    name: "cli-hint-temp".into(),
                    description: "coverage helper component".into(),
                    config_optional: false,
                    config_schema: serde_json::json!({"type": "object"}),
                    config_example: None,
                    codec_supported: true,
                },
            );
            let err =
                print_component_details(ComponentKind::Temporary, "definitely-missing", "text")
                    .unwrap_err();
            let message = err.to_string();
            assert!(message.contains("Available temporary types:"), "{message}");
            assert!(message.contains("cli-hint-temp"), "{message}");
        }
    }

    /// An invalid OTLP endpoint makes the exporter build fail and the failure
    /// is isolated: the data plane keeps a `None` layer instead of losing its
    /// console logging. (otlp 0.33 rejects syntactically invalid endpoints
    /// eagerly at build; a merely unreachable endpoint no longer fails here —
    /// that surfaces at export time instead.)
    #[test]
    fn otel_layer_isolates_exporter_build_failures() {
        let config = crate::config::TracingConfig {
            enabled: true,
            endpoint: "not a valid url".to_string(),
            service_name: "arkflow-coverage".to_string(),
        };
        let (layer, provider) = build_otel_layer::<tracing_subscriber::registry::Registry>(&config);
        assert!(layer.is_none());
        assert!(provider.is_none());
        shutdown_otel_tracing();
    }

    /// The happy path through the chained exporter config: a valid endpoint
    /// yields a layer (endpoint/protocol/service_name all reach the builder),
    /// and the shutdown path runs with a provider installed.
    #[test]
    fn otel_layer_builds_for_a_valid_endpoint() {
        let config = crate::config::TracingConfig {
            enabled: true,
            endpoint: "http://127.0.0.1:4318/v1/traces".to_string(),
            service_name: "arkflow-coverage".to_string(),
        };
        let (layer, provider) = build_otel_layer::<tracing_subscriber::registry::Registry>(&config);
        assert!(layer.is_some(), "valid config must yield the otel layer");
        let provider = provider.expect("valid config must yield the tracer provider");
        provider.shutdown().unwrap();
    }
}
