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

//! Rustc-style source diagnostics for configuration validation (体检 P2
//! diagnosis workstream).
//!
//! A validation failure renders the offending YAML position with its
//! surrounding source lines and a caret underline, plus an edit-distance
//! `did you mean` suggestion when the message names an unknown component
//! type. Deliberately self-contained: the rendering surface is small and
//! closed, so no third-party diagnostic framework is pulled in (design D3).
//!
//! Output shape (ANSI stripped when the stream is not a terminal):
//!
//! ```text
//! error: Unknown input type: kafak
//!   --> config.yaml:3:12
//!    |
//!  1 | logging:
//!  2 |   level: info
//!  3 |     input: {type: kafak}
//!    |            ^^^^^
//!    |
//!    = help: did you mean 'kafka'?
//! ```

use crate::component::{self, ComponentKind};

/// Context lines shown before and after the offending line.
const CONTEXT_LINES: usize = 3;
/// Maximum edit distance for a `did you mean` suggestion.
const MAX_SUGGESTION_DISTANCE: usize = 2;

/// Renders one config error for the CLI: a one-line fallback when no source
/// text is available (stdin profiles), the full rustc-style block otherwise.
/// `ansi` gates the color codes.
pub fn render_diagnostic(source: Option<&str>, message: &str, label: &str, ansi: bool) -> String {
    let located = source.and_then(|source| message_location(message, source));
    let line = located.map(|(line, _, _)| line);
    let column = located.map(|(_, column, _)| column).unwrap_or(1);
    let span = located.map(|(_, _, span)| span).unwrap_or(1);

    let mut out = String::new();
    out.push_str(&color("error", "1;31", ansi));
    out.push_str(": ");
    out.push_str(message);
    out.push('\n');
    if let (Some(source), Some(line)) = (source, line) {
        out.push_str(&render_source_context(
            source, line, column, span, label, ansi,
        ));
    }
    if let Some(suggestion) = suggested_component(message) {
        out.push_str("   = help: did you mean ");
        out.push_str(&color(&format!("'{}'?", suggestion), "1;32", ansi));
        out.push('\n');
    }
    out
}

/// The source-context block: label line, the offending line with
/// `CONTEXT_LINES` neighbors, and the `^^^` underline under the span.
fn render_source_context(
    source: &str,
    line: usize,
    column: usize,
    span: usize,
    label: &str,
    ansi: bool,
) -> String {
    let lines: Vec<&str> = source.lines().collect();
    let line_index = line.saturating_sub(1);
    if line_index >= lines.len() {
        return String::new();
    }
    let first = line_index.saturating_sub(CONTEXT_LINES);
    let last = (line_index + CONTEXT_LINES).min(lines.len() - 1);
    let gutter_width = (last + 1).to_string().len();
    let header = color(&format!("{} |", " ".repeat(gutter_width + 1)), "1;34", ansi);

    let mut out = format!(
        "  {} {}:{}:{}\n",
        color("-->", "1;34", ansi),
        label,
        line,
        column
    );
    out.push_str(&header);
    out.push('\n');
    for (index, line_text) in lines.iter().enumerate().take(last + 1).skip(first) {
        let number = index + 1;
        let gutter = color(
            &format!(" {:>width$} |", number, width = gutter_width),
            "1;34",
            ansi,
        );
        out.push_str(&format!("{} {}\n", gutter, line_text));
        if index == line_index {
            let caret_offset = display_column(line_text, column);
            let span_chars = line_text
                .chars()
                .skip(caret_offset)
                .take(span.max(1))
                .count()
                .max(1);
            let mut underline = header.clone();
            underline.push(' ');
            underline.push_str(&" ".repeat(caret_offset));
            underline.push_str(&color("^".repeat(span_chars).as_str(), "1;33", ansi));
            out.push_str(&underline);
            out.push('\n');
        }
    }
    out.push_str(&header);
    out.push('\n');
    out
}

/// Locates the error position for a message inside `source`:
/// `(line, column, span-in-chars)`, all 1-based / char counts. Two probes:
/// an embedded `at line N column M` (parse errors), then the unknown-
/// component token (semantic errors).
fn message_location(message: &str, source: &str) -> Option<(usize, usize, usize)> {
    if let Some((line, column)) = extract_line_column(message) {
        return Some((line, column, 1));
    }
    if let Some((kind, name)) = unknown_type_in_message(message) {
        return locate_token(source, &name).map(|(line, column, span)| {
            let _ = kind;
            (line, column, span)
        });
    }
    None
}

/// Extracts the trailing `at line N column M` position that serde_yaml (and
/// friends) embed in error display.
fn extract_line_column(message: &str) -> Option<(usize, usize)> {
    const LINE_MARKER: &str = "at line ";
    const COLUMN_MARKER: &str = "column ";
    let position = message.rfind(LINE_MARKER)?;
    let tail = &message[position + LINE_MARKER.len()..];
    let digits = |text: &str| -> Option<usize> {
        text.chars()
            .take_while(char::is_ascii_digit)
            .collect::<String>()
            .parse()
            .ok()
    };
    let line = digits(tail)?;
    let column_position = tail.find(COLUMN_MARKER)?;
    let column = digits(&tail[column_position + COLUMN_MARKER.len()..])?;
    Some((line, column))
}

/// Parses `Unknown <kind> type: <name>` (optionally followed by a feature
/// hint) into `(kind, type name)`. The phrase may sit anywhere in the
/// message (validation report issues carry a `streams[0]:` path prefix).
fn unknown_type_in_message(message: &str) -> Option<(&str, String)> {
    const PREFIX: &str = "Unknown ";
    let start = message.rfind(PREFIX)?;
    let rest = &message[start + PREFIX.len()..];
    let kind_end = rest.find(" type: ")?;
    let kind = &rest[..kind_end];
    let name = rest[kind_end + " type: ".len()..]
        .split(|c: char| c.is_whitespace() || c == ')' || c == ';')
        .next()?
        .to_string();
    (!name.is_empty()).then_some((kind, name))
}

/// Finds `token` in `source` on a word boundary: `(line, column, chars)`,
/// 1-based.
fn locate_token(source: &str, token: &str) -> Option<(usize, usize, usize)> {
    let token_chars = token.chars().count();
    for (index, line) in source.lines().enumerate() {
        let bytes = line.as_bytes();
        let mut search_from = 0;
        while let Some(found) = line[search_from..].find(token) {
            let start = search_from + found;
            let before_ok = start == 0
                || !bytes[start - 1].is_ascii_alphanumeric()
                    && bytes[start - 1] != b'_'
                    && bytes[start - 1] != b'-';
            let end = start + token.len();
            let after_ok = end >= line.len()
                || !bytes[end].is_ascii_alphanumeric() && bytes[end] != b'_' && bytes[end] != b'-';
            if before_ok && after_ok {
                let column = line[..start].chars().count() + 1;
                return Some((index + 1, column, token_chars));
            }
            search_from = start + 1;
        }
    }
    None
}

/// The best registry suggestion for an unknown component name: the closest
/// registered type of the message's kind (any kind as fallback) within
/// [`MAX_SUGGESTION_DISTANCE`] edits; ties resolve alphabetically.
fn suggested_component(message: &str) -> Option<String> {
    let (kind, name) = unknown_type_in_message(message)?;
    let kind_enum: Option<ComponentKind> = kind.parse().ok();
    let mut candidates: Vec<(String, usize)> = match kind_enum {
        Some(kind) => component::list_components_by_kind(kind)
            .into_iter()
            .map(|metadata| metadata.name.clone().to_string())
            .collect::<Vec<_>>(),
        None => component::list_components()
            .into_iter()
            .map(|(_, metadata)| metadata.name.clone().to_string())
            .collect(),
    }
    .into_iter()
    .map(|candidate| {
        let distance = edit_distance(&candidate, &name);
        (candidate, distance)
    })
    .filter(|(_, distance)| *distance <= MAX_SUGGESTION_DISTANCE)
    .collect();
    candidates.sort_by(|a, b| a.1.cmp(&b.1).then_with(|| a.0.cmp(&b.0)));
    candidates.into_iter().next().map(|(name, _)| name)
}

/// Levenshtein edit distance (insertions, deletions, substitutions), an
/// allocation-light two-row implementation.
fn edit_distance(a: &str, b: &str) -> usize {
    let a: Vec<char> = a.chars().collect();
    let b: Vec<char> = b.chars().collect();
    if a.is_empty() {
        return b.len();
    }
    if b.is_empty() {
        return a.len();
    }
    let mut previous: Vec<usize> = (0..=b.len()).collect();
    let mut current: Vec<usize> = vec![0; b.len() + 1];
    for i in 1..=a.len() {
        current[0] = i;
        for j in 1..=b.len() {
            let substitution_cost = usize::from(a[i - 1] != b[j - 1]);
            current[j] = (previous[j] + 1)
                .min(current[j - 1] + 1)
                .min(previous[j - 1] + substitution_cost);
        }
        std::mem::swap(&mut previous, &mut current);
    }
    previous[b.len()]
}

/// Converts a 1-based character column into a 0-based char offset, clamped
/// to the line so tabs or wide characters cannot push the caret away.
fn display_column(line: &str, column: usize) -> usize {
    line.chars().count().min(column.saturating_sub(1))
}

/// Wraps text in an ANSI SGR code when colors are allowed.
fn color(text: &str, code: &str, ansi: bool) -> String {
    if ansi {
        format!("\x1b[{code}m{text}\x1b[0m")
    } else {
        text.to_string()
    }
}

/// Renders a config error for the CLI from its file path (best-effort
/// source read; stdin profiles render without source context). ANSI is
/// stripped when stderr is not a terminal.
pub fn render_config_diagnostics(path: &str, message: &str) -> String {
    let source = if path == "-" {
        None
    } else {
        std::fs::read_to_string(path).ok()
    };
    let label = std::path::Path::new(path)
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or(path);
    let ansi = std::io::IsTerminal::is_terminal(&std::io::stderr());
    render_diagnostic(source.as_deref(), message, label, ansi)
}

#[cfg(test)]
mod tests {
    use super::*;

    const SOURCE: &str =
        "logging:\n  level: info\nstreams:\n  - input: {type: kafak}\n    output: {type: stdout}\n";

    #[test]
    fn edit_distance_basics() {
        assert_eq!(edit_distance("", ""), 0);
        assert_eq!(edit_distance("kafka", "kafka"), 0);
        assert_eq!(edit_distance("kafak", "kafka"), 2); // swap = 2 edits
        assert_eq!(edit_distance("kafkaa", "kafka"), 1);
        assert_eq!(edit_distance("abc", ""), 3);
        assert_eq!(edit_distance("", "abc"), 3);
        assert_eq!(edit_distance("kitten", "sitting"), 3);
    }

    #[test]
    fn unknown_type_message_is_parsed() {
        let (kind, name) = unknown_type_in_message("Unknown input type: kafak").unwrap();
        assert_eq!(kind, "input");
        assert_eq!(name, "kafak");
        // A feature-hint suffix must not leak into the name.
        let (_, name) = unknown_type_in_message(
            "Unknown input type: kafak (requires the 'connectors-kafka' feature)",
        )
        .unwrap();
        assert_eq!(name, "kafak");
        assert!(unknown_type_in_message("broken graph").is_none());
    }

    #[test]
    fn line_column_extraction_handles_the_yaml_spelling() {
        assert_eq!(
            extract_line_column("YAML parsing error: bad at line 3 column 5"),
            Some((3, 5))
        );
        assert_eq!(extract_line_column("no position here"), None);
    }

    #[test]
    fn tokens_are_located_on_word_boundaries() {
        // The type token inside a flow map.
        assert_eq!(locate_token(SOURCE, "kafak"), Some((4, 19, 5)));
        // A prefix substring must not match inside a longer name.
        assert_eq!(locate_token(SOURCE, "kaf"), None);
        assert_eq!(locate_token("nope", "kafak"), None);
    }

    /// Registers a `kafka` input fake so suggestion tests are independent of
    /// execution order (the registry is process-global; identical
    /// re-registration is a no-op and a differently-described earlier entry
    /// still lists under the same name).
    fn register_kafka_fake() {
        let metadata = crate::component::ComponentMetadata {
            name: "kafka".into(),
            description: "fake kafka for diagnostics tests".into(),
            config_optional: true,
            config_schema: serde_json::json!({"type": "object"}),
            config_example: None,
            codec_supported: true,
        };
        let _ = crate::component::register_component_metadata(ComponentKind::Input, metadata);
    }

    #[test]
    fn diagnostic_renders_context_caret_and_help_without_ansi() {
        register_kafka_fake();
        let message = "Unknown input type: kafak";
        let out = render_diagnostic(Some(SOURCE), message, "config.yaml", false);
        // rustc-style block: label, context window, caret, suggestion.
        assert!(
            out.starts_with("error: Unknown input type: kafak\n"),
            "{out}"
        );
        assert!(out.contains("--> config.yaml:4:19"), "{out}");
        assert!(out.contains(" 1 | logging:"), "{out}");
        assert!(out.contains(" 3 | streams:"), "{out}");
        assert!(out.contains(" 4 |   - input: {type: kafak}"), "{out}");
        assert!(out.contains("   |                   ^^^^^"), "{out}");
        assert!(out.contains("= help: did you mean 'kafka'?"), "{out}");
        // No ANSI escapes when colors are off.
        assert!(!out.contains('\x1b'), "{out}");
    }

    #[test]
    fn diagnostic_without_source_still_suggests() {
        register_kafka_fake();
        let out = render_diagnostic(None, "Unknown input type: kafak", "-", false);
        assert_eq!(
            out,
            "error: Unknown input type: kafak\n   = help: did you mean 'kafka'?\n"
        );
    }

    #[test]
    fn parse_error_renders_the_embedded_position() {
        let message = "YAML parsing error: mapping values are not allowed at line 2 column 12";
        let out = render_diagnostic(Some(SOURCE), message, "cfg.yaml", false);
        assert!(out.contains("--> cfg.yaml:2:12"), "{out}");
        assert!(out.contains(" 2 |   level: info"), "{out}");
        assert!(out.contains('^'), "{out}");
    }

    #[test]
    fn registered_component_kind_drives_the_suggestion() {
        register_kafka_fake();
        let out = render_diagnostic(
            Some(SOURCE),
            "Unknown input type: kafak",
            "config.yaml",
            false,
        );
        assert!(out.contains("did you mean 'kafka'?"), "{out}");
        // A suggestion outside the named kind is not offered.
        let out = render_diagnostic(
            Some(SOURCE),
            "Unknown output type: kafak",
            "config.yaml",
            false,
        );
        assert!(!out.contains("did you mean"), "{out}");
    }

    #[test]
    fn colors_are_emitted_when_ansi_is_on() {
        let out = render_diagnostic(Some(SOURCE), "Unknown input type: kafak", "c.yaml", true);
        assert!(out.contains('\x1b'), "{out}");
    }

    #[test]
    fn out_of_range_positions_render_nothing_extra() {
        let message = "YAML parsing error: at line 99 column 1";
        let out = render_diagnostic(Some(SOURCE), message, "c.yaml", false);
        assert!(out.starts_with("error: "), "{out}");
        assert!(!out.contains("-->"), "{out}");
    }
}
