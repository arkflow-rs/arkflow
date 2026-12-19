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

//! Component metadata registry
//!
//! Each component (input / output / processor / buffer / codec / temporary)
//! can be registered with a `ComponentMetadata` entry that describes it. The
//! metadata powers three capabilities:
//!
//! 1. **Discovery** — `list_components()` lets callers enumerate every
//!    registered component, so a CLI can render a catalogue, and tests can
//!    assert a particular component is present.
//! 2. **Detail completion** — `get_component_metadata()` returns a
//!    JSON Schema for a component's configuration, so a CLI can render
//!    help, and an IDE can drive auto-completion in YAML config files.
//! 3. **Validation** — combining the schema with a config file lets the
//!    engine validate user input without instantiating the component.

pub mod feature_hints;

use crate::Error;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::sync::{Arc, RwLock};

/// The kind of component being described.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ComponentKind {
    Input,
    Output,
    Processor,
    Buffer,
    Codec,
    Temporary,
}

impl ComponentKind {
    /// Stable string representation used in CLI output and JSON Schema.
    pub const fn as_str(self) -> &'static str {
        match self {
            ComponentKind::Input => "input",
            ComponentKind::Output => "output",
            ComponentKind::Processor => "processor",
            ComponentKind::Buffer => "buffer",
            ComponentKind::Codec => "codec",
            ComponentKind::Temporary => "temporary",
        }
    }

    /// All kinds, in the canonical order used by listings and the schema.
    pub const fn all() -> [ComponentKind; 6] {
        [
            ComponentKind::Input,
            ComponentKind::Output,
            ComponentKind::Processor,
            ComponentKind::Buffer,
            ComponentKind::Codec,
            ComponentKind::Temporary,
        ]
    }
}

impl std::fmt::Display for ComponentKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

impl std::str::FromStr for ComponentKind {
    type Err = Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_ascii_lowercase().as_str() {
            "input" => Ok(ComponentKind::Input),
            "output" => Ok(ComponentKind::Output),
            "processor" => Ok(ComponentKind::Processor),
            "buffer" => Ok(ComponentKind::Buffer),
            "codec" => Ok(ComponentKind::Codec),
            "temporary" => Ok(ComponentKind::Temporary),
            other => Err(Error::Config(format!(
                "Unknown component kind: {} (expected one of: input, output, processor, buffer, codec, temporary)",
                other
            ))),
        }
    }
}

/// Descriptor for a single component variant.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ComponentMetadata {
    /// Component type name (the value of `type:` in user config).
    pub name: String,
    /// Short, human-readable description of what the component does.
    pub description: String,
    /// When `true`, the configuration block is optional and the component
    /// can be built with no `config` value present.
    #[serde(default)]
    pub config_optional: bool,
    /// JSON Schema describing the component's configuration object.
    /// When the component takes no configuration, this is an empty object
    /// schema (`{"type": "object"}`).
    pub config_schema: serde_json::Value,
    /// Optional example configuration rendered in CLI help and IDE
    /// hover / completion.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub config_example: Option<serde_json::Value>,
    /// Whether this component accepts the generic `codec` field. Outputs
    /// that reject a configured codec at build time (they derive their
    /// writing format from the target system) must declare `false`, so the
    /// generated config schema does not advertise a field the builder
    /// rejects. Defaults to `true`.
    #[serde(default = "default_true")]
    pub codec_supported: bool,
}

fn default_true() -> bool {
    true
}

impl ComponentMetadata {
    /// Build a metadata entry for a component that takes no configuration.
    pub fn unit(name: impl Into<String>, description: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            description: description.into(),
            config_optional: true,
            config_schema: serde_json::json!({"type": "object"}),
            config_example: None,
            codec_supported: true,
        }
    }

    /// Build a metadata entry from a JSON Schema.
    pub fn with_schema(
        name: impl Into<String>,
        description: impl Into<String>,
        schema: serde_json::Value,
    ) -> Self {
        Self {
            name: name.into(),
            description: description.into(),
            config_optional: false,
            config_schema: schema,
            config_example: None,
            codec_supported: true,
        }
    }

    /// Declare that this component rejects the generic `codec` field, so
    /// the generated config schema omits it (see [`Self::codec_supported`]).
    pub fn without_codec(mut self) -> Self {
        self.codec_supported = false;
        self
    }

    /// Mark the configuration as optional (e.g. when the component provides
    /// sensible defaults).
    pub fn with_optional(mut self) -> Self {
        self.config_optional = true;
        self
    }

    /// Attach an example configuration to the metadata.
    pub fn with_example(mut self, example: serde_json::Value) -> Self {
        self.config_example = Some(example);
        self
    }
}

lazy_static::lazy_static! {
    static ref INPUT_METADATA: RwLock<BTreeMap<String, Arc<ComponentMetadata>>> =
        RwLock::new(BTreeMap::new());
    static ref OUTPUT_METADATA: RwLock<BTreeMap<String, Arc<ComponentMetadata>>> =
        RwLock::new(BTreeMap::new());
    static ref PROCESSOR_METADATA: RwLock<BTreeMap<String, Arc<ComponentMetadata>>> =
        RwLock::new(BTreeMap::new());
    static ref BUFFER_METADATA: RwLock<BTreeMap<String, Arc<ComponentMetadata>>> =
        RwLock::new(BTreeMap::new());
    static ref CODEC_METADATA: RwLock<BTreeMap<String, Arc<ComponentMetadata>>> =
        RwLock::new(BTreeMap::new());
    static ref TEMPORARY_METADATA: RwLock<BTreeMap<String, Arc<ComponentMetadata>>> =
        RwLock::new(BTreeMap::new());
}

macro_rules! register_metadata {
    ($fn_name:ident, $registry:ident, $kind:expr) => {
        /// Register metadata for a component variant. Must be called once
        /// per `(kind, name)` pair, typically from the component's `init()`
        /// function. Returns an error if the same name is registered twice.
        pub fn $fn_name(metadata: ComponentMetadata) -> Result<(), Error> {
            let mut registry = $registry.write().unwrap();
            if registry.contains_key(&metadata.name) {
                return Err(Error::Config(format!(
                    "{} type already registered: {}",
                    $kind, metadata.name
                )));
            }
            registry.insert(metadata.name.clone(), Arc::new(metadata));
            Ok(())
        }
    };
}

register_metadata!(
    register_input_metadata,
    INPUT_METADATA,
    ComponentKind::Input
);
register_metadata!(
    register_output_metadata,
    OUTPUT_METADATA,
    ComponentKind::Output
);
register_metadata!(
    register_processor_metadata,
    PROCESSOR_METADATA,
    ComponentKind::Processor
);
register_metadata!(
    register_buffer_metadata,
    BUFFER_METADATA,
    ComponentKind::Buffer
);
register_metadata!(
    register_codec_metadata,
    CODEC_METADATA,
    ComponentKind::Codec
);
register_metadata!(
    register_temporary_metadata,
    TEMPORARY_METADATA,
    ComponentKind::Temporary
);

macro_rules! list_metadata {
    ($fn_name:ident, $registry:ident) => {
        /// Return a snapshot of every component registered for this kind,
        /// sorted by name.
        pub fn $fn_name() -> Vec<Arc<ComponentMetadata>> {
            $registry.read().unwrap().values().cloned().collect()
        }
    };
}

list_metadata!(list_input_components, INPUT_METADATA);
list_metadata!(list_output_components, OUTPUT_METADATA);
list_metadata!(list_processor_components, PROCESSOR_METADATA);
list_metadata!(list_buffer_components, BUFFER_METADATA);
list_metadata!(list_codec_components, CODEC_METADATA);
list_metadata!(list_temporary_components, TEMPORARY_METADATA);

/// Look up the metadata registry for a given kind.
fn registry_for(kind: ComponentKind) -> &'static RwLock<BTreeMap<String, Arc<ComponentMetadata>>> {
    match kind {
        ComponentKind::Input => &INPUT_METADATA,
        ComponentKind::Output => &OUTPUT_METADATA,
        ComponentKind::Processor => &PROCESSOR_METADATA,
        ComponentKind::Buffer => &BUFFER_METADATA,
        ComponentKind::Codec => &CODEC_METADATA,
        ComponentKind::Temporary => &TEMPORARY_METADATA,
    }
}

/// Register metadata for any component kind. Convenience wrapper that
/// delegates to the kind-specific registration function.
pub fn register_component_metadata(
    kind: ComponentKind,
    metadata: ComponentMetadata,
) -> Result<(), Error> {
    match kind {
        ComponentKind::Input => register_input_metadata(metadata),
        ComponentKind::Output => register_output_metadata(metadata),
        ComponentKind::Processor => register_processor_metadata(metadata),
        ComponentKind::Buffer => register_buffer_metadata(metadata),
        ComponentKind::Codec => register_codec_metadata(metadata),
        ComponentKind::Temporary => register_temporary_metadata(metadata),
    }
}

/// Look up metadata for a specific component. Returns `None` if no
/// component with that name is registered for the given kind.
pub fn get_component_metadata(kind: ComponentKind, name: &str) -> Option<Arc<ComponentMetadata>> {
    registry_for(kind).read().unwrap().get(name).cloned()
}

/// Return every component registered for the given kind, sorted by name.
pub fn list_components_by_kind(kind: ComponentKind) -> Vec<Arc<ComponentMetadata>> {
    registry_for(kind)
        .read()
        .unwrap()
        .values()
        .cloned()
        .collect()
}

/// Return every registered component across all kinds, grouped by kind
/// in the canonical order returned by [`ComponentKind::all`].
pub fn list_components() -> Vec<(ComponentKind, Arc<ComponentMetadata>)> {
    ComponentKind::all()
        .into_iter()
        .flat_map(|kind| {
            list_components_by_kind(kind)
                .into_iter()
                .map(move |m| (kind, m))
        })
        .collect()
}

/// One component in the machine-readable registry export.
#[derive(Serialize)]
struct ComponentExportEntry {
    kind: ComponentKind,
    name: String,
    description: String,
    config_optional: bool,
    config_schema: serde_json::Value,
    #[serde(skip_serializing_if = "Option::is_none")]
    config_example: Option<serde_json::Value>,
    /// Cargo feature gating this component family (e.g. `connectors-kafka`),
    /// derived from the registered missing-feature hints; absent for
    /// components compiled into every build.
    #[serde(skip_serializing_if = "Option::is_none")]
    feature: Option<String>,
}

/// Serialize the full component registry as a deterministic JSON document:
/// format `version` 3 with one entry per registered component carrying its
/// kind, name, description, configuration schema, example, and (for
/// feature-gated families) the cargo feature that provides it.
///
/// The output backs `components list --format json`, the committed
/// documentation inventory, and its snapshot test, so all three consumers
/// share one serializer and cannot diverge. Ordering is canonical kind order
/// then name (the registries are `BTreeMap`s).
pub fn export_registry() -> serde_json::Value {
    let components: Vec<ComponentExportEntry> = list_components()
        .into_iter()
        .map(|(kind, m)| ComponentExportEntry {
            kind,
            feature: feature_hints::feature_hint(&m.name).and_then(|hint| {
                // Hints read "requires the '<feature>' feature" (see the
                // plugin's feature-hint table); extract the quoted name.
                hint.split('\'').nth(1).map(str::to_string)
            }),
            name: m.name.clone(),
            description: m.description.clone(),
            config_optional: m.config_optional,
            config_schema: m.config_schema.clone(),
            config_example: m.config_example.clone(),
        })
        .collect();
    serde_json::json!({
        "version": 3,
        "components": components
    })
}

/// Build a JSON Schema describing the top-level engine configuration.
///
/// The returned schema is structured for IDE auto-completion:
///
/// * The root schema is an object with `logging`, `health_check`, and
///   `streams` properties.
/// * Each `streams[*]` entry allows the `input`, `output`, `error_output`,
///   `buffer`, `pipeline.input`, `pipeline.output`, and
///   `pipeline.processors` fields to be one of the registered component
///   variants, using JSON Schema `oneOf` and `if/then/else` driven by
///   the `type` discriminator.
/// * The schema embeds each component's individual configuration schema
///   under the matching variant, so editors can offer field-level
///   completion once the user picks a `type`.
pub fn build_config_schema() -> serde_json::Value {
    let mut root = serde_json::json!({
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "title": "ArkFlow engine configuration",
        "type": "object",
        "additionalProperties": false,
        "properties": {
            "logging": {
                "type": "object",
                "description": "Logging configuration.",
                "additionalProperties": false,
                "properties": {
                    "level": {
                        "type": "string",
                        "enum": ["trace", "debug", "info", "warn", "error"],
                        "default": "info",
                        "description": "Log level."
                    },
                    "file_path": {
                        "type": "string",
                        "description": "Optional path to a log file."
                    },
                    "format": {
                        "type": "string",
                        "enum": ["plain", "json"],
                        "default": "plain",
                        "description": "Log output format."
                    }
                }
            },
            "health_check": {
                "type": "object",
                "description": "Health check HTTP server, control-plane API, agent registration, data-plane, and process observability configuration.",
                "additionalProperties": false,
                "properties": {
                    "enabled": {"type": "boolean", "default": true},
                    "address": {"type": "string", "default": "127.0.0.1:8080"},
                    "health_path": {"type": "string", "default": "/health"},
                    "readiness_path": {"type": "string", "default": "/readiness"},
                    "liveness_path": {"type": "string", "default": "/liveness"},
                    "api_prefix": {"type": "string", "default": "/api/v1"},
                    "api_token": {"type": "string", "writeOnly": true},
                    "insecure_local": {
                        "type": "boolean",
                        "default": false,
                        "description": "Explicit opt-in to run the standalone control API without a token on a non-loopback bind; the process logs a prominent warning."
                    },
                    "cors_origins": {"type": "array", "items": {"type": "string"}, "default": []},
                    "approval_required": {
                        "type": "boolean",
                        "default": false,
                        "description": "Require a second principal's approval before configuration rollouts are created. Enforcement lives on the Hub control plane (the arkflow-server binary reads ARKFLOW_APPROVAL_REQUIRED); the standalone apply route is not approval-gated."
                    },
                    "approval_ttl_ms": {
                        "type": "integer",
                        "format": "uint64",
                        "default": 86400000,
                        "description": "How long a pending configuration approval request stays decidable before it expires (milliseconds). Read by the Hub from ARKFLOW_APPROVAL_TTL_MS."
                    },
                    "rate_limit": {
                        "type": "object",
                        "description": "Per-credential request rate limiting for the versioned control API. Defaults sit orders of magnitude above legitimate deployment traffic; misconfigured non-positive or non-finite values fall back to the defaults with a startup warning.",
                        "additionalProperties": false,
                        "properties": {
                            "enabled": {"type": "boolean", "default": true},
                            "principal_rps": {
                                "type": "number",
                                "default": 100.0,
                                "description": "Token refill per second per operator credential or browser session."
                            },
                            "principal_burst": {
                                "type": "number",
                                "default": 200.0,
                                "description": "Burst capacity of an operator-credential bucket."
                            },
                            "node_rps": {
                                "type": "number",
                                "default": 500.0,
                                "description": "Token refill per second per agent node; must cover the register/heartbeat/report/commands/observations cadence."
                            },
                            "node_burst": {
                                "type": "number",
                                "default": 1000.0,
                                "description": "Burst capacity of an agent node bucket."
                            }
                        }
                    },
                    "hub_urls": {
                        "type": "array",
                        "items": {"type": "string"},
                        "default": [],
                        "description": "Hub addresses for compute-node Agent mode, tried in order as failover candidates. Empty keeps standalone mode."
                    },
                    "hub_url": {
                        "type": "string",
                        "deprecated": true,
                        "description": "Removed single-address key; any occurrence fails with a migration hint. Use hub_urls."
                    },
                    "node_id": {
                        "type": "string",
                        "description": "Stable identity used when this process reports to a Hub."
                    },
                    "node_token": {
                        "type": "string",
                        "writeOnly": true,
                        "description": "Shared node registration credential. Never included in reports."
                    },
                    "agent_lease_ttl_ms": {
                        "type": "integer",
                        "format": "uint64",
                        "default": 15000,
                        "description": "Lease duration advertised by a compute node to its Hub."
                    },
                    "agent_session_ttl_ms": {
                        "type": "integer",
                        "format": "uint64",
                        "default": 3600000,
                        "description": "Lifetime of a Hub-issued agent session credential."
                    },
                    "data_port": {
                        "type": "integer",
                        "format": "uint16",
                        "description": "Data-plane listen port for cross-node shuffle. Absent keeps the node colocated-only."
                    },
                    "data_host": {
                        "type": "string",
                        "description": "Routable host advertised to peers for the data plane (for example the node's LAN IP)."
                    },
                    "observability": {
                        "type": "object",
                        "description": "Process-level observability export (metrics, readiness, liveness); available even when the control-plane API server is disabled.",
                        "additionalProperties": false,
                        "properties": {
                            "enabled": {"type": "boolean", "default": true},
                            "address": {"type": "string", "default": "127.0.0.1:8081"},
                            "metrics_path": {"type": "string", "default": "/metrics"},
                            "ready_path": {"type": "string", "default": "/ready"},
                            "live_path": {"type": "string", "default": "/live"},
                            "tracing": {
                                "type": "object",
                                "description": "OTel trace export (disabled by default).",
                                "additionalProperties": false,
                                "properties": {
                                    "enabled": {"type": "boolean", "default": false},
                                    "endpoint": {"type": "string", "default": "http://127.0.0.1:4318/v1/traces"},
                                    "service_name": {"type": "string", "default": "arkflow"}
                                }
                            }
                        }
                    }
                }
            },
            "streams": {
                "type": "array",
                "description": "List of stream processing pipelines.",
                "items": {"$ref": "#/$defs/stream"}
            },
            "jobs": {
                "type": "array",
                "description": "Local Jobs declared directly in the configuration; they execute on the unified kernel without a Hub.",
                "items": {"$ref": "#/$defs/job"}
            },
            "job_failure_policy": {
                "description": "Failure isolation policy for the local Jobs above. `fail_fast` (default) tears the engine down with an error when any local Job fails at startup or runtime; `isolate` marks only the failing Job terminally Failed and keeps siblings running; `restart` restarts the failing Job with bounded exponential backoff. The string shorthand picks the defaults of `restart` (max_restarts 5, initial_backoff_ms 1000, max_backoff_ms 30000); the object form tunes them.",
                "oneOf": [
                    {
                        "type": "string",
                        "enum": ["fail_fast", "isolate", "restart"],
                        "default": "fail_fast"
                    },
                    {
                        "type": "object",
                        "additionalProperties": false,
                        "required": ["mode"],
                        "properties": {
                            "mode": {
                                "type": "string",
                                "enum": ["fail_fast", "isolate", "restart"],
                                "description": "Policy mode; restart parameters are only valid with mode 'restart'."
                            },
                            "max_restarts": {
                                "type": "integer",
                                "format": "uint32",
                                "minimum": 1,
                                "default": 5,
                                "description": "Consecutive restart attempts allowed before the Job becomes terminally Failed."
                            },
                            "initial_backoff_ms": {
                                "type": "integer",
                                "format": "uint64",
                                "minimum": 1,
                                "default": 1000,
                                "description": "First restart backoff in milliseconds; doubled per consecutive failure."
                            },
                            "max_backoff_ms": {
                                "type": "integer",
                                "format": "uint64",
                                "minimum": 1,
                                "default": 30000,
                                "description": "Backoff ceiling in milliseconds; also the healthy-run window that resets the backoff step."
                            }
                        }
                    }
                ]
            }
        },
        // Streams and jobs are both optional individually (serde defaults),
        // but a configuration carries at least one of them.
        "anyOf": [
            {"required": ["streams"]},
            {"required": ["jobs"]}
        ]
    });

    let defs = root.as_object_mut().unwrap();
    defs.insert("$defs".to_string(), serde_json::json!({}));

    // Build the per-component variant schemas once so we can reuse them.
    let input_variants = variant_schemas(ComponentKind::Input);
    let output_variants = variant_schemas(ComponentKind::Output);
    let processor_variants = variant_schemas(ComponentKind::Processor);
    let buffer_variants = variant_schemas(ComponentKind::Buffer);
    let codec_variants = variant_schemas(ComponentKind::Codec);
    let temporary_variants = variant_schemas(ComponentKind::Temporary);

    let component_union =
        |variants: &serde_json::Value, kind: ComponentKind| -> serde_json::Value {
            let variants = variants.as_array().cloned().unwrap_or_default();
            if variants.is_empty() {
                // No components registered for this kind — allow any object so
                // existing configs still validate.
                return serde_json::json!({
                    "type": "object",
                    "description": format!("No {} components are registered.", kind),
                });
            }
            serde_json::json!({
                "type": "object",
                "description": format!("Select a registered {} component.", kind),
                "required": ["type"],
                "properties": {
                    "type": {
                        "type": "string",
                        "enum": variants
                            .iter()
                            .map(|v| v["title"].clone())
                            .collect::<Vec<_>>(),
                        "description": format!("{} component type.", kind)
                    },
                    "name": {
                        "type": "string",
                        "description": "Optional logical name for this component instance."
                    }
                },
                "oneOf": variants
            })
        };

    let defs = defs.get_mut("$defs").unwrap().as_object_mut().unwrap();
    defs.insert(
        "input".to_string(),
        component_union(&input_variants, ComponentKind::Input),
    );
    defs.insert(
        "output".to_string(),
        component_union(&output_variants, ComponentKind::Output),
    );
    defs.insert(
        "processor".to_string(),
        component_union(&processor_variants, ComponentKind::Processor),
    );
    defs.insert(
        "buffer".to_string(),
        component_union(&buffer_variants, ComponentKind::Buffer),
    );
    defs.insert(
        "codec".to_string(),
        component_union(&codec_variants, ComponentKind::Codec),
    );
    defs.insert(
        "temporary".to_string(),
        component_union(&temporary_variants, ComponentKind::Temporary),
    );
    defs.insert("job".to_string(), job_schema());
    defs.insert("job_operator".to_string(), job_operator_schema_fragment());
    defs.insert("job_source".to_string(), job_source_schema_fragment());
    defs.insert(
        "stream".to_string(),
        serde_json::json!({
            "type": "object",
            "additionalProperties": false,
            "required": ["input", "output"],
            "properties": {
                "id": {
                    "type": "string",
                    "pattern": "^[A-Za-z0-9_-]+$",
                    "description": "Stable logical identifier for control-plane operations."
                },
                "input": {"$ref": "#/$defs/input"},
                "output": {"$ref": "#/$defs/output"},
                "error_output": {"$ref": "#/$defs/output"},
                "dlq": {
                    "type": "object",
                    "description": "Dead-letter queue settings; requires error_output (see the structured-dlq documentation).",
                    "additionalProperties": false,
                    "properties": {
                        "max_payload_bytes": {
                            "type": "integer",
                            "minimum": 1,
                            "default": 65536,
                            "description": "Maximum byte length of __dlq_payload and __dlq_error_msg in the dead-letter envelope."
                        },
                        "max_consecutive_errors": {
                            "type": "integer",
                            "minimum": 1,
                            "description": "Consecutive disposed records that trip an operator's circuit breaker. Omit to disable the breaker."
                        },
                        "sink_retry_max_attempts": {
                            "type": "integer",
                            "minimum": 1,
                            "default": 30,
                            "description": "How many attempts a failing error-sink write may take before the write failure surfaces."
                        },
                        "sink_retry_max_backoff_ms": {
                            "type": "integer",
                            "minimum": 1,
                            "default": 5000,
                            "description": "Backoff ceiling in milliseconds between error-sink retries."
                        }
                    }
                },
                "pipeline": {
                    "type": "object",
                    "additionalProperties": false,
                    "properties": {
                        "thread_num": {
                            "type": "integer",
                            "minimum": 1,
                            "description": "Number of processor worker threads. Defaults to the number of CPU cores when omitted."
                        },
                        "processors": {
                            "type": "array",
                            "items": {"$ref": "#/$defs/processor"}
                        },
                        "input": {
                            "type": "object",
                            "description": "Stream-level input overrides (currently unused, reserved for future).",
                            "additionalProperties": true
                        },
                        "output": {
                            "type": "object",
                            "description": "Stream-level output overrides (currently unused, reserved for future).",
                            "additionalProperties": true
                        }
                    }
                },
                "buffer": {"$ref": "#/$defs/buffer"},
                "durability": {
                    "type": "object",
                    "description": "Input WAL durability settings (enabled/path/policy/compression).",
                    "additionalProperties": true
                },
                "state": {
                    "type": "object",
                    "additionalProperties": false,
                    "required": ["backend"],
                    "properties": {
                        "backend": {
                            "type": "string",
                            "enum": ["embedded_kv", "redb"],
                            "description": "Keyed-state backend for legacy stream windows."
                        },
                        "durability": {
                            "type": "string",
                            "enum": ["durable", "ephemeral"],
                            "default": "durable",
                            "description": "Whether state must survive process/node replacement."
                        },
                        "root": {
                            "type": "string",
                            "description": "Stable working-state root; durable state also requires a checkpoint, so use a Job for recovery."
                        },
                        "namespace": {"type": "string"},
                        "ttl_ms": {"type": "integer", "minimum": 0},
                        "format_version": {"type": "integer", "minimum": 1, "default": 1},
                        "max_pending_transactions": {"type": "integer", "minimum": 1},
                        "max_bytes": {"type": "integer", "minimum": 1}
                    }
                },
                "temporary": {
                    "type": "array",
                    "description": "Optional temporary (lookup) components shared by the pipeline.",
                    "items": {"$ref": "#/$defs/temporary"}
                }
            }
        }),
    );

    root
}

/// Schema for one local Job (the `jobs` entry): the same JobSpec structure
/// deserialization and deep validation accept, with strict
/// additional-property checks.
fn job_schema() -> serde_json::Value {
    serde_json::json!({
        "type": "object",
        "description": "A local Job executed by the unified streaming kernel.",
        "additionalProperties": false,
        "required": ["id", "version", "operators", "edges", "sources", "sinks"],
        "properties": {
            "id": {
                "type": "string",
                "pattern": "^[A-Za-z0-9_-]+$",
                "description": "Job identity."
            },
            "version": {
                "type": "integer",
                "minimum": 1,
                "description": "Monotonic Job version; upgrades restore compatible savepoints."
            },
            "max_parallelism": {
                "type": "integer",
                "minimum": 1,
                "default": 1,
                "description": "Upper bound on physical task parallelism."
            },
            "parallelism": {
                "type": "integer",
                "minimum": 1,
                "default": 1,
                "description": "Requested task parallelism."
            },
            "rescale": {
                "type": "boolean",
                "default": false,
                "description": "Redistribute keyed state when the parallelism changes."
            },
            "placement": {
                "type": "object",
                "description": "Placement constraints (node affinity/anti-affinity).",
                "additionalProperties": true
            },
            "rebalance": {
                "type": "object",
                "description": "Runtime rebalancing policy.",
                "additionalProperties": true
            },
            "resources": {
                "type": "object",
                "additionalProperties": false,
                "properties": {
                    "cpu_millicores": {"type": "integer", "minimum": 1},
                    "memory_bytes": {"type": "integer", "minimum": 1}
                }
            },
            "operators": {
                "type": "array",
                "items": {"$ref": "#/$defs/job_operator"}
            },
            "edges": {
                "type": "array",
                "items": {
                    "type": "object",
                    "additionalProperties": false,
                    "required": ["id", "from", "to"],
                    "properties": {
                        "id": {"type": "string"},
                        "from": {"type": "string"},
                        "to": {"type": "string"},
                        "partitioned": {
                            "type": "boolean",
                            "default": false,
                            "description": "Route by key hash instead of broadcasting."
                        }
                    }
                }
            },
            "sources": {
                "type": "array",
                "items": {"$ref": "#/$defs/job_source"}
            },
            "sinks": {
                "type": "array",
                "items": {
                    "type": "object",
                    "additionalProperties": false,
                    "required": ["operator_id", "output_type"],
                    "properties": {
                        "operator_id": {"type": "string"},
                        "output_type": {"type": "string"},
                        "codec": codec_schema(),
                        "config": {"type": "object"}
                    }
                }
            },
            "state": {
                "type": "object",
                "additionalProperties": false,
                "required": ["backend"],
                "properties": {
                    "backend": {
                        "type": "string",
                        "enum": ["embedded_kv", "redb"],
                        "description": "Keyed-state backend (local execution)."
                    },
                    "durability": {
                        "type": "string",
                        "enum": ["durable", "ephemeral"],
                        "default": "durable",
                        "description": "Whether state must survive process/node replacement."
                    },
                    "root": {
                        "type": "string",
                        "description": "Stable working-state root; defaults to ARKFLOW_STATE_ROOT or data/arkflow-state."
                    },
                    "namespace": {"type": "string"},
                    "ttl_ms": {"type": "integer", "minimum": 0},
                    "format_version": {
                        "type": "integer",
                        "minimum": 1,
                        "default": 1,
                        "description": "State format contract; savepoint compatibility keys on it."
                    },
                    "max_pending_transactions": {
                        "type": "integer",
                        "minimum": 1,
                        "description": "Maximum simultaneously staged state-journal transactions (one per open window group or unacknowledged output). Raise it with realistic capacity planning when a window sees very high per-window key cardinality."
                    },
                    "max_staged_bytes": {
                        "type": "integer",
                        "minimum": 1,
                        "description": "Maximum bytes of uncommitted state mutations the journal may hold at once. Raise it with realistic capacity planning when rarely-firing high-cardinality windows stage more uncommitted state than the default allows."
                    },
                    "max_bytes": {
                        "type": "integer",
                        "minimum": 1,
                        "description": "Optional live-byte budget for the disk-backed keyed-state backend."
                    }
                }
            },
            "checkpoint": {
                "type": "object",
                "additionalProperties": false,
                "properties": {
                    "interval_ms": {"type": "integer", "minimum": 1},
                    "object_store_uri": {"type": "string"},
                    "retention": {"type": "integer", "minimum": 1}
                }
            },
            "recovery": {
                "type": "string",
                "enum": ["fail", "latest_checkpoint", "latest_savepoint"],
                "default": "fail",
                "description": "Recovery policy on restart."
            }
        }
    })
}

/// Schema for one Job source entry.
fn job_source_schema_fragment() -> serde_json::Value {
    serde_json::json!({
        "type": "object",
        "additionalProperties": false,
        "required": ["operator_id", "input_type", "time"],
        "properties": {
            "operator_id": {"type": "string"},
            "input_type": {"type": "string"},
            "codec": codec_schema(),
            "config": {"type": "object"},
            "time": {
                "type": "object",
                "additionalProperties": false,
                "required": ["mode"],
                "properties": {
                    "mode": {
                        "type": "string",
                        "enum": ["processing_time", "event_time"],
                        "description": "Time semantics for this source."
                    },
                    "timestamp_field": {
                        "type": "string",
                        "description": "Event-time field (Int64 ms or an Arrow timestamp column)."
                    },
                    "watermark": {
                        "type": "object",
                        "additionalProperties": false,
                        "properties": {
                            "strategy": {
                                "type": "string",
                                "enum": ["monotonous", "bounded_out_of_orderness"]
                            },
                            "out_of_orderness_ms": {"type": "integer", "minimum": 0},
                            "idle_timeout_ms": {"type": "integer", "minimum": 0}
                        }
                    },
                    "allowed_lateness_ms": {
                        "type": "integer",
                        "minimum": 0,
                        "default": 0,
                        "description": "Fired windows stay correctable (late Update) until end + lateness."
                    },
                    "late_event_policy": {
                        "type": "string",
                        "enum": ["drop", "update", "route"],
                        "default": "drop"
                    },
                    "late_event_route": {
                        "type": "string",
                        "description": "Operator receiving routed late/invalid-timestamp rows."
                    }
                }
            }
        }
    })
}

/// Schema for one Job operator entry.
fn job_operator_schema_fragment() -> serde_json::Value {
    serde_json::json!({
        "type": "object",
        "additionalProperties": false,
        "required": ["id", "kind"],
        "properties": {
            "id": {"type": "string"},
            "kind": {
                "type": "string",
                "enum": [
                    "source", "map", "aggregate", "window", "join", "sink"
                ]
            },
            "stateful": {"type": "boolean", "default": false},
            "key_field": {"type": "string"},
            "config": {"type": "object"}
        }
    })
}

/// Build the `oneOf` variant array for a given component kind. Each
/// variant embeds the component's individual `config_schema` so that
/// editors can offer field-level completion.
fn variant_schemas(kind: ComponentKind) -> serde_json::Value {
    let variants: Vec<serde_json::Value> = list_components_by_kind(kind)
        .into_iter()
        .map(|m| {
            let mut props = serde_json::Map::new();
            props.insert(
                "type".to_string(),
                serde_json::json!({
                    "type": "string",
                    "const": m.name,
                    "description": m.description.clone()
                }),
            );
            props.insert(
                "name".to_string(),
                serde_json::json!({
                    "type": "string",
                    "description": "Optional logical name for this instance."
                }),
            );

            let mut config_subschema = m.config_schema.clone();
            if let Some(obj) = config_subschema.as_object_mut() {
                if !obj.contains_key("type") {
                    obj.insert("type".to_string(), serde_json::json!("object"));
                }
            } else {
                config_subschema = serde_json::json!({"type": "object"});
            }

            let mut properties = serde_json::Map::new();
            properties.insert("type".to_string(), props["type"].clone());
            properties.insert("name".to_string(), props["name"].clone());
            if m.codec_supported {
                properties.insert("codec".to_string(), codec_schema());
            }
            // Engine-level error policy (structured-dlq): the kernel reads
            // it; plugin builders never see it.
            match kind {
                ComponentKind::Processor => {
                    properties.insert("on_error".to_string(), processor_on_error_schema());
                }
                ComponentKind::Output => {
                    properties.insert("on_error".to_string(), output_on_error_schema());
                }
                ComponentKind::Codec => {
                    properties.insert("on_error".to_string(), codec_on_error_schema());
                }
                _ => {}
            }
            // The component-specific config keys are flattened into the
            // top-level object, so we splice them in via a pattern of
            // additionalProperties alongside an optional embedded schema.
            if let Some(obj) = config_subschema.as_object() {
                if let Some(inner_props) = obj.get("properties").and_then(|p| p.as_object()) {
                    for (k, v) in inner_props {
                        properties.insert(k.clone(), v.clone());
                    }
                }
            }
            let example = m.config_example.clone();
            // Preserve the metadata's required fields; the old generator
            // hard-coded only "type", so editors allowed examples that the
            // runtime builder rejects (generate without context/interval).
            let mut required = vec![serde_json::json!("type")];
            if let Some(list) = m
                .config_schema
                .get("required")
                .and_then(|required| required.as_array())
            {
                for field in list {
                    if !required.contains(field) {
                        required.push(field.clone());
                    }
                }
            }
            let mut variant = serde_json::json!({
                "type": "object",
                "title": m.name.clone(),
                "description": m.description.clone(),
                "properties": properties,
                "required": required
            });
            if let Some(ex) = example {
                variant
                    .as_object_mut()
                    .unwrap()
                    .insert("examples".to_string(), serde_json::json!([ex]));
            }
            variant
        })
        .collect();
    serde_json::Value::Array(variants)
}

/// Engine-level error policy schema for processors (structured-dlq). The
/// value is omitted-meaning-legacy, so no default is advertised.
fn processor_on_error_schema() -> serde_json::Value {
    serde_json::json!({
        "type": "string",
        "enum": ["fail", "dlq", "drop", "error_column"],
        "description": "Error policy. Omit for the legacy behavior (route the failed batch to error_output when one is configured, otherwise fail). `fail` forces failure even with an error_output; `dlq` routes failed records to error_output; `drop` discards them; `error_column` passes failed rows downstream with an `__error` column (row-error protocol processors only)."
    })
}

/// Engine-level error policy schema for outputs (structured-dlq).
fn output_on_error_schema() -> serde_json::Value {
    serde_json::json!({
        "type": "string",
        "enum": ["fail", "dlq", "drop"],
        "default": "fail",
        "description": "Error policy: `fail` (default) keeps every write error fatal; `dlq` routes failed deliveries to error_output after the connector's own retries; `drop` discards them. Outage-class errors (lost connection, authentication, sink-write timeout) stay fatal under every policy."
    })
}

/// Engine-level decode-error policy schema for input codecs (structured-dlq).
fn codec_on_error_schema() -> serde_json::Value {
    serde_json::json!({
        "type": "string",
        "enum": ["fail", "dlq", "drop"],
        "default": "fail",
        "description": "Decode-error policy: `fail` (default) fails the batch on the first bad message; `dlq` carries bad messages as marker rows the kernel routes to error_output; `drop` discards bad messages and decodes the rest. The legacy value `skip` is accepted as an alias of `drop`. Applies to input decoding only."
    })
}

fn codec_schema() -> serde_json::Value {
    let variants: Vec<serde_json::Value> = list_components_by_kind(ComponentKind::Codec)
        .into_iter()
        .map(|m| {
            // Codec metadata carries real fields (message_type, proto_inputs,
            // …). Emitting only `type` hid them from editors and accepted
            // missing required options.
            let mut properties = serde_json::Map::new();
            properties.insert(
                "type".to_string(),
                serde_json::json!({"type": "string", "const": m.name}),
            );
            // Engine-level decode-error policy (structured-dlq): resolved by
            // the engine for every codec, before the plugin builder runs.
            properties.insert("on_error".to_string(), codec_on_error_schema());
            if let Some(inner) = m
                .config_schema
                .get("properties")
                .and_then(|properties| properties.as_object())
            {
                for (key, value) in inner {
                    properties.insert(key.clone(), value.clone());
                }
            }
            let mut required = vec![serde_json::json!("type")];
            if let Some(list) = m
                .config_schema
                .get("required")
                .and_then(|required| required.as_array())
            {
                for field in list {
                    if !required.contains(field) {
                        required.push(field.clone());
                    }
                }
            }
            serde_json::json!({
                "type": "object",
                "title": m.name,
                "description": m.description,
                "properties": properties,
                "required": required
            })
        })
        .collect();
    if variants.is_empty() {
        return serde_json::json!({"type": "object"});
    }
    serde_json::json!({
        "oneOf": variants
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    // Each test that registers metadata needs an isolated registry state;
    // the simplest way is to use distinct component names per test.
    static REGISTER_LOCK: Mutex<()> = Mutex::new(());

    #[test]
    fn component_kind_as_str_and_from_str_round_trip() {
        for kind in ComponentKind::all() {
            let parsed: ComponentKind = kind.as_str().parse().unwrap();
            assert_eq!(parsed, kind);
        }
    }

    #[test]
    fn component_kind_from_str_rejects_unknown() {
        let err = "unknown".parse::<ComponentKind>().unwrap_err();
        assert!(matches!(err, Error::Config(_)));
    }

    #[test]
    fn unit_metadata_is_optional() {
        let m = ComponentMetadata::unit("noop", "Does nothing.");
        assert_eq!(m.name, "noop");
        assert!(m.config_optional);
        assert!(m.config_example.is_none());
    }

    #[test]
    fn with_schema_metadata_chain() {
        let m = ComponentMetadata::with_schema(
            "demo",
            "Demo component.",
            serde_json::json!({"type": "object", "properties": {"x": {"type": "integer"}}}),
        )
        .with_optional()
        .with_example(serde_json::json!({"x": 1}));
        assert_eq!(m.name, "demo");
        assert!(m.config_optional);
        assert!(m.config_example.is_some());
    }

    #[test]
    fn register_and_lookup_metadata() {
        let _guard = REGISTER_LOCK.lock().unwrap();
        let name = "test_lookup_component";
        register_input_metadata(ComponentMetadata::unit(name, "Lookup test.")).unwrap();

        let found = get_component_metadata(ComponentKind::Input, name).unwrap();
        assert_eq!(found.name, name);
        assert_eq!(found.description, "Lookup test.");
        assert!(found.config_optional);

        // Duplicate registration is rejected.
        let dup = register_input_metadata(ComponentMetadata::unit(name, "again"));
        assert!(matches!(dup, Err(Error::Config(_))));
    }

    #[test]
    fn list_components_orders_by_kind() {
        let _guard = REGISTER_LOCK.lock().unwrap();
        let name = "test_listing_component";
        register_buffer_metadata(ComponentMetadata::unit(name, "Listing test.")).unwrap();

        let list = list_components();
        let canonical = ComponentKind::all();
        let ranks: Vec<usize> = list
            .iter()
            .map(|(k, _)| {
                canonical
                    .iter()
                    .position(|candidate| candidate == k)
                    .unwrap_or(usize::MAX)
            })
            .collect();
        // Kinds must be grouped in canonical order. Other tests in this
        // process share the global registry and may have left several
        // entries for one kind, so allow repeats within a kind group.
        let mut sorted_ranks = ranks.clone();
        sorted_ranks.sort_unstable();
        assert_eq!(
            ranks, sorted_ranks,
            "kinds should appear in canonical order"
        );

        let found = list
            .iter()
            .find(|(_, m)| m.name == name)
            .expect("registered component should appear in list");
        assert_eq!(found.0, ComponentKind::Buffer);
    }

    #[test]
    fn config_schema_documents_engine_error_policies() {
        let _guard = REGISTER_LOCK.lock().unwrap();
        // Register one component per kind so the unions expose their oneOf
        // lists even in an otherwise empty registry.
        let suffix = std::process::id();
        let proc_name = format!("dlq_test_proc_{suffix}");
        let out_name = format!("dlq_test_out_{suffix}");
        let codec_name = format!("dlq_test_codec_{suffix}");
        register_processor_metadata(ComponentMetadata::unit(&proc_name, "Schema test.")).unwrap();
        register_output_metadata(ComponentMetadata::unit(&out_name, "Schema test.")).unwrap();
        register_codec_metadata(ComponentMetadata::unit(&codec_name, "Schema test.")).unwrap();
        let schema = build_config_schema();

        // The stream object carries the dlq settings block.
        let dlq = schema
            .pointer("/$defs/stream/properties/dlq/properties")
            .expect("stream schema must document the dlq block");
        assert!(dlq.get("max_payload_bytes").is_some());
        assert!(dlq.get("max_consecutive_errors").is_some());

        // Every kind documents the engine-level policy on its variants.
        let on_error_enum = |pointer: &str, name: &str| {
            let variant = schema
                .pointer(pointer)
                .and_then(|one_of| one_of.as_array())
                .and_then(|variants| {
                    variants.iter().find(|v| {
                        v.pointer("/properties/type/const").and_then(|c| c.as_str()) == Some(name)
                    })
                })
                .unwrap_or_else(|| panic!("{pointer} must contain {name}"));
            variant
                .pointer("/properties/on_error/enum")
                .unwrap_or_else(|| panic!("{name} variant must document on_error"))
                .clone()
        };
        assert_eq!(
            on_error_enum("/$defs/processor/oneOf", &proc_name),
            serde_json::json!(["fail", "dlq", "drop", "error_column"])
        );
        assert_eq!(
            on_error_enum("/$defs/output/oneOf", &out_name),
            serde_json::json!(["fail", "dlq", "drop"])
        );
        assert_eq!(
            on_error_enum("/$defs/codec/oneOf", &codec_name),
            serde_json::json!(["fail", "dlq", "drop"])
        );
    }

    #[test]
    fn build_config_schema_contains_component_variants() {
        let _guard = REGISTER_LOCK.lock().unwrap();
        let name = "test_schema_component";
        register_output_metadata(ComponentMetadata::unit(name, "Schema test.")).unwrap();

        let schema = build_config_schema();
        let variants = schema
            .pointer("/$defs/output/oneOf")
            .expect("output variants should be present");
        let variants = variants.as_array().unwrap();
        assert!(
            variants.iter().any(
                |v| v.pointer("/properties/type/const").and_then(|c| c.as_str()) == Some(name)
            ),
            "registered component should appear in output schema variants"
        );
    }

    #[test]
    fn export_registry_is_deterministic_and_typed() {
        let _guard = REGISTER_LOCK.lock().unwrap();
        register_temporary_metadata(ComponentMetadata::unit("test_export_temp", "Export test."))
            .unwrap();
        register_processor_metadata(
            ComponentMetadata::with_schema(
                "test_export_proc",
                "Export processor.",
                serde_json::json!({"type": "object", "properties": {"x": {"type": "integer"}}}),
            )
            .with_example(serde_json::json!({"x": 1})),
        )
        .unwrap();

        let first = export_registry();
        let second = export_registry();
        assert_eq!(first, second, "export must be deterministic");

        assert_eq!(first["version"], 3);
        let components = first["components"].as_array().unwrap();

        // Entries appear in canonical kind order (input .. temporary) and
        // name order within a kind.
        let kind_rank = |k: &str| {
            ComponentKind::all()
                .iter()
                .position(|kind| kind.as_str() == k)
                .unwrap()
        };
        let ranks: Vec<usize> = components
            .iter()
            .map(|c| kind_rank(c["kind"].as_str().unwrap()))
            .collect();
        let mut sorted = ranks.clone();
        sorted.sort();
        assert_eq!(
            ranks, sorted,
            "entries must follow canonical kind order; saw {ranks:?}"
        );

        let temp = components
            .iter()
            .find(|c| c["name"] == "test_export_temp")
            .expect("temporary component exported");
        assert_eq!(temp["kind"], "temporary");
        assert!(temp.get("config_example").is_none());
        // Ungated test components carry no cargo feature field.
        assert!(temp.get("feature").is_none());

        let proc = components
            .iter()
            .find(|c| c["name"] == "test_export_proc")
            .expect("processor exported");
        assert_eq!(proc["kind"], "processor");
        assert_eq!(proc["config_example"]["x"], 1);
        assert!(proc["config_schema"]["properties"]["x"].is_object());
    }

    #[test]
    fn build_config_schema_exposes_temporary_kind() {
        let _guard = REGISTER_LOCK.lock().unwrap();
        let name = "test_schema_temporary";
        register_temporary_metadata(ComponentMetadata::unit(name, "Schema temp.")).unwrap();

        let schema = build_config_schema();
        let temporary = schema
            .pointer("/$defs/stream/properties/temporary")
            .expect("stream schema exposes the temporary property");
        assert_eq!(temporary["type"], "array");
        let variants = schema
            .pointer("/$defs/temporary/oneOf")
            .expect("temporary variants present in $defs");
        let variants = variants.as_array().unwrap();
        assert!(
            variants.iter().any(
                |v| v.pointer("/properties/type/const").and_then(|c| c.as_str()) == Some(name)
            ),
            "registered temporary component should appear in schema variants"
        );
    }
}

#[cfg(test)]
mod schema_tests {
    use super::*;

    /// Task 6.3: the generated engine schema exposes the `jobs` property
    /// and the JobSpec structure with strict additional-property checks.
    #[test]
    fn engine_schema_describes_local_jobs() {
        let schema = build_config_schema();
        let jobs = &schema["properties"]["jobs"];
        assert_eq!(jobs["type"], "array", "the jobs property is exposed");
        let defs = schema["$defs"].as_object().unwrap();
        for definition in ["job", "job_operator", "job_source"] {
            let job = defs.get(definition).expect(definition);
            assert_eq!(job["type"], "object");
            assert_eq!(
                job["additionalProperties"], false,
                "{definition} keeps strict additional-property checks"
            );
        }
        let job = &defs["job"];
        for field in [
            "id",
            "version",
            "operators",
            "edges",
            "sources",
            "sinks",
            "state",
            "checkpoint",
            "recovery",
        ] {
            assert!(
                job["properties"].get(field).is_some(),
                "job schema exposes '{field}'"
            );
        }
        // A jobs-only configuration is representable: neither `streams` nor
        // `jobs` is in `required`, and `anyOf` demands at least one.
        assert!(
            schema.get("required").is_none(),
            "streams and jobs are individually optional"
        );
        let any_of = schema["anyOf"].as_array().expect("at-least-one-of gate");
        let requires_jobs = any_of.iter().any(|variant| {
            variant["required"]
                .as_array()
                .map(|required| required.contains(&serde_json::json!("jobs")))
                .unwrap_or(false)
        });
        let requires_streams = any_of.iter().any(|variant| {
            variant["required"]
                .as_array()
                .map(|required| required.contains(&serde_json::json!("streams")))
                .unwrap_or(false)
        });
        assert!(
            requires_jobs,
            "a jobs-only configuration satisfies the schema"
        );
        assert!(
            requires_streams,
            "a streams-only configuration satisfies it too"
        );
        // Deserialization agrees: a jobs-only config parses.
        let jobs_only = serde_json::json!({
            "jobs": [{
                "id": "orders",
                "version": 1,
                "operators": [],
                "edges": [],
                "sources": [],
                "sinks": []
            }]
        });
        let parsed: Result<crate::config::EngineConfig, _> = serde_json::from_value(jobs_only);
        assert!(parsed.is_ok(), "jobs-only deserializes: {parsed:?}");
    }

    /// The `job_failure_policy` top-level property mirrors the serde
    /// contract: string shorthand and the restart-tuning object.
    #[test]
    fn engine_schema_describes_job_failure_policy() {
        let schema = build_config_schema();
        let policy = &schema["properties"]["job_failure_policy"];
        let variants = policy["oneOf"].as_array().expect("oneOf variants");
        assert!(
            variants.iter().any(|variant| {
                variant["type"] == "string"
                    && variant["enum"]
                        .as_array()
                        .is_some_and(|values| values == &["fail_fast", "isolate", "restart"])
            }),
            "string shorthand is enumerated: {policy}"
        );
        let object = variants
            .iter()
            .find(|variant| variant["type"] == "object")
            .expect("restart tuning object variant");
        assert_eq!(object["required"], serde_json::json!(["mode"]));
        assert_eq!(object["additionalProperties"], false);
        for field in [
            "mode",
            "max_restarts",
            "initial_backoff_ms",
            "max_backoff_ms",
        ] {
            assert!(
                object["properties"].get(field).is_some(),
                "restart object exposes '{field}'"
            );
        }
        // Deserialization agrees with the schema for both accepted shapes,
        // and rejects restart parameters under non-restart modes.
        let parse = |value: serde_json::Value| {
            serde_json::from_value::<crate::config::EngineConfig>(value)
                .map(|config| config.job_failure_policy)
        };
        let engine = serde_json::json!({"streams": []});
        assert_eq!(
            parse(engine.clone()).unwrap(),
            crate::config::JobFailurePolicy::FailFast
        );
        assert_eq!(
            parse(serde_json::json!({"streams": [], "job_failure_policy": "restart"})).unwrap(),
            crate::config::JobFailurePolicy::Restart(Default::default())
        );
        let parsed = parse(serde_json::json!({
            "streams": [],
            "job_failure_policy": {"mode": "restart", "max_restarts": 3, "initial_backoff_ms": 100, "max_backoff_ms": 250}
        }))
        .unwrap();
        assert_eq!(
            parsed,
            crate::config::JobFailurePolicy::Restart(crate::config::LocalJobRestartConfig {
                max_restarts: 3,
                initial_backoff_ms: 100,
                max_backoff_ms: 250
            })
        );
        assert!(
            parse(serde_json::json!({
                "streams": [],
                "job_failure_policy": {"mode": "isolate", "max_restarts": 3}
            }))
            .is_err(),
            "restart parameters under isolate are rejected"
        );
        assert!(parse(serde_json::json!({"streams": [], "job_failure_policy": "nope"})).is_err());
    }
}
