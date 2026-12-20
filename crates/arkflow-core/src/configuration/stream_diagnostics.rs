//! Observe the same single graph build as startup, without running builders again
//! to guess which processor failed. This wrapper is used only in validation.
use super::ConfigIssue;
use crate::component::{get_component_metadata, ComponentKind};
use crate::executor::{
    graph::ExecutionGraphBuilder, stream_adapter::StreamJobAdapter,
    stream_compiler::processor_operator_id,
};
use crate::input::Input;
use crate::job::{JobComponentAdapter, JobPlan, OperatorSpec, SinkSpec, SourceSpec};
use crate::output::Output;
use crate::processor::Processor;
use crate::stream::StreamConfig;
use crate::{Error, Resource};
use std::collections::BTreeSet;
use std::sync::{Arc, OnceLock};

struct DiagnosticAdapter<'a> {
    inner: &'a StreamJobAdapter,
    failed_processor: OnceLock<String>,
}

impl JobComponentAdapter for DiagnosticAdapter<'_> {
    fn build_input(
        &self,
        source: &SourceSpec,
        resource: &Resource,
    ) -> Result<Arc<dyn Input>, Error> {
        self.inner.build_input(source, resource)
    }

    fn build_output(&self, sink: &SinkSpec, resource: &Resource) -> Result<Arc<dyn Output>, Error> {
        self.inner.build_output(sink, resource)
    }

    fn build_processor(
        &self,
        op: &OperatorSpec,
        resource: &Resource,
    ) -> Result<Arc<dyn Processor>, Error> {
        self.inner.build_processor(op, resource).inspect_err(|_| {
            let _ = self.failed_processor.set(op.id.clone());
        })
    }

    fn wal(&self) -> Option<Arc<crate::wal::Wal>> {
        JobComponentAdapter::wal(self.inner)
    }
}

pub(super) fn build(
    plan: &JobPlan,
    inner: &StreamJobAdapter,
    resource: &Resource,
    stream: &StreamConfig,
    index: usize,
) -> Vec<ConfigIssue> {
    let adapter = DiagnosticAdapter {
        inner,
        failed_processor: OnceLock::new(),
    };
    let Err(error) = ExecutionGraphBuilder::default().build(plan, &adapter, resource) else {
        return Vec::new();
    };
    let mut path = format!("streams[{index}]");
    let mut issues = Vec::new();
    if let Some((i, processor, meta)) = adapter
        .failed_processor
        .get()
        .and_then(|op| {
            stream
                .pipeline
                .processors
                .iter()
                .enumerate()
                .find(|(i, p)| processor_operator_id(*i, &p.processor_type) == *op)
        })
        .and_then(|(i, processor)| {
            get_component_metadata(ComponentKind::Processor, &processor.processor_type)
                .map(|metadata| (i, processor, metadata))
        })
    {
        path.push_str(&format!(".pipeline.processors[{i}]"));
        // On a data-shape error, name only demonstrably absent keys from
        // this processor's own schema; do not guess at the failing field
        // by matching the deserializer's text. Its original diagnostic is
        // preserved because it can also describe a different problem.
        let cause = match &error {
            Error::Serialization(cause) if cause.is_data() => Some(cause),
            _ => None,
        };
        if let Some(cause) = cause {
            let missing_fields: BTreeSet<_> = meta
                .config_schema
                .get("required")
                .and_then(|v| v.as_array())
                .into_iter()
                .flatten()
                .filter_map(|v| v.as_str())
                .filter(|field| {
                    !processor
                        .config
                        .as_ref()
                        .is_some_and(|config| config.get(field).is_some())
                })
                .collect();
            issues.extend(missing_fields.into_iter().map(|field| ConfigIssue {
                path: field_path(&path, field),
                message: format!("missing field `{field}`"),
            }));
            // Scalars and empty arrays cannot contain a nested missing key. Suppress
            // only a verbatim duplicate; never extract a path from the
            // error text. For nested inputs keep the processor error even
            // when a missing child might share a top-level key's name.
            if processor
                .config
                .as_ref()
                .and_then(|v| v.as_object())
                .is_some_and(|m| {
                    m.values()
                        .all(|v| !v.is_object() && v.as_array().is_none_or(Vec::is_empty))
                })
            {
                let detail = cause.to_string();
                if issues.iter().any(|issue| issue.message == detail) {
                    return issues;
                }
            }
        }
    }
    issues.push(ConfigIssue {
        path,
        message: error.to_string(),
    });
    issues
}

fn field_path(parent: &str, field: &str) -> String {
    let mut chars = field.chars();
    if chars
        .next()
        .is_some_and(|c| c == '_' || c.is_ascii_alphabetic())
        && chars.all(|c| c == '_' || c.is_ascii_alphanumeric())
    {
        format!("{parent}.{field}")
    } else {
        format!("{parent}[{}]", serde_json::Value::String(field.to_owned()))
    }
}
