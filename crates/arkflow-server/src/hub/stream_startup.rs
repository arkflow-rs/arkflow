//! Hub-side bootstrap state for a new managed Agent process.

use super::{Hub, HubError};
use arkflow_core::control::DesiredState;
use arkflow_core::control_plane::{
    StreamStartupConfiguration, StreamStartupPlan, StreamStartupTarget,
};

impl super::NodeRecord {
    pub(super) fn observe_stream_configuration(
        &mut self,
        boot_id: Option<&str>,
        sequence: u64,
        configuration_version: Option<String>,
        now: u64,
    ) -> (bool, Option<String>) {
        let sequenced = boot_id.is_some() && boot_id == self.boot_id.as_deref() && sequence > 0;
        let observed = configuration_version.or_else(|| {
            self.streams
                .iter()
                .find_map(|stream| stream.observed_config_version.clone())
        });
        self.configuration_observation = sequenced.then(|| (now, observed.clone()));
        (sequenced, observed)
    }
}

impl Hub {
    pub(super) async fn stream_startup(
        &self,
        node_id: &str,
        requested: bool,
    ) -> Result<Option<StreamStartupPlan>, HubError> {
        if !requested {
            return Ok(None);
        }
        let Some(storage) = self.storage.as_ref() else {
            // Explicitly volatile Hub: there is no persistent operator state
            // to recover. Preserve ordinary configuration bootstrap.
            return Ok(Some(StreamStartupPlan::default()));
        };
        let mut result = StreamStartupPlan::default();
        let rows = storage.stream_startup_rows(node_id).await?;
        if rows.len() > crate::storage::MAX_STREAM_STARTUP_ROWS {
            // Returning a truncated set could start a stopped stream.
            return Err(HubError::Invalid(
                "managed Stream startup state exceeds the safe size limit".into(),
            ));
        }
        for row in rows {
            if row.stream_id == "__configuration__" {
                let version = row.config_version.ok_or_else(|| {
                    HubError::Invalid("applied Stream configuration version is missing".into())
                })?;
                let content = row.content.ok_or_else(|| {
                    HubError::Invalid("applied Stream configuration content is missing".into())
                })?;
                let resolved = super::secret_dispatch::resolve_candidate_payload(content.clone())
                    .map_err(|_| {
                        HubError::Invalid("could not resolve applied Stream configuration".into())
                    })?
                    .unwrap_or(content);
                let candidate = serde_json::from_str(&resolved).map_err(|_| {
                    HubError::Invalid("could not decode applied Stream configuration".into())
                })?;
                result.configuration = Some(StreamStartupConfiguration { version, candidate });
            } else {
                let state = match row.state.as_str() {
                    "running" => DesiredState::Running,
                    "stopped" => DesiredState::Stopped,
                    _ => {
                        return Err(HubError::Invalid(
                            "unknown managed Stream desired state".into(),
                        ))
                    }
                };
                result.targets.insert(
                    row.stream_id,
                    StreamStartupTarget {
                        state,
                        generation: row.generation,
                        config_version: row.config_version,
                    },
                );
            }
        }
        Ok(Some(result))
    }
}
