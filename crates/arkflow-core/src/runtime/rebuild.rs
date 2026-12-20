//! Keep confirmed lifecycle targets independent from configuration edits.

use super::{is_active, RuntimeManager};
use crate::control::{ConvergenceState, DesiredState, StreamState};
use crate::stream::StreamConfig;
use crate::Error;

/// State retained across a same-id hot rebuild, not across Agent boots.
/// Never copy task handles, errors or a candidate's configuration receipt.
pub(super) struct StreamConfigSnapshot {
    pub(super) id: String,
    pub(super) config: StreamConfig,
    pub(super) state: StreamState,
    desired_state: DesiredState,
    desired_generation: u64,
    desired_config_version: Option<String>,
    confirmed: bool,
    last_completed_action_id: Option<String>,
    observed_config_version: Option<String>,
}

impl RuntimeManager {
    pub(super) async fn config_snapshot(&self) -> Vec<StreamConfigSnapshot> {
        let entries: Vec<_> = self.entries.read().await.values().cloned().collect();
        let mut snapshot = Vec::with_capacity(entries.len());
        for entry in entries {
            let runtime = entry.lock().await;
            snapshot.push(StreamConfigSnapshot {
                id: runtime.id.clone(),
                config: runtime.config.clone(),
                state: runtime.state,
                desired_state: runtime.desired_state,
                desired_generation: runtime.desired_generation,
                desired_config_version: runtime.desired_config_version.clone(),
                confirmed: runtime.observed_generation == Some(runtime.desired_generation)
                    && runtime.convergence == ConvergenceState::InSync,
                last_completed_action_id: runtime.last_completed_action_id.clone(),
                observed_config_version: runtime.observed_config_version.clone(),
            });
        }
        snapshot
    }

    pub(super) async fn rebuild_stream(
        &self,
        previous: &StreamConfigSnapshot,
        config: &StreamConfig,
        restoring: bool,
    ) -> Result<(), Error> {
        self.register(previous.id.clone(), config.clone()).await?;
        if is_active(previous.state) {
            self.start(&previous.id).await?;
        }
        let entry = self.get(&previous.id).await.ok_or_else(|| {
            Error::Config(format!(
                "Stream disappeared during rebuild: {}",
                previous.id
            ))
        })?;
        let mut runtime = entry.lock().await;
        // A concurrent lifecycle command on the new registration wins.
        if runtime.desired_generation != 0 || runtime.active_operation_id.is_some() {
            return Ok(());
        }
        if previous.state == StreamState::Stopped && runtime.state == StreamState::Created {
            runtime.state = StreamState::Stopped;
        }
        runtime.desired_state = previous.desired_state;
        runtime.desired_generation = previous.desired_generation;
        runtime.desired_config_version = previous.desired_config_version.clone();
        // A configuration edit is not a lifecycle command. Carry only a
        // receipt we already had, and only if the replacement really matches.
        if previous.confirmed
            && runtime.state == previous.state
            && matches!(
                (runtime.desired_state, runtime.state),
                (DesiredState::Running, StreamState::Running)
                    | (DesiredState::Stopped, StreamState::Stopped)
            )
        {
            runtime.observed_generation = Some(previous.desired_generation);
            runtime.last_completed_action_id = previous.last_completed_action_id.clone();
        } else if previous.desired_generation > 0 {
            runtime.convergence = ConvergenceState::Pending;
        }
        // The Agent stamps a new version only after the entire apply succeeds.
        if restoring {
            runtime.observed_config_version = previous.observed_config_version.clone();
        }
        Ok(())
    }
}
