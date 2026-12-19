//! Durable operator state supplied by the Hub before a managed Stream can start.

use crate::configuration::ConfigCandidate;
use crate::control::DesiredState;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fmt;

/// Latest durable lifecycle target, not a command to replay. In particular,
/// a one-shot restart is left to the ordinary command/reconciliation path.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StreamStartupTarget {
    pub state: DesiredState,
    pub generation: u64,
    pub config_version: Option<String>,
}

#[derive(Clone, Serialize, Deserialize)]
pub struct StreamStartupConfiguration {
    pub version: String,
    pub candidate: ConfigCandidate,
}

// Registration responses can be formatted in diagnostics. Never print the
// resolved content, which may contain connector secrets.
impl fmt::Debug for StreamStartupConfiguration {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StreamStartupConfiguration")
            .field("version", &self.version)
            .finish_non_exhaustive()
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct StreamStartupPlan {
    pub configuration: Option<StreamStartupConfiguration>,
    pub targets: BTreeMap<String, StreamStartupTarget>,
}

pub struct ManagedStreamStartup {
    pub plan: StreamStartupPlan,
    /// Released only once the streams are installed and their statuses/versions
    /// describe this process. A dropped sender means startup failed.
    pub ready: tokio::sync::oneshot::Sender<()>,
}
