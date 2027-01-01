//! Hub error surface: storage-unaware callers get a stable enum.

use crate::storage::StorageError;

#[derive(Debug, thiserror::Error)]
pub enum HubError {
    #[error("unauthorized")]
    Unauthorized,
    #[error("node unavailable")]
    NodeUnavailable,
    #[error("resource not found")]
    NotFound,
    #[error("hub capacity exceeded")]
    Capacity,
    #[error("invalid request: {0}")]
    Invalid(String),
    #[error("Invalid stored Job plan")]
    InvalidPersistedJob,
    #[error("an orchestration already owns this resource")]
    OrchestrationInProgress,
    #[error("the orchestration phase changed concurrently")]
    OrchestrationPhaseConflict,
    #[error("durable storage is unavailable")]
    StorageUnavailable,
    #[error("desired state generation conflict: expected {expected}, current {current}")]
    GenerationConflict { expected: u64, current: u64 },
    #[error("idempotency key was already used for a different mutation")]
    IdempotencyKeyReused,
    #[error("storage error: {0}")]
    Storage(String),
    #[error("stale leader: claimed epoch {claimed}, current lease epoch {current}")]
    StaleLeader { claimed: u64, current: u64 },
    #[error("job is not running at the current generation")]
    JobNotRunning,
    #[error("a pause transition is already in progress for this job")]
    PauseInProgress,
    #[error("job is already paused")]
    JobAlreadyPaused,
    #[error("job is not paused")]
    PauseNotPaused,
    #[error("job must be resumed before it can be upgraded")]
    JobPaused,
    #[error("pause requires a recovery policy other than 'fail'")]
    PauseRequiresRecoveryPolicy,
    #[error("pause requires durable storage")]
    PauseRequiresDurableStorage,
    #[error("the pause phase changed concurrently; retry against the fresh state")]
    JobPauseConflict,
    #[error(
        "Previous stop not confirmed. Reconnect the execution nodes before starting the job again."
    )]
    JobStopUnconfirmed,
    #[error("managed identity requires durable storage")]
    IdentityStoreUnavailable,
    #[error("at least one enabled admin must remain, or a static operator credential must exist")]
    LastAdminRequired,
    #[error("user limit reached")]
    UserLimit,
    #[error("credential limit reached for this user")]
    CredentialLimit,
    #[error("user already exists")]
    UserAlreadyExists,
    #[error("the OIDC subject is already bound to another user")]
    OidcSubjectConflict,
}

impl HubError {
    pub fn failure_class(&self) -> &'static str {
        match self {
            Self::Unauthorized => "authorization",
            Self::NodeUnavailable => "node_unavailable",
            Self::Capacity => "capacity",
            Self::StorageUnavailable | Self::Storage(_) | Self::InvalidPersistedJob => "repository",
            Self::StaleLeader { .. } => "stale_leader",
            Self::NotFound => "not_found",
            Self::OrchestrationInProgress => "orchestration_in_progress",
            Self::OrchestrationPhaseConflict => "orchestration_conflict",
            Self::JobStopUnconfirmed => "job_stop_unconfirmed",
            Self::IdentityStoreUnavailable => "repository",
            Self::LastAdminRequired
            | Self::UserLimit
            | Self::CredentialLimit
            | Self::UserAlreadyExists
            | Self::OidcSubjectConflict => "identity",
            _ => "invalid",
        }
    }
}

impl From<StorageError> for HubError {
    fn from(error: StorageError) -> Self {
        match error {
            StorageError::GenerationConflict { expected, current } => {
                Self::GenerationConflict { expected, current }
            }
            StorageError::IdempotencyKeyReused => Self::IdempotencyKeyReused,
            StorageError::ActorClosed => Self::StorageUnavailable,
            StorageError::StaleLeader {
                claimed_epoch,
                current_epoch,
            } => Self::StaleLeader {
                claimed: claimed_epoch,
                current: current_epoch,
            },
            StorageError::JobPauseConflict { .. } => Self::JobPauseConflict,
            // The per-job partial unique index is the authoritative
            // exclusivity guard: a racing initiate that slipped past the
            // read check surfaces here as the same 409 the read check
            // produces.
            StorageError::JobUpgradeActiveConflict { .. } => Self::OrchestrationInProgress,
            StorageError::JobStopUnconfirmed => Self::JobStopUnconfirmed,
            StorageError::UserAlreadyExists => Self::UserAlreadyExists,
            StorageError::OidcSubjectConflict => Self::OidcSubjectConflict,
            other => Self::Storage(other.to_string()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::HubError;
    use crate::storage::StorageError;

    /// Every variant lands in exactly one failure class: operators route on
    /// these strings, so an unknown variant must not silently invent one.
    #[test]
    fn failure_class_partitions_the_error_surface() {
        assert_eq!(HubError::Unauthorized.failure_class(), "authorization");
        assert_eq!(
            HubError::NodeUnavailable.failure_class(),
            "node_unavailable"
        );
        assert_eq!(HubError::NotFound.failure_class(), "not_found");
        // Both storage flavors aggregate into the repository class.
        assert_eq!(HubError::StorageUnavailable.failure_class(), "repository");
        assert_eq!(
            HubError::Storage("backend exploded".into()).failure_class(),
            "repository"
        );
        assert_eq!(
            HubError::StaleLeader {
                claimed: 3,
                current: 4
            }
            .failure_class(),
            "stale_leader"
        );
        assert_eq!(
            HubError::OrchestrationInProgress.failure_class(),
            "orchestration_in_progress"
        );
        assert_eq!(
            HubError::OrchestrationPhaseConflict.failure_class(),
            "orchestration_conflict"
        );
        // Registry exhaustion has its own admission class; everything else
        // funnels into the shared invalid-request bucket.
        assert_eq!(HubError::Capacity.failure_class(), "capacity");
        assert_eq!(
            HubError::Invalid("bad input".into()).failure_class(),
            "invalid"
        );
        assert_eq!(
            HubError::GenerationConflict {
                expected: 1,
                current: 2
            }
            .failure_class(),
            "invalid"
        );
        assert_eq!(HubError::IdempotencyKeyReused.failure_class(), "invalid");
    }

    /// Storage errors translate losslessly where a stable Hub variant
    /// exists, and collapse into the opaque storage class otherwise.
    #[test]
    fn storage_errors_translate_into_stable_hub_variants() {
        assert!(matches!(
            HubError::from(StorageError::GenerationConflict {
                expected: 7,
                current: 9
            }),
            HubError::GenerationConflict {
                expected: 7,
                current: 9
            }
        ));
        assert!(matches!(
            HubError::from(StorageError::IdempotencyKeyReused),
            HubError::IdempotencyKeyReused
        ));
        assert!(matches!(
            HubError::from(StorageError::ActorClosed),
            HubError::StorageUnavailable
        ));
        assert!(matches!(
            HubError::from(StorageError::StaleLeader {
                claimed_epoch: 3,
                current_epoch: 4
            }),
            HubError::StaleLeader {
                claimed: 3,
                current: 4
            }
        ));
        // Backend-specific failures keep their message but lose their type.
        assert!(matches!(
            HubError::from(StorageError::Unsupported("pg-only path")),
            HubError::Storage(_)
        ));
        assert!(matches!(
            HubError::from(StorageError::Poisoned),
            HubError::Storage(_)
        ));
    }
}
