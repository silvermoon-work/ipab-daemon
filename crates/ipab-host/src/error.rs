use ipab_core_store::StoreError;

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Clone, Debug, PartialEq, thiserror::Error)]
pub enum Error {
    #[error("host storage or system failure")]
    Io,
    #[error("previous process tree has not been confirmed converged")]
    RecoveryRequired,
    #[error("forbidden")]
    Forbidden,
    #[error("record not found")]
    NotFound,
    #[error("head mismatch")]
    HeadMismatch,
    #[error("write condition failed")]
    ConditionFailed,
    #[error("revision mismatch: expected {expected}, actual {actual}")]
    RevisionMismatch { expected: u64, actual: u64 },
    #[error("invalid page cursor")]
    InvalidPageCursor,
    #[error("limit exceeded")]
    Limit,
    #[error("invalid {0}")]
    Invalid(&'static str),
    #[error("content not found")]
    ContentNotFound,
    #[error("content path conflict")]
    PathConflict,
    #[error("invalid content graph")]
    InvalidGraph,
    #[error("invalid byte range")]
    InvalidRange,
    #[error("content storage is full")]
    StorageFull,
    #[error("application is not installed")]
    NotInstalled,
    #[error("application is uninstalling")]
    Uninstalling,
    #[error("application generation exhausted")]
    GenerationExhausted,
    #[error("application is already installed")]
    AlreadyInstalled,
    #[error("no default application mapped")]
    Unmapped,
    #[error("instance not found")]
    InstanceNotFound,
    #[error("instance not ready")]
    NotReady,
    #[error("instance stopped")]
    Stopped,
    #[error("instance startup failed: {kind}")]
    Startup {
        kind: &'static str,
        logs: Vec<crate::instances::LogLine>,
    },
    #[error("instance limit exceeded")]
    Capacity,
    #[error("instance relay timed out")]
    RelayTimeout,
    #[error("instance relay is full")]
    Backpressure,
    #[error("service not found")]
    ServiceNotFound,
    #[error("service has failed")]
    ServiceFailed,
    #[error("invalid service state")]
    ServiceState,
    #[error("event consumer must resynchronize")]
    Resync,
    #[error("application event rate limit reached")]
    RateLimited,
}

impl Error {
    pub fn code(&self) -> &'static str {
        match self {
            Self::Io | Self::RecoveryRequired => "internal.io",
            Self::Forbidden => "auth.forbidden",
            Self::NotFound => "common.notFound",
            Self::HeadMismatch | Self::ConditionFailed | Self::RevisionMismatch { .. } => {
                "common.conflict"
            }
            Self::InvalidPageCursor => "common.invalidPageCursor",
            Self::Limit => "common.limitExceeded",
            Self::Invalid("path") => "fs.invalidPath",
            Self::Invalid(_) => "invalidParams",
            Self::ContentNotFound => "fs.notFound",
            Self::PathConflict => "fs.pathConflict",
            Self::InvalidGraph => "fs.invalidGraph",
            Self::InvalidRange => "fs.invalidRange",
            Self::StorageFull => "fs.storageFull",
            Self::NotInstalled => "app.notInstalled",
            Self::Uninstalling => "app.uninstalling",
            Self::GenerationExhausted => "app.generationExhausted",
            Self::AlreadyInstalled => "app.alreadyInstalled",
            Self::Unmapped => "registry.unmapped",
            Self::InstanceNotFound => "instance.notFound",
            Self::NotReady => "instance.notReady",
            Self::Stopped => "instance.stopped",
            Self::Startup { .. } | Self::Capacity => "instance.startupFailed",
            Self::RelayTimeout => "instance.relayTimeout",
            Self::Backpressure => "instance.backpressure",
            Self::ServiceNotFound => "service.notFound",
            Self::ServiceFailed => "service.failed",
            Self::ServiceState => "service.invalidState",
            Self::Resync => "events.resyncRequired",
            Self::RateLimited => "events.rateLimited",
        }
    }

    pub fn kind(&self) -> Option<&'static str> {
        match self {
            Self::HeadMismatch => Some("headMismatch"),
            Self::ConditionFailed => Some("conditionFailed"),
            Self::RevisionMismatch { .. } => Some("revisionMismatch"),
            Self::Capacity => Some("instanceLimitExceeded"),
            Self::Startup { kind, .. } => Some(kind),
            _ => None,
        }
    }

    pub fn retryable(&self) -> bool {
        matches!(
            self,
            Self::RateLimited | Self::Backpressure | Self::NotReady | Self::Capacity
        )
    }
}

impl From<StoreError> for Error {
    fn from(error: StoreError) -> Self {
        match error {
            StoreError::NotFound(_) => Self::ContentNotFound,
            StoreError::CasConflict { .. } => Self::HeadMismatch,
            StoreError::ConditionFailed { .. } => Self::ConditionFailed,
            StoreError::PathConflict { .. } => Self::PathConflict,
            StoreError::InvalidGraph(_)
            | StoreError::IncompleteGraph { .. }
            | StoreError::DigestMismatch { .. }
            | StoreError::InvalidBundle(_) => Self::InvalidGraph,
            StoreError::SizeLimitExceeded { .. } | StoreError::RootLimitExceeded { .. } => {
                Self::Limit
            }
            StoreError::InvalidByteRange => Self::InvalidRange,
            StoreError::StorageFull => Self::StorageFull,
            StoreError::AlreadyOpen(_) | StoreError::StorageFailure(_) => Self::Io,
        }
    }
}

impl From<rusqlite::Error> for Error {
    fn from(_: rusqlite::Error) -> Self {
        Self::Io
    }
}

impl From<std::io::Error> for Error {
    fn from(_: std::io::Error) -> Self {
        Self::Io
    }
}
