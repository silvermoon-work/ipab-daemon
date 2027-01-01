use thiserror::Error;

/// The externally visible state of an active instance.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InstanceState {
    Starting,
    /// The process tree is alive; application readiness is not implied.
    Running,
    Stopping,
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum StartupError {
    #[error("invalid bundle: {0}")]
    InvalidBundle(String),
    #[error("bundle budget exceeded: {0}")]
    BundleBudgetExceeded(String),
    #[error("materialize failed: {0}")]
    MaterializeFailed(String),
    #[error("prepare timeout")]
    PrepareTimeout,
    #[error("launch timeout")]
    LaunchTimeout,
    #[error("launch rejected: {0}")]
    LaunchRejected(String),
    #[error("spawn failed: {0}")]
    SpawnFailed(String),
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum LaunchError {
    #[error("launch rejected: {0}")]
    Rejected(String),
    #[error("spawn failed: {0}")]
    SpawnFailed(String),
    #[error("launch cancelled")]
    Cancelled,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExitReason {
    Cancelled,
    Code(i32),
    Terminated { signal: Option<i32> },
    LaunchFailed(StartupError),
}

impl From<LaunchError> for ExitReason {
    fn from(error: LaunchError) -> Self {
        match error {
            LaunchError::Rejected(message) => {
                Self::LaunchFailed(StartupError::LaunchRejected(message))
            }
            LaunchError::SpawnFailed(message) => {
                Self::LaunchFailed(StartupError::SpawnFailed(message))
            }
            LaunchError::Cancelled => Self::Cancelled,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn active_states_and_exit_reasons_are_separate_values() {
        let active = [
            InstanceState::Starting,
            InstanceState::Running,
            InstanceState::Stopping,
        ];
        for (index, state) in active.iter().enumerate() {
            assert!(!active[..index].contains(state));
        }
        let exits = [
            ExitReason::Cancelled,
            ExitReason::Code(0),
            ExitReason::Code(1),
            ExitReason::Code(-1),
            ExitReason::Terminated { signal: Some(9) },
            ExitReason::Terminated { signal: None },
            ExitReason::LaunchFailed(StartupError::PrepareTimeout),
            ExitReason::LaunchFailed(StartupError::LaunchTimeout),
        ];
        for (index, reason) in exits.iter().enumerate() {
            assert!(!exits[..index].contains(reason));
        }
    }

    #[test]
    fn startup_errors_preserve_categories_and_diagnostics() {
        use StartupError::*;
        for (error, message, category) in [
            (InvalidBundle("entry".into()), "invalid bundle: entry", 0),
            (
                BundleBudgetExceeded("bytes".into()),
                "bundle budget exceeded: bytes",
                1,
            ),
            (
                MaterializeFailed("closure".into()),
                "materialize failed: closure",
                2,
            ),
            (PrepareTimeout, "prepare timeout", 3),
            (LaunchTimeout, "launch timeout", 4),
            (
                LaunchRejected("policy".into()),
                "launch rejected: policy",
                5,
            ),
            (SpawnFailed("process".into()), "spawn failed: process", 6),
        ] {
            let actual = match &error {
                InvalidBundle(_) => 0,
                BundleBudgetExceeded(_) => 1,
                MaterializeFailed(_) => 2,
                PrepareTimeout => 3,
                LaunchTimeout => 4,
                LaunchRejected(_) => 5,
                SpawnFailed(_) => 6,
            };
            assert_eq!(actual, category);
            assert_eq!(error.to_string(), message);
        }
    }

    #[test]
    fn launch_errors_map_losslessly_without_turning_cancellation_into_failure() {
        let message = " diagnostic with whitespace\nand \u{4e2d} ";
        for (error, expected_display, expected_exit) in [
            (
                LaunchError::Rejected(message.into()),
                format!("launch rejected: {message}"),
                ExitReason::LaunchFailed(StartupError::LaunchRejected(message.into())),
            ),
            (
                LaunchError::SpawnFailed(message.into()),
                format!("spawn failed: {message}"),
                ExitReason::LaunchFailed(StartupError::SpawnFailed(message.into())),
            ),
            (
                LaunchError::Cancelled,
                "launch cancelled".into(),
                ExitReason::Cancelled,
            ),
        ] {
            assert_eq!(error.to_string(), expected_display);
            assert_eq!(ExitReason::from(error), expected_exit);
        }
    }
}
