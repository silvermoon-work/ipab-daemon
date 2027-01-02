//! Supervision of cooperating local process trees, not a sandbox for hostile code.
//! Keep the calling Tokio runtime (I/O and time enabled) alive until shutdown completes.
#![deny(unsafe_code)]

mod io;
mod manager;
mod materialize;
mod process;
mod slot;

use ipab_core_types::{
    BundleRelativePath, Cid, ExitReason, InstanceId, InstanceState, Manifest, StartupError, Time,
};
use std::{
    collections::BTreeMap,
    fmt,
    future::Future,
    io::Read,
    path::PathBuf,
    pin::Pin,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::Duration,
};

pub use io::{InstanceIo, InstanceStderr, InstanceStdin, InstanceStdout};
pub use ipab_core_types::LaunchError;
pub use manager::InstanceManager;
pub use slot::{ProcessSpawner, SpawnReceipt};

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;
pub type ClosureGuard = Box<dyn Send + Sync>;

/// Cooperative cancellation: synchronous reads must return before cleanup can proceed.
#[derive(Debug, Clone, Default)]
pub struct CancellationToken(Arc<AtomicBool>);

impl CancellationToken {
    pub fn is_cancelled(&self) -> bool {
        self.0.load(Ordering::Acquire)
    }

    fn cancel(&self) {
        self.0.store(true, Ordering::Release);
    }
}

pub enum BundleEntryKind {
    File {
        declared_size_bytes: u64,
        reader: Box<dyn Read + Send>,
    },
    Directory,
    Symlink(String),
}

pub struct BundleEntry {
    pub relative_path: BundleRelativePath,
    pub kind: BundleEntryKind,
}

pub struct PreparedBundle {
    pub manifest: Manifest,
    pub entries: Box<dyn Iterator<Item = Result<BundleEntry, InstanceError>> + Send>,
    pub closure_guard: ClosureGuard,
}

pub trait BundleSource: Send + Sync {
    /// Supply lazy entries for exactly `app_cid`, with independently pinned readers.
    fn prepare_bundle<'a>(
        &'a self,
        app_cid: &'a Cid,
        cancellation: &'a CancellationToken,
    ) -> BoxFuture<'a, Result<PreparedBundle, InstanceError>>;
}

#[derive(Debug, Clone)]
pub struct LaunchContext {
    pub instance_id: InstanceId,
    pub app_cid: Cid,
    pub manifest: Manifest,
    pub workspace_dir: PathBuf,
    pub entry_path: PathBuf,
    pub app_args: Vec<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamMode {
    Piped,
    Null,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StdioConfig {
    pub stdin: StreamMode,
    pub stdout: StreamMode,
    pub stderr: StreamMode,
}

#[derive(Debug, Clone)]
pub struct CommandSpec {
    pub program: PathBuf,
    pub args: Vec<String>,
    pub extra_env: BTreeMap<String, String>,
}

pub trait RuntimeAdapter: Send + Sync {
    fn launch<'a>(
        &'a self,
        ctx: LaunchContext,
        spawner: ProcessSpawner,
    ) -> BoxFuture<'a, Result<SpawnReceipt, LaunchError>>;
}

/// Callbacks run in order outside management locks and must not block, reenter or panic.
pub trait InstanceEventSink: Send + Sync {
    fn on_state_changed(&self, info: &InstanceInfo);
    fn on_exit(&self, instance_id: InstanceId, exit: ExitReason);
}

#[derive(Debug, Clone)]
pub struct MaterializationLimits {
    pub max_bundle_total_bytes: u64,
    pub max_bundle_file_bytes: u64,
    pub max_bundle_entries: usize,
    pub max_bundle_depth: usize,
    pub max_concurrent_materializations: usize,
}

#[derive(Debug, Clone)]
pub struct InstanceTimeouts {
    pub prepare_timeout: Duration,
    pub launch_timeout: Duration,
    pub io_drain_timeout: Duration,
}

impl Default for InstanceTimeouts {
    fn default() -> Self {
        Self {
            prepare_timeout: Duration::from_secs(30),
            launch_timeout: Duration::from_secs(10),
            io_drain_timeout: Duration::from_secs(1),
        }
    }
}

#[derive(Debug, Clone)]
pub struct InstanceConfig {
    pub workspace_root: PathBuf,
    pub max_active_instances: usize,
    pub materialization: MaterializationLimits,
    pub timeouts: InstanceTimeouts,
}

#[derive(Debug, Clone)]
pub struct StartSpec {
    pub app_cid: Cid,
    pub app_args: Vec<String>,
    pub stdio: StdioConfig,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InstanceInfo {
    pub instance_id: InstanceId,
    pub app_cid: Cid,
    pub state: InstanceState,
    pub accepted_at: Time,
}

pub struct StartedInstance {
    pub info: InstanceInfo,
    pub io: InstanceIo,
}

#[derive(Debug)]
pub enum InstanceError {
    InvalidConfig(String),
    ShuttingDown,
    DuplicateInstanceId(InstanceId),
    NotFound(InstanceId),
    InstanceLimitExceeded { max_active_instances: usize },
    InvalidAppArgs(String),
    Cancelled,
    Startup(StartupError),
}

impl fmt::Display for InstanceError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidConfig(s) => write!(f, "invalid instance configuration: {s}"),
            Self::ShuttingDown => f.write_str("instance manager is shutting down"),
            Self::DuplicateInstanceId(id) => write!(f, "duplicate instance ID: {id}"),
            Self::NotFound(id) => write!(f, "instance not found: {id}"),
            Self::InstanceLimitExceeded {
                max_active_instances,
            } => {
                write!(f, "active instance limit exceeded: {max_active_instances}")
            }
            Self::InvalidAppArgs(s) => write!(f, "invalid application arguments: {s}"),
            Self::Cancelled => f.write_str("instance start cancelled"),
            Self::Startup(err) => err.fmt(f),
        }
    }
}

impl std::error::Error for InstanceError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Startup(err) => Some(err),
            _ => None,
        }
    }
}

impl From<StartupError> for InstanceError {
    fn from(error: StartupError) -> Self {
        Self::Startup(error)
    }
}
#[cfg(unix)]
pub mod unix_process;
