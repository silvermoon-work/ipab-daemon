//! Local JSON-RPC control and separate raw-byte transfer engines.
//!
//! The listener must apply all local IPC access restrictions before passing
//! accepted connections to this crate.

mod codec;
mod control;
mod dispatch;
mod error;
mod local_path;
#[cfg(test)]
mod tests;
mod transfer;
mod wire;

use ipab_host::Host;
use std::{io, sync::Arc};
use tokio::sync::Semaphore;
use tokio_util::{
    sync::CancellationToken,
    task::{task_tracker::TaskTrackerToken, TaskTracker},
};

const MAX_SAFE: u64 = (1 << 53) - 1;
pub const MAX_FRAME: usize = 4 * 1024 * 1024;
pub const MAX_RELAY_FRAME: usize = 7 * 512 * 1024;
pub const MAX_STREAM_FRAME: usize = 1024 * 1024;
pub const DEFAULT_STREAM_BYTES: u64 = 8 * 1024 * 1024 * 1024;
pub const MAX_CONCURRENT_STREAMS: usize = 4;
pub const MAX_APP_EVENT_BYTES: usize = 64 * 1024;

#[derive(Clone, Debug)]
pub struct RpcConfig {
    pub server_version: String,
    pub data_endpoint: String,
    pub max_stream_bytes: u64,
    pub max_import_bytes: u64,
    pub max_import_files: u64,
}

impl RpcConfig {
    pub fn new(data_endpoint: String) -> Self {
        Self {
            server_version: env!("CARGO_PKG_VERSION").into(),
            data_endpoint,
            max_stream_bytes: DEFAULT_STREAM_BYTES,
            max_import_bytes: DEFAULT_STREAM_BYTES,
            max_import_files: 100_000,
        }
    }
}

#[derive(Clone)]
pub struct RpcServer(Arc<Server>);

struct Server {
    host: Host,
    config: RpcConfig,
    transfers: transfer::Transfers,
    stop: CancellationToken,
    tasks: TaskTracker,
    admission: std::sync::Mutex<()>,
    blocking: Arc<Semaphore>,
}

impl RpcServer {
    pub fn new(host: Host, config: RpcConfig) -> io::Result<Self> {
        if config.data_endpoint.is_empty()
            || config.data_endpoint.len() > 4096
            || config.data_endpoint.contains('\0')
            || config.server_version.is_empty()
            || config.server_version.len() > 256
            || [
                config.max_stream_bytes,
                config.max_import_bytes,
                config.max_import_files,
            ]
            .iter()
            .any(|&max| max == 0 || max > MAX_SAFE)
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid RPC configuration",
            ));
        }
        Ok(Self(Arc::new(Server {
            host,
            config,
            transfers: transfer::Transfers::default(),
            stop: CancellationToken::new(),
            tasks: TaskTracker::new(),
            admission: std::sync::Mutex::new(()),
            blocking: Arc::new(Semaphore::new(16)),
        })))
    }

    fn enter(&self) -> io::Result<TaskTrackerToken> {
        let _lock = self.0.admission.lock().expect("RPC admission");
        if self.0.stop.is_cancelled() {
            return Err(io::Error::new(
                io::ErrorKind::Interrupted,
                "RPC server stopped",
            ));
        }
        Ok(self.0.tasks.token())
    }

    /// Stop accepting streams and drain RPC work. The caller owns Host shutdown.
    pub async fn shutdown(&self) {
        {
            let _lock = self.0.admission.lock().expect("RPC admission");
            self.0.stop.cancel();
            self.0.tasks.close();
        }
        self.0.tasks.wait().await;
    }
}

impl Server {
    async fn blocking<T: Send + 'static>(
        &self,
        f: impl FnOnce() -> error::Result<T> + Send + 'static,
    ) -> error::Result<T> {
        let slot = self
            .blocking
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| error::Domain::Io)?;
        self.tasks
            .spawn_blocking(move || {
                let _slot = slot;
                f()
            })
            .await
            .map_err(|_| error::Domain::Io)?
    }
}
