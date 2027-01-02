//! Local, synchronous UnixFS content storage with independent mutable roots.

mod blockstore;
mod bundle;
mod car;
mod commit;
mod db;
mod error;
mod gc;
mod unixfs;
mod view;
mod write;

use std::{
    num::NonZeroUsize,
    path::PathBuf,
    sync::Arc,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use ipab_core_types::{Change, Cid, DirEntry, RootId};

pub use error::{MissingTarget, StoreError};
pub use view::{Captured, CapturedReader};
pub use write::PreparedUpload;

pub const HARD_MAX_ROOTS: usize = 4096;

/// Separate wall and monotonic clocks. Implementations must not reenter the store.
pub trait Clock: Send + Sync {
    fn now_utc_millis(&self) -> i64;
    fn now_monotonic_millis(&self) -> u64;
}

struct SystemClock(Instant);

impl Clock for SystemClock {
    fn now_utc_millis(&self) -> i64 {
        let millis = match SystemTime::now().duration_since(UNIX_EPOCH) {
            Ok(duration) => duration.as_millis() as i128,
            Err(error) => -(error.duration().as_millis() as i128),
        };
        millis.clamp(i64::MIN as i128, i64::MAX as i128) as i64
    }

    fn now_monotonic_millis(&self) -> u64 {
        millis(self.0.elapsed())
    }
}

fn millis(duration: Duration) -> u64 {
    duration.as_millis().min(u64::MAX as u128) as u64
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct EventToken(pub u64);

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RootEvent {
    Created {
        root_id: RootId,
        head_cid: Cid,
    },
    HeadChanged {
        root_id: RootId,
        previous_head_cid: Cid,
        new_head_cid: Cid,
    },
    Deleted {
        root_id: RootId,
        last_head_cid: Cid,
    },
}

/// Called synchronously after durability, under the store's publication gate.
/// Must not block, reenter the store, or panic. A shared allocator may order
/// tokens across stores, but does not establish cross-store disk commit order.
/// The caller's event bus must surface any queue overflow as a resync boundary.
pub trait RootEventHook: Send + Sync {
    fn on_root_event(&self, event: &RootEvent) -> EventToken;
}

struct Noop;

impl RootEventHook for Noop {
    fn on_root_event(&self, _: &RootEvent) -> EventToken {
        EventToken(0)
    }
}

pub struct StoreConfig {
    pub data_dir: PathBuf,
    pub block_budget_bytes: u64,
    pub max_roots: usize,
    pub old_head_grace: Duration,
    pub staging_ttl: Duration,
    pub clock: Arc<dyn Clock>,
    pub event_hook: Arc<dyn RootEventHook>,
}

impl StoreConfig {
    pub fn new(data_dir: PathBuf) -> Self {
        Self {
            data_dir,
            block_budget_bytes: 128 * 1024 * 1024,
            max_roots: HARD_MAX_ROOTS,
            old_head_grace: Duration::from_secs(900),
            staging_ttl: Duration::from_secs(3600),
            clock: Arc::new(SystemClock(Instant::now())),
            event_hook: Arc::new(Noop),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RootRecord {
    pub root_id: RootId,
    pub head_cid: Cid,
}

pub struct CommitRequest<'a> {
    pub root_id: RootId,
    pub expected_head_cid: Option<&'a Cid>,
    pub changes: &'a [Change],
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommitOutcome {
    root_id: RootId,
    previous_head_cid: Cid,
    head_cid: Cid,
    event_token: Option<EventToken>,
}

impl CommitOutcome {
    pub fn root_id(&self) -> RootId {
        self.root_id
    }
    pub fn previous_head_cid(&self) -> &Cid {
        &self.previous_head_cid
    }
    pub fn head_cid(&self) -> &Cid {
        &self.head_cid
    }
    pub fn event_token(&self) -> Option<EventToken> {
        self.event_token
    }
    pub fn changed(&self) -> bool {
        self.previous_head_cid != self.head_cid
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CidPresence {
    pub cid: Cid,
    pub present: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawLink {
    pub name: String,
    pub cid: Cid,
    pub tsize: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DirListOptions {
    pub offset: usize,
    pub limit: NonZeroUsize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DirPage {
    pub entries: Vec<DirEntry>,
    pub next_offset: Option<usize>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileReadMeta {
    pub cid: Cid,
    pub size_bytes: u64,
    pub offset: u64,
    pub length: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileUploadReceipt {
    pub cid: Cid,
    pub size_bytes: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CarImportReceipt {
    pub root_cid: Cid,
    pub block_count: u64,
    pub size_bytes: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CarExportMeta {
    pub root_cid: Cid,
    pub block_count: u64,
    pub size_bytes: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GcOptions {
    /// Shared budget for examined blocks and retired protection-window rows.
    pub max_candidates: NonZeroUsize,
    pub max_deletions: NonZeroUsize,
}

impl Default for GcOptions {
    fn default() -> Self {
        Self {
            max_candidates: NonZeroUsize::new(64).unwrap(),
            max_deletions: NonZeroUsize::new(64).unwrap(),
        }
    }
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct GcReport {
    /// Block candidates examined; metadata-only progress may leave this zero.
    pub examined: usize,
    pub deleted: usize,
    pub reclaimed_bytes: u64,
    pub cycle_complete: bool,
}

pub struct ContentStore {
    inner: Arc<db::StoreInner>,
}

#[cfg(test)]
mod tests;
