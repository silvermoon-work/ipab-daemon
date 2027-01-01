use std::{io, path::PathBuf};

use ipab_core_types::{Cid, ContentPath, RootId, Target};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MissingTarget {
    Root(RootId),
    Node(Target),
    Block(Cid),
}

#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error("store already open: {}", .0.display())]
    AlreadyOpen(PathBuf),
    #[error("target not found: {0:?}")]
    NotFound(MissingTarget),
    #[error(
        "root {root_id:?} HEAD conflict: expected {expected_head_cid}, found {actual_head_cid}"
    )]
    CasConflict {
        root_id: RootId,
        expected_head_cid: Cid,
        actual_head_cid: Cid,
    },
    #[error("write condition failed at {path}: {reason}")]
    ConditionFailed { path: ContentPath, reason: String },
    #[error("path conflict at {path}: {reason}")]
    PathConflict { path: ContentPath, reason: String },
    #[error("incomplete graph: {missing_cids:?}")]
    IncompleteGraph { missing_cids: Vec<Cid> },
    #[error("invalid graph: {0}")]
    InvalidGraph(String),
    #[error("digest mismatch: expected {expected_cid}, got {actual_cid}")]
    DigestMismatch { expected_cid: Cid, actual_cid: Cid },
    #[error("invalid bundle: {0}")]
    InvalidBundle(String),
    #[error("size exceeds {max_bytes} bytes")]
    SizeLimitExceeded { max_bytes: usize },
    #[error("invalid byte range")]
    InvalidByteRange,
    #[error("root limit reached ({max_roots})")]
    RootLimitExceeded { max_roots: usize },
    #[error("block storage budget exhausted")]
    StorageFull,
    #[error("storage failure: {0}")]
    StorageFailure(String),
}

impl StoreError {
    pub(crate) fn invalid_graph(message: impl Into<String>) -> Self {
        Self::InvalidGraph(message.into())
    }
}

impl From<io::Error> for StoreError {
    fn from(error: io::Error) -> Self {
        Self::StorageFailure(format!("I/O: {error}"))
    }
}

impl From<rusqlite::Error> for StoreError {
    fn from(error: rusqlite::Error) -> Self {
        Self::StorageFailure(format!("SQLite: {error}"))
    }
}
