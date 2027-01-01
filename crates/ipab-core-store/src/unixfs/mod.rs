// Adapted from ipab-kernel ipab-store (MIT, silvermoon.work team).
//! Deterministic UnixFS v1 & canonical DAG-PB encoding, decoding, and validation.

pub mod dir;
pub mod file;
pub mod proto;
pub mod validate;

/// Fixed file leaf chunk size (256 KiB).
pub const CHUNK_SIZE: usize = 262_144;

/// Maximum children per balanced UnixFS File node.
pub const MAX_CHILDREN_PER_NODE: usize = 174;

/// Flat directory encoded DAG-PB size threshold above which HAMTShard is used (256 KiB).
pub const HAMT_SPLIT_THRESHOLD_BYTES: usize = 262_144;

/// HAMTShard fanout (256 = 2^8,).
pub const HAMT_FANOUT: usize = 256;

/// Standard UnixFS murmur3-x64-64 hashType code (`0x22`).
pub const HAMT_HASH_TYPE_MURMUR3_X64_64: u64 = 0x22;

/// Maximum allowed physical DAG depth.
pub const MAX_GRAPH_DEPTH: usize = 1024;

pub(crate) fn validate_path_segment(name: &str) -> Result<(), ()> {
    if name.is_empty() || name.contains('/') {
        return Err(());
    }
    ipab_core_types::ContentPath::parse(&format!("/{name}"))
        .map(|_| ())
        .map_err(|_| ())
}
