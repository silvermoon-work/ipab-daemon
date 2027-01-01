// Adapted from ipab-kernel ipab-store (MIT, silvermoon.work team).
//! Deterministic UnixFS v1 file chunking (256 KiB raw leaves, 174-ary balanced tree)
//! and `blocksizes`-indexed Range reading.

use std::io::Read;

use ipab_core_types::Cid;

use crate::blockstore::{cid_to_bytes, compute_cid, CODEC_DAG_PB};
use crate::error::StoreError;
use crate::unixfs::proto::{
    encode_pb_node, encode_unixfs_data, PbLink, PbNode, UnixFsData, UnixFsType,
};
use crate::unixfs::CHUNK_SIZE;

/// Child metadata for building UnixFS File parent nodes.
#[derive(Debug, Clone)]
pub(crate) struct FileChildMeta {
    pub cid: Cid,
    pub logical_size: u64,
    pub tsize: u64,
}

/// Read up to `CHUNK_SIZE` bytes from `reader`, returning `Ok(chunk)` (empty only on EOF).
pub(crate) fn read_exact_chunk<R: Read>(reader: &mut R) -> Result<Vec<u8>, StoreError> {
    let mut chunk = Vec::new();
    let mut buf = [0u8; 64 * 1024];
    while chunk.len() < CHUNK_SIZE {
        let want = (CHUNK_SIZE - chunk.len()).min(buf.len());
        let n = match reader.read(&mut buf[..want]) {
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            other => other?,
        };
        if n == 0 {
            break;
        }
        chunk.extend_from_slice(&buf[..n]);
    }
    Ok(chunk)
}

/// Build a canonical UnixFS File DAG-PB node from a slice of child metadata (0..=174 children).
pub(crate) fn build_file_parent_node(
    children: &[FileChildMeta],
) -> Result<(Cid, Vec<u8>, FileChildMeta), StoreError> {
    let mut links = Vec::with_capacity(children.len());
    let mut blocksizes = Vec::with_capacity(children.len());
    let mut filesize: u64 = 0;
    let mut child_tsize_sum: u64 = 0;

    for child in children {
        filesize = filesize
            .checked_add(child.logical_size)
            .ok_or_else(|| StoreError::invalid_graph("file logical size u64 overflow"))?;
        child_tsize_sum = child_tsize_sum
            .checked_add(child.tsize)
            .ok_or_else(|| StoreError::invalid_graph("file tsize u64 overflow"))?;
        blocksizes.push(child.logical_size);
        links.push(PbLink {
            hash: cid_to_bytes(&child.cid),
            name: Some(String::new()),
            tsize: Some(child.tsize),
        });
    }

    let data = encode_unixfs_data(&UnixFsData {
        data_type: UnixFsType::File,
        data: None,
        filesize: Some(filesize),
        blocksizes,
        hash_type: None,
        fanout: None,
    })?;
    let node_bytes = encode_pb_node(&PbNode {
        links,
        data: Some(data),
    })?;
    let node_cid = compute_cid(CODEC_DAG_PB, &node_bytes);
    let node_tsize = (node_bytes.len() as u64)
        .checked_add(child_tsize_sum)
        .ok_or_else(|| StoreError::invalid_graph("file node tsize u64 overflow"))?;

    Ok((
        node_cid.clone(),
        node_bytes,
        FileChildMeta {
            cid: node_cid,
            logical_size: filesize,
            tsize: node_tsize,
        },
    ))
}
