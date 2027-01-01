use std::{
    collections::HashSet,
    io::{self, Read, Write},
    sync::Arc,
};

use ipab_core_types::{
    BundleInfo, BundleRelativePath, ByteRange, Cid, DirEntry, NodeDetails, NodeInfo, Target,
};

use crate::{
    blockstore::{cid_from_bytes, cid_to_bytes, codec, CODEC_RAW},
    bundle::{
        parse_and_encode_bundle_type, parse_bundle_manifest, MAX_MANIFEST_BYTES,
        MAX_TYPE_CANONICAL_BYTES,
    },
    car::encode_car_v1_header,
    db::StoreInner,
    unixfs::{
        dir::murmur3_x64_64,
        proto::{
            decode_pb_node_strict, decode_unixfs_data_strict, encode_varint, PbLink, UnixFsType,
        },
        MAX_GRAPH_DEPTH,
    },
    CarExportMeta, ContentStore, DirListOptions, DirPage, FileReadMeta, MissingTarget, RawLink,
    StoreError,
};

pub(crate) struct ProtectionHandle {
    store: Arc<StoreInner>,
    blocks: HashSet<Cid>,
}

impl Drop for ProtectionHandle {
    fn drop(&mut self) {
        self.store.unpin(&self.blocks);
    }
}

#[derive(Clone)]
pub struct Captured {
    origin: Cid,
    cid: Cid,
    pin: Arc<ProtectionHandle>,
}

pub struct CapturedReader {
    pin: Arc<ProtectionHandle>,
    meta: FileReadMeta,
    position: u64,
    chunk: Vec<u8>,
    index: usize,
}

impl ContentStore {
    pub fn capture(&self, target: &Target) -> Result<Captured, StoreError> {
        let mut state = self.inner.lock()?;
        let (origin, path) = match target {
            Target::Root { root_id, path } => (state.root(*root_id)?.head_cid, path),
            Target::Cid { cid, path } => (cid.clone(), path),
        };
        if !state.ready(&origin) {
            return Err(StoreError::NotFound(MissingTarget::Block(origin)));
        }
        let mut cid = origin.clone();
        for name in path
            .as_str()
            .split('/')
            .filter(|segment| !segment.is_empty())
        {
            cid = lookup(&self.inner, &cid, name)?
                .ok_or_else(|| StoreError::NotFound(MissingTarget::Node(target.clone())))?
                .cid;
        }
        let blocks = if state.is_verified(&cid) {
            let blocks = state.closure(std::slice::from_ref(&cid), false)?;
            for block in &blocks {
                self.inner.read(block)?;
            }
            blocks
        } else {
            let (blocks, _) = state.verify(&self.inner.blocks_dir, &cid, None)?;
            state.mark_verified(&cid);
            blocks
        };
        state.retain(&blocks);
        state.barrier(&blocks);
        Ok(Captured {
            origin,
            cid,
            pin: Arc::new(ProtectionHandle {
                store: self.inner.clone(),
                blocks,
            }),
        })
    }
}

enum Node {
    Raw(Vec<u8>),
    File {
        size: u64,
        sizes: Vec<u64>,
        links: Vec<PbLink>,
    },
    Directory {
        hamt: bool,
        links: Vec<PbLink>,
    },
}

fn decode(store: &StoreInner, cid: &Cid) -> Result<Node, StoreError> {
    let bytes = store.read(cid)?;
    if codec(cid) == CODEC_RAW {
        return Ok(Node::Raw(bytes));
    }
    let pb = decode_pb_node_strict(&bytes)?;
    let unix = decode_unixfs_data_strict(
        pb.data
            .as_deref()
            .ok_or_else(|| StoreError::invalid_graph("missing UnixFS data"))?,
    )?;
    match unix.data_type {
        UnixFsType::File => Ok(Node::File {
            size: unix
                .filesize
                .ok_or_else(|| StoreError::invalid_graph("missing file length"))?,
            sizes: unix.blocksizes,
            links: pb.links,
        }),
        UnixFsType::Directory | UnixFsType::HamtShard => Ok(Node::Directory {
            hamt: unix.data_type == UnixFsType::HamtShard,
            links: pb.links,
        }),
        _ => Err(StoreError::invalid_graph("unsupported UnixFS node")),
    }
}

fn link_name(link: &PbLink) -> Result<&str, StoreError> {
    link.name
        .as_deref()
        .ok_or_else(|| StoreError::invalid_graph("missing directory link name"))
}

fn logical_link(link: PbLink, hamt: bool) -> Result<RawLink, StoreError> {
    let name = link_name(&link)?;
    Ok(RawLink {
        name: if hamt {
            name.get(2..)
                .ok_or_else(|| StoreError::invalid_graph("invalid HAMT prefix"))?
                .to_owned()
        } else {
            name.to_owned()
        },
        cid: cid_from_bytes(&link.hash)?,
        tsize: link
            .tsize
            .ok_or_else(|| StoreError::invalid_graph("missing directory link size"))?,
    })
}

pub(crate) fn lookup(
    store: &StoreInner,
    root: &Cid,
    name: &str,
) -> Result<Option<RawLink>, StoreError> {
    let mut node = decode(store, root)?;
    let hash = murmur3_x64_64(name.as_bytes());
    for (depth, bucket) in hash.into_iter().enumerate() {
        let Node::Directory { hamt, links } = node else {
            if depth == 0 {
                return Ok(None);
            }
            return Err(StoreError::invalid_graph("expected a HAMT shard"));
        };
        if !hamt {
            return links
                .into_iter()
                .find(|link| link.name.as_deref() == Some(name))
                .map(|link| logical_link(link, false))
                .transpose();
        }
        let prefix = format!("{bucket:02X}");
        let Some(link) = links
            .into_iter()
            .find(|link| link.name.as_deref().is_some_and(|n| n.starts_with(&prefix)))
        else {
            return Ok(None);
        };
        let stored = link_name(&link)?;
        if stored.len() != 2 {
            return if stored.get(2..) == Some(name) {
                logical_link(link, true).map(Some)
            } else {
                Ok(None)
            };
        }
        node = decode(store, &cid_from_bytes(&link.hash)?)?;
    }
    Err(StoreError::invalid_graph("HAMT depth exceeds hash length"))
}

pub(crate) fn is_dir(store: &StoreInner, cid: &Cid) -> Result<bool, StoreError> {
    Ok(matches!(decode(store, cid)?, Node::Directory { .. }))
}

struct DirLinks {
    stack: Vec<(bool, std::vec::IntoIter<PbLink>)>,
}

impl DirLinks {
    fn new(store: &StoreInner, cid: &Cid) -> Result<Self, StoreError> {
        let Node::Directory { hamt, links } = decode(store, cid)? else {
            return Err(StoreError::invalid_graph("not a directory"));
        };
        Ok(Self {
            stack: vec![(hamt, links.into_iter())],
        })
    }

    fn next(&mut self, store: &StoreInner) -> Result<Option<RawLink>, StoreError> {
        while let Some((hamt, links)) = self.stack.last_mut() {
            let Some(link) = links.next() else {
                self.stack.pop();
                continue;
            };
            if *hamt && link_name(&link)?.len() == 2 {
                if self.stack.len() >= 8 {
                    return Err(StoreError::invalid_graph("HAMT depth exceeds hash length"));
                }
                let shard = cid_from_bytes(&link.hash)?;
                let Node::Directory { hamt: true, links } = decode(store, &shard)? else {
                    return Err(StoreError::invalid_graph("expected a HAMT shard"));
                };
                self.stack.push((true, links.into_iter()));
            } else {
                return logical_link(link, *hamt).map(Some);
            }
        }
        Ok(None)
    }
}

pub(crate) fn collect_links(store: &StoreInner, cid: &Cid) -> Result<Vec<RawLink>, StoreError> {
    let mut links = DirLinks::new(store, cid)?;
    let mut result = Vec::new();
    while let Some(link) = links.next(store)? {
        result.push(link);
    }
    Ok(result)
}

impl Captured {
    pub fn origin_cid(&self) -> &Cid {
        &self.origin
    }
    pub fn cid(&self) -> &Cid {
        &self.cid
    }

    fn at(&self, cid: Cid) -> Self {
        Self {
            origin: self.origin.clone(),
            cid,
            pin: self.pin.clone(),
        }
    }

    pub fn inspect(&self) -> Result<NodeInfo, StoreError> {
        let details = match decode(&self.pin.store, &self.cid)? {
            Node::Raw(bytes) => NodeDetails::File {
                size_bytes: bytes.len() as u64,
            },
            Node::File { size, .. } => NodeDetails::File { size_bytes: size },
            Node::Directory { .. } => {
                if let Some(manifest) = self.child(".bundle.yaml")? {
                    let manifest =
                        parse_bundle_manifest(&bundle_file(&manifest, MAX_MANIFEST_BYTES)?)?;
                    self.bundle_ref(&manifest.entry)?;
                    if let Some(preview) = &manifest.preview {
                        self.bundle_ref(preview)?;
                    }
                    let ty = self.bundle_ref(&manifest.r#type)?;
                    let tid =
                        parse_and_encode_bundle_type(&bundle_file(&ty, MAX_TYPE_CANONICAL_BYTES)?)?;
                    NodeDetails::Bundle(BundleInfo { manifest, tid })
                } else {
                    NodeDetails::Directory
                }
            }
        };
        Ok(NodeInfo {
            origin_cid: self.origin.clone(),
            cid: self.cid.clone(),
            details,
        })
    }

    fn bundle_ref(&self, path: &BundleRelativePath) -> Result<Self, StoreError> {
        let mut node = self.clone();
        for name in path.as_str().split('/') {
            node = node.child(name)?.ok_or_else(|| {
                StoreError::InvalidBundle(format!("missing bundle reference: {}", path.as_str()))
            })?;
        }
        node.file_size().map_err(as_bundle_error)?;
        Ok(node)
    }

    pub fn list(&self, opts: DirListOptions) -> Result<DirPage, StoreError> {
        let mut links = self.raw_dir_links()?;
        for item in links.by_ref().take(opts.offset) {
            item?;
        }
        let mut entries = Vec::new();
        for item in links.by_ref().take(opts.limit.get()) {
            let item = item?;
            let node = self.at(item.cid).inspect()?;
            entries.push(
                DirEntry::from_node(&item.name, &node)
                    .map_err(|e| StoreError::invalid_graph(e.to_string()))?,
            );
        }
        let next_offset = if links.next().transpose()?.is_some() {
            Some(
                opts.offset
                    .checked_add(entries.len())
                    .ok_or_else(|| StoreError::invalid_graph("directory offset overflow"))?,
            )
        } else {
            None
        };
        Ok(DirPage {
            entries,
            next_offset,
        })
    }

    pub fn raw_dir_links(
        &self,
    ) -> Result<Box<dyn Iterator<Item = Result<RawLink, StoreError>> + Send>, StoreError> {
        let pin = self.pin.clone();
        let mut links = DirLinks::new(&pin.store, &self.cid)?;
        let mut failed = false;
        Ok(Box::new(std::iter::from_fn(move || {
            if failed {
                return None;
            }
            let item = links.next(&pin.store).transpose();
            failed = matches!(item, Some(Err(_)));
            item
        })))
    }

    pub fn child(&self, name: &str) -> Result<Option<Captured>, StoreError> {
        super::unixfs::validate_path_segment(name)
            .map_err(|()| StoreError::invalid_graph("invalid child name"))?;
        Ok(lookup(&self.pin.store, &self.cid, name)?.map(|link| self.at(link.cid)))
    }

    fn file_size(&self) -> Result<u64, StoreError> {
        match decode(&self.pin.store, &self.cid)? {
            Node::Raw(bytes) => Ok(bytes.len() as u64),
            Node::File { size, .. } => Ok(size),
            Node::Directory { .. } => Err(StoreError::invalid_graph("not a file")),
        }
    }

    pub fn read_file_bounded(&self, max_bytes: usize) -> Result<Vec<u8>, StoreError> {
        let size = self.file_size()?;
        if size > max_bytes as u64 {
            return Err(StoreError::SizeLimitExceeded { max_bytes });
        }
        let mut reader = self.file_reader(size, 0, size);
        let size = size as usize;
        let mut bytes = Vec::new();
        bytes
            .try_reserve_exact(size)
            .map_err(|e| StoreError::StorageFailure(format!("allocate bounded file: {e}")))?;
        bytes.resize(size, 0);
        let mut position = 0;
        while position < bytes.len() {
            position += reader.read_chunk(&mut bytes[position..])?;
        }
        Ok(bytes)
    }

    pub fn open_file_reader(&self, range: Option<ByteRange>) -> Result<CapturedReader, StoreError> {
        let size = self.file_size()?;
        let (offset, length) = resolve(range, size)?;
        let mut reader = self.file_reader(size, offset, length);
        if range.is_some() {
            reader.load_chunk()?;
        }
        Ok(reader)
    }

    fn file_reader(&self, size: u64, offset: u64, length: u64) -> CapturedReader {
        CapturedReader {
            pin: self.pin.clone(),
            meta: FileReadMeta {
                cid: self.cid.clone(),
                size_bytes: size,
                offset,
                length,
            },
            position: 0,
            chunk: Vec::new(),
            index: 0,
        }
    }

    pub fn export_car<W: Write>(&self, mut writer: W) -> Result<CarExportMeta, StoreError> {
        let mut prefix = Vec::with_capacity(10);
        let header = encode_car_v1_header(&self.cid)?;
        encode_varint(header.len() as u64, &mut prefix);
        writer.write_all(&prefix)?;
        writer.write_all(&header)?;
        let mut size_bytes = (prefix.len() + header.len()) as u64;
        let mut seen = HashSet::new();
        let mut stack = vec![self.cid.clone()];
        while let Some(cid) = stack.pop() {
            if !seen.insert(cid.clone()) {
                continue;
            }
            let bytes = self.pin.store.read(&cid)?;
            if codec(&cid) != CODEC_RAW {
                for child in decode_pb_node_strict(&bytes)?.links.into_iter().rev() {
                    stack.push(cid_from_bytes(&child.hash)?);
                }
            }
            prefix.clear();
            let binary = cid_to_bytes(&cid);
            let len = binary.len() + bytes.len();
            encode_varint(len as u64, &mut prefix);
            writer.write_all(&prefix)?;
            writer.write_all(&binary)?;
            writer.write_all(&bytes)?;
            size_bytes = size_bytes
                .checked_add((prefix.len() + len) as u64)
                .ok_or_else(|| StoreError::invalid_graph("CAR byte count overflow"))?;
        }
        Ok(CarExportMeta {
            root_cid: self.cid.clone(),
            block_count: seen.len() as u64,
            size_bytes,
        })
    }
}

fn as_bundle_error(error: StoreError) -> StoreError {
    match error {
        StoreError::SizeLimitExceeded { .. } | StoreError::InvalidGraph(_) => {
            StoreError::InvalidBundle(error.to_string())
        }
        other => other,
    }
}

fn bundle_file(node: &Captured, max: usize) -> Result<Vec<u8>, StoreError> {
    node.read_file_bounded(max).map_err(as_bundle_error)
}

fn resolve(range: Option<ByteRange>, size: u64) -> Result<(u64, u64), StoreError> {
    let Some(range) = range else {
        return Ok((0, size));
    };
    range.validate().map_err(|_| StoreError::InvalidByteRange)?;
    match range {
        ByteRange::Inclusive {
            start,
            end_inclusive,
        } if start < size => Ok((start, end_inclusive.min(size - 1) - start + 1)),
        ByteRange::From { start } if start < size => Ok((start, size - start)),
        ByteRange::Suffix { length } if size != 0 => {
            let length = length.min(size);
            Ok((size - length, length))
        }
        _ => Err(StoreError::InvalidByteRange),
    }
}

impl CapturedReader {
    pub fn metadata(&self) -> &FileReadMeta {
        &self.meta
    }

    fn load_chunk(&mut self) -> Result<(), StoreError> {
        let mut offset = self.meta.offset + self.position;
        let mut cid = self.meta.cid.clone();
        for _ in 0..=MAX_GRAPH_DEPTH {
            match decode(&self.pin.store, &cid)? {
                Node::Raw(bytes) if offset < bytes.len() as u64 => {
                    self.chunk = bytes;
                    self.index = offset as usize;
                    return Ok(());
                }
                Node::File { sizes, links, .. } => {
                    let link = sizes
                        .into_iter()
                        .zip(links)
                        .find_map(|(size, link)| {
                            if offset < size {
                                Some(link)
                            } else {
                                offset -= size;
                                None
                            }
                        })
                        .ok_or_else(|| {
                            StoreError::invalid_graph("file offset outside its children")
                        })?;
                    cid = cid_from_bytes(&link.hash)?;
                }
                _ => return Err(StoreError::invalid_graph("invalid file leaf")),
            }
        }
        Err(StoreError::invalid_graph("file exceeds maximum depth"))
    }

    fn read_chunk(&mut self, buffer: &mut [u8]) -> Result<usize, StoreError> {
        let remaining = self.meta.length - self.position;
        if buffer.is_empty() || remaining == 0 {
            return Ok(0);
        }
        if self.index == self.chunk.len() {
            self.load_chunk()?;
        }
        let n = (remaining.min(buffer.len() as u64) as usize).min(self.chunk.len() - self.index);
        buffer[..n].copy_from_slice(&self.chunk[self.index..self.index + n]);
        self.index += n;
        self.position += n as u64;
        Ok(n)
    }
}

impl Read for CapturedReader {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        self.read_chunk(buffer).map_err(io::Error::other)
    }
}
