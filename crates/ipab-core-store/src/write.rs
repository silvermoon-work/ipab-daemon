use std::{
    collections::HashSet,
    io::{self, Read},
    sync::Arc,
};

use ipab_core_types::Cid;

use crate::{
    blockstore::{compute_cid, Block, CODEC_RAW, MAX_BLOCK_BYTES},
    car::{read_car_v1_header, read_car_v1_next_block},
    db::{Deadline, State, StoreInner, Window},
    unixfs::{
        dir::{encode_directory, DirEntryInput},
        file::{build_file_parent_node, read_exact_chunk, FileChildMeta},
        MAX_CHILDREN_PER_NODE,
    },
    CarImportReceipt, ContentStore, FileUploadReceipt, StoreError,
};

struct Operation {
    store: Arc<StoreInner>,
    pinned: HashSet<Cid>,
}

impl Operation {
    fn new(store: &Arc<StoreInner>) -> Self {
        Self {
            store: store.clone(),
            pinned: HashSet::new(),
        }
    }

    fn insert(&mut self, cid: &Cid, bytes: &[u8]) -> Result<(), StoreError> {
        self.store.install_streamed(cid, bytes, |state, roots| {
            let closure = state.closure(roots, true)?;
            state.barrier(&closure);
            let added = closure
                .into_iter()
                .filter(|c| self.pinned.insert(c.clone()))
                .collect();
            state.retain(&added);
            Ok(())
        })
    }

    fn stage(&self, cid: &Cid, archive: Option<&HashSet<Cid>>) -> Result<(), StoreError> {
        let mut state = self.store.lock()?;
        let closure = self.verify(&state, cid, archive)?;
        self.stage_verified(&mut state, cid, &closure)
    }

    fn verify(
        &self,
        state: &State,
        cid: &Cid,
        archive: Option<&HashSet<Cid>>,
    ) -> Result<HashSet<Cid>, StoreError> {
        let (closure, _) = state.verify(&self.store.blocks_dir, cid, archive)?;
        if archive.is_some_and(|set| set.len() != closure.len()) {
            return Err(StoreError::invalid_graph("CAR contains unreachable blocks"));
        }
        Ok(closure)
    }

    fn stage_verified(
        &self,
        state: &mut State,
        cid: &Cid,
        closure: &HashSet<Cid>,
    ) -> Result<(), StoreError> {
        let deadline = Deadline::new(&self.store.config, Window::Staging);
        let tx = state.conn.transaction()?;
        deadline.persist(&tx, cid)?;
        if let Err(e) = tx.commit() {
            state.failed = true;
            return Err(e.into());
        }
        state.install_window(cid, &deadline, closure);
        state.barrier(closure);
        state.mark_verified(cid);
        Ok(())
    }

    fn file_parent(&mut self, children: &[FileChildMeta]) -> Result<FileChildMeta, StoreError> {
        let (cid, bytes, meta) = build_file_parent_node(children)?;
        self.insert(&cid, &bytes)?;
        Ok(meta)
    }

    fn prepare<T>(
        self,
        cid: Cid,
        archive: Option<&HashSet<Cid>>,
        receipt: T,
    ) -> Result<PreparedUpload<T>, StoreError> {
        let closure = {
            let state = self.store.lock()?;
            self.verify(&state, &cid, archive)?
        };
        Ok(PreparedUpload {
            operation: self,
            cid,
            closure,
            receipt,
        })
    }
}

impl Drop for Operation {
    fn drop(&mut self) {
        self.store.unpin(&self.pinned);
    }
}

/// A verified upload protected only by live pins. Dropping it does not create
/// or revoke a staging window; this is safe even when the CID is shared.
pub struct PreparedUpload<T> {
    operation: Operation,
    cid: Cid,
    closure: HashSet<Cid>,
    receipt: T,
}

impl<T> PreparedUpload<T> {
    pub fn stage(self) -> Result<T, StoreError> {
        let mut state = self.operation.store.lock()?;
        self.operation
            .stage_verified(&mut state, &self.cid, &self.closure)?;
        drop(state);
        Ok(self.receipt)
    }
}

impl ContentStore {
    /// Stage a directory assembled from existing graphs without attaching it to a root.
    /// The caller must protect children until this operation acquires its own pins.
    pub fn stage_directory(&self, children: &[(String, Cid)]) -> Result<Cid, StoreError> {
        let mut op = Operation::new(&self.inner);
        let entries = {
            let mut state = self.inner.lock()?;
            let mut entries = Vec::with_capacity(children.len());
            for (name, cid) in children {
                let (closure, tsize) = state.verify(&self.inner.blocks_dir, cid, None)?;
                let added = closure
                    .into_iter()
                    .filter(|c| op.pinned.insert(c.clone()))
                    .collect();
                state.retain(&added);
                entries.push(DirEntryInput {
                    name: name.clone(),
                    cid: cid.clone(),
                    tsize,
                });
            }
            entries
        };
        let encoded = encode_directory(&entries)?;
        for (cid, bytes) in &encoded.blocks {
            op.insert(cid, bytes)?;
        }
        op.stage(&encoded.root_cid, None)?;
        Ok(encoded.root_cid)
    }

    pub fn put_raw_block(&self, bytes: &[u8]) -> Result<Cid, StoreError> {
        if bytes.len() > MAX_BLOCK_BYTES {
            return Err(StoreError::SizeLimitExceeded {
                max_bytes: MAX_BLOCK_BYTES,
            });
        }
        let cid = compute_cid(CODEC_RAW, bytes);
        let mut op = Operation::new(&self.inner);
        op.insert(&cid, bytes)?;
        #[cfg(test)]
        self.inner.faults.raw_inserted()?;
        op.stage(&cid, None)?;
        Ok(cid)
    }

    pub fn upload_file<R: Read>(&self, reader: R) -> Result<FileUploadReceipt, StoreError> {
        self.prepare_file_upload(reader)?.stage()
    }

    pub fn prepare_file_upload<R: Read>(
        &self,
        mut reader: R,
    ) -> Result<PreparedUpload<FileUploadReceipt>, StoreError> {
        let mut op = Operation::new(&self.inner);
        let mut levels: Vec<Vec<FileChildMeta>> = vec![Vec::new()];
        loop {
            let chunk = read_exact_chunk(&mut reader)?;
            if chunk.is_empty() {
                break;
            }
            let len = chunk.len() as u64;
            let cid = compute_cid(CODEC_RAW, &chunk);
            op.insert(&cid, &chunk)?;
            let mut meta = FileChildMeta {
                cid,
                logical_size: len,
                tsize: len,
            };
            for depth in 0.. {
                if depth == levels.len() {
                    levels.push(Vec::new());
                }
                let level = &mut levels[depth];
                level.push(meta);
                if level.len() < MAX_CHILDREN_PER_NODE {
                    break;
                }
                meta = op.file_parent(level)?;
                level.clear();
            }
        }
        let mut tail = None;
        let last = levels.len() - 1;
        for (depth, mut level) in levels.into_iter().enumerate() {
            if let Some(meta) = tail.take() {
                level.push(meta);
            }
            if !level.is_empty() {
                tail = Some(if depth == last && level.len() == 1 {
                    level.pop().unwrap()
                } else {
                    op.file_parent(&level)?
                });
            }
        }
        let root = match tail {
            Some(meta) => meta,
            None => {
                let cid = compute_cid(CODEC_RAW, &[]);
                op.insert(&cid, &[])?;
                FileChildMeta {
                    cid,
                    logical_size: 0,
                    tsize: 0,
                }
            }
        };
        let receipt = FileUploadReceipt {
            cid: root.cid.clone(),
            size_bytes: root.logical_size,
        };
        op.prepare(root.cid, None, receipt)
    }

    pub fn import_car<R: Read>(&self, reader: R) -> Result<CarImportReceipt, StoreError> {
        self.prepare_car_upload(reader)?.stage()
    }

    pub fn prepare_car_upload<R: Read>(
        &self,
        reader: R,
    ) -> Result<PreparedUpload<CarImportReceipt>, StoreError> {
        let mut op = Operation::new(&self.inner);
        let mut reader = Counted {
            inner: reader,
            bytes: 0,
        };
        let root_cid = read_car_v1_header(&mut reader)?;
        let mut received = HashSet::new();
        while let Some(Block { cid, data }) = read_car_v1_next_block(&mut reader)? {
            op.insert(&cid, &data)?;
            received.insert(cid);
        }
        let receipt = CarImportReceipt {
            root_cid: root_cid.clone(),
            block_count: received.len() as u64,
            size_bytes: reader.bytes,
        };
        op.prepare(root_cid, Some(&received), receipt)
    }
}

struct Counted<R> {
    inner: R,
    bytes: u64,
}

impl<R: Read> Read for Counted<R> {
    fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
        let n = self.inner.read(bytes)?;
        self.bytes = self
            .bytes
            .checked_add(n as u64)
            .ok_or_else(|| io::Error::other("CAR byte count overflow"))?;
        Ok(n)
    }
}
