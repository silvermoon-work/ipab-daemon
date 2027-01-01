use std::{
    collections::HashSet,
    io::{self, Read},
};

use ipab_core_types::Cid;

use crate::{
    blockstore::{compute_cid, Block, CODEC_RAW, MAX_BLOCK_BYTES},
    car::{read_car_v1_header, read_car_v1_next_block},
    db::{Deadline, StoreInner, Window},
    unixfs::{
        file::{build_file_parent_node, read_exact_chunk, FileChildMeta},
        MAX_CHILDREN_PER_NODE,
    },
    CarImportReceipt, ContentStore, FileUploadReceipt, StoreError,
};

struct Operation<'a> {
    store: &'a StoreInner,
    pinned: HashSet<Cid>,
}

impl<'a> Operation<'a> {
    fn new(store: &'a StoreInner) -> Self {
        Self {
            store,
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
        let (closure, _) = state.verify(&self.store.blocks_dir, cid, archive)?;
        if archive.is_some_and(|set| set.len() != closure.len()) {
            return Err(StoreError::invalid_graph("CAR contains unreachable blocks"));
        }
        let deadline = Deadline::new(&self.store.config, Window::Staging);
        let tx = state.conn.transaction()?;
        deadline.persist(&tx, cid)?;
        if let Err(e) = tx.commit() {
            state.failed = true;
            return Err(e.into());
        }
        state.install_window(cid, &deadline, &closure);
        state.barrier(&closure);
        state.mark_verified(cid);
        Ok(())
    }

    fn file_parent(&mut self, children: &[FileChildMeta]) -> Result<FileChildMeta, StoreError> {
        let (cid, bytes, meta) = build_file_parent_node(children)?;
        self.insert(&cid, &bytes)?;
        Ok(meta)
    }
}

impl Drop for Operation<'_> {
    fn drop(&mut self) {
        self.store.unpin(&self.pinned);
    }
}

impl ContentStore {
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

    pub fn upload_file<R: Read>(&self, mut reader: R) -> Result<FileUploadReceipt, StoreError> {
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
        op.stage(&root.cid, None)?;
        Ok(FileUploadReceipt {
            cid: root.cid,
            size_bytes: root.logical_size,
        })
    }

    pub fn import_car<R: Read>(&self, reader: R) -> Result<CarImportReceipt, StoreError> {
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
        op.stage(&root_cid, Some(&received))?;
        Ok(CarImportReceipt {
            root_cid,
            block_count: received.len() as u64,
            size_bytes: reader.bytes,
        })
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
