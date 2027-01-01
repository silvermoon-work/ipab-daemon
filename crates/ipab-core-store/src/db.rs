use std::{
    collections::{BTreeSet, HashMap, HashSet},
    fs::{self, File, OpenOptions},
    io::{self, Read, Write},
    path::{Path, PathBuf},
    sync::{Arc, Condvar, Mutex, MutexGuard},
};

use ipab_core_types::{Cid, RootId};
use rusqlite::{params, Connection, OpenFlags, OptionalExtension, Transaction};
use uuid::Uuid;

use crate::{
    blockstore::{cid_from_bytes, codec, verify_content_block, CODEC_RAW, MAX_BLOCK_BYTES},
    gc::Cycle,
    millis,
    unixfs::{
        proto::{decode_pb_node_strict, decode_unixfs_data_strict, UnixFsType},
        validate::validate_graph,
    },
    CidPresence, ContentStore, MissingTarget, RootRecord, StoreConfig, StoreError, HARD_MAX_ROOTS,
};

const SCHEMA: &str = "
    CREATE TABLE blocks (
        seq INTEGER PRIMARY KEY AUTOINCREMENT,
        cid TEXT UNIQUE NOT NULL,
        size INTEGER NOT NULL CHECK(size >= 0),
        state INTEGER NOT NULL CHECK(state IN (0,1))
    );
    CREATE TABLE links (
        parent TEXT NOT NULL REFERENCES blocks(cid) ON DELETE CASCADE,
        ordinal INTEGER NOT NULL,
        child TEXT NOT NULL,
        name TEXT,
        tsize TEXT,
        logical_size TEXT,
        PRIMARY KEY(parent, ordinal)
    );
    CREATE TABLE roots (
        root_id BLOB PRIMARY KEY NOT NULL CHECK(length(root_id) = 16),
        head_cid TEXT NOT NULL REFERENCES blocks(cid)
    );
    CREATE TABLE windows (
        kind INTEGER NOT NULL CHECK(kind IN (0,1)),
        cid TEXT NOT NULL,
        until_utc_ms INTEGER NOT NULL,
        PRIMARY KEY(kind,cid)
    );
    PRAGMA user_version=1;";

pub(crate) struct IndexedBlock {
    children: Vec<Cid>,
    pub(crate) size: u64,
    pub(crate) deleting: bool,
    // Root, read Pin, and in-flight write Pin contributions share a refcount.
    refs: usize,
    until: [u64; 2],
    barrier: u64,
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) enum Window {
    Staging = 0,
    Grace = 1,
}

impl Window {
    fn duration_ms(self, config: &StoreConfig) -> u64 {
        millis(match self {
            Self::Staging => config.staging_ttl,
            Self::Grace => config.old_head_grace,
        })
    }
}

pub(crate) struct Deadline {
    pub(crate) kind: Window,
    mono: u64,
    utc: i64,
}

impl Deadline {
    pub(crate) fn new(config: &StoreConfig, kind: Window) -> Self {
        let duration = kind.duration_ms(config);
        Self {
            kind,
            mono: config.clock.now_monotonic_millis().saturating_add(duration),
            utc: add_utc(config.clock.now_utc_millis(), duration),
        }
    }

    pub(crate) fn persist(&self, tx: &Transaction<'_>, root: &Cid) -> Result<(), StoreError> {
        tx.execute(
            "INSERT INTO windows VALUES (?1,?2,?3)
             ON CONFLICT(kind,cid) DO UPDATE SET until_utc_ms=max(windows.until_utc_ms,excluded.until_utc_ms)",
            params![self.kind as usize, root.as_str(), self.utc],
        )?;
        Ok(())
    }
}

fn add_utc(now: i64, duration: u64) -> i64 {
    (i128::from(now) + i128::from(duration)).min(i128::from(i64::MAX)) as i64
}

pub(crate) struct State {
    pub(crate) conn: Connection,
    pub(crate) blocks: HashMap<Cid, IndexedBlock>,
    pub(crate) bytes: u64,
    pub(crate) cycle: Option<Cycle>,
    pub(crate) epoch: u64,
    pub(crate) failed: bool,
    #[cfg(test)]
    pub(crate) barrier_calls: Option<Vec<HashSet<Cid>>>,
    windows: HashMap<(Window, Cid), u64>,
    expirations: BTreeSet<(u64, Window, Cid)>,
    verified: HashSet<Cid>,
    pending: HashSet<Cid>,
    reserved: u64,
}

pub(crate) struct StoreInner {
    pub(crate) config: StoreConfig,
    pub(crate) blocks_dir: PathBuf,
    state: Mutex<State>,
    installed: Condvar,
    #[cfg(test)]
    pub(crate) faults: crate::tests::Faults,
    _directory_lock: File,
}

fn failure(message: impl Into<String>) -> StoreError {
    StoreError::StorageFailure(message.into())
}

fn path_io(path: &Path, e: io::Error) -> StoreError {
    failure(format!("{}: {e}", path.display()))
}

fn missing(cid: &Cid) -> StoreError {
    StoreError::NotFound(MissingTarget::Block(cid.clone()))
}

fn parse_cid(text: &str) -> Result<Cid, StoreError> {
    Cid::parse(text).map_err(|e| failure(format!("invalid stored CID: {e}")))
}

#[cfg(windows)]
fn is_alias(meta: &fs::Metadata) -> bool {
    use std::os::windows::fs::MetadataExt;
    meta.file_attributes() & 0x400 != 0 // FILE_ATTRIBUTE_REPARSE_POINT
}

#[cfg(not(windows))]
fn is_alias(meta: &fs::Metadata) -> bool {
    meta.file_type().is_symlink()
}

fn check_internal(path: &Path, directory: bool) -> Result<bool, StoreError> {
    match fs::symlink_metadata(path) {
        Ok(meta)
            if !is_alias(&meta)
                && (if directory {
                    meta.is_dir()
                } else {
                    meta.is_file()
                }) =>
        {
            Ok(true)
        }
        Ok(_) => Err(failure(format!("invalid store entry: {}", path.display()))),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(path_io(path, e)),
    }
}

fn open_lock(dir: &Path) -> Result<File, StoreError> {
    let path = dir.join("store.lock");
    check_internal(&path, false)?;
    let mut options = OpenOptions::new();
    options.read(true).write(true).create(true).truncate(false);
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        options.share_mode(0);
        options.open(&path).map_err(|e| {
            if matches!(e.raw_os_error(), Some(32 | 33)) {
                StoreError::AlreadyOpen(dir.to_owned())
            } else {
                path_io(&path, e)
            }
        })
    }
    #[cfg(not(windows))]
    {
        let lock = options.open(&path).map_err(|e| path_io(&path, e))?;
        fs2::FileExt::try_lock_exclusive(&lock).map_err(|e| {
            if e.kind() == io::ErrorKind::WouldBlock {
                StoreError::AlreadyOpen(dir.to_owned())
            } else {
                path_io(&path, e)
            }
        })?;
        Ok(lock)
    }
}

fn open_index(dir: &Path, blocks_dir: &Path) -> Result<Connection, StoreError> {
    let path = dir.join("store.sqlite3");
    let exists = check_internal(&path, false)?;
    let mut sidecar_exists = false;
    for name in [
        "store.sqlite3-journal",
        "store.sqlite3-wal",
        "store.sqlite3-shm",
    ] {
        sidecar_exists |= check_internal(&dir.join(name), false)?;
    }
    let can_initialize = || -> Result<bool, StoreError> {
        let first = fs::read_dir(blocks_dir)
            .and_then(|mut entries| entries.next().transpose())
            .map_err(|e| path_io(blocks_dir, e))?;
        Ok(!sidecar_exists && first.is_none())
    };
    let unavailable =
        || failure("missing or uninitialized SQLite index alongside existing store data");
    let empty = !exists || fs::metadata(&path).map_err(|e| path_io(&path, e))?.len() == 0;
    if empty && !can_initialize()? {
        return Err(unavailable());
    }
    let mut conn = if exists {
        Connection::open_with_flags(&path, OpenFlags::SQLITE_OPEN_READ_WRITE)?
    } else {
        Connection::open(&path)?
    };
    conn.execute_batch("PRAGMA foreign_keys=ON; PRAGMA synchronous=EXTRA;")?;
    match conn.query_row("PRAGMA user_version", [], |row| row.get::<_, u32>(0))? {
        0 if can_initialize()? => {
            let tx = conn.transaction()?;
            tx.execute_batch(SCHEMA)?;
            tx.commit()?;
        }
        0 => return Err(unavailable()),
        1 => {}
        version => return Err(failure(format!("unsupported schema version {version}"))),
    }
    Ok(conn)
}

impl ContentStore {
    pub fn open(mut config: StoreConfig) -> Result<Self, StoreError> {
        fs::create_dir_all(&config.data_dir).map_err(|e| path_io(&config.data_dir, e))?;
        config.data_dir = config
            .data_dir
            .canonicalize()
            .map_err(|e| path_io(&config.data_dir, e))?;
        config.max_roots = config.max_roots.min(HARD_MAX_ROOTS);
        let lock = open_lock(&config.data_dir)?;
        let blocks_dir = config.data_dir.join("blocks");
        if !check_internal(&blocks_dir, true)? {
            fs::create_dir(&blocks_dir).map_err(|e| path_io(&blocks_dir, e))?;
            sync_directory(&config.data_dir)?;
        }
        let conn = open_index(&config.data_dir, &blocks_dir)?;
        let mut state = State {
            conn,
            blocks: HashMap::new(),
            bytes: 0,
            cycle: None,
            epoch: 0,
            failed: false,
            #[cfg(test)]
            barrier_calls: None,
            windows: HashMap::new(),
            expirations: BTreeSet::new(),
            verified: HashSet::new(),
            pending: HashSet::new(),
            reserved: 0,
        };
        state.recover(&blocks_dir, &config)?;
        Ok(Self {
            inner: Arc::new(StoreInner {
                config,
                blocks_dir,
                state: Mutex::new(state),
                installed: Condvar::new(),
                #[cfg(test)]
                faults: crate::tests::Faults::default(),
                _directory_lock: lock,
            }),
        })
    }

    pub fn probe(&self, cids: &[Cid]) -> Result<Vec<CidPresence>, StoreError> {
        let state = self.inner.lock()?;
        cids.iter()
            .map(|cid| {
                let present = if state.ready(cid) {
                    check_internal(&self.inner.blocks_dir.join(cid.as_str()), false)?
                } else {
                    false
                };
                Ok(CidPresence {
                    cid: cid.clone(),
                    present,
                })
            })
            .collect()
    }

    pub fn is_under_storage_pressure(&self) -> Result<bool, StoreError> {
        let state = self.inner.lock()?;
        Ok(state.bytes + state.reserved >= self.inner.config.block_budget_bytes)
    }
}

impl StoreInner {
    pub(crate) fn lock(&self) -> Result<MutexGuard<'_, State>, StoreError> {
        Self::checked(
            self.state
                .lock()
                .map_err(|_| failure("publication gate poisoned"))?,
        )
    }

    fn wait_for_install<'a>(
        &self,
        state: MutexGuard<'a, State>,
    ) -> Result<MutexGuard<'a, State>, StoreError> {
        Self::checked(
            self.installed
                .wait(state)
                .map_err(|_| failure("publication gate poisoned"))?,
        )
    }

    pub(crate) fn lock_for_edit(&self) -> Result<MutexGuard<'_, State>, StoreError> {
        let mut state = self.lock()?;
        // An edit may generate any directory CID, including one being
        // installed by an importer. Wait outside the gate before editing.
        while !state.pending.is_empty() {
            state = self.wait_for_install(state)?;
        }
        Ok(state)
    }

    pub(crate) fn install_streamed(
        &self,
        cid: &Cid,
        bytes: &[u8],
        mut protect: impl FnMut(&mut State, &[Cid]) -> Result<(), StoreError>,
    ) -> Result<(), StoreError> {
        let index = BlockIndex::new(cid, bytes)?;
        let mut state = self.lock()?;
        while state.pending.contains(cid) {
            state = self.wait_for_install(state)?;
        }
        if state.ready(cid) {
            self.read(cid)?;
            return protect(&mut state, std::slice::from_ref(cid));
        }
        state.admit(self, cid, index.size)?;
        let children: Vec<_> = index.links.iter().map(|link| link.child.clone()).collect();
        protect(&mut state, &children)?;
        state.pending.insert(cid.clone());
        state.reserved += index.size;
        drop(state);
        let temp = self.prepare_streamed(bytes);
        self.finish_streamed(cid, index, temp, protect)
    }

    fn prepare_streamed(&self, bytes: &[u8]) -> Result<PathBuf, (StoreError, bool)> {
        #[cfg(test)]
        self.faults.block_reserved().map_err(|e| (e, false))?;
        Self::write_temp(&self.blocks_dir, bytes)
    }

    fn finish_streamed(
        &self,
        cid: &Cid,
        index: BlockIndex,
        temp: Result<PathBuf, (StoreError, bool)>,
        mut protect: impl FnMut(&mut State, &[Cid]) -> Result<(), StoreError>,
    ) -> Result<(), StoreError> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| failure("publication gate poisoned"))?;
        state.pending.remove(cid);
        state.reserved -= index.size;
        self.installed.notify_all();
        let temp = match temp {
            Ok(path) => path,
            Err((error, cleanup_failed)) => {
                state.failed |= cleanup_failed;
                return Err(error);
            }
        };
        let mut state = Self::checked(state)?;
        state.publish_block(self, cid, index, &temp)?;
        protect(&mut state, std::slice::from_ref(cid))
    }

    fn checked(state: MutexGuard<'_, State>) -> Result<MutexGuard<'_, State>, StoreError> {
        if state.failed {
            return Err(failure(
                "publication outcome uncertain; close and reopen the store",
            ));
        }
        Ok(state)
    }

    fn write_temp(dir: &Path, bytes: &[u8]) -> Result<PathBuf, (StoreError, bool)> {
        let path = dir.join(format!(".tmp-{}", Uuid::new_v4()));
        let mut file = OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&path)
            .map_err(|e| (path_io(&path, e), false))?;
        let result = file.write_all(bytes).and_then(|()| file.sync_all());
        drop(file);
        if let Err(error) = result {
            if let Err(cleanup) = fs::remove_file(&path) {
                return Err((
                    failure(format!(
                        "{}: write failed: {error}; cleanup failed: {cleanup}",
                        path.display()
                    )),
                    true,
                ));
            }
            return Err((path_io(&path, error), false));
        }
        Ok(path)
    }

    pub(crate) fn unpin(&self, cids: &HashSet<Cid>) {
        // Preserve cleanup even if a transaction failed and closed the gate to callers.
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.release(cids);
    }

    pub(crate) fn read(&self, cid: &Cid) -> Result<Vec<u8>, StoreError> {
        read_block(&self.blocks_dir, cid)
    }
}

fn read_block(dir: &Path, cid: &Cid) -> Result<Vec<u8>, StoreError> {
    let bytes = load_block(dir, cid)?;
    verify_content_block(cid, &bytes)?;
    Ok(bytes)
}

fn load_block(dir: &Path, cid: &Cid) -> Result<Vec<u8>, StoreError> {
    let path = dir.join(cid.as_str());
    if !check_internal(&path, false)? {
        return Err(missing(cid));
    }
    let mut bytes = Vec::new();
    File::open(&path)
        .and_then(|f| f.take(MAX_BLOCK_BYTES as u64 + 1).read_to_end(&mut bytes))
        .map_err(|e| path_io(&path, e))?;
    Ok(bytes)
}

pub(crate) fn sync_directory(path: &Path) -> Result<(), StoreError> {
    #[cfg(not(windows))]
    File::open(path)
        .and_then(|f| f.sync_all())
        .map_err(|e| path_io(path, e))?;
    // On Windows installation uses the write-through rename primitive.
    #[cfg(windows)]
    let _ = path;
    Ok(())
}

impl State {
    fn recover(&mut self, dir: &Path, config: &StoreConfig) -> Result<(), StoreError> {
        let rows = {
            let mut stmt = self.conn.prepare("SELECT cid,size,state FROM blocks")?;
            let rows = stmt.query_map([], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, u64>(1)?,
                    r.get::<_, bool>(2)?,
                ))
            })?;
            rows.collect::<Result<Vec<_>, _>>()?
        };
        for (text, size, deleting) in rows {
            let cid = parse_cid(&text)?;
            let children = if deleting {
                Vec::new()
            } else {
                let bytes = read_block(dir, &cid)?;
                if bytes.len() as u64 != size {
                    return Err(failure(format!("incorrect indexed size of {cid}")));
                }
                let children = block_children(&cid, &bytes)?;
                let mut stmt = self
                    .conn
                    .prepare("SELECT child FROM links WHERE parent=?1 ORDER BY ordinal")?;
                let indexed = stmt
                    .query_map([cid.as_str()], |r| r.get::<_, String>(0))?
                    .collect::<Result<Vec<_>, _>>()?;
                if children
                    .iter()
                    .map(Cid::as_str)
                    .ne(indexed.iter().map(String::as_str))
                {
                    return Err(failure(format!("incorrect indexed links of {cid}")));
                }
                children
            };
            self.bytes = self
                .bytes
                .checked_add(size)
                .ok_or_else(|| failure("block bytes overflow"))?;
            self.blocks.insert(
                cid,
                IndexedBlock {
                    children,
                    size,
                    deleting,
                    refs: 0,
                    until: [0; 2],
                    barrier: 0,
                },
            );
        }
        let roots = self.roots()?;
        for root in roots {
            let closure = self.verify(dir, &root.head_cid, None)?.0;
            self.retain(&closure);
            self.mark_verified(&root.head_cid);
        }
        let windows = {
            let mut stmt = self
                .conn
                .prepare("SELECT kind,cid,until_utc_ms FROM windows")?;
            let rows = stmt.query_map([], |r| {
                Ok((
                    r.get::<_, bool>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, i64>(2)?,
                ))
            })?;
            rows.collect::<Result<Vec<_>, _>>()?
        };
        let now_utc = config.clock.now_utc_millis();
        let now_mono = config.clock.now_monotonic_millis();
        let mut recovered = Vec::new();
        for (grace, text, utc) in windows {
            let kind = if grace {
                Window::Grace
            } else {
                Window::Staging
            };
            let remaining = (i128::from(utc) - i128::from(now_utc))
                .clamp(0, i128::from(kind.duration_ms(config))) as u64;
            let cid = parse_cid(&text)?;
            if remaining > 0 {
                let closure = self.verify(dir, &cid, None)?.0;
                let deadline = Deadline {
                    kind,
                    mono: now_mono.saturating_add(remaining),
                    utc: add_utc(now_utc, remaining),
                };
                self.install_window(&cid, &deadline, &closure);
                self.mark_verified(&cid);
                recovered.push((cid, deadline));
            }
        }
        let tx = self.conn.transaction()?;
        tx.execute("DELETE FROM windows", [])?;
        for (cid, deadline) in recovered {
            deadline.persist(&tx, &cid)?;
        }
        tx.commit()?;

        for entry in fs::read_dir(dir).map_err(|e| path_io(dir, e))? {
            let entry = entry.map_err(|e| path_io(dir, e))?;
            let path = entry.path();
            let name = entry.file_name();
            if !check_internal(&path, false)? {
                return Err(failure(format!(
                    "store entry disappeared: {}",
                    path.display()
                )));
            }
            let name = name
                .to_str()
                .ok_or_else(|| failure("non-UTF-8 block filename"))?;
            if let Some(id) = name.strip_prefix(".tmp-") {
                Uuid::parse_str(id).map_err(|e| failure(format!("unknown file {name}: {e}")))?;
                fs::remove_file(&path).map_err(|e| path_io(&path, e))?;
            } else {
                let cid = parse_cid(name)?;
                if !self.blocks.contains_key(&cid) {
                    fs::remove_file(&path).map_err(|e| path_io(&path, e))?;
                }
            }
        }
        sync_directory(dir)?;
        let tombstones: Vec<_> = self
            .blocks
            .iter()
            .filter(|(_, b)| b.deleting)
            .map(|(cid, _)| cid.clone())
            .collect();
        for cid in tombstones {
            self.reclaim(dir, &cid)?;
        }
        Ok(())
    }

    pub(crate) fn ready(&self, cid: &Cid) -> bool {
        self.blocks.get(cid).is_some_and(|b| !b.deleting)
    }

    pub(crate) fn is_verified(&self, cid: &Cid) -> bool {
        self.verified.contains(cid)
    }

    pub(crate) fn mark_verified(&mut self, cid: &Cid) {
        self.verified.insert(cid.clone());
    }

    pub(crate) fn verify(
        &self,
        dir: &Path,
        root: &Cid,
        archive: Option<&HashSet<Cid>>,
    ) -> Result<(HashSet<Cid>, u64), StoreError> {
        let mut seen = HashSet::new();
        let tsize = validate_graph(root, |cid| {
            if archive.is_some_and(|set| !set.contains(cid)) || !self.ready(cid) {
                return Ok(None);
            }
            seen.insert(cid.clone());
            load_block(dir, cid).map(Some)
        })?;
        Ok((seen, tsize))
    }

    pub(crate) fn closure(&self, roots: &[Cid], partial: bool) -> Result<HashSet<Cid>, StoreError> {
        let mut seen = HashSet::new();
        let mut missing = Vec::new();
        let mut pending: Vec<_> = roots.iter().collect();
        while let Some(cid) = pending.pop() {
            if seen.insert(cid.clone()) {
                if let Some(block) = self.blocks.get(cid).filter(|b| !b.deleting) {
                    pending.extend(&block.children);
                } else {
                    missing.push(cid.clone());
                }
            }
        }
        if !partial && !missing.is_empty() {
            missing.sort();
            return Err(StoreError::IncompleteGraph {
                missing_cids: missing,
            });
        }
        for cid in missing {
            seen.remove(&cid);
        }
        Ok(seen)
    }

    pub(crate) fn retain(&mut self, cids: &HashSet<Cid>) {
        for cid in cids {
            self.blocks
                .get_mut(cid)
                .expect("retained indexed block")
                .refs += 1;
        }
    }

    pub(crate) fn release(&mut self, cids: &HashSet<Cid>) {
        for cid in cids {
            self.blocks
                .get_mut(cid)
                .expect("referenced block cannot be deleted")
                .refs -= 1;
        }
    }

    pub(crate) fn barrier(&mut self, cids: &HashSet<Cid>) {
        if let Some(cycle) = self.cycle {
            #[cfg(test)]
            if let Some(calls) = &mut self.barrier_calls {
                calls.push(cids.clone());
            }
            for cid in cids {
                self.blocks
                    .get_mut(cid)
                    .expect("indexed barrier block")
                    .barrier = cycle.epoch;
            }
        }
    }

    pub(crate) fn install_window(&mut self, root: &Cid, deadline: &Deadline, cids: &HashSet<Cid>) {
        let stored = self
            .windows
            .entry((deadline.kind, root.clone()))
            .or_insert(0);
        self.expirations
            .remove(&(*stored, deadline.kind, root.clone()));
        *stored = (*stored).max(deadline.mono);
        self.expirations
            .insert((*stored, deadline.kind, root.clone()));
        for cid in cids {
            let until = &mut self
                .blocks
                .get_mut(cid)
                .expect("indexed protected block")
                .until[deadline.kind as usize];
            *until = (*until).max(*stored);
        }
    }

    pub(crate) fn expire_windows(&mut self, now: u64, limit: usize) -> Result<usize, StoreError> {
        let expired = self
            .expirations
            .iter()
            .take_while(|(mono, _, _)| *mono <= now)
            .take(limit)
            .cloned()
            .collect::<Vec<_>>();
        if expired.is_empty() {
            return Ok(0);
        }
        let tx = self.conn.transaction()?;
        for (_, kind, cid) in &expired {
            tx.execute(
                "DELETE FROM windows WHERE kind=?1 AND cid=?2",
                params![*kind as usize, cid.as_str()],
            )?;
        }
        if let Err(error) = tx.commit() {
            self.failed = true;
            return Err(error.into());
        }
        let count = expired.len();
        for (_, kind, cid) in expired {
            self.expirations.pop_first();
            self.windows.remove(&(kind, cid));
        }
        Ok(count)
    }

    pub(crate) fn live(&self, cid: &Cid, now: u64, epoch: u64) -> bool {
        let block = &self.blocks[cid];
        block.refs != 0
            || block.until.iter().any(|deadline| now < *deadline)
            || block.barrier == epoch
    }

    #[cfg(test)]
    pub(crate) fn barrier_epoch(&self, cid: &Cid) -> u64 {
        self.blocks[cid].barrier
    }

    pub(crate) fn root(&self, root_id: RootId) -> Result<RootRecord, StoreError> {
        let text: String = self
            .conn
            .query_row(
                "SELECT head_cid FROM roots WHERE root_id=?1",
                [root_id.0.as_bytes()],
                |row| row.get(0),
            )
            .optional()?
            .ok_or(StoreError::NotFound(MissingTarget::Root(root_id)))?;
        Ok(RootRecord {
            root_id,
            head_cid: parse_cid(&text)?,
        })
    }

    pub(crate) fn roots(&self) -> Result<Vec<RootRecord>, StoreError> {
        let mut stmt = self
            .conn
            .prepare("SELECT root_id,head_cid FROM roots ORDER BY root_id LIMIT ?1")?;
        let mut rows = stmt.query([HARD_MAX_ROOTS + 1])?;
        let mut result = Vec::new();
        while let Some(row) = rows.next()? {
            let bytes: Vec<u8> = row.get(0)?;
            let text: String = row.get(1)?;
            let id = Uuid::from_slice(&bytes)
                .map_err(|e| failure(format!("invalid stored UUID: {e}")))?;
            result.push(RootRecord {
                root_id: RootId(id),
                head_cid: parse_cid(&text)?,
            });
        }
        if result.len() > HARD_MAX_ROOTS {
            return Err(failure("root table exceeds hard limit"));
        }
        Ok(result)
    }

    pub(crate) fn install(
        &mut self,
        store: &StoreInner,
        cid: &Cid,
        bytes: &[u8],
    ) -> Result<(), StoreError> {
        let index = BlockIndex::new(cid, bytes)?;
        if self.ready(cid) {
            store.read(cid)?;
            return Ok(());
        }
        debug_assert!(self.pending.is_empty());
        self.admit(store, cid, index.size)?;
        let temp = match StoreInner::write_temp(&store.blocks_dir, bytes) {
            Ok(path) => path,
            Err((error, cleanup_failed)) => {
                self.failed |= cleanup_failed;
                return Err(error);
            }
        };
        self.publish_block(store, cid, index, &temp)
    }

    fn admit(&mut self, store: &StoreInner, cid: &Cid, size: u64) -> Result<(), StoreError> {
        if self.blocks.contains_key(cid) {
            self.reclaim(&store.blocks_dir, cid)?;
        }
        let total = self
            .bytes
            .checked_add(self.reserved)
            .ok_or(StoreError::StorageFull)?
            .checked_add(size)
            .ok_or(StoreError::StorageFull)?;
        if total > store.config.block_budget_bytes {
            return Err(StoreError::StorageFull);
        }
        Ok(())
    }

    fn publish_block(
        &mut self,
        store: &StoreInner,
        cid: &Cid,
        index: BlockIndex,
        temp: &Path,
    ) -> Result<(), StoreError> {
        let BlockIndex { size, links } = index;
        let path = store.blocks_dir.join(cid.as_str());
        let result = (|| {
            #[cfg(windows)]
            atomicwrites::move_atomic(temp, &path).map_err(|e| path_io(&path, e))?;
            #[cfg(not(windows))]
            fs::rename(temp, &path).map_err(|e| path_io(&path, e))?;
            sync_directory(&store.blocks_dir)
        })();
        if let Err(error) = result {
            // A filesystem error may have occurred after installation. Reopen
            // to reconcile disk and index before accepting any more writes.
            self.failed = true;
            return Err(error);
        }
        #[cfg(test)]
        if store.faults.take_after_install() {
            self.failed = true;
            return Err(failure("injected interruption after block installation"));
        }
        let indexed = (|| -> Result<(), rusqlite::Error> {
            let tx = self.conn.transaction()?;
            tx.execute(
                "INSERT INTO blocks(cid,size,state) VALUES (?1,?2,0)",
                params![cid.as_str(), size],
            )?;
            for (index, link) in links.iter().enumerate() {
                tx.execute(
                    "INSERT INTO links VALUES (?1,?2,?3,?4,?5,?6)",
                    params![
                        cid.as_str(),
                        index,
                        link.child.as_str(),
                        link.name,
                        link.tsize.map(|v| v.to_string()),
                        link.logical_size.map(|v| v.to_string())
                    ],
                )?;
            }
            tx.commit()
        })();
        if let Err(e) = indexed {
            self.failed = true;
            return Err(e.into());
        }
        self.bytes += size;
        self.blocks.insert(
            cid.clone(),
            IndexedBlock {
                children: links.into_iter().map(|link| link.child).collect(),
                size,
                deleting: false,
                refs: 0,
                until: [0; 2],
                barrier: 0,
            },
        );
        Ok(())
    }

    pub(crate) fn reclaim(&mut self, dir: &Path, cid: &Cid) -> Result<u64, StoreError> {
        let size = self.blocks[cid].size;
        let path = dir.join(cid.as_str());
        if check_internal(&path, false)? {
            fs::remove_file(&path).map_err(|e| path_io(&path, e))?;
        }
        sync_directory(dir)?;
        if let Err(e) = self.conn.execute(
            "DELETE FROM blocks WHERE cid=?1 AND state=1",
            [cid.as_str()],
        ) {
            self.failed = true;
            return Err(e.into());
        }
        self.blocks.remove(cid);
        self.verified.remove(cid);
        self.bytes -= size;
        Ok(size)
    }
}

struct IndexedLink {
    child: Cid,
    name: Option<String>,
    tsize: Option<u64>,
    logical_size: Option<u64>,
}

struct BlockIndex {
    size: u64,
    links: Vec<IndexedLink>,
}

impl BlockIndex {
    fn new(cid: &Cid, bytes: &[u8]) -> Result<Self, StoreError> {
        verify_content_block(cid, bytes)?;
        let links = if codec(cid) == CODEC_RAW {
            Vec::new()
        } else {
            let pb = decode_pb_node_strict(bytes)?;
            let data = decode_unixfs_data_strict(
                pb.data
                    .as_deref()
                    .ok_or_else(|| StoreError::invalid_graph("missing UnixFS data"))?,
            )?;
            pb.links
                .into_iter()
                .enumerate()
                .map(|(i, link)| {
                    Ok(IndexedLink {
                        child: cid_from_bytes(&link.hash)?,
                        name: link.name,
                        tsize: link.tsize,
                        logical_size: (data.data_type == UnixFsType::File)
                            .then(|| data.blocksizes.get(i).copied())
                            .flatten(),
                    })
                })
                .collect::<Result<_, StoreError>>()?
        };
        Ok(Self {
            size: bytes.len() as u64,
            links,
        })
    }
}

fn block_children(cid: &Cid, bytes: &[u8]) -> Result<Vec<Cid>, StoreError> {
    if codec(cid) == CODEC_RAW {
        return Ok(Vec::new());
    }
    decode_pb_node_strict(bytes)?
        .links
        .iter()
        .map(|link| cid_from_bytes(&link.hash))
        .collect()
}
