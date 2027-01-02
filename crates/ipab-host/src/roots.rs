use crate::{now_ms, utc, Connection, Error, Host, Result, Snapshot, MAX_INTEGER};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use ipab_core_store::{
    Captured, CarImportReceipt, CommitOutcome, CommitRequest, ContentStore, DirListOptions,
    FileUploadReceipt, GcOptions, GcReport, MissingTarget, PreparedUpload, StoreError,
};
use ipab_core_types::{
    Change, Cid, ContentPath, DirEntry, NodeInfo, NodeKind, RootId, Target, Time, WriteCondition,
};
use rusqlite::{params, Connection as Db};
use serde::{Deserialize, Serialize};
use std::{
    collections::{HashMap, HashSet},
    num::NonZeroUsize,
    sync::{Arc, Mutex},
    time::Duration,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[repr(usize)]
pub enum RootName {
    Shared,
    Local,
    Applications,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum HostTarget {
    Root { root: RootName, path: ContentPath },
    Cid { cid: Cid, path: ContentPath },
}

impl HostTarget {
    pub fn cid(cid: Cid) -> Self {
        Self::Cid {
            cid,
            path: ContentPath::root(),
        }
    }

    pub fn root(root: RootName, path: &str) -> Result<Self> {
        Ok(Self::Root {
            root,
            path: ContentPath::parse(path).map_err(|_| Error::Invalid("path"))?,
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WritableRoot {
    Shared,
    Local,
}

impl From<WritableRoot> for RootName {
    fn from(value: WritableRoot) -> Self {
        match value {
            WritableRoot::Shared => Self::Shared,
            WritableRoot::Local => Self::Local,
        }
    }
}

pub(crate) struct Roots {
    pub ids: [RootId; 3],
    gates: [Mutex<()>; 3],
    leases: Arc<Mutex<HashMap<RootId, Lease>>>,
    quarantine: Vec<RootId>,
    #[cfg(test)]
    write_test: WriteTest,
}

#[cfg(test)]
#[derive(Default)]
struct WriteTest {
    before_app_gate: crate::instances::TestPause,
    with_both_gates: crate::instances::TestPause,
}

impl Roots {
    pub fn id(&self, root: RootName) -> RootId {
        self.ids[root as usize]
    }

    pub fn lock(&self, root: RootName) -> Result<std::sync::MutexGuard<'_, ()>> {
        self.gates[root as usize].lock().map_err(|_| Error::Io)
    }

    fn target(&self, target: &HostTarget) -> Target {
        match target {
            HostTarget::Root { root, path } => Target::Root {
                root_id: self.id(*root),
                path: path.clone(),
            },
            HostTarget::Cid { cid, path } => Target::Cid {
                cid: cid.clone(),
                path: path.clone(),
            },
        }
    }
}

pub(crate) fn recover(store: &ContentStore, db: &mut Db) -> Result<(Roots, bool)> {
    let actual: HashSet<_> = store.list_roots()?.into_iter().map(|r| r.root_id).collect();
    let ready: bool = db.query_row("SELECT ready FROM root_init WHERE singleton=1", [], |r| {
        r.get(0)
    })?;
    let mut ids = [None; 3];
    let mut known = HashSet::new();
    let mut quarantine = Vec::new();
    let mut leases = HashMap::new();
    {
        let mut stmt =
            db.prepare("SELECT id, role, kind, expires_at, epoch, phase FROM root_map")?;
        let mut rows = stmt.query([])?;
        while let Some(row) = rows.next()? {
            let id = RootId::parse(&row.get::<_, String>(0)?).map_err(|_| Error::Io)?;
            known.insert(id);
            match (
                row.get::<_, String>(2)?.as_str(),
                row.get::<_, String>(5)?.as_str(),
            ) {
                ("business", "live") => {
                    let slot = ids.get_mut(row.get::<_, usize>(1)?).ok_or(Error::Io)?;
                    if !actual.contains(&id) || slot.replace(id).is_some() {
                        return Err(Error::Io);
                    }
                }
                ("lease", phase @ ("live" | "retiring")) => {
                    let retiring = phase == "retiring";
                    if !retiring && !actual.contains(&id) {
                        return Err(Error::Io);
                    }
                    leases.insert(
                        id,
                        Lease {
                            deadline: row.get(3)?,
                            epoch: row.get(4)?,
                            retiring,
                            users: 0,
                        },
                    );
                }
                ("quarantine", "live") => {
                    if actual.contains(&id) {
                        quarantine.push(id);
                    }
                }
                _ => return Err(Error::Io),
            }
        }
    }
    for id in actual.difference(&known) {
        db.execute(
            "INSERT INTO root_map (id,kind,phase) VALUES (?1,'quarantine','live')",
            [id.to_string()],
        )?;
        quarantine.push(*id);
    }
    for (role, id) in ids.iter_mut().enumerate() {
        if id.is_none() {
            if ready {
                return Err(Error::Io);
            }
            let (root, _) = store.create_root(None)?;
            db.execute(
                "INSERT INTO root_map (id,role,kind,phase) VALUES (?1,?2,'business','live')",
                params![root.root_id.to_string(), role],
            )?;
            *id = Some(root.root_id);
        }
    }
    for (id, lease) in &mut leases {
        if lease.retiring || lease.deadline <= now_ms()? {
            retire(store, db, *id, lease)?;
        }
    }
    leases.retain(|_, lease| !lease.retiring);
    quarantine.sort_unstable();
    let [Some(shared), Some(local), Some(applications)] = ids else {
        return Err(Error::Io);
    };
    Ok((
        Roots {
            ids: [shared, local, applications],
            gates: Default::default(),
            leases: Arc::new(Mutex::new(leases)),
            quarantine,
            #[cfg(test)]
            write_test: WriteTest::default(),
        },
        ready,
    ))
}

fn retire(store: &ContentStore, db: &Db, id: RootId, lease: &mut Lease) -> Result<()> {
    if !lease.retiring {
        if db.execute("UPDATE root_map SET phase='retiring' WHERE id=?1 AND epoch=?2 AND kind='lease' AND phase='live'",
            params![id.to_string(), lease.epoch])? != 1 {
            return Err(Error::Io);
        }
        lease.retiring = true;
    }
    match store.delete_root(id) {
        Ok(_) | Err(StoreError::NotFound(MissingTarget::Root(_))) => {}
        Err(e) => return Err(e.into()),
    }
    db.execute(
        "DELETE FROM root_map WHERE id=?1 AND kind='lease' AND phase='retiring'",
        [id.to_string()],
    )?;
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct LeaseId(RootId);

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LeaseReceipt {
    pub id: LeaseId,
    pub epoch: u64,
    pub expires_at: Time,
}

struct Lease {
    deadline: i64,
    epoch: u64,
    retiring: bool,
    users: usize,
}

pub struct LeaseBorrow {
    leases: Arc<Mutex<HashMap<RootId, Lease>>>,
    id: RootId,
    captured: Captured,
}

impl LeaseBorrow {
    pub fn captured(&self) -> &Captured {
        &self.captured
    }
}

impl Drop for LeaseBorrow {
    fn drop(&mut self) {
        if let Some(lease) = self.leases.lock().expect("lease gate").get_mut(&self.id) {
            lease.users -= 1;
        }
    }
}

fn deadline(ttl: Duration) -> Result<i64> {
    if ttl.is_zero() {
        return Err(Error::Invalid("lease duration"));
    }
    now_ms()?
        .checked_add(
            i64::try_from(ttl.as_millis())
                .map_err(|_| Error::Limit)?
                .max(1),
        )
        .ok_or(Error::Limit)
}

#[derive(Clone, Debug)]
pub struct Uploaded {
    pub cid: Cid,
    pub size_bytes: u64,
    pub staging_expires_at: Time,
}

pub enum PreparedTransfer {
    File(PreparedUpload<FileUploadReceipt>),
    Car(PreparedUpload<CarImportReceipt>),
}

#[derive(Clone, Debug)]
pub struct DirectoryPage {
    pub origin_cid: Cid,
    pub entries: Vec<DirEntry>,
    pub next_page_cursor: Option<String>,
}

impl Host {
    pub fn capture(&self, target: &HostTarget) -> Result<Captured> {
        Ok(self.0.store.capture(&self.0.roots.target(target))?)
    }

    pub fn stat(&self, target: &HostTarget) -> Result<Snapshot<NodeInfo>> {
        self.0
            .events
            .snapshot(|| Ok(self.capture(target)?.inspect()?))
    }

    pub fn list_directory(
        &self,
        target: &HostTarget,
        page_size: Option<usize>,
        page_cursor: Option<&str>,
    ) -> Result<Snapshot<DirectoryPage>> {
        self.list_directory_with_budget(target, page_size, page_cursor, |_, _| {
            Ok(crate::PageBudget::default())
        })
    }

    pub fn list_directory_with_budget(
        &self,
        target: &HostTarget,
        page_size: Option<usize>,
        page_cursor: Option<&str>,
        budget: impl FnOnce(u64, &Cid) -> Result<crate::PageBudget>,
    ) -> Result<Snapshot<DirectoryPage>> {
        let size = crate::page_size(page_size)?;
        self.0.events.snapshot_at(|cursor| {
            let captured = self.capture(target)?;
            let query = match target {
                HostTarget::Root { root, path } => format!("root:{root:?}:{path}"),
                HostTarget::Cid { cid, path } => format!("cid:{cid}:{path}"),
            };
            let origin = captured.origin_cid();
            let key = format!("{query}:{origin}");
            let offset = page_offset(&key, page_cursor)?;
            let page = captured.list(DirListOptions {
                offset,
                limit: NonZeroUsize::new(size).ok_or(Error::Limit)?,
            })?;
            if page_cursor.is_some() && page.entries.is_empty() {
                return Err(Error::InvalidPageCursor);
            }
            let total = offset
                .checked_add(page.entries.len())
                .and_then(|n| n.checked_add(usize::from(page.next_offset.is_some())))
                .ok_or(Error::Limit)?;
            let page = crate::page_prefix(
                &key,
                offset,
                total,
                page.entries,
                budget(cursor, origin)?,
                |entry| {
                    let kind = match entry.kind {
                        NodeKind::Directory => "directory",
                        NodeKind::Bundle => "bundle",
                        NodeKind::File => "file",
                    };
                    let mut shape =
                        serde_json::json!({"name":entry.name,"cid":entry.cid.as_str(),"kind":kind});
                    if let Some(bytes) = entry.size_bytes {
                        shape["sizeBytes"] = bytes.into();
                    }
                    crate::encoded_size(&shape)
                },
            )?;
            Ok(DirectoryPage {
                origin_cid: origin.clone(),
                entries: page.entries,
                next_page_cursor: page.next_page_cursor,
            })
        })
    }

    pub async fn write(
        &self,
        connection: Connection,
        root: WritableRoot,
        expected: Option<Cid>,
        changes: Vec<Change>,
    ) -> Result<CommitOutcome> {
        let host = self.clone();
        crate::blocking(move || {
            host.write_sync(connection, root.into(), expected.as_ref(), &changes, None)
        })
        .await
    }

    /// Wait for the changed Root's exact published event outside the commit gates.
    pub async fn write_with_cursor(
        &self,
        connection: Connection,
        root: WritableRoot,
        expected: Option<Cid>,
        changes: Vec<Change>,
    ) -> Result<Snapshot<CommitOutcome>> {
        let (_, epoch) = self.0.events.sample()?;
        let (cursor, receipt) = tokio::sync::oneshot::channel();
        let host = self.clone();
        let value = crate::blocking(move || {
            host.write_sync(
                connection,
                root.into(),
                expected.as_ref(),
                &changes,
                Some(crate::events::PublicationReceipt { epoch, cursor }),
            )
        })
        .await?;
        let cursor = match value.event_token() {
            Some(_) => self.0.events.await_publication(epoch, receipt).await?,
            None => {
                let (cursor, current_epoch) = self.0.events.sample()?;
                if epoch != current_epoch {
                    return Err(Error::Io);
                }
                cursor
            }
        };
        Ok(Snapshot { cursor, value })
    }

    fn write_sync(
        &self,
        connection: Connection,
        root: RootName,
        expected: Option<&Cid>,
        changes: &[Change],
        receipt: Option<crate::events::PublicationReceipt>,
    ) -> Result<CommitOutcome> {
        if root == RootName::Applications {
            return Err(Error::Forbidden);
        }
        self.0.events.cursor()?;
        #[cfg(test)]
        self.0.roots.write_test.before_app_gate.reach();
        #[cfg(feature = "test-checkpoints")]
        self.0.checkpoints.reach("before-write")?;
        let mut gate = self.gate()?;
        self.ensure_open(&gate)?;
        gate.instances.consume_packet(connection)?;
        match gate.instances.connection(connection)? {
            Some(record) => {
                gate.authorize(&record.app)?;
                let _root = self.0.roots.lock(root)?;
                if !record.live.load(std::sync::atomic::Ordering::Acquire) {
                    return Err(Error::Forbidden);
                }
                #[cfg(test)]
                self.0.roots.write_test.with_both_gates.reach();
                self.commit_root(root, expected, changes, receipt)
            }
            None => {
                drop(gate);
                let _root = self.0.roots.lock(root)?;
                self.commit_root(root, expected, changes, receipt)
            }
        }
    }

    fn commit_root(
        &self,
        root: RootName,
        expected: Option<&Cid>,
        changes: &[Change],
        receipt: Option<crate::events::PublicationReceipt>,
    ) -> Result<CommitOutcome> {
        let request = CommitRequest {
            root_id: self.0.roots.id(root),
            expected_head_cid: expected,
            changes,
        };
        Ok(match receipt {
            Some(receipt) => self.0.store.commit_with_hook(request, |event| {
                self.0.events.enqueue_root(event, Some(receipt))
            })?,
            None => self.0.store.commit(request)?,
        })
    }

    pub async fn copy_from(
        &self,
        connection: Connection,
        from: HostTarget,
        to: WritableRoot,
        path: ContentPath,
        expected: Option<Cid>,
        condition: WriteCondition,
    ) -> Result<CommitOutcome> {
        let host = self.clone();
        crate::blocking(move || {
            let captured = host.capture(&from)?;
            host.write_sync(
                connection,
                to.into(),
                expected.as_ref(),
                &[Change::Set {
                    path,
                    cid: captured.cid().clone(),
                    condition,
                }],
                None,
            )
        })
        .await
    }

    pub fn upload(&self, reader: impl std::io::Read) -> Result<Uploaded> {
        let expires_at = utc(deadline(self.0.staging_ttl)?)?;
        let receipt = self.0.store.upload_file(reader)?;
        Ok(Uploaded {
            cid: receipt.cid,
            size_bytes: receipt.size_bytes,
            staging_expires_at: expires_at,
        })
    }

    pub fn import_car(&self, reader: impl std::io::Read) -> Result<Uploaded> {
        let expires_at = utc(deadline(self.0.staging_ttl)?)?;
        let receipt = self.0.store.import_car(reader)?;
        Ok(Uploaded {
            cid: receipt.root_cid,
            size_bytes: receipt.size_bytes,
            staging_expires_at: expires_at,
        })
    }

    pub fn prepare_transfer(
        &self,
        reader: impl std::io::Read,
        car: bool,
    ) -> Result<PreparedTransfer> {
        Ok(if car {
            PreparedTransfer::Car(self.0.store.prepare_car_upload(reader)?)
        } else {
            PreparedTransfer::File(self.0.store.prepare_file_upload(reader)?)
        })
    }

    pub fn stage_transfer(&self, prepared: PreparedTransfer) -> Result<Uploaded> {
        let staging_expires_at = utc(deadline(self.0.staging_ttl)?)?;
        let (cid, size_bytes) = match prepared {
            PreparedTransfer::File(file) => {
                let receipt = file.stage()?;
                (receipt.cid, receipt.size_bytes)
            }
            PreparedTransfer::Car(car) => {
                let receipt = car.stage()?;
                (receipt.root_cid, receipt.size_bytes)
            }
        };
        Ok(Uploaded {
            cid,
            size_bytes,
            staging_expires_at,
        })
    }

    pub fn stage_directory(&self, children: &[(String, Cid)], size_bytes: u64) -> Result<Uploaded> {
        let staging_expires_at = utc(deadline(self.0.staging_ttl)?)?;
        let cid = self.0.store.stage_directory(children)?;
        Ok(Uploaded {
            cid,
            size_bytes,
            staging_expires_at,
        })
    }

    pub fn gc(&self, options: GcOptions) -> Result<GcReport> {
        Ok(self.0.store.run_gc(options)?)
    }

    pub fn storage_under_pressure(&self) -> Result<bool> {
        Ok(self.0.store.is_under_storage_pressure()?)
    }

    pub fn quarantined_roots(&self) -> &[RootId] {
        &self.0.roots.quarantine
    }

    pub fn lease(&self, head: Option<&Cid>, ttl: Duration) -> Result<LeaseReceipt> {
        let deadline = deadline(ttl)?;
        let expires_at = utc(deadline)?;
        let mut leases = self.0.roots.leases.lock().map_err(|_| Error::Io)?;
        let (root, _) = self.0.store.create_root(head)?;
        self.db()?.execute(
            "INSERT INTO root_map (id,kind,expires_at,epoch,phase) VALUES (?1,'lease',?2,1,'live')",
            params![root.root_id.to_string(), deadline],
        )?;
        leases.insert(
            root.root_id,
            Lease {
                deadline,
                epoch: 1,
                retiring: false,
                users: 0,
            },
        );
        Ok(LeaseReceipt {
            id: LeaseId(root.root_id),
            epoch: 1,
            expires_at,
        })
    }

    pub fn renew_lease(
        &self,
        id: LeaseId,
        expected_epoch: u64,
        ttl: Duration,
    ) -> Result<LeaseReceipt> {
        let deadline = deadline(ttl)?;
        let expires_at = utc(deadline)?;
        let mut leases = self.0.roots.leases.lock().map_err(|_| Error::Io)?;
        let lease = leases
            .get_mut(&id.0)
            .filter(|l| !l.retiring)
            .ok_or(Error::NotFound)?;
        crate::db::expect_rev(Some(expected_epoch), Some(lease.epoch))?;
        let epoch = lease
            .epoch
            .checked_add(1)
            .filter(|n| *n <= MAX_INTEGER)
            .ok_or(Error::Limit)?;
        if self.db()?.execute(
            "UPDATE root_map SET expires_at=?1,epoch=?2 WHERE id=?3 AND phase='live' AND epoch=?4",
            params![deadline, epoch, id.0.to_string(), expected_epoch],
        )? != 1
        {
            return Err(Error::Io);
        }
        lease.deadline = deadline;
        lease.epoch = epoch;
        Ok(LeaseReceipt {
            id,
            epoch,
            expires_at,
        })
    }

    pub fn borrow_lease(&self, id: LeaseId, path: ContentPath) -> Result<LeaseBorrow> {
        let mut leases = self.0.roots.leases.lock().map_err(|_| Error::Io)?;
        let lease = leases
            .get_mut(&id.0)
            .filter(|l| !l.retiring)
            .ok_or(Error::NotFound)?;
        if lease.deadline <= now_ms()? {
            return Err(Error::NotFound);
        }
        let captured = self.0.store.capture(&Target::Root {
            root_id: id.0,
            path,
        })?;
        lease.users = lease.users.checked_add(1).ok_or(Error::Limit)?;
        Ok(LeaseBorrow {
            leases: self.0.roots.leases.clone(),
            id: id.0,
            captured,
        })
    }

    pub fn release_lease(&self, id: LeaseId, expected_epoch: u64) -> Result<()> {
        let mut leases = self.0.roots.leases.lock().map_err(|_| Error::Io)?;
        let lease = leases.get_mut(&id.0).ok_or(Error::NotFound)?;
        crate::db::expect_rev(Some(expected_epoch), Some(lease.epoch))?;
        if lease.users != 0 {
            return Err(Error::ConditionFailed);
        }
        retire(&self.0.store, &*self.db()?, id.0, lease)?;
        leases.remove(&id.0);
        Ok(())
    }

    pub fn reap_leases(&self) -> Result<usize> {
        let now = now_ms()?;
        let mut leases = self.0.roots.leases.lock().map_err(|_| Error::Io)?;
        let mut removed = 0;
        let db = self.db()?;
        let candidates: Vec<_> = leases
            .iter()
            .filter(|(_, l)| l.users == 0 && (l.retiring || l.deadline <= now))
            .map(|(id, _)| *id)
            .collect();
        for id in candidates {
            retire(
                &self.0.store,
                &db,
                id,
                leases.get_mut(&id).ok_or(Error::Io)?,
            )?;
            leases.remove(&id);
            removed += 1;
        }
        Ok(removed)
    }
}

pub(crate) fn page_token(query: &str, offset: usize) -> String {
    URL_SAFE_NO_PAD.encode(format!("{offset}:{query}"))
}

pub(crate) fn page_offset(query: &str, token: Option<&str>) -> Result<usize> {
    let Some(token) = token else {
        return Ok(0);
    };
    if token.len() > 7_000 {
        return Err(Error::InvalidPageCursor);
    }
    let raw = URL_SAFE_NO_PAD
        .decode(token)
        .map_err(|_| Error::InvalidPageCursor)?;
    let raw = std::str::from_utf8(&raw).map_err(|_| Error::InvalidPageCursor)?;
    let (offset, actual) = raw.split_once(':').ok_or(Error::InvalidPageCursor)?;
    if actual != query {
        return Err(Error::InvalidPageCursor);
    }
    offset
        .parse::<usize>()
        .ok()
        .filter(|n| *n > 0 && *n as u64 <= MAX_INTEGER)
        .ok_or(Error::InvalidPageCursor)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::instances::tests::{bounded, fixture_host, start_fixture};

    #[tokio::test]
    async fn root_write_receipts_survive_replay_eviction() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = crate::HostConfig::new(dir.path().to_owned());
        config.events.ring_capacity = 1;
        let host = Host::recover(config, crate::ProcessRecovery::ConfirmedConverged)
            .unwrap()
            .activate("test".into(), Arc::new(|_| unreachable!()))
            .unwrap();
        let (start, epoch) = host.0.events.sample().unwrap();
        let connection = host.open_connection().unwrap();
        let mut receipts = Vec::new();
        for path in ["/first", "/second"] {
            let (cursor, receipt) = tokio::sync::oneshot::channel();
            let outcome = host
                .write_sync(
                    connection,
                    RootName::Local,
                    None,
                    &[Change::Mkdir {
                        path: ContentPath::parse(path).unwrap(),
                    }],
                    Some(crate::events::PublicationReceipt { cursor, epoch }),
                )
                .unwrap();
            assert!(outcome.changed());
            receipts.push(receipt);
        }
        let second = bounded(
            host.0
                .events
                .await_publication(epoch, receipts.pop().unwrap()),
        )
        .await
        .unwrap();
        assert_eq!(second, start + 2);
        assert!(matches!(
            host.0.events.subscribe(Some(start), None),
            Err(Error::Resync)
        ));
        let first = bounded(
            host.0
                .events
                .await_publication(epoch, receipts.pop().unwrap()),
        )
        .await
        .unwrap();
        assert_eq!(first, start + 1);
        assert_eq!(host.cursor().unwrap(), second);
        assert_eq!(host.0.events.sample().unwrap().1, epoch);
        host.close_connection(connection);
        host.shutdown().await.unwrap();
    }

    fn queued_write(
        host: &Host,
        connection: Connection,
    ) -> tokio::task::JoinHandle<Result<CommitOutcome>> {
        let host = host.clone();
        tokio::spawn(async move {
            host.write(
                connection,
                WritableRoot::Local,
                None,
                vec![Change::Mkdir {
                    path: ContentPath::parse("/managed-write").unwrap(),
                }],
            )
            .await
        })
    }

    fn assert_intent_persisted(host: &Host, app: &crate::AppRef) {
        let durable: (u64, String) = host
            .db()
            .unwrap()
            .query_row(
                "SELECT generation,cid FROM uninstalling WHERE app_id=?1",
                [&app.app_id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(durable, (app.generation, app.app_cid.to_string()));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn managed_write_holding_both_gates_commits_before_queued_uninstall() {
        let (_state, host, rendezvous, _) = fixture_host().await;
        let (record, connection) = start_fixture(&host, &rendezvous, vec![]).await;
        let (terminal, release_terminal) = record.pause_terminal();
        let (both_gates, release_write) = host.0.roots.write_test.with_both_gates.arm();
        let write = queued_write(&host, connection);
        bounded(both_gates).await.unwrap();
        assert!(host.0.roots.gates[RootName::Local as usize]
            .try_lock()
            .is_err());
        let target = HostTarget::root(RootName::Local, "/managed-write").unwrap();
        assert!(matches!(host.stat(&target), Err(Error::ContentNotFound)));

        let (queued, entered) = tokio::sync::oneshot::channel();
        let uninstall = {
            let host = host.clone();
            tokio::task::spawn_blocking(move || {
                assert!(host.0.gate.try_lock().is_err());
                queued.send(()).unwrap();
                host.begin_uninstall("fixture".into())
            })
        };
        bounded(entered).await.unwrap();
        assert!(!uninstall.is_finished());
        release_write.send(()).unwrap();
        let mut cleanup = bounded(uninstall).await.unwrap().unwrap();
        let committed = bounded(write).await.unwrap().unwrap();
        bounded(terminal).await.unwrap();
        assert!(cleanup.borrow().is_none());
        assert_intent_persisted(&host, &record.app);
        assert_eq!(
            host.capture(&target).unwrap().origin_cid(),
            committed.head_cid()
        );
        release_terminal.send(()).unwrap();
        let result = bounded(cleanup.wait_for(Option::is_some)).await.unwrap();
        assert_eq!(
            result.as_ref().unwrap().as_ref().unwrap().killed_instances,
            1
        );
        assert_eq!(
            host.capture(&target).unwrap().origin_cid(),
            committed.head_cid()
        );
        host.shutdown().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn durable_uninstall_intent_rejects_already_queued_managed_write() {
        let (_state, host, rendezvous, _) = fixture_host().await;
        let (record, connection) = start_fixture(&host, &rendezvous, vec![]).await;
        let (terminal, release_terminal) = record.pause_terminal();
        let local = HostTarget::root(RootName::Local, "/").unwrap();
        let original = host.capture(&local).unwrap().origin_cid().clone();
        let (queued, release_write) = host.0.roots.write_test.before_app_gate.arm();
        let write = queued_write(&host, connection);
        bounded(queued).await.unwrap();
        let mut cleanup = {
            let host = host.clone();
            crate::blocking(move || host.begin_uninstall("fixture".into()))
                .await
                .unwrap()
        };
        assert_intent_persisted(&host, &record.app);
        assert!(cleanup.borrow().is_none());
        assert!(!write.is_finished());
        release_write.send(()).unwrap();
        assert!(matches!(
            bounded(write).await.unwrap(),
            Err(Error::Forbidden)
        ));
        assert_eq!(host.capture(&local).unwrap().origin_cid(), &original);
        assert!(matches!(
            host.stat(&HostTarget::root(RootName::Local, "/managed-write").unwrap()),
            Err(Error::ContentNotFound)
        ));
        bounded(terminal).await.unwrap();
        release_terminal.send(()).unwrap();
        let result = bounded(cleanup.wait_for(Option::is_some)).await.unwrap();
        assert_eq!(
            result.as_ref().unwrap().as_ref().unwrap().killed_instances,
            1
        );
        host.shutdown().await.unwrap();
    }
}
