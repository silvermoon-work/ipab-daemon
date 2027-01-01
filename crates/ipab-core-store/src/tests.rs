use std::{
    io::Read,
    path::Path,
    sync::{
        atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering::SeqCst},
        mpsc::{self, Receiver, SyncSender},
        Arc, Mutex,
    },
    time::Duration,
};

use ipab_core_types::{Change, Cid, ContentPath, RootId, Target, WriteCondition};
use tempfile::TempDir;

use crate::*;

mod codecs;
mod protection;
mod roots;

#[derive(Default)]
struct TestClock {
    mono: AtomicU64,
    utc: AtomicI64,
}

impl Clock for TestClock {
    fn now_monotonic_millis(&self) -> u64 {
        self.mono.load(SeqCst)
    }
    fn now_utc_millis(&self) -> i64 {
        self.utc.load(SeqCst)
    }
}

impl TestClock {
    fn at(&self, mono: u64, utc: i64) {
        self.mono.store(mono, SeqCst);
        self.utc.store(utc, SeqCst);
    }
}

fn config(dir: &Path, clock: &Arc<TestClock>, ttl: u64, grace: u64) -> StoreConfig {
    StoreConfig {
        clock: clock.clone(),
        staging_ttl: Duration::from_millis(ttl),
        old_head_grace: Duration::from_millis(grace),
        ..StoreConfig::new(dir.into())
    }
}

fn fresh() -> (TempDir, ContentStore) {
    let dir = tempfile::tempdir().unwrap();
    let store = ContentStore::open(StoreConfig::new(dir.path().into())).unwrap();
    (dir, store)
}

fn path(s: &str) -> ContentPath {
    ContentPath::parse(s).unwrap()
}

fn root_target(id: RootId, p: &str) -> Target {
    Target::Root {
        root_id: id,
        path: path(p),
    }
}

fn set(p: &str, cid: &Cid) -> Change {
    Change::Set {
        path: path(p),
        cid: cid.clone(),
        condition: WriteCondition::Overwrite,
    }
}

fn apply(store: &ContentStore, root_id: RootId, changes: &[Change]) -> CommitOutcome {
    store
        .commit(CommitRequest {
            root_id,
            expected_head_cid: None,
            changes,
        })
        .unwrap()
}

fn present(store: &ContentStore, cid: &Cid) -> bool {
    store.probe(std::slice::from_ref(cid)).unwrap()[0].present
}

fn sweep(store: &ContentStore) -> u64 {
    let mut reclaimed = 0;
    loop {
        let report = store.run_gc(GcOptions::default()).unwrap();
        reclaimed += report.reclaimed_bytes;
        if report.cycle_complete {
            return reclaimed;
        }
    }
}

fn capture(store: &ContentStore, cid: &Cid) -> Captured {
    store.capture(&Target::from_cid(cid.clone())).unwrap()
}

fn contents(view: &Captured, name: &str) -> Vec<u8> {
    let mut bytes = Vec::new();
    view.child(name)
        .unwrap()
        .unwrap()
        .open_file_reader(None)
        .unwrap()
        .read_to_end(&mut bytes)
        .unwrap();
    bytes
}

struct Pause {
    arrived: SyncSender<()>,
    resume: Receiver<bool>,
}

impl Pause {
    fn wait(self) -> bool {
        self.arrived.send(()).unwrap();
        self.resume.recv_timeout(Duration::from_secs(30)).unwrap()
    }
}

fn pause() -> (Pause, Receiver<()>, SyncSender<bool>) {
    let (arrived, ready) = mpsc::sync_channel(0);
    let (go, resume) = mpsc::sync_channel(0);
    (Pause { arrived, resume }, ready, go)
}

#[derive(Default)]
pub(crate) struct Faults {
    raw: Mutex<Option<Pause>>,
    gc: Mutex<Option<Pause>>,
    reserve: Mutex<Option<Pause>>,
    after_install: AtomicBool,
    unlink: AtomicBool,
}

impl Faults {
    pub(crate) fn block_reserved(&self) -> Result<(), StoreError> {
        let pause = self.reserve.lock().unwrap().take();
        if pause.is_some_and(|p| !p.wait()) {
            return Err(StoreError::StorageFailure(
                "injected block preparation failure".into(),
            ));
        }
        Ok(())
    }

    pub(crate) fn take_after_install(&self) -> bool {
        self.after_install.swap(false, SeqCst)
    }
    pub(crate) fn take_unlink_failure(&self) -> bool {
        self.unlink.swap(false, SeqCst)
    }
    pub(crate) fn raw_inserted(&self) -> Result<(), StoreError> {
        let pause = self.raw.lock().unwrap().take();
        if pause.is_some_and(|p| !p.wait()) {
            return Err(StoreError::StorageFailure(
                "injected raw write failure".into(),
            ));
        }
        Ok(())
    }
    pub(crate) fn gc_started(&self) {
        let pause = self.gc.lock().unwrap().take();
        if let Some(pause) = pause {
            assert!(pause.wait());
        }
    }
}

#[test]
fn t_api_01_frozen_signatures() {
    use ipab_core_types::{ByteRange, NodeInfo};
    fn check_send<T: Send>() {}
    type S = ContentStore;
    type E = StoreError;
    type Links = Box<dyn Iterator<Item = Result<RawLink, E>> + Send>;
    type Created = (RootRecord, EventToken);
    let _: fn(StoreConfig) -> Result<S, E> = S::open;
    let _: fn(&S, Option<&Cid>) -> Result<Created, E> = S::create_root;
    let _: fn(&S, RootId) -> Result<RootRecord, E> = S::get_root;
    let _: fn(&S) -> Result<Vec<RootRecord>, E> = S::list_roots;
    let _: fn(&S, RootId) -> Result<EventToken, E> = S::delete_root;
    let _: fn(&S, &Target) -> Result<Captured, E> = S::capture;
    let _: fn(&S, &[Cid]) -> Result<Vec<CidPresence>, E> = S::probe;
    let _: fn(&S, std::io::Empty) -> Result<FileUploadReceipt, E> = S::upload_file;
    let _: fn(&S, std::io::Empty) -> Result<CarImportReceipt, E> = S::import_car;
    let _: fn(&S, &[u8]) -> Result<Cid, E> = S::put_raw_block;
    let _: fn(&S, CommitRequest<'_>) -> Result<CommitOutcome, E> = S::commit;
    let _: fn(&S, GcOptions) -> Result<GcReport, E> = S::run_gc;
    let _: fn(&S) -> Result<bool, E> = S::is_under_storage_pressure;
    let _: fn(&Captured) -> &Cid = Captured::origin_cid;
    let _: fn(&Captured) -> &Cid = Captured::cid;
    let _: fn(&Captured) -> Result<NodeInfo, E> = Captured::inspect;
    let _: fn(&Captured, DirListOptions) -> Result<DirPage, E> = Captured::list;
    let _: fn(&Captured) -> Result<Links, E> = Captured::raw_dir_links;
    let _: fn(&Captured, &str) -> Result<Option<Captured>, E> = Captured::child;
    let _: fn(&Captured, usize) -> Result<Vec<u8>, E> = Captured::read_file_bounded;
    let _: fn(&Captured, Option<ByteRange>) -> Result<CapturedReader, E> =
        Captured::open_file_reader;
    let _: fn(&Captured, std::io::Sink) -> Result<CarExportMeta, E> = Captured::export_car;
    let _: fn(&CapturedReader) -> &FileReadMeta = CapturedReader::metadata;
    let _: fn(&CommitOutcome) -> RootId = CommitOutcome::root_id;
    let _: fn(&CommitOutcome) -> &Cid = CommitOutcome::previous_head_cid;
    let _: fn(&CommitOutcome) -> &Cid = CommitOutcome::head_cid;
    let _: fn(&CommitOutcome) -> Option<EventToken> = CommitOutcome::event_token;
    let _: fn(&CommitOutcome) -> bool = CommitOutcome::changed;
    check_send::<CapturedReader>();
    assert_eq!(HARD_MAX_ROOTS, 4096);
}
