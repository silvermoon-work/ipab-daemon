use std::{
    fs,
    io::{self, Cursor},
    num::NonZeroUsize,
    sync::Barrier,
    thread,
};

use crate::{
    blockstore::{compute_cid, CODEC_RAW},
    unixfs::CHUNK_SIZE,
};

use super::*;

#[test]
fn mr02_mr07_zero_root_writes_and_staging_survive_root_removal() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(TestClock::default());
    let store = ContentStore::open(config(dir.path(), &clock, 10, 0)).unwrap();
    let source = fresh();
    let bytes = vec![51; CHUNK_SIZE + 13];
    let external = source.1.upload_file(bytes.as_slice()).unwrap().cid;
    let mut car = Vec::new();
    capture(&source.1, &external).export_car(&mut car).unwrap();
    let uploaded = store.upload_file(b"upload".as_slice()).unwrap().cid;
    let imported = store.import_car(car.as_slice()).unwrap().root_cid;
    let raw = store.put_raw_block(b"raw").unwrap();
    assert!(store.list_roots().unwrap().is_empty());
    for cid in [&uploaded, &imported, &raw] {
        assert!(present(&store, cid));
        assert_eq!(capture(&store, cid).cid(), cid);
    }
    sweep(&store);
    let changes = [
        set("/upload", &uploaded),
        set("/import", &imported),
        set("/raw", &raw),
    ];
    let a = store.create_root(None).unwrap().0;
    apply(&store, a.root_id, &changes);
    store.delete_root(a.root_id).unwrap();
    clock.at(9, 5000);
    sweep(&store);
    let b = store.create_root(None).unwrap().0;
    let outcome = apply(&store, b.root_id, &changes);
    assert_eq!(
        contents(&capture(&store, outcome.head_cid()), "import"),
        bytes
    );
    store.delete_root(b.root_id).unwrap();
    assert!(store.list_roots().unwrap().is_empty());
    assert!(
        matches!(store.get_root(b.root_id), Err(StoreError::NotFound(MissingTarget::Root(id))) if id == b.root_id)
    );
    assert!(
        matches!(store.delete_root(b.root_id), Err(StoreError::NotFound(MissingTarget::Root(id))) if id == b.root_id)
    );
    assert!(
        matches!(store.commit(CommitRequest { root_id: b.root_id, expected_head_cid: None, changes: &changes }),
        Err(StoreError::NotFound(MissingTarget::Root(id))) if id == b.root_id)
    );
    clock.at(10, -5000);
    assert!(sweep(&store) >= bytes.len() as u64);
    for cid in [&uploaded, &imported, &raw] {
        assert!(!present(&store, cid));
    }
    drop(store);
    let store = ContentStore::open(config(dir.path(), &clock, 10, 0)).unwrap();
    assert!(store.list_roots().unwrap().is_empty());
}

#[test]
fn mr08_mr13_grace_max_is_atomic_and_restart_clamps_wall_time() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(TestClock::default());
    clock.at(100, 900);
    let store = ContentStore::open(config(dir.path(), &clock, 100, 50)).unwrap();
    let cid = store.put_raw_block(b"shared").unwrap();
    let a = store.create_root(Some(&cid)).unwrap().0;
    let b = store.create_root(Some(&cid)).unwrap().0;
    let c = store.create_root(None).unwrap().0;
    let deadline = |store: &ContentStore| {
        store
            .inner
            .lock()
            .unwrap()
            .conn
            .query_row(
                "SELECT until_utc_ms FROM windows WHERE kind=1 AND cid=?1",
                [cid.as_str()],
                |r| r.get::<_, i64>(0),
            )
            .unwrap()
    };
    let new = store.put_raw_block(b"replacement").unwrap();
    store
        .inner
        .lock()
        .unwrap()
        .conn
        .execute_batch(
            "CREATE TRIGGER fault BEFORE INSERT ON windows WHEN NEW.kind=1
         BEGIN SELECT RAISE(ABORT,'test grace write failure'); END;",
        )
        .unwrap();
    assert!(matches!(
        store.commit(CommitRequest {
            root_id: a.root_id,
            expected_head_cid: None,
            changes: &[set("/", &new)]
        }),
        Err(StoreError::StorageFailure(_))
    ));
    assert!(matches!(
        store.delete_root(b.root_id),
        Err(StoreError::StorageFailure(_))
    ));
    assert_eq!(store.get_root(a.root_id).unwrap(), a);
    assert_eq!(store.get_root(b.root_id).unwrap(), b);
    store
        .inner
        .lock()
        .unwrap()
        .conn
        .execute_batch("DROP TRIGGER fault")
        .unwrap();
    apply(&store, a.root_id, &[set("/", &new)]);
    assert_eq!(deadline(&store), 950);
    clock.at(110, 400);
    store.delete_root(b.root_id).unwrap();
    assert_eq!(deadline(&store), 950);
    drop(store);
    clock.at(7000, 100);
    let store = ContentStore::open(config(dir.path(), &clock, 10, 20)).unwrap();
    assert_eq!(store.get_root(c.root_id).unwrap(), c);
    assert_eq!(store.get_root(a.root_id).unwrap().head_cid, new);
    assert!(matches!(
        store.get_root(b.root_id),
        Err(StoreError::NotFound(_))
    ));
    assert_eq!(deadline(&store), 120);
    clock.at(7019, i64::MAX);
    sweep(&store);
    assert!(present(&store, &cid));
    clock.at(7020, i64::MIN);
    assert_eq!(sweep(&store), b"shared".len() as u64);
    assert!(!present(&store, &cid));
    drop(store);
    let store = ContentStore::open(config(dir.path(), &clock, 0, 0)).unwrap();
    assert_eq!(store.list_roots().unwrap().len(), 2);
}

#[test]
fn t_gc_02_utc_max_and_monotonic_expiry_are_independent() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(TestClock::default());
    clock.at(0, 100);
    let store = ContentStore::open(config(dir.path(), &clock, 5, 50)).unwrap();
    let cid = store.put_raw_block(b"old HEAD").unwrap();
    let a = store.create_root(Some(&cid)).unwrap().0;
    let b = store.create_root(Some(&cid)).unwrap().0;
    store.delete_root(a.root_id).unwrap();
    clock.at(10, -1000);
    store.delete_root(b.root_id).unwrap();
    clock.at(59, 10000);
    assert_eq!(sweep(&store), 0);
    clock.at(60, -10000);
    assert_eq!(sweep(&store), 8);
    assert!(!present(&store, &cid));
}

#[test]
fn t_gc_02_generation_never_wraps() {
    let (_dir, store) = fresh();
    store.inner.lock().unwrap().epoch = u64::MAX;
    assert!(matches!(
        store.run_gc(GcOptions::default()),
        Err(StoreError::StorageFailure(_))
    ));
}

fn window_count(store: &ContentStore) -> usize {
    store
        .inner
        .lock()
        .unwrap()
        .conn
        .query_row("SELECT count(*) FROM windows", [], |row| row.get(0))
        .unwrap()
}

#[test]
fn mr13_zero_roots_recover_live_staging_then_clamp_or_expire_at_open() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(TestClock::default());
    let open = |ttl| ContentStore::open(config(dir.path(), &clock, ttl, 0)).unwrap();
    clock.at(800, 100);
    let store = open(30);
    let bytes = vec![17; CHUNK_SIZE + 2];
    let cid = store.upload_file(bytes.as_slice()).unwrap().cid;
    drop(store);

    // UTC has gone backwards and the monotonic epoch has reset.
    clock.at(5, 50);
    let store = open(20);
    assert!(store.list_roots().unwrap().is_empty());
    assert_eq!(window_count(&store), 1);
    assert_eq!(
        store
            .inner
            .lock()
            .unwrap()
            .conn
            .query_row("SELECT until_utc_ms FROM windows", [], |row| row
                .get::<_, i64>(0))
            .unwrap(),
        70
    );
    clock.at(24, 69);
    assert_eq!(sweep(&store), 0);
    assert_eq!(
        capture(&store, &cid)
            .read_file_bounded(bytes.len())
            .unwrap(),
        bytes
    );
    drop(store);

    // A forward jump takes the durable window past its deadline at open.
    clock.at(0, 1000);
    let store = open(20);
    assert!(store.list_roots().unwrap().is_empty());
    assert_eq!(window_count(&store), 0);
    assert!(present(&store, &cid));
    drop(store);
    clock.at(0, 50);
    let store = open(20);
    assert_eq!(window_count(&store), 0);
    assert!(sweep(&store) >= bytes.len() as u64);
    assert!(!present(&store, &cid));
}

#[test]
fn t_gc_01_window_retirement_is_bounded_and_restart_safe() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(TestClock::default());
    let open = || ContentStore::open(config(dir.path(), &clock, 10, 0)).unwrap();
    let store = open();
    let cids: Vec<_> = (0..96u8)
        .map(|i| store.put_raw_block(&[i]).unwrap())
        .collect();
    assert_eq!(window_count(&store), cids.len());
    let opts = GcOptions {
        max_candidates: NonZeroUsize::MIN,
        max_deletions: NonZeroUsize::MIN,
    };
    // Runtime sees expiry but restart under a rolled-back UTC would see live rows.
    clock.at(10, -100);
    for remaining in ((cids.len() - 4)..cids.len()).rev() {
        let report = store.run_gc(opts).unwrap();
        assert_eq!(
            (report.examined, report.deleted, report.cycle_complete),
            (0, 0, false)
        );
        assert_eq!(window_count(&store), remaining);
    }
    assert!(cids.iter().all(|cid| present(&store, cid)));
    drop(store);
    clock.at(0, -100);
    let store = open();
    let recovered = window_count(&store);
    assert_eq!(recovered, cids.len() - 4);
    assert_eq!(sweep(&store), 4);
    assert_eq!(
        cids.iter().filter(|cid| present(&store, cid)).count(),
        recovered
    );
    clock.at(10, -101);
    let mut deleted = 0;
    let mut calls = 0;
    loop {
        let before = window_count(&store);
        let report = store.run_gc(opts).unwrap();
        let retired = before - window_count(&store);
        assert!(report.examined + retired <= 1 && report.deleted <= 1);
        deleted += report.deleted;
        calls += 1;
        assert!(calls <= 2 * recovered + 1);
        if report.cycle_complete {
            break;
        }
    }
    assert_eq!(deleted, recovered);
    assert_eq!(window_count(&store), 0);
    assert!(cids.iter().all(|cid| !present(&store, cid)));
    drop(store);
    assert_eq!(window_count(&open()), 0);
}

#[test]
fn t_rec_01_missing_or_empty_index_never_discards_existing_blocks() {
    for empty_file in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let open = || ContentStore::open(StoreConfig::new(dir.path().into()));
        let store = open().unwrap();
        let cid = store.put_raw_block(b"preserve this head").unwrap();
        let root = store.create_root(Some(&cid)).unwrap().0;
        let file = store.inner.blocks_dir.join(cid.as_str());
        drop(store);
        let db = dir.path().join("store.sqlite3");
        let backup = dir.path().join("index-backup");
        fs::rename(&db, &backup).unwrap();
        if empty_file {
            fs::write(&db, []).unwrap();
        }
        assert!(matches!(open(), Err(StoreError::StorageFailure(_))));
        assert_eq!(fs::read(&file).unwrap(), b"preserve this head");
        if empty_file {
            assert_eq!(fs::metadata(&db).unwrap().len(), 0);
            fs::remove_file(&db).unwrap();
        } else {
            assert!(!db.exists());
        }
        fs::rename(&backup, db).unwrap();
        let store = open().unwrap();
        assert_eq!(store.get_root(root.root_id).unwrap(), root);
        assert_eq!(
            capture(&store, &cid).read_file_bounded(64).unwrap(),
            b"preserve this head"
        );
    }
}

#[test]
fn mr09_each_root_publication_marks_its_closure_before_any_followup() {
    for operation in [
        "create-empty",
        "create-cid",
        "set",
        "copy",
        "move",
        "mkdir",
        "delete",
    ] {
        let dir = tempfile::tempdir().unwrap();
        let store = ContentStore::open(config(dir.path(), &Arc::default(), 0, 0)).unwrap();
        let root = store.create_root(None).unwrap().0;
        let file = store
            .upload_file(vec![1; CHUNK_SIZE + 2].as_slice())
            .unwrap()
            .cid;
        let base = apply(&store, root.root_id, &[set("/nested/file", &file)]);
        let marked = apply(
            &store,
            root.root_id,
            &[Change::Mkdir {
                path: path("/marker"),
            }],
        );
        if operation != "delete" {
            apply(&store, root.root_id, &[set("/", base.head_cid())]);
        }
        let (latch, ready, go) = pause();
        *store.inner.faults.gc.lock().unwrap() = Some(latch);
        let blocks = thread::scope(|s| {
            let gc = s.spawn(|| sweep(&store));
            ready.recv_timeout(Duration::from_secs(10)).unwrap();
            let epoch = {
                let mut state = store.inner.lock().unwrap();
                state.barrier_calls = Some(Vec::new());
                state.epoch
            };
            let record = match operation {
                "create-empty" => store.create_root(None).unwrap().0,
                "create-cid" => store.create_root(Some(marked.head_cid())).unwrap().0,
                op => {
                    let change = match op {
                        "set" => set("/added", marked.head_cid()),
                        "copy" => Change::Copy {
                            from: path("/nested"),
                            to: path("/other"),
                            condition: WriteCondition::MustNotExist,
                        },
                        "move" => Change::Move {
                            from: path("/nested"),
                            to: path("/other"),
                            condition: WriteCondition::MustNotExist,
                        },
                        "mkdir" => Change::Mkdir {
                            path: path("/marker"),
                        },
                        "delete" => Change::Delete {
                            path: path("/marker"),
                            ignore_missing: false,
                        },
                        _ => unreachable!(),
                    };
                    let result = apply(&store, root.root_id, &[change]);
                    assert!(result.changed(), "{operation}");
                    store.get_root(root.root_id).unwrap()
                }
            };
            let blocks = {
                let mut state = store.inner.lock().unwrap();
                let closure = state
                    .verify(&store.inner.blocks_dir, &record.head_cid, None)
                    .unwrap()
                    .0;
                if operation == "create-empty" {
                    assert_eq!(record.head_cid, root.head_cid);
                    assert_eq!(closure.len(), 1);
                } else {
                    assert!(closure.contains(&file) && closure.len() >= 5);
                }
                for cid in &closure {
                    assert_eq!(
                        state.barrier_epoch(cid),
                        epoch,
                        "{operation} did not mark {cid}"
                    );
                }
                let calls = state.barrier_calls.take().unwrap();
                // The final HEAD has its own full barrier call, not merely the
                // union of source reuse and old-HEAD grace side effects.
                let publishing_call = usize::from(operation == "set");
                assert_eq!(calls.get(publishing_call), Some(&closure), "{operation}");
                closure
            };
            // Remove root protection without delete_root's own barrier.
            let roots = store.list_roots().unwrap();
            {
                let mut state = store.inner.lock().unwrap();
                assert_eq!(
                    state.conn.execute("DELETE FROM roots", []).unwrap(),
                    roots.len()
                );
                for root in roots {
                    let closure = state.closure(&[root.head_cid], false).unwrap();
                    state.release(&closure);
                }
            }
            go.send(true).unwrap();
            gc.join().unwrap();
            blocks
        });
        assert!(blocks.iter().all(|cid| present(&store, cid)), "{operation}");
        sweep(&store);
        assert!(
            blocks.iter().all(|cid| !present(&store, cid)),
            "{operation}"
        );
    }
}

#[test]
fn mr09_historical_heads_and_empty_directory_are_republished_during_sweep() {
    let dir = tempfile::tempdir().unwrap();
    let store = ContentStore::open(config(dir.path(), &Arc::default(), 0, 0)).unwrap();
    let a = store.create_root(None).unwrap().0;
    let leaf = store
        .upload_file(vec![1; CHUNK_SIZE + 1].as_slice())
        .unwrap()
        .cid;
    let head_with_dir = apply(
        &store,
        a.root_id,
        &[
            set("/nested/file", &leaf),
            Change::Mkdir {
                path: path("/marker"),
            },
        ],
    );
    let without_dir = apply(
        &store,
        a.root_id,
        &[Change::Delete {
            path: path("/marker"),
            ignore_missing: false,
        }],
    );
    let (latch, ready, go) = pause();
    *store.inner.faults.gc.lock().unwrap() = Some(latch);
    thread::scope(|s| {
        let gc = s.spawn(|| sweep(&store));
        ready.recv_timeout(Duration::from_secs(10)).unwrap();
        let b = store.create_root(None).unwrap().0;
        assert_eq!(b.head_cid, a.head_cid);
        let mkdir = apply(
            &store,
            a.root_id,
            &[Change::Mkdir {
                path: path("/marker"),
            }],
        );
        assert_eq!(mkdir.head_cid(), head_with_dir.head_cid());
        let delete = apply(
            &store,
            a.root_id,
            &[Change::Delete {
                path: path("/marker"),
                ignore_missing: false,
            }],
        );
        assert_eq!(delete.head_cid(), without_dir.head_cid());
        store.delete_root(b.root_id).unwrap();
        go.send(true).unwrap();
        gc.join().unwrap();
    });
    assert!(present(&store, &a.head_cid));
    assert!(present(&store, head_with_dir.head_cid()));
    assert_eq!(
        store
            .capture(&root_target(a.root_id, "/nested/file"))
            .unwrap()
            .read_file_bounded(CHUNK_SIZE + 1)
            .unwrap(),
        vec![1; CHUNK_SIZE + 1]
    );
    sweep(&store);
    assert!(!present(&store, &a.head_cid));
    assert!(!present(&store, head_with_dir.head_cid()));
}

#[test]
fn mr11_export_is_the_only_transfer_and_pins_stay_local() {
    let a = tempfile::tempdir().unwrap();
    let b = tempfile::tempdir().unwrap();
    let clock = Arc::new(TestClock::default());
    let source = ContentStore::open(config(a.path(), &clock, 10, 0)).unwrap();
    let dest = ContentStore::open(config(b.path(), &clock, 10, 0)).unwrap();
    let file = source
        .upload_file(vec![42; CHUNK_SIZE + 1].as_slice())
        .unwrap()
        .cid;
    let pin = capture(&source, &file);
    let mut archive = Vec::new();
    pin.export_car(&mut archive).unwrap();
    assert!(!present(&dest, &file));
    assert_eq!(dest.import_car(archive.as_slice()).unwrap().root_cid, file);
    let dest_root = dest.create_root(None).unwrap().0;
    apply(&dest, dest_root.root_id, &[set("/file", &file)]);
    clock.at(11, 11);
    sweep(&dest);
    assert!(present(&dest, &file));
    dest.delete_root(dest_root.root_id).unwrap();
    sweep(&dest);
    assert!(!present(&dest, &file));
    sweep(&source);
    assert_eq!(
        pin.read_file_bounded(CHUNK_SIZE + 1).unwrap(),
        vec![42; CHUNK_SIZE + 1]
    );
    drop(pin);
    sweep(&source);
    assert!(!present(&source, &file));
}

struct PausingRead<'a> {
    first: Cursor<&'a [u8]>,
    rest: Cursor<&'a [u8]>,
    pause: Option<Pause>,
}

impl Read for PausingRead<'_> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let n = self.first.read(buf)?;
        if n != 0 {
            return Ok(n);
        }
        if self.pause.take().is_some_and(|p| !p.wait()) {
            return Err(io::Error::other("injected source I/O error"));
        }
        self.rest.read(buf)
    }
}

#[test]
fn t_gc_01_active_raw_upload_and_car_pins_survive_two_sweeps_and_release() {
    for succeed in [false, true] {
        for method in 0..3 {
            let dir = tempfile::tempdir().unwrap();
            let clock = Arc::new(TestClock::default());
            let store = ContentStore::open(config(dir.path(), &clock, 0, 0)).unwrap();
            let bytes = vec![9; CHUNK_SIZE];
            let (first, rest, expected) = match method {
                0 => (Vec::new(), Vec::new(), vec![compute_cid(CODEC_RAW, &bytes)]),
                1 => {
                    // This raw leaf is deduplicated by the upload's first chunk.
                    let leaf = store.put_raw_block(&bytes).unwrap();
                    (bytes.clone(), vec![14; 3], vec![leaf])
                }
                _ => {
                    let full = [bytes.as_slice(), b"end"].concat();
                    let cid = store.upload_file(full.as_slice()).unwrap().cid;
                    let raw = store.put_raw_block(&bytes).unwrap();
                    let tail = store.put_raw_block(b"end").unwrap();
                    let mut car = Vec::new();
                    capture(&store, &cid).export_car(&mut car).unwrap();
                    let mut split = Cursor::new(car.as_slice());
                    crate::car::read_car_v1_header(&mut split).unwrap();
                    assert_eq!(
                        crate::car::read_car_v1_next_block(&mut split)
                            .unwrap()
                            .unwrap()
                            .cid,
                        cid
                    );
                    let split = split.position() as usize;
                    // Receive the parent alone. Neither child frame has been
                    // read: they survive only as its reused existing closure.
                    (
                        car[..split].to_vec(),
                        car[split..].to_vec(),
                        vec![cid, raw, tail],
                    )
                }
            };
            let (latch, ready, go) = pause();
            thread::scope(|s| {
                let store_ref = &store;
                let bytes_ref = &bytes;
                let writer = s.spawn(move || {
                    if method == 0 {
                        *store_ref.inner.faults.raw.lock().unwrap() = Some(latch);
                        store_ref.put_raw_block(bytes_ref)
                    } else {
                        let input = PausingRead {
                            first: Cursor::new(&first),
                            rest: Cursor::new(&rest),
                            pause: Some(latch),
                        };
                        if method == 1 {
                            store_ref.upload_file(input).map(|r| r.cid)
                        } else {
                            store_ref.import_car(input).map(|r| r.root_cid)
                        }
                    }
                });
                ready.recv_timeout(Duration::from_secs(10)).unwrap();
                for _ in 0..2 {
                    sweep(&store);
                    assert!(expected.iter().all(|cid| present(&store, cid)));
                }
                go.send(succeed).unwrap();
                let result = writer.join().unwrap();
                if succeed {
                    assert!(capture(&store, &result.unwrap())
                        .read_file_bounded(CHUNK_SIZE + 4)
                        .is_ok());
                } else {
                    assert!(matches!(result, Err(StoreError::StorageFailure(_))));
                }
            });
            sweep(&store);
            assert!(expected.iter().all(|cid| !present(&store, cid)));
        }
    }
}

#[test]
fn t_gc_01_car_pins_reused_children_before_parent_installation() {
    use crate::unixfs::file::{build_file_parent_node, FileChildMeta};

    let dir = tempfile::tempdir().unwrap();
    let store = ContentStore::open(config(dir.path(), &Arc::default(), 0, 0)).unwrap();
    let leaf = store.put_raw_block(b"x").unwrap();
    let (parent, bytes, _) = build_file_parent_node(&[FileChildMeta {
        cid: leaf.clone(),
        logical_size: 1,
        tsize: 1,
    }])
    .unwrap();
    let bytes = super::codecs::archive(
        &parent,
        &[(parent.clone(), bytes), (leaf.clone(), b"x".to_vec())],
    );
    let (latch, ready, go) = pause();
    *store.inner.faults.reserve.lock().unwrap() = Some(latch);
    thread::scope(|s| {
        let writer = s.spawn(|| store.import_car(bytes.as_slice()));
        ready.recv_timeout(Duration::from_secs(10)).unwrap();
        assert!(!present(&store, &parent));
        for _ in 0..2 {
            assert_eq!(sweep(&store), 0);
            assert!(present(&store, &leaf));
        }
        go.send(false).unwrap();
        assert!(matches!(
            writer.join().unwrap(),
            Err(StoreError::StorageFailure(_))
        ));
    });
    assert_eq!(sweep(&store), 1);
    assert!(!present(&store, &leaf));
}

#[test]
fn mr09_cid_capture_then_drop_refreshes_the_entire_current_generation() {
    let dir = tempfile::tempdir().unwrap();
    let store = ContentStore::open(config(dir.path(), &Arc::default(), 0, 0)).unwrap();
    let leaf = store.put_raw_block(b"deep").unwrap();
    let root = store.create_root(None).unwrap().0;
    let changed = apply(&store, root.root_id, &[set("/nested/file", &leaf)]);
    store.delete_root(root.root_id).unwrap();
    let (latch, ready, go) = pause();
    *store.inner.faults.gc.lock().unwrap() = Some(latch);
    thread::scope(|s| {
        let gc = s.spawn(|| sweep(&store));
        ready.recv_timeout(Duration::from_secs(10)).unwrap();
        drop(capture(&store, changed.head_cid()));
        go.send(true).unwrap();
        gc.join().unwrap();
    });
    assert!(present(&store, &leaf));
    assert!(present(&store, changed.head_cid()));
    assert!(sweep(&store) >= 4);
    assert!(!present(&store, &leaf));
    assert!(!present(&store, changed.head_cid()));
}

#[test]
fn t_gc_01_barrier_crosses_batches_and_two_collectors_share_one_generation() {
    let dir = tempfile::tempdir().unwrap();
    let store = ContentStore::open(config(dir.path(), &Arc::default(), 0, 0)).unwrap();
    let bytes = vec![117; CHUNK_SIZE + 4];
    let cid = store.upload_file(bytes.as_slice()).unwrap().cid;
    let child = compute_cid(CODEC_RAW, &bytes[..CHUNK_SIZE]);
    let unprotected = store.put_raw_block(b"nothing references me").unwrap();
    let (latch, ready, go) = pause();
    *store.inner.faults.gc.lock().unwrap() = Some(latch);
    let one = GcOptions {
        max_candidates: NonZeroUsize::MIN,
        max_deletions: NonZeroUsize::MIN,
    };
    thread::scope(|s| {
        let gc = s.spawn(|| store.run_gc(one).unwrap());
        ready.recv_timeout(Duration::from_secs(10)).unwrap();
        assert_eq!(store.upload_file(bytes.as_slice()).unwrap().cid, cid);
        go.send(true).unwrap();
        let report = gc.join().unwrap();
        assert_eq!(report.examined, 1);
        assert_eq!(report.deleted, 0);
        assert!(!report.cycle_complete);
    });
    assert!(present(&store, &child));
    let (latch, ready, go) = pause();
    *store.inner.faults.gc.lock().unwrap() = Some(latch);
    thread::scope(|s| {
        let a = s.spawn(|| store.run_gc(GcOptions::default()).unwrap());
        ready.recv_timeout(Duration::from_secs(10)).unwrap();
        let b = s
            .spawn(|| store.run_gc(GcOptions::default()).unwrap())
            .join()
            .unwrap();
        assert_eq!(b.deleted, 1);
        assert_eq!(b.reclaimed_bytes, b"nothing references me".len() as u64);
        assert!(b.cycle_complete);
        assert!(present(&store, &cid));
        go.send(true).unwrap();
        let a = a.join().unwrap();
        assert_eq!(a.deleted, 0);
        assert!(a.cycle_complete);
    });
    assert!(sweep(&store) >= bytes.len() as u64);
    assert!(!present(&store, &unprotected));
    assert!(!present(&store, &cid));
    assert!(!present(&store, &child));
}

#[test]
fn t_bud_01_budget_admission_and_dedup_after_lowering() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(TestClock::default());
    let open = |budget| {
        ContentStore::open(StoreConfig {
            block_budget_bytes: budget,
            max_roots: 0,
            ..config(dir.path(), &clock, 0, 0)
        })
        .unwrap()
    };
    let store = open(2);
    let keep = store.put_raw_block(b"x").unwrap();
    assert!(!store.is_under_storage_pressure().unwrap());
    assert_eq!(store.put_raw_block(b"x").unwrap(), keep);
    let start = Barrier::new(4);
    let wins = thread::scope(|s| {
        let handles: Vec<_> = (0..4u8)
            .map(|i| {
                let store = &store;
                let start = &start;
                s.spawn(move || {
                    start.wait();
                    store.put_raw_block(&[i])
                })
            })
            .collect();
        handles
            .into_iter()
            .map(|handle| handle.join().unwrap())
            .filter_map(|r| match r {
                Ok(cid) => Some(cid),
                Err(StoreError::StorageFull) => None,
                _ => panic!("unexpected budget result {r:?}"),
            })
            .collect::<Vec<_>>()
    });
    assert_eq!(wins.len(), 1);
    assert!(store.is_under_storage_pressure().unwrap());
    assert!(present(&store, &keep));
    drop(store);
    let store = open(1);
    assert!(store.is_under_storage_pressure().unwrap());
    assert_eq!(capture(&store, &keep).read_file_bounded(1).unwrap(), b"x");
    assert_eq!(store.put_raw_block(b"x").unwrap(), keep);
    assert!(matches!(
        store.put_raw_block(b"xx"),
        Err(StoreError::StorageFull)
    ));
    assert_eq!(sweep(&store), 2);
    assert!(!store.is_under_storage_pressure().unwrap());
}

#[test]
fn t_bud_01_in_flight_reservation_counts_and_is_released_after_failure() {
    let dir = tempfile::tempdir().unwrap();
    let store = ContentStore::open(StoreConfig {
        block_budget_bytes: 1,
        ..config(dir.path(), &Arc::default(), 0, 0)
    })
    .unwrap();
    let (latch, ready, go) = pause();
    *store.inner.faults.reserve.lock().unwrap() = Some(latch);
    thread::scope(|s| {
        let failed = s.spawn(|| store.put_raw_block(b"x"));
        ready.recv_timeout(Duration::from_secs(10)).unwrap();
        assert!(store.is_under_storage_pressure().unwrap());
        assert!(matches!(
            store.put_raw_block(b"y"),
            Err(StoreError::StorageFull)
        ));
        assert_eq!(sweep(&store), 0);
        let retry = s.spawn(|| store.put_raw_block(b"x").unwrap());
        go.send(false).unwrap();
        assert!(matches!(
            failed.join().unwrap(),
            Err(StoreError::StorageFailure(_))
        ));
        let cid = retry.join().unwrap();
        assert_eq!(store.put_raw_block(b"x").unwrap(), cid);
    });
    assert_eq!(sweep(&store), 1);
    assert!(!store.is_under_storage_pressure().unwrap());
}

#[test]
fn t_rec_01_orphans_tombstones_retry_and_corruption() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(TestClock::default());
    let open = || ContentStore::open(config(dir.path(), &clock, 0, 0));
    let store = open().unwrap();
    let live = store.put_raw_block(b"live").unwrap();
    let head = store.create_root(Some(&live)).unwrap().0;
    store.inner.faults.after_install.store(true, SeqCst);
    assert!(matches!(
        store.put_raw_block(b"orphan"),
        Err(StoreError::StorageFailure(_))
    ));
    let orphan = store
        .inner
        .blocks_dir
        .join(compute_cid(CODEC_RAW, b"orphan").as_str());
    let temp = store
        .inner
        .blocks_dir
        .join(format!(".tmp-{}", uuid::Uuid::new_v4()));
    fs::write(&temp, b"interrupted").unwrap();
    assert!(orphan.exists());
    drop(store);
    let store = open().unwrap();
    assert!(!orphan.exists() && !temp.exists());
    assert_eq!(store.get_root(head.root_id).unwrap(), head);
    let garbage = store.put_raw_block(b"delete").unwrap();
    store.inner.faults.unlink.store(true, SeqCst);
    assert!(matches!(
        store.run_gc(GcOptions::default()),
        Err(StoreError::StorageFailure(_))
    ));
    assert!(!present(&store, &garbage));
    let garbage_path = store.inner.blocks_dir.join(garbage.as_str());
    assert!(garbage_path.exists());
    assert_eq!(store.inner.lock().unwrap().bytes, 10);
    assert_eq!(sweep(&store), 6);
    assert!(!garbage_path.exists());
    let garbage = store.put_raw_block(b"delete").unwrap();
    store.inner.faults.unlink.store(true, SeqCst);
    assert!(store.run_gc(GcOptions::default()).is_err());
    drop(store);
    let store = open().unwrap();
    assert!(!garbage_path.exists());
    assert!(!present(&store, &garbage));
    assert!(present(&store, &live));
    let live_path = store.inner.blocks_dir.join(live.as_str());
    fs::write(&live_path, b"fake").unwrap();
    assert!(
        matches!(store.create_root(Some(&live)), Err(StoreError::DigestMismatch { expected_cid, .. }) if expected_cid == live)
    );
    assert!(
        matches!(store.capture(&Target::from_cid(live.clone())), Err(StoreError::DigestMismatch { expected_cid, .. }) if expected_cid == live)
    );
    assert_eq!(store.list_roots().unwrap(), [head]);
    drop(store);
    assert!(matches!(open(), Err(StoreError::DigestMismatch { .. })));
    fs::remove_file(&live_path).unwrap();
    assert!(matches!(open(), Err(StoreError::NotFound(MissingTarget::Block(cid))) if cid == live));
}
