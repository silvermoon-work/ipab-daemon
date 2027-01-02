use std::{
    collections::{BTreeMap, BTreeSet, HashSet},
    sync::Barrier,
    thread,
};

use proptest::prelude::*;

use super::*;

#[derive(Default)]
struct Watermark {
    allocated: AtomicU64,
    gap: AtomicU64,
}

struct Hook {
    store: u8,
    watermark: Arc<Watermark>,
    tx: SyncSender<(u8, EventToken, RootEvent)>,
}

impl RootEventHook for Hook {
    fn on_root_event(&self, event: &RootEvent) -> EventToken {
        let token = EventToken(self.watermark.allocated.fetch_add(1, SeqCst) + 1);
        if self
            .tx
            .try_send((self.store, token, event.clone()))
            .is_err()
        {
            self.watermark.gap.fetch_max(token.0, SeqCst);
        }
        token
    }
}

#[test]
fn mr01_mr03_zero_roots_persist_and_first_and_last_are_deletable() {
    let dir = tempfile::tempdir().unwrap();
    let open = || ContentStore::open(StoreConfig::new(dir.path().into())).unwrap();
    let store = open();
    assert!(store.list_roots().unwrap().is_empty());
    let count = |store: &ContentStore| {
        store
            .inner
            .lock()
            .unwrap()
            .conn
            .query_row("SELECT count(*) FROM roots", [], |r| r.get::<_, u64>(0))
            .unwrap()
    };
    assert_eq!(count(&store), 0);
    drop(store);
    let store = open();
    let first = store.create_root(None).unwrap().0;
    let last = store.create_root(None).unwrap().0;
    assert_ne!(first.root_id, last.root_id);
    assert_eq!(first.head_cid, last.head_cid);
    store.delete_root(first.root_id).unwrap();
    assert_eq!(store.list_roots().unwrap(), [last.clone()]);
    store.delete_root(last.root_id).unwrap();
    assert!(
        matches!(store.delete_root(last.root_id), Err(StoreError::NotFound(MissingTarget::Root(id))) if id == last.root_id)
    );
    assert_eq!(count(&store), 0);
    drop(store);
    assert!(open().list_roots().unwrap().is_empty());
}

#[test]
fn mr04_shared_deep_graph_and_root_cas_are_independent() {
    let dir = tempfile::tempdir().unwrap();
    let store =
        ContentStore::open(config(dir.path(), &Arc::new(TestClock::default()), 0, 0)).unwrap();
    let source = store.create_root(None).unwrap().0;
    let file = vec![4; crate::unixfs::CHUNK_SIZE + 13];
    let cid = store.upload_file(file.as_slice()).unwrap().cid;
    let populated = apply(&store, source.root_id, &[set("/dir/file", &cid)]);
    let other = store.create_root(Some(populated.head_cid())).unwrap().0;
    let changes = [Change::Mkdir {
        path: path("/marker"),
    }];
    let result = store
        .commit(CommitRequest {
            root_id: source.root_id,
            expected_head_cid: Some(populated.head_cid()),
            changes: &changes,
        })
        .unwrap();
    assert!(result.changed());
    assert_eq!(store.get_root(other.root_id).unwrap(), other);
    store.delete_root(source.root_id).unwrap();
    sweep(&store);
    let dir = store.capture(&root_target(other.root_id, "/dir")).unwrap();
    assert_eq!(contents(&dir, "file"), file);
    let result = store
        .commit(CommitRequest {
            root_id: other.root_id,
            expected_head_cid: Some(populated.head_cid()),
            changes: &[],
        })
        .unwrap();
    assert!(!result.changed());
}

#[test]
fn mr05_delete_and_commit_have_two_linearizations() {
    for delete_first in [true, false] {
        let (tx, events) = mpsc::sync_channel(8);
        let dir = tempfile::tempdir().unwrap();
        let store = ContentStore::open(StoreConfig {
            event_hook: Arc::new(Hook {
                store: 0,
                watermark: Arc::default(),
                tx,
            }),
            ..StoreConfig::new(dir.path().into())
        })
        .unwrap();
        let record = store.create_root(None).unwrap().0;
        let commit = || {
            store.commit(CommitRequest {
                root_id: record.root_id,
                expected_head_cid: Some(&record.head_cid),
                changes: &[Change::Mkdir { path: path("/x") }],
            })
        };
        let order = Barrier::new(2);
        let outcome = thread::scope(|s| {
            let handle = s.spawn(|| {
                if delete_first {
                    order.wait();
                }
                let result = commit();
                if !delete_first {
                    order.wait();
                }
                result
            });
            if !delete_first {
                order.wait();
            }
            store.delete_root(record.root_id).unwrap();
            if delete_first {
                order.wait();
            }
            handle.join().unwrap()
        });
        assert!(matches!(
            events.try_recv().unwrap().2,
            RootEvent::Created { .. }
        ));
        let last = if delete_first {
            assert!(
                matches!(outcome, Err(StoreError::NotFound(MissingTarget::Root(id))) if id == record.root_id)
            );
            record.head_cid
        } else {
            let outcome = outcome.unwrap();
            assert!(matches!(events.try_recv().unwrap().2,
                RootEvent::HeadChanged { new_head_cid, .. } if new_head_cid == *outcome.head_cid()));
            outcome.head_cid().clone()
        };
        assert_eq!(
            events.try_recv().unwrap().2,
            RootEvent::Deleted {
                root_id: record.root_id,
                last_head_cid: last
            }
        );
        assert!(events.try_recv().is_err());
        assert!(store.list_roots().unwrap().is_empty());
    }
}

#[test]
fn mr06_delete_and_capture_have_two_linearizations() {
    for delete_first in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let store = ContentStore::open(config(dir.path(), &Arc::default(), 0, 0)).unwrap();
        let cid = store.put_raw_block(b"snapshot").unwrap();
        let root = store.create_root(Some(&cid)).unwrap().0;
        let ready = Barrier::new(2);
        let result = thread::scope(|s| {
            let reader = s.spawn(|| {
                if delete_first {
                    ready.wait();
                }
                let snapshot = store.capture(&root_target(root.root_id, "/"));
                if !delete_first {
                    ready.wait();
                }
                snapshot
            });
            if !delete_first {
                ready.wait();
            }
            store.delete_root(root.root_id).unwrap();
            if delete_first {
                ready.wait();
            }
            reader.join().unwrap()
        });
        sweep(&store);
        if delete_first {
            assert!(
                matches!(result, Err(StoreError::NotFound(MissingTarget::Root(id))) if id == root.root_id)
            );
            assert!(!present(&store, &cid));
        } else {
            let view = result.unwrap();
            let mut reader = view.open_file_reader(None).unwrap();
            drop(view);
            sweep(&store);
            let mut data = Vec::new();
            reader.read_to_end(&mut data).unwrap();
            assert_eq!(data, b"snapshot");
            drop(reader);
            sweep(&store);
            assert!(!present(&store, &cid));
        }
    }
}

#[test]
fn mr10_admission_race_hard_limit_and_lowered_config() {
    let dir = tempfile::tempdir().unwrap();
    let open = |limit| {
        ContentStore::open(StoreConfig {
            max_roots: limit,
            ..StoreConfig::new(dir.path().into())
        })
        .unwrap()
    };
    let store = open(2);
    let first = store.create_root(None).unwrap().0;
    let start = Barrier::new(8);
    let results = thread::scope(|s| {
        let threads: Vec<_> = (0..8)
            .map(|_| {
                s.spawn(|| {
                    start.wait();
                    store.create_root(None)
                })
            })
            .collect();
        threads
            .into_iter()
            .map(|handle| handle.join().unwrap())
            .collect::<Vec<_>>()
    });
    let mut wins = Vec::new();
    for result in results {
        match result {
            Ok((record, _)) => wins.push(record),
            Err(StoreError::RootLimitExceeded { max_roots: 2 }) => {}
            _ => panic!("unexpected admission result {result:?}"),
        }
    }
    assert_eq!(wins.len(), 1);
    drop(store);
    let store = open(1);
    assert_eq!(store.list_roots().unwrap().len(), 2);
    store.delete_root(first.root_id).unwrap();
    assert!(matches!(
        store.create_root(None),
        Err(StoreError::RootLimitExceeded { max_roots: 1 })
    ));
    store.delete_root(wins[0].root_id).unwrap();
    assert!(store.create_root(None).is_ok());
    drop(store);
    let store = open(usize::MAX);
    let head = store.list_roots().unwrap().pop().unwrap().head_cid;
    {
        let mut state = store.inner.lock().unwrap();
        let tx = state.conn.transaction().unwrap();
        for id in 0..HARD_MAX_ROOTS - 1 {
            tx.execute(
                "INSERT INTO roots VALUES (?1,?2)",
                (u128::try_from(id).unwrap().to_be_bytes(), head.as_str()),
            )
            .unwrap();
        }
        tx.commit().unwrap();
    }
    drop(store);
    let store = open(usize::MAX);
    assert_eq!(store.list_roots().unwrap().len(), HARD_MAX_ROOTS);
    assert!(matches!(
        store.create_root(None),
        Err(StoreError::RootLimitExceeded {
            max_roots: HARD_MAX_ROOTS
        })
    ));
    drop(store);
    let store = open(0);
    assert_eq!(store.list_roots().unwrap().len(), HARD_MAX_ROOTS);
    assert!(matches!(
        store.create_root(None),
        Err(StoreError::RootLimitExceeded { max_roots: 0 })
    ));
}

#[test]
fn mr12_same_uuid_has_independent_state_mapping_and_events() {
    let dir_a = tempfile::tempdir().unwrap();
    let dir_b = tempfile::tempdir().unwrap();
    let (tx, rx) = mpsc::sync_channel(8);
    let water = Arc::new(Watermark::default());
    let clock = Arc::new(TestClock::default());
    let open = |slot, dir: &Path| {
        ContentStore::open(StoreConfig {
            event_hook: Arc::new(Hook {
                store: slot,
                watermark: water.clone(),
                tx: tx.clone(),
            }),
            ..config(dir, &clock, 0, 0)
        })
        .unwrap()
    };
    let a = open(1, dir_a.path());
    let b = open(2, dir_b.path());
    let a_root = a.create_root(None).unwrap().0;
    let a_cid = a.put_raw_block(b"a only").unwrap();
    apply(&a, a_root.root_id, &[set("/a", &a_cid)]);
    let b_cid = b.put_raw_block(b"b only").unwrap();
    let b_root = b.create_root(Some(&b_cid)).unwrap().0;
    b.inner
        .lock()
        .unwrap()
        .conn
        .execute(
            "UPDATE roots SET root_id=?1 WHERE root_id=?2",
            (a_root.root_id.0.as_bytes(), b_root.root_id.0.as_bytes()),
        )
        .unwrap();
    drop(b);
    let b = open(2, dir_b.path());
    let b_root = b.get_root(a_root.root_id).unwrap();
    assert_eq!(b_root.head_cid, b_cid);
    let mut host = BTreeMap::from([
        ((1, a_root.root_id), "permanent A"),
        ((2, a_root.root_id), "permanent B"),
    ]);
    let mut simulated_leases =
        BTreeMap::from([((1, a_root.root_id), 10), ((2, a_root.root_id), 20)]);
    let mut isolated = HashSet::from([(1, a_root.root_id), (2, a_root.root_id)]);
    while rx.try_recv().is_ok() {}
    a.delete_root(a_root.root_id).unwrap();
    let (slot, token, event) = rx.try_recv().unwrap();
    assert_eq!(token, EventToken(4));
    let RootEvent::Deleted { root_id, .. } = event else {
        panic!("expected deletion");
    };
    assert_eq!(host.remove(&(slot, root_id)), Some("permanent A"));
    assert_eq!(host.get(&(2, root_id)), Some(&"permanent B"));
    assert_eq!(simulated_leases.remove(&(slot, root_id)), Some(10));
    assert_eq!(simulated_leases, BTreeMap::from([((2, root_id), 20)]));
    assert!(isolated.remove(&(slot, root_id)));
    assert_eq!(isolated, HashSet::from([(2, root_id)]));
    sweep(&a);
    sweep(&b);
    assert!(!present(&a, &a_cid));
    assert!(!present(&a, &b_cid));
    assert!(!present(&b, &a_cid));
    assert_eq!(b.get_root(root_id).unwrap(), b_root);
    assert_eq!(capture(&b, &b_cid).read_file_bounded(6).unwrap(), b"b only");
    assert!(rx.try_recv().is_err());
}

#[test]
fn t_hook_01_order_overflow_resync_and_unknown_root_quarantine() {
    let a = tempfile::tempdir().unwrap();
    let b = tempfile::tempdir().unwrap();
    let (tx, rx) = mpsc::sync_channel(1);
    let water = Arc::new(Watermark::default());
    let open = |slot, dir: &TempDir| {
        ContentStore::open(StoreConfig {
            event_hook: Arc::new(Hook {
                store: slot,
                watermark: water.clone(),
                tx: tx.clone(),
            }),
            ..StoreConfig::new(dir.path().into())
        })
        .unwrap()
    };
    let a = open(1, &a);
    let b = open(2, &b);
    let (r, created) = a.create_root(None).unwrap();
    assert_eq!(
        rx.recv().unwrap(),
        (
            1,
            created,
            RootEvent::Created {
                root_id: r.root_id,
                head_cid: r.head_cid.clone()
            }
        )
    );
    let noop = apply(&a, r.root_id, &[]);
    assert_eq!(noop.event_token(), None);
    assert!(matches!(
        a.commit(CommitRequest {
            root_id: r.root_id,
            expected_head_cid: None,
            changes: &[Change::Delete {
                path: path("/not-found"),
                ignore_missing: false
            }]
        }),
        Err(StoreError::NotFound(_))
    ));
    assert_eq!(water.allocated.load(SeqCst), created.0);
    let change = apply(&a, r.root_id, &[Change::Mkdir { path: path("/dir") }]);
    let (slot, token, event) = rx.recv().unwrap();
    assert_eq!((slot, token), (1, change.event_token().unwrap()));
    assert_eq!(
        event,
        RootEvent::HeadChanged {
            root_id: r.root_id,
            previous_head_cid: r.head_cid,
            new_head_cid: change.head_cid().clone()
        }
    );
    let (first, second) = thread::scope(|s| {
        let left = s.spawn(|| a.create_root(None).unwrap());
        let right = s.spawn(|| b.create_root(None).unwrap());
        (left.join().unwrap(), right.join().unwrap())
    });
    let visible = rx.recv().unwrap().1 .0;
    let gap = water.gap.load(SeqCst);
    assert_eq!(
        HashSet::from([visible, gap]),
        HashSet::from([first.1 .0, second.1 .0])
    );
    // The resync snapshot advances past both allocated tokens, not just the
    // one that fit the simulated host queue.
    let resynced = visible.max(gap);
    let snapshot: HashSet<_> = a
        .list_roots()
        .unwrap()
        .into_iter()
        .map(|r| (1, r.root_id))
        .chain(b.list_roots().unwrap().into_iter().map(|r| (2, r.root_id)))
        .collect();
    let old_backup = HashSet::from([(1, r.root_id)]);
    let quarantine: HashSet<_> = snapshot.difference(&old_backup).copied().collect();
    assert_eq!(
        quarantine,
        HashSet::from([(1, first.0.root_id), (2, second.0.root_id)])
    );
    assert!(a.get_root(first.0.root_id).is_ok());
    assert!(b.get_root(second.0.root_id).is_ok());
    let deleted = a.delete_root(r.root_id).unwrap();
    assert_eq!(deleted.0, resynced + 1);
    assert_eq!(
        rx.recv().unwrap().2,
        RootEvent::Deleted {
            root_id: r.root_id,
            last_head_cid: change.head_cid().clone()
        }
    );
}

#[test]
fn t_cmt_01_ordered_conditions_cas_and_atomic_failure() {
    let (_dir, store) = fresh();
    let root = store.create_root(None).unwrap().0;
    let a = store.put_raw_block(b"a").unwrap();
    let b = store.put_raw_block(b"b").unwrap();
    let batch = [
        set("/parent/a", &a),
        Change::Copy {
            from: path("/parent/a"),
            to: path("/b"),
            condition: WriteCondition::MustNotExist,
        },
        Change::Move {
            from: path("/b"),
            to: path("/parent/c"),
            condition: WriteCondition::MustNotExist,
        },
        Change::Set {
            path: path("/parent/c"),
            cid: b.clone(),
            condition: WriteCondition::MustMatch(a.clone()),
        },
        Change::Delete {
            path: path("/parent/a"),
            ignore_missing: false,
        },
        Change::Mkdir {
            path: path("/parent"),
        },
    ];
    let put = |expected: Option<&Cid>, changes: &[Change]| {
        store.commit(CommitRequest {
            root_id: root.root_id,
            expected_head_cid: expected,
            changes,
        })
    };
    let ok = put(Some(&root.head_cid), &batch).unwrap();
    assert_eq!(ok.root_id(), root.root_id);
    assert_eq!(ok.previous_head_cid(), &root.head_cid);
    assert!(ok.changed());
    assert!(ok.event_token().is_some());
    assert_eq!(
        store
            .capture(&root_target(root.root_id, "/parent/c"))
            .unwrap()
            .cid(),
        &b
    );
    assert!(
        matches!(put(Some(&root.head_cid), &[]), Err(StoreError::CasConflict {
        root_id, expected_head_cid, actual_head_cid,
    }) if root_id == root.root_id && expected_head_cid == root.head_cid && actual_head_cid == *ok.head_cid())
    );
    let cancel = [
        Change::Mkdir {
            path: path("/cancel"),
        },
        Change::Delete {
            path: path("/cancel"),
            ignore_missing: false,
        },
    ];
    let noop = put(None, &cancel).unwrap();
    assert!(!noop.changed());
    assert_eq!(noop.event_token(), None);
    assert_eq!(noop.head_cid(), ok.head_cid());
    let condition = Change::Set {
        path: path("/parent/c"),
        cid: a.clone(),
        condition: WriteCondition::MustNotExist,
    };
    assert!(
        matches!(put(None, &[set("/transient", &b), condition]), Err(StoreError::ConditionFailed { path: p, .. }) if p == path("/parent/c"))
    );
    for invalid in [
        set("/parent/c/x", &a),
        Change::Mkdir {
            path: path("/parent/c"),
        },
        Change::Delete {
            path: path("/"),
            ignore_missing: true,
        },
        Change::Move {
            from: path("/parent"),
            to: path("/parent/nested"),
            condition: WriteCondition::Overwrite,
        },
    ] {
        assert!(matches!(
            put(None, &[invalid]),
            Err(StoreError::PathConflict { .. })
        ));
    }
    assert!(matches!(
        put(
            None,
            &[Change::Delete {
                path: path("/missing"),
                ignore_missing: false
            }]
        ),
        Err(StoreError::NotFound(MissingTarget::Node(_)))
    ));
    assert!(!put(
        None,
        &[Change::Delete {
            path: path("/missing"),
            ignore_missing: true
        }]
    )
    .unwrap()
    .changed());
    assert_eq!(
        store.get_root(root.root_id).unwrap().head_cid,
        *ok.head_cid()
    );
    assert!(store
        .capture(&root_target(root.root_id, "/transient"))
        .is_err());
}

#[derive(Debug, PartialEq, Eq)]
struct Equivalence {
    steps: Vec<Step>,
    pinned_survivors: BTreeSet<Cid>,
    final_state: Snapshot,
    transitions: Vec<(usize, u8, Cid)>,
}

#[derive(Debug, PartialEq, Eq)]
enum Observation {
    Head(Cid, bool),
    Deleted,
    Captured(Cid),
    Collected(GcReport),
    MissingRoot,
    MissingBlock(Cid),
    IncompleteGraph(Vec<Cid>),
    CasConflict(Cid, Cid),
}

#[derive(Debug, PartialEq, Eq)]
struct Step {
    observation: Observation,
    snapshot: Snapshot,
}

type BlockBytes = BTreeMap<Cid, Vec<u8>>;

#[derive(Debug, PartialEq, Eq)]
struct Snapshot {
    roots: Vec<Option<(Cid, BlockBytes)>>,
    pins: Vec<BlockBytes>,
    indexed: BTreeSet<Cid>,
}

fn snapshot(store: &ContentStore, root_ids: &[RootId], pins: &[Captured]) -> Snapshot {
    // Read through the validator and immutable block files, not capture(),
    // which would refresh the current GC generation while observing it.
    let state = store.inner.lock().unwrap();
    let blocks = |root: &Cid| {
        state
            .verify(&store.inner.blocks_dir, root, None)
            .unwrap()
            .0
            .into_iter()
            .map(|cid| {
                let bytes = store.inner.read(&cid).unwrap();
                (cid, bytes)
            })
            .collect()
    };
    let roots = root_ids
        .iter()
        .map(|&id| match state.root(id) {
            Ok(row) => {
                let reachable = blocks(&row.head_cid);
                Some((row.head_cid, reachable))
            }
            Err(StoreError::NotFound(MissingTarget::Root(missing))) if missing == id => None,
            Err(error) => panic!("unexpected root observation error: {error}"),
        })
        .collect();
    let pins = pins.iter().map(|pin| blocks(pin.cid())).collect();
    let indexed: BTreeSet<_> = state.blocks.keys().cloned().collect();
    assert!(state.blocks.values().all(|block| !block.deleting));
    let disk = std::fs::read_dir(&store.inner.blocks_dir)
        .unwrap()
        .map(|entry| Cid::parse(entry.unwrap().file_name().to_str().unwrap()).unwrap())
        .collect();
    assert_eq!(indexed, disk);
    Snapshot {
        roots,
        pins,
        indexed,
    }
}

fn observe(result: Result<Observation, StoreError>) -> Observation {
    match result {
        Ok(observation) => observation,
        Err(StoreError::NotFound(MissingTarget::Root(_))) => Observation::MissingRoot,
        Err(StoreError::NotFound(MissingTarget::Block(cid))) => Observation::MissingBlock(cid),
        Err(StoreError::IncompleteGraph { missing_cids }) => {
            Observation::IncompleteGraph(missing_cids)
        }
        Err(StoreError::CasConflict {
            expected_head_cid,
            actual_head_cid,
            ..
        }) => Observation::CasConflict(expected_head_cid, actual_head_cid),
        Err(error) => panic!("unexpected property failure: {error}"),
    }
}

#[test]
fn mr14_commit_observes_missing_child_between_gc_batches() {
    use crate::unixfs::file::{build_file_parent_node, FileChildMeta};

    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(TestClock::default());
    let store = ContentStore::open(config(dir.path(), &clock, 4, 2)).unwrap();
    let root = store.create_root(None).unwrap().0;
    let data = [7];
    let child = crate::blockstore::compute_cid(crate::blockstore::CODEC_RAW, &data);
    let (parent, bytes, _) = build_file_parent_node(&[FileChildMeta {
        cid: child.clone(),
        logical_size: 1,
        tsize: 1,
    }])
    .unwrap();
    // GC visits blocks in insertion order, so import the child first.
    let archive = super::codecs::archive(
        &parent,
        &[(child.clone(), data.to_vec()), (parent.clone(), bytes)],
    );
    store.import_car(archive.as_slice()).unwrap();
    let opts = GcOptions {
        max_deletions: NonZeroUsize::MIN,
        ..GcOptions::default()
    };

    assert_eq!(store.run_gc(opts).unwrap().deleted, 0);
    assert!(present(&store, &child));
    assert!(present(&store, &parent));

    clock.at(5, 5);
    assert_eq!(store.run_gc(opts).unwrap().deleted, 1);
    assert!(!present(&store, &child));
    assert!(present(&store, &parent));

    let result = store
        .commit(CommitRequest {
            root_id: root.root_id,
            expected_head_cid: Some(&root.head_cid),
            changes: &[set("/nested/file", &parent)],
        })
        .map(|outcome| Observation::Head(outcome.head_cid().clone(), outcome.changed()));
    assert_eq!(observe(result), Observation::IncompleteGraph(vec![child]));
    assert_eq!(
        store.get_root(root.root_id).unwrap().head_cid,
        root.head_cid
    );

    assert_eq!(store.run_gc(opts).unwrap().deleted, 1);
    assert!(!present(&store, &parent));
}

fn permutation_trace(order: &[usize], labels: &[usize], actions: &[(usize, u8)]) -> Equivalence {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(TestClock::default());
    let (tx, rx) = mpsc::sync_channel(128);
    let store = ContentStore::open(StoreConfig {
        event_hook: Arc::new(Hook {
            store: 0,
            watermark: Arc::default(),
            tx,
        }),
        ..config(dir.path(), &clock, 4, 2)
    })
    .unwrap();
    let mut ids = BTreeMap::new();
    for &logical in order {
        ids.insert(labels[logical], store.create_root(None).unwrap().0.root_id);
    }
    let mapping: BTreeMap<_, _> = labels
        .iter()
        .enumerate()
        .map(|(logical, name)| (ids[name], logical))
        .collect();
    let root_ids: Vec<_> = labels.iter().map(|label| ids[label]).collect();
    let mut steps = Vec::new();
    let cids: Vec<_> = (0..3)
        .map(|i| {
            use crate::unixfs::file::{build_file_parent_node, FileChildMeta};
            let data = [i];
            let raw = crate::blockstore::compute_cid(crate::blockstore::CODEC_RAW, &data);
            let (file, bytes, _) = build_file_parent_node(&[FileChildMeta {
                cid: raw.clone(),
                logical_size: 1,
                tsize: 1,
            }])
            .unwrap();
            let archive =
                super::codecs::archive(&file, &[(file.clone(), bytes), (raw, data.to_vec())]);
            store.import_car(archive.as_slice()).unwrap().root_cid
        })
        .collect();
    let mut pins = Vec::new();
    for (step, &(logical, op)) in actions.iter().enumerate() {
        clock.at(step as u64, step as i64);
        let id = ids[&labels[logical]];
        let result = match op {
            0..=2 => store
                .commit(CommitRequest {
                    root_id: id,
                    expected_head_cid: None,
                    changes: &[set("/nested/file", &cids[op as usize])],
                })
                .map(|outcome| Observation::Head(outcome.head_cid().clone(), outcome.changed())),
            3 => store.delete_root(id).map(|_| Observation::Deleted),
            4 => store.capture(&root_target(id, "/")).map(|view| {
                let observation = Observation::Captured(view.cid().clone());
                pins.push(view);
                observation
            }),
            5 => store
                .commit(CommitRequest {
                    root_id: id,
                    expected_head_cid: Some(&cids[0]),
                    changes: &[],
                })
                .map(|outcome| Observation::Head(outcome.head_cid().clone(), outcome.changed())),
            _ => store
                .run_gc(GcOptions {
                    max_candidates: NonZeroUsize::new(2).unwrap(),
                    max_deletions: NonZeroUsize::MIN,
                })
                .map(Observation::Collected),
        };
        steps.push(Step {
            observation: observe(result),
            snapshot: snapshot(&store, &root_ids, &pins),
        });
    }
    clock.at(actions.len() as u64 + 5, actions.len() as i64 + 5);
    sweep(&store);
    sweep(&store);
    let before = snapshot(&store, &root_ids, &pins);
    let retained_by_roots = || {
        before
            .roots
            .iter()
            .flatten()
            .flat_map(|(_, blocks)| blocks.keys().cloned())
    };
    assert_eq!(
        before.indexed,
        retained_by_roots()
            .chain(before.pins.iter().flat_map(|blocks| blocks.keys().cloned()))
            .collect()
    );
    drop(pins);
    sweep(&store);
    let final_state = snapshot(&store, &root_ids, &[]);
    assert_eq!(final_state.indexed, retained_by_roots().collect());
    let mut transitions = vec![];
    for (sequence, (_, token, event)) in rx.try_iter().enumerate() {
        assert_eq!(token, EventToken(sequence as u64 + 1));
        match event {
            RootEvent::Created { root_id, head_cid } => {
                transitions.push((mapping[&root_id], 0, head_cid))
            }
            RootEvent::HeadChanged {
                root_id,
                new_head_cid,
                ..
            } => transitions.push((mapping[&root_id], 1, new_head_cid)),
            RootEvent::Deleted {
                root_id,
                last_head_cid,
            } => transitions.push((mapping[&root_id], 2, last_head_cid)),
        }
    }
    transitions.sort_by_key(|&(id, _, _)| id);
    Equivalence {
        steps,
        pinned_survivors: before.indexed,
        final_state,
        transitions,
    }
}

fn property_config() -> ProptestConfig {
    if std::env::var_os("PROPTEST_CASES").is_some() {
        ProptestConfig::default()
    } else {
        ProptestConfig::with_cases(32)
    }
}

proptest! {
    #![proptest_config(property_config())]
    #[test]
    fn mr14_root_identity_and_host_label_permutation_equivalence(
        priorities in any::<[u16; 4]>(),
        labels in any::<[u16; 4]>(),
        actions in proptest::collection::vec((0..4usize, 0..7u8), 4..21),
    ) {
        let mut perm = [0, 1, 2, 3];
        perm.sort_by_key(|&i| (priorities[i], i));
        let mut names = [0, 1, 2, 3];
        names.sort_by_key(|&i| (labels[i], i));
        prop_assert_eq!(permutation_trace(&[0, 1, 2, 3], &[0, 1, 2, 3], &actions),
            permutation_trace(&perm, &names, &actions));
    }
}
