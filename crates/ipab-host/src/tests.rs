use crate::{
    AppRef, Error, Host, HostConfig, HostTarget, ProcessRecovery, RegistryPut, RegistryQuery,
    RootName, ServicePut, ServiceRuntime, WritableRoot,
};
use ipab_core_instance::{CommandSpec, LaunchError};
use ipab_core_store::{CommitRequest, ContentStore, GcOptions, StoreConfig};
use ipab_core_types::{Change, Cid, ContentPath, NodeDetails, Target, WriteCondition};
use rusqlite::params;
use std::{num::NonZeroUsize, path::Path, sync::Arc, time::Duration};

pub(crate) fn host(state: &Path) -> Host {
    recover(state)
        .activate(
            "test-endpoint".into(),
            Arc::new(|_| Err(LaunchError::Rejected("test runtime".into()))),
        )
        .unwrap()
}

fn recover(state: &Path) -> crate::RecoveredHost {
    Host::recover(
        HostConfig::new(state.to_owned()),
        ProcessRecovery::ConfirmedConverged,
    )
    .unwrap()
}

pub(crate) fn path(value: &str) -> ContentPath {
    ContentPath::parse(value).unwrap()
}

fn set(destination: &str, cid: Cid, condition: WriteCondition) -> Change {
    Change::Set {
        path: path(destination),
        cid,
        condition,
    }
}

#[test]
fn framed_page_accepts_exact_budget_and_rejects_unpageable_first_item() {
    const MAX: usize = 7 * 512 * 1024;
    let mut envelope = serde_json::json!({
        "jsonrpc":"2.0","id":"\"é","result":{"cursor":9007199254740991_u64,"entries":[]}
    });
    let empty = crate::encoded_size(&envelope).unwrap() + 1;
    let budget = crate::PageBudget::framed(MAX, empty).unwrap();
    let exact = "x".repeat(MAX - empty - 2);
    let page = crate::paginate("budget", Some(500), None, vec![exact.clone()], budget).unwrap();
    assert!(page.next_page_cursor.is_none());
    envelope["result"]["entries"] = serde_json::json!(page.entries);
    assert_eq!(crate::encoded_size(&envelope).unwrap() + 1, MAX);
    assert!(matches!(
        crate::paginate("budget", Some(500), None, vec![exact + "x"], budget),
        Err(Error::Limit)
    ));
}

pub(crate) async fn make_bundle(host: &Host) -> Cid {
    let connection = host.open_connection().unwrap();
    let mut changes = Vec::new();
    for (name, bytes) in [
        (
            "/fixture/.bundle.yaml",
            b"entry: entry.txt\ntype: type.yaml" as &[u8],
        ),
        ("/fixture/type.yaml", b"contentType: text/plain"),
        ("/fixture/entry.txt", b"fixture"),
    ] {
        changes.push(set(
            name,
            host.upload(bytes).unwrap().cid,
            WriteCondition::Overwrite,
        ));
    }
    host.write(connection, WritableRoot::Shared, None, changes)
        .await
        .unwrap();
    host.close_connection(connection);
    host.capture(&HostTarget::root(RootName::Shared, "/fixture").unwrap())
        .unwrap()
        .cid()
        .clone()
}

fn meta(host: &Host) -> serde_json::Value {
    let target = HostTarget::root(RootName::Applications, "/meta.json").unwrap();
    let bytes = host
        .capture(&target)
        .unwrap()
        .read_file_bounded(8192)
        .unwrap();
    serde_json::from_slice(&bytes).unwrap()
}

#[tokio::test]
async fn root_cas_copy_and_page_invalidation() {
    let state = tempfile::tempdir().unwrap();
    let host = host(state.path());
    let c = host.open_connection().unwrap();
    let target = |name, value| HostTarget::root(name, value).unwrap();
    let head = |name| host.stat(&target(name, "/")).unwrap().value.cid;
    let applications = head(RootName::Applications);
    let shared = head(RootName::Shared);
    let local = head(RootName::Local);
    assert_ne!(
        host.0.roots.id(RootName::Shared),
        host.0.roots.id(RootName::Local)
    );
    assert_eq!(
        host.stat(&target(RootName::Applications, "/apps"))
            .unwrap()
            .value
            .details,
        NodeDetails::Directory
    );
    let content = host.upload(b"example".as_slice()).unwrap().cid;
    let write = |name| set(name, content.clone(), WriteCondition::MustNotExist);
    host.write(
        c,
        WritableRoot::Shared,
        Some(shared.clone()),
        vec![write("/a"), write("/b")],
    )
    .await
    .unwrap();
    assert_ne!(head(RootName::Shared), shared);
    assert_eq!(head(RootName::Local), local);
    assert_eq!(head(RootName::Applications), applications);
    assert!(matches!(
        host.write(c, WritableRoot::Shared, Some(shared), vec![write("/stale")])
            .await,
        Err(Error::HeadMismatch)
    ));
    assert!(matches!(
        host.write(
            c,
            WritableRoot::Shared,
            None,
            vec![write("/half"), write("/a")]
        )
        .await,
        Err(Error::ConditionFailed)
    ));
    assert_eq!(
        host.stat(&target(RootName::Shared, "/half")),
        Err(Error::ContentNotFound)
    );
    let page = host
        .list_directory(&target(RootName::Shared, "/"), Some(1), None)
        .unwrap();
    let token = page.value.next_page_cursor.unwrap();
    host.copy_from(
        c,
        target(RootName::Shared, "/a"),
        WritableRoot::Local,
        path("/copy"),
        None,
        WriteCondition::MustNotExist,
    )
    .await
    .unwrap();
    assert_eq!(
        host.stat(&target(RootName::Local, "/copy"))
            .unwrap()
            .value
            .cid,
        content
    );
    assert_eq!(
        host.stat(&target(RootName::Shared, "/a"))
            .unwrap()
            .value
            .cid,
        content
    );
    host.write(
        c,
        WritableRoot::Shared,
        None,
        vec![Change::Delete {
            path: path("/a"),
            ignore_missing: false,
        }],
    )
    .await
    .unwrap();
    assert_eq!(
        host.stat(&target(RootName::Shared, "/a")),
        Err(Error::ContentNotFound)
    );
    assert!(matches!(
        host.list_directory(&target(RootName::Shared, "/"), Some(1), Some(&token)),
        Err(Error::InvalidPageCursor)
    ));
    assert_eq!(
        host.stat(&target(RootName::Local, "/copy"))
            .unwrap()
            .value
            .cid,
        content
    );
    assert_eq!(
        HostTarget::root(RootName::Shared, "/../a"),
        Err(Error::Invalid("path"))
    );
    assert!(!host
        .write(c, WritableRoot::Local, None, vec![])
        .await
        .unwrap()
        .changed());
    host.shutdown().await.unwrap();
}

#[tokio::test]
async fn unknown_roots_are_quarantined_and_only_owned_expired_leases_retire() {
    let state = tempfile::tempdir().unwrap();
    let host = host(state.path());
    let content = host.upload(b"protected".as_slice()).unwrap().cid;
    let lease = host.lease(Some(&content), Duration::from_secs(30)).unwrap();
    let borrowed = host.borrow_lease(lease.id, ContentPath::root()).unwrap();
    assert_eq!(
        host.release_lease(lease.id, lease.epoch),
        Err(Error::ConditionFailed)
    );
    let renewed = host
        .renew_lease(lease.id, lease.epoch, Duration::from_secs(60))
        .unwrap();
    assert!(matches!(
        host.release_lease(lease.id, lease.epoch),
        Err(Error::RevisionMismatch { .. })
    ));
    assert_eq!(borrowed.captured().cid(), &content);
    let options = || GcOptions {
        max_candidates: NonZeroUsize::new(128).unwrap(),
        max_deletions: NonZeroUsize::new(128).unwrap(),
    };
    host.gc(options()).unwrap();
    assert_eq!(
        borrowed.captured().read_file_bounded(20).unwrap(),
        b"protected"
    );
    drop(borrowed);
    let unknown = host.0.store.create_root(Some(&content)).unwrap().0.root_id;
    host.db()
        .unwrap()
        .execute(
            "UPDATE root_map SET expires_at = 0 WHERE kind = 'lease'",
            [],
        )
        .unwrap();
    host.shutdown().await.unwrap();
    drop(host);

    let host = self::host(state.path());
    assert_eq!(host.quarantined_roots(), &[unknown]);
    assert!(matches!(
        host.borrow_lease(renewed.id, ContentPath::root()),
        Err(Error::NotFound)
    ));
    assert_eq!(host.reap_leases().unwrap(), 0);
    host.gc(options()).unwrap();
    assert_eq!(
        host.0
            .store
            .capture(&Target::Root {
                root_id: unknown,
                path: ContentPath::root()
            })
            .unwrap()
            .read_file_bounded(20)
            .unwrap(),
        b"protected"
    );
    host.shutdown().await.unwrap();
}

#[tokio::test]
async fn app_folder_atomic_install_and_uninstall_monotone_generation() {
    let state = tempfile::tempdir().unwrap();
    let host = host(state.path());
    let cid = make_bundle(&host).await;
    let a = host
        .install_app("a".into(), cid.clone())
        .await
        .unwrap()
        .value;
    let b = host
        .install_app("b".into(), cid.clone())
        .await
        .unwrap()
        .value;
    let original = meta(&host);
    assert_eq!(original["next_generation"], 3);
    assert_eq!(original["apps"]["b"]["app_cid"], cid.as_str());
    assert_eq!(
        original["apps"]["b"]["installed_at"],
        b.installed_at.as_str()
    );
    assert_eq!(
        host.install_app("a".into(), cid.clone()).await,
        Err(Error::AlreadyInstalled)
    );
    assert_eq!(meta(&host), original);

    // Change the HEAD without updating the host's derived index. The install
    // must not touch either of its authority locations on failing the L0 CAS.
    let root = host.0.roots.id(RootName::Applications);
    let conflict = host
        .0
        .store
        .commit(CommitRequest {
            root_id: root,
            expected_head_cid: None,
            changes: &[Change::Mkdir {
                path: path("/external"),
            }],
        })
        .unwrap();
    assert_eq!(
        host.install_app("c".into(), cid.clone()).await,
        Err(Error::HeadMismatch)
    );
    assert_eq!(meta(&host), original);
    assert_eq!(
        host.0.store.get_root(root).unwrap().head_cid,
        *conflict.head_cid()
    );
    assert_eq!(
        host.stat(&HostTarget::root(RootName::Applications, "/apps/c").unwrap()),
        Err(Error::ContentNotFound)
    );
    host.shutdown().await.unwrap();
    drop(host);

    let host = self::host(state.path());
    assert_eq!(
        host.app_list(None, None).unwrap().value.entries,
        vec![a.clone(), b.clone()]
    );
    assert_eq!(
        host.uninstall_app("a".into())
            .await
            .unwrap()
            .value
            .uninstalled_generation,
        a.app.generation
    );
    let after = meta(&host);
    assert!(after["apps"].get("a").is_none());
    assert_eq!(after["apps"]["b"], original["apps"]["b"]);
    assert_eq!(after["next_generation"], original["next_generation"]);
    assert!(
        host.install_app("a".into(), cid)
            .await
            .unwrap()
            .value
            .app
            .generation
            > b.app.generation
    );
    host.shutdown().await.unwrap();
}

fn bind(app: &AppRef, other: &AppRef, tid: &Cid) -> RegistryPut {
    RegistryPut {
        artifact_tid: tid.clone(),
        title: Some("Title".into()),
        description: Some("Description".into()),
        app_ids: vec![app.app_id.clone(), app.app_id.clone(), other.app_id.clone()],
        default_app_id: Some(app.app_id.clone()),
        expected_rev: None,
    }
}

fn service(app: &str) -> ServicePut {
    ServicePut {
        service_id: "unit".into(),
        title: Some("Title".into()),
        description: Some("Description".into()),
        app_id: app.into(),
        app_args: vec!["arg".into()],
        enabled: false,
        expected_rev: None,
    }
}

#[tokio::test]
async fn registry_exact_budget_validates_members_and_only_explicit_delete_removes_binding() {
    let state = tempfile::tempdir().unwrap();
    let host = host(state.path());
    let cid = make_bundle(&host).await;
    let artifact_tid = match host
        .stat(&HostTarget::cid(cid.clone()))
        .unwrap()
        .value
        .details
    {
        NodeDetails::Bundle(info) => info.tid,
        _ => panic!("expected bundle"),
    };
    let mut app_ids = Vec::new();
    for n in 0..64 {
        let id = format!("app-{n:02}");
        host.install_app(id.clone(), cid.clone()).await.unwrap();
        app_ids.push(id);
    }
    let input = RegistryPut {
        artifact_tid: artifact_tid.clone(),
        title: None,
        description: Some(String::new()),
        app_ids,
        default_app_id: Some("app-63".into()),
        expected_rev: None,
    };
    let first = host.registry_set(input.clone()).unwrap().value;
    assert_eq!(first.app_ids.len(), 64);
    let mut next = first.clone();
    next.rev += 1;
    let remaining = 8192 - crate::encoded_size(&next).unwrap();
    let mut exact = input.clone();
    exact.description = Some("x".repeat(remaining));
    exact.expected_rev = Some(first.rev);
    let exact = host.registry_set(exact).unwrap().value;
    assert_eq!(crate::encoded_size(&exact).unwrap(), 8192);

    let mut too_big = input.clone();
    too_big.description = Some("x".repeat(remaining + 1));
    assert_eq!(host.registry_set(too_big), Err(Error::Limit));
    let mut empty = input.clone();
    empty.app_ids.clear();
    assert_eq!(host.registry_set(empty), Err(Error::Invalid("appIds")));
    let mut wrong_default = input.clone();
    wrong_default.default_app_id = Some("unlisted".into());
    assert_eq!(
        host.registry_set(wrong_default),
        Err(Error::Invalid("defaultAppId"))
    );
    let mut missing = input;
    missing.app_ids[0] = "not-installed".into();
    assert_eq!(host.registry_set(missing), Err(Error::NotInstalled));
    assert_eq!(host.registry_get(&artifact_tid).unwrap().value, exact);
    assert!(matches!(
        host.registry_delete(artifact_tid.clone(), Some(first.rev)),
        Err(Error::RevisionMismatch { .. })
    ));
    host.registry_delete(artifact_tid.clone(), Some(exact.rev))
        .unwrap();
    assert_eq!(host.registry_get(&artifact_tid), Err(Error::NotFound));
    assert_eq!(
        host.registry_delete(artifact_tid, None),
        Err(Error::NotFound)
    );
    host.shutdown().await.unwrap();
}

#[tokio::test]
async fn generation_exhaustion_does_not_change_the_app_folder() {
    let state = tempfile::tempdir().unwrap();
    let host = host(state.path());
    let cid = make_bundle(&host).await;
    let mut metadata = meta(&host);
    metadata["next_generation"] = crate::MAX_INTEGER.into();
    let bytes = serde_json::to_vec(&metadata).unwrap();
    let high_water = host.upload(bytes.as_slice()).unwrap().cid;
    let root = host.0.roots.id(RootName::Applications);
    let head = host.0.store.get_root(root).unwrap().head_cid;
    let changed = host
        .0
        .store
        .commit(CommitRequest {
            root_id: root,
            expected_head_cid: Some(&head),
            changes: &[set("/meta.json", high_water, WriteCondition::Overwrite)],
        })
        .unwrap();
    host.shutdown().await.unwrap();
    drop(host);

    let host = self::host(state.path());
    assert_eq!(
        host.install_app("overflow".into(), cid).await,
        Err(Error::GenerationExhausted)
    );
    assert_eq!(
        host.0.store.get_root(root).unwrap().head_cid,
        *changed.head_cid()
    );
    assert_eq!(meta(&host), metadata);
    assert!(host.app_list(None, None).unwrap().value.entries.is_empty());
    host.shutdown().await.unwrap();
}

#[tokio::test]
async fn registry_replace_real_tid_and_uninstall_pruning() {
    let state = tempfile::tempdir().unwrap();
    let host = host(state.path());
    let cid = make_bundle(&host).await;
    let a = host
        .install_app("a".into(), cid.clone())
        .await
        .unwrap()
        .value;
    let b = host
        .install_app("b".into(), cid.clone())
        .await
        .unwrap()
        .value;
    let tid = a.bundle.tid;
    let mut input = bind(&a.app, &b.app, &tid);
    input.expected_rev = Some(1);
    assert_eq!(host.registry_set(input.clone()), Err(Error::NotFound));
    input.expected_rev = None;
    let original = host.registry_set(input.clone()).unwrap().value;
    assert_eq!(original.app_ids, ["a", "b"]);
    let mut oversized = input.clone();
    oversized.description = Some("\u{00e9}".repeat(4096));
    assert_eq!(host.registry_set(oversized), Err(Error::Limit));
    assert_eq!(host.registry_get(&tid).unwrap().value, original);
    assert_eq!(
        host.registry_resolve(&RegistryQuery::Target(HostTarget::cid(cid)), None)
            .unwrap()
            .value
            .app,
        a.app
    );
    input.app_ids = vec!["b".into(); 65];
    assert_eq!(host.registry_set(input), Err(Error::Limit));
    let replacement = RegistryPut {
        artifact_tid: tid.clone(),
        title: None,
        description: None,
        app_ids: vec!["a".into(), "b".into()],
        default_app_id: None,
        expected_rev: Some(original.rev),
    };
    let updated = host.registry_set(replacement.clone()).unwrap().value;
    assert!(
        updated.title.is_none()
            && updated.description.is_none()
            && updated.default_app_id.is_none()
    );
    assert_eq!(
        host.registry_resolve(&RegistryQuery::Tid(tid.clone()), None),
        Err(Error::Unmapped)
    );
    assert_eq!(
        host.registry_resolve(&RegistryQuery::Tid(tid.clone()), Some("b"))
            .unwrap()
            .value
            .app,
        b.app
    );
    assert!(matches!(
        host.registry_set(replacement),
        Err(Error::RevisionMismatch { .. })
    ));
    assert_eq!(host.registry_get(&tid).unwrap().value, updated);

    let original = host.registry_set(bind(&a.app, &b.app, &tid)).unwrap().value;
    host.uninstall_app("a".into()).await.unwrap();
    let pruned = host.registry_get(&tid).unwrap().value;
    assert!(pruned.rev > original.rev);
    assert_eq!(pruned.app_ids, ["b"]);
    assert_eq!(pruned.default_app_id, None);
    host.uninstall_app("b".into()).await.unwrap();
    assert_eq!(host.registry_get(&tid), Err(Error::NotFound));
    host.shutdown().await.unwrap();
}

#[tokio::test]
async fn failed_intent_write_preserves_content_and_fails_closed() {
    let state = tempfile::tempdir().unwrap();
    let host = host(state.path());
    let cid = make_bundle(&host).await;
    host.install_app("app".into(), cid).await.unwrap();
    let previous = meta(&host);
    host.db()
        .unwrap()
        .execute_batch(
            "CREATE TRIGGER stop_intent BEFORE INSERT ON uninstalling
         BEGIN SELECT RAISE(ABORT, 'test fault'); END;",
        )
        .unwrap();
    assert_eq!(host.uninstall_app("app".into()).await, Err(Error::Io));
    assert_eq!(meta(&host), previous);
    assert_eq!(host.open_connection(), Err(Error::Forbidden));
    assert_eq!(host.service_set(service("app")), Err(Error::Forbidden));
    host.shutdown().await.unwrap();
}

#[tokio::test]
async fn recovery_requires_convergence_and_completes_intent_with_orphan_cleanup() {
    let state = tempfile::tempdir().unwrap();
    let host = host(state.path());
    let cid = make_bundle(&host).await;
    let a = host
        .install_app("a".into(), cid.clone())
        .await
        .unwrap()
        .value;
    let b = host.install_app("b".into(), cid).await.unwrap().value;
    let tid = a.bundle.tid.clone();
    host.registry_set(bind(&a.app, &b.app, &tid)).unwrap();
    host.service_set(service("a")).unwrap();
    host.db()
        .unwrap()
        .execute(
            "INSERT INTO uninstalling VALUES (?1,?2,?3)",
            params!["a", a.app.generation, a.app.app_cid.as_str()],
        )
        .unwrap();
    host.shutdown().await.unwrap();
    drop(host);
    assert!(matches!(
        Host::recover(
            HostConfig::new(state.path().to_owned()),
            ProcessRecovery::Unknown
        ),
        Err(Error::RecoveryRequired)
    ));
    let store = ContentStore::open(StoreConfig::new(state.path().join("content"))).unwrap();
    assert!(store.list_roots().unwrap().iter().any(|root| store
        .capture(&Target::Root {
            root_id: root.root_id,
            path: path("/apps/a")
        })
        .is_ok()));
    drop(store);

    let host = self::host(state.path());
    assert_eq!(host.app_list(None, None).unwrap().value.entries, vec![b]);
    assert_eq!(host.registry_get(&tid).unwrap().value.app_ids, ["b"]);
    assert_eq!(host.service_get("unit"), Err(Error::ServiceNotFound));
    let intents: usize = host
        .db()
        .unwrap()
        .query_row("SELECT count(*) FROM uninstalling", [], |r| r.get(0))
        .unwrap();
    assert_eq!(intents, 0);
    host.shutdown().await.unwrap();
}

#[tokio::test]
async fn recovery_prunes_post_commit_and_unmarked_orphans_without_deleting_a_new_generation() {
    let state = tempfile::tempdir().unwrap();
    let host = host(state.path());
    let cid = make_bundle(&host).await;
    let old = host
        .install_app("app".into(), cid.clone())
        .await
        .unwrap()
        .value;
    let other = host
        .install_app("other".into(), cid.clone())
        .await
        .unwrap()
        .value;
    let tid = old.bundle.tid;
    host.registry_set(bind(&old.app, &other.app, &tid)).unwrap();
    host.service_set(service("app")).unwrap();
    let (binding, service): (String, String) = {
        let db = host.db().unwrap();
        (
            db.query_row(
                "SELECT record FROM registry WHERE tid=?1",
                [tid.as_str()],
                |r| r.get(0),
            )
            .unwrap(),
            db.query_row("SELECT record FROM services WHERE id='unit'", [], |r| {
                r.get(0)
            })
            .unwrap(),
        )
    };
    host.uninstall_app("app".into()).await.unwrap();
    let fresh = host.install_app("app".into(), cid).await.unwrap().value;
    let current = meta(&host);
    {
        let db = host.db().unwrap();
        db.execute(
            "UPDATE registry SET record=?2 WHERE tid=?1",
            params![tid.as_str(), binding],
        )
        .unwrap();
        db.execute("INSERT INTO services VALUES ('unit',?1)", [&service])
            .unwrap();
    }
    host.shutdown().await.unwrap();
    drop(host);

    // No surviving intent: stale configured generations must still be pruned.
    let host = self::host(state.path());
    assert_eq!(host.registry_get(&tid).unwrap().value.app_ids, ["other"]);
    assert_eq!(host.service_get("unit"), Err(Error::ServiceNotFound));
    {
        let db = host.db().unwrap();
        db.execute(
            "INSERT INTO uninstalling VALUES (?1,?2,?3)",
            params!["app", old.app.generation, old.app.app_cid.as_str()],
        )
        .unwrap();
        let mut stale: serde_json::Value = serde_json::from_str(&service).unwrap();
        stale["app"]["id"] = "other".into();
        stale["app"]["generation"] = other.app.generation.into();
        db.execute(
            "INSERT INTO services VALUES ('unit',?1)",
            [stale.to_string()],
        )
        .unwrap();
    }
    host.shutdown().await.unwrap();
    drop(host);

    // An old intent cannot remove an independently valid new installation.
    let host = self::host(state.path());
    assert_eq!(meta(&host), current);
    assert_eq!(
        host.app_list(None, None).unwrap().value.entries,
        [fresh, other]
    );
    assert_eq!(host.service_get("unit").unwrap().value.app_id, "other");
    assert_eq!(
        host.db()
            .unwrap()
            .query_row("SELECT count(*) FROM uninstalling", [], |r| r
                .get::<_, u64>(0))
            .unwrap(),
        0
    );
    host.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn uninstall_intent_denies_admission_and_waits_for_launch_worker_to_converge() {
    let state = tempfile::tempdir().unwrap();
    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let entered_tx = std::sync::Mutex::new(Some(entered_tx));
    let release_rx = std::sync::Mutex::new(release_rx);
    let missing = state.path().join("no-program");
    let host = recover(state.path())
        .activate(
            "test-endpoint".into(),
            Arc::new(move |_| {
                entered_tx.lock().unwrap().take().unwrap().send(()).unwrap();
                release_rx
                    .lock()
                    .unwrap()
                    .recv_timeout(Duration::from_secs(10))
                    .unwrap();
                Ok(CommandSpec {
                    program: missing.clone(),
                    args: vec![],
                    extra_env: Default::default(),
                })
            }),
        )
        .unwrap();
    let cid = make_bundle(&host).await;
    let installed = host
        .install_app("app".into(), cid.clone())
        .await
        .unwrap()
        .value;
    let a = installed.app;
    let binding = bind(&a, &a, &installed.bundle.tid);
    host.registry_set(binding.clone()).unwrap();
    let connection = host.open_connection().unwrap();
    let mut authority = host
        .subscribe_authority(connection, None, Some(vec![crate::EventTopic::App]))
        .unwrap()
        .value;
    let mut put = service("app");
    put.enabled = true;
    host.service_set(put).unwrap();
    tokio::time::timeout(Duration::from_secs(10), entered_rx)
        .await
        .unwrap()
        .unwrap();
    let record = host.gate().unwrap().instances.for_app(&a).pop().unwrap();
    // Wait for the publisher to pass the registration events before subscribing.
    host.0.events.emit(crate::Event::App {
        app_id: "test-registration-fence".into(),
    });
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if matches!(authority.recv().await.unwrap(), crate::AuthorityMessage::Event {event,..}
                if matches!(event.as_ref(), crate::Event::App {app_id} if app_id == "test-registration-fence")) { break; }
        }
    }).await.unwrap();
    let mut registry = host
        .subscribe_authority(connection, None, Some(vec![crate::EventTopic::Registry]))
        .unwrap()
        .value;
    let mut instances = host
        .subscribe_authority(
            connection,
            None,
            Some(vec![crate::EventTopic::Instance {
                instance_id: Some(record.id),
            }]),
        )
        .unwrap()
        .value;
    let mut services = host
        .subscribe_authority(connection, None, Some(vec![crate::EventTopic::Service]))
        .unwrap()
        .value;
    let uninstall = {
        let host = host.clone();
        tokio::spawn(async move { host.uninstall_app("app".into()).await })
    };
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if host.gate().unwrap().apps.intents.contains_key("app") {
                break;
            }
            assert!(authority.recv().await.is_some());
        }
    })
    .await
    .unwrap();
    assert!(!uninstall.is_finished());
    tokio::time::timeout(Duration::from_secs(10), async {
        assert!(matches!(registry.recv().await, Some(crate::AuthorityMessage::Event {event,..})
            if matches!(event.as_ref(), crate::Event::Registry {artifact_tid,..} if artifact_tid == &installed.bundle.tid)));
        assert_eq!(host.registry_get(&installed.bundle.tid), Err(Error::NotFound));
        assert!(matches!(instances.recv().await, Some(crate::AuthorityMessage::Event {event,..})
            if matches!(event.as_ref(), crate::Event::Instance {instance_id} if *instance_id == record.id)));
        assert_eq!(host.instance_get(record.id, false).unwrap().value.state, ipab_core_types::InstanceState::Stopping);
        assert!(matches!(services.recv().await, Some(crate::AuthorityMessage::Event {event,..})
            if matches!(event.as_ref(), crate::Event::Service {service_id,..} if service_id == "unit")));
        assert_eq!(host.service_get("unit").unwrap().value.runtime, ServiceRuntime::Stopping(record.id.to_string()));
    }).await.unwrap();
    assert!(!uninstall.is_finished());
    let config_revision = || {
        host.db()
            .unwrap()
            .query_row("SELECT rev FROM config_rev WHERE singleton=1", [], |row| {
                row.get::<_, u64>(0)
            })
            .unwrap()
    };
    let before = config_revision();
    assert_eq!(
        host.install_app("app".into(), cid).await,
        Err(Error::Uninstalling)
    );
    assert_eq!(host.service_set(service("app")), Err(Error::Uninstalling));
    assert_eq!(host.service_enable("unit", false), Err(Error::Uninstalling));
    assert_eq!(host.registry_set(binding), Err(Error::Uninstalling));
    assert_eq!(config_revision(), before);
    assert!(matches!(
        host.instance_start(
            crate::LaunchTarget::App {
                app_id: "app".into(),
                target: None
            },
            Default::default(),
        )
        .await,
        Err(Error::Uninstalling)
    ));
    assert!(meta(&host)["apps"].get("app").is_some());
    let mut duplicate = {
        let host = host.clone();
        crate::blocking(move || host.begin_uninstall("app".into()))
            .await
            .unwrap()
    };
    assert!(host.gate().unwrap().apps.cleanups["app"].same_channel(&duplicate));
    release_tx.send(()).unwrap();
    let result = uninstall.await.unwrap().unwrap().value;
    assert_eq!(
        duplicate
            .wait_for(Option::is_some)
            .await
            .unwrap()
            .as_ref()
            .unwrap()
            .as_ref(),
        Ok(&result),
    );
    assert_eq!(result.uninstalled_generation, a.generation);
    assert_eq!(
        record.wait_terminal().await.reason,
        ipab_core_types::ExitReason::Cancelled
    );
    assert!(meta(&host)["apps"].get("app").is_none());
    host.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn service_put_revisions_failed_persistence_and_explicit_reset() {
    let state = tempfile::tempdir().unwrap();
    let launch = || {
        let mut config = HostConfig::new(state.path().to_owned());
        config.restart.max_failures = 1;
        Host::recover(config, ProcessRecovery::ConfirmedConverged)
            .unwrap()
            .activate(
                "test-endpoint".into(),
                Arc::new(|_| Err(LaunchError::Rejected("test runtime".into()))),
            )
            .unwrap()
    };
    let host = launch();
    let cid = make_bundle(&host).await;
    host.install_app("app".into(), cid).await.unwrap();
    let mut put = service("app");
    put.expected_rev = Some(99);
    assert_eq!(host.service_set(put.clone()), Err(Error::NotFound));
    put.expected_rev = None;
    let first = host.service_set(put.clone()).unwrap().value;
    put.expected_rev = Some(first.rev + 1);
    assert!(matches!(
        host.service_set(put.clone()),
        Err(Error::RevisionMismatch { .. })
    ));
    assert_eq!(host.service_get("unit").unwrap().value, first);
    put.expected_rev = Some(first.rev);
    put.title = None;
    put.description = None;
    put.app_args.clear();
    let replaced = host.service_set(put).unwrap().value;
    assert!(
        replaced.title.is_none() && replaced.description.is_none() && replaced.app_args.is_empty()
    );
    let conn = host.open_connection().unwrap();
    let mut events = host
        .subscribe_authority(conn, None, Some(vec![crate::EventTopic::Service]))
        .unwrap()
        .value;
    host.service_enable("unit", false).unwrap();
    tokio::time::timeout(Duration::from_secs(15), async {
        while host.service_get("unit").unwrap().value.runtime != ServiceRuntime::Failed {
            assert!(events.recv().await.is_some());
        }
    })
    .await
    .unwrap();
    let failed = host.service_get("unit").unwrap().value;
    assert_eq!(failed.consecutive_failures, 1);
    assert!(failed.enabled);
    host.shutdown().await.unwrap();
    drop(host);

    let host = launch();
    assert_eq!(host.service_get("unit").unwrap().value, failed);
    assert_eq!(
        host.service_enable("unit", false),
        Err(Error::ServiceFailed)
    );
    assert_eq!(
        host.service_enable("unit", true)
            .unwrap()
            .value
            .consecutive_failures,
        0
    );
    host.service_delete("unit".into()).await.unwrap();
    assert_eq!(host.service_get("unit"), Err(Error::ServiceNotFound));
    host.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn service_reenable_does_not_spawn_until_the_stopping_registration_exits() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let state = tempfile::tempdir().unwrap();
    let (entered_tx, mut entered) = tokio::sync::mpsc::unbounded_channel();
    let (release, hold) = std::sync::mpsc::channel();
    let hold = std::sync::Mutex::new(hold);
    let calls = Arc::new(AtomicUsize::new(0));
    let launches = calls.clone();
    let host = recover(state.path())
        .activate(
            "test-endpoint".into(),
            Arc::new(move |ctx| {
                let attempt = launches.fetch_add(1, Ordering::AcqRel);
                entered_tx.send(ctx.instance_id).unwrap();
                if attempt == 0 {
                    hold.lock()
                        .unwrap()
                        .recv_timeout(Duration::from_secs(10))
                        .unwrap();
                }
                Err(LaunchError::Rejected(
                    "fixture stops without spawning".into(),
                ))
            }),
        )
        .unwrap();
    let cid = make_bundle(&host).await;
    host.install_app("app".into(), cid.clone()).await.unwrap();
    host.install_app("other".into(), cid).await.unwrap();
    let mut put = service("app");
    put.enabled = true;
    host.service_set(put).unwrap();
    let first = tokio::time::timeout(Duration::from_secs(10), entered.recv())
        .await
        .unwrap()
        .unwrap();
    let record = host.gate().unwrap().instances.get(first).unwrap();
    assert_eq!(
        host.service_disable("unit", crate::StopMode::Force)
            .unwrap()
            .value
            .runtime,
        ServiceRuntime::Stopping(first.to_string()),
    );
    assert_eq!(host.service_set(service("other")), Err(Error::ServiceState));
    let reenabled = host.service_enable("unit", false).unwrap().value;
    assert!(reenabled.enabled);
    assert_eq!(
        reenabled.runtime,
        ServiceRuntime::Stopping(first.to_string())
    );
    assert_eq!(host.gate().unwrap().instances.all().len(), 1);
    assert_eq!(calls.load(Ordering::Acquire), 1);
    assert!(entered.try_recv().is_err());
    release.send(()).unwrap();
    let termination = record.wait_terminal().await;
    assert!(termination.active_stop);
    let next = tokio::time::timeout(Duration::from_secs(10), entered.recv())
        .await
        .unwrap()
        .unwrap();
    assert_ne!(first, next);
    assert_eq!(calls.load(Ordering::Acquire), 2);
    host.service_delete("unit".into()).await.unwrap();
    host.shutdown().await.unwrap();
}
