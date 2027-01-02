use crate::{
    config, events::Event, now_ms, utc, Error, Host, Page, Result, RootName, Snapshot, MAX_INTEGER,
};
use ipab_core_store::{CommitRequest, ContentStore, DirListOptions};
use ipab_core_types::{
    BundleInfo, Change, Cid, ContentPath, NodeDetails, NodeKind, RootId, Target, Time,
    WriteCondition,
};
use rusqlite::{params, Connection as Db};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    num::NonZeroUsize,
};
use tokio::sync::watch;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AppRef {
    pub app_id: String,
    pub generation: u64,
    pub app_cid: Cid,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InstalledApp {
    pub app: AppRef,
    pub installed_at: Time,
    pub bundle: BundleInfo,
}

impl Serialize for InstalledApp {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        let manifest = &self.bundle.manifest;
        let mut m = serde_json::json!({
            "entry":manifest.entry.as_str(), "type":manifest.r#type.as_str()
        });
        if let Some(title) = &manifest.title {
            m["title"] = title.as_str().into();
        }
        if let Some(description) = &manifest.description {
            m["description"] = description.as_str().into();
        }
        if let Some(preview) = &manifest.preview {
            m["preview"] = preview.as_str().into();
        }
        serde_json::json!({
            "appId":self.app.app_id, "appCid":self.app.app_cid.as_str(),
            "installGeneration":self.app.generation, "installedAt":self.installed_at.as_str(),
            "manifest":m, "tid":self.bundle.tid.as_str()
        })
        .serialize(serializer)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Uninstalled {
    pub app_id: String,
    pub uninstalled_generation: u64,
    pub killed_instances: usize,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct AppMeta {
    install_generation: u64,
    app_cid: String,
    installed_at: String,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Metadata {
    next_generation: u64,
    apps: BTreeMap<String, AppMeta>,
}

pub(crate) struct Apps {
    meta: Metadata,
    meta_cid: Cid,
    head: Cid,
    pub installed: BTreeMap<String, InstalledApp>,
    pub intents: BTreeMap<String, AppRef>,
    pub cleanups: HashMap<String, watch::Receiver<Option<Result<Uninstalled>>>>,
}

impl Apps {
    pub fn lookup(&self, id: &str) -> Result<&AppRef> {
        if self.intents.contains_key(id) {
            return Err(Error::Uninstalling);
        }
        self.installed
            .get(id)
            .map(|a| &a.app)
            .ok_or(Error::NotInstalled)
    }

    pub fn authorize(&self, app: &AppRef) -> Result<()> {
        if self.lookup(&app.app_id)? != app {
            return Err(Error::Forbidden);
        }
        Ok(())
    }

    pub fn valid_generation(&self, id: &str, generation: u64) -> bool {
        self.lookup(id)
            .is_ok_and(|app| app.generation == generation)
    }
}

pub(crate) fn validate_id(id: &str) -> Result<()> {
    let alnum = |c: u8| c.is_ascii_lowercase() || c.is_ascii_digit();
    if id.len() > 64
        || !id.bytes().next().is_some_and(alnum)
        || id
            .bytes()
            .any(|c| !alnum(c) && !matches!(c, b'.' | b'_' | b'-'))
    {
        return Err(Error::Invalid("appId"));
    }
    Ok(())
}

fn path(s: &str) -> ContentPath {
    ContentPath::parse(s).expect("validated application path")
}
fn app_path(id: &str) -> ContentPath {
    path(&format!("/apps/{id}"))
}

fn root_target(root_id: RootId) -> Target {
    Target::Root {
        root_id,
        path: ContentPath::root(),
    }
}

const MAX_METADATA_BYTES: usize = 64 * 1024 * 1024;

fn upload_metadata(store: &ContentStore, meta: &Metadata) -> Result<Cid> {
    let bytes = serde_json::to_vec(meta).map_err(|_| Error::Io)?;
    if bytes.len() > MAX_METADATA_BYTES {
        return Err(Error::Limit);
    }
    Ok(store.upload_file(bytes.as_slice())?.cid)
}

fn set(path: ContentPath, cid: Cid, condition: WriteCondition) -> Change {
    Change::Set {
        path,
        cid,
        condition,
    }
}

pub(crate) fn recover(
    store: &ContentStore,
    root: RootId,
    db: &mut Db,
    ready: bool,
    #[cfg(feature = "test-checkpoints")] checkpoints: &crate::TestCheckpoints,
) -> Result<Apps> {
    let folder = store.capture(&root_target(root))?;
    if !ready && folder.raw_dir_links()?.next().transpose()?.is_none() {
        let meta = Metadata {
            next_generation: 1,
            apps: BTreeMap::new(),
        };
        let cid = upload_metadata(store, &meta)?;
        store.commit(CommitRequest {
            root_id: root,
            expected_head_cid: Some(folder.cid()),
            changes: &[
                Change::Mkdir {
                    path: path("/apps"),
                },
                set(path("/meta.json"), cid, WriteCondition::MustNotExist),
            ],
        })?;
    }
    let mut apps = read_folder(store, root)?;
    {
        let mut stmt = db.prepare("SELECT app_id,generation,cid FROM uninstalling")?;
        let mut rows = stmt.query([])?;
        while let Some(row) = rows.next()? {
            let id: String = row.get(0)?;
            validate_id(&id).map_err(|_| Error::Io)?;
            let generation: u64 = row.get(1)?;
            if generation == 0 || generation >= apps.meta.next_generation {
                return Err(Error::Io);
            }
            let app_cid = Cid::parse(&row.get::<_, String>(2)?).map_err(|_| Error::Io)?;
            apps.intents.insert(
                id.clone(),
                AppRef {
                    app_id: id,
                    generation,
                    app_cid,
                },
            );
        }
    }
    #[cfg(feature = "test-checkpoints")]
    checkpoints.reach("before-recovery-delete")?;
    for intent in apps.intents.values().cloned().collect::<Vec<_>>() {
        if let Some(actual) = apps.installed.get(&intent.app_id) {
            if actual.app.generation < intent.generation
                || (actual.app.generation == intent.generation && actual.app != intent)
            {
                return Err(Error::Io);
            }
            if actual.app == intent {
                let mut meta = apps.meta.clone();
                meta.apps.remove(&intent.app_id);
                let cid = upload_metadata(store, &meta)?;
                remove_entry(store, root, &mut apps, &intent, meta, cid)?;
            }
        }
    }
    #[cfg(feature = "test-checkpoints")]
    checkpoints.reach("after-recovery-delete")?;
    let tx = db.transaction()?;
    #[cfg(feature = "test-checkpoints")]
    checkpoints.reach("before-recovery-clean")?;
    config::clean_orphans(&tx, &apps)?;
    tx.execute("DELETE FROM uninstalling", [])?;
    tx.execute("UPDATE root_init SET ready=1 WHERE singleton=1", [])?;
    tx.commit()?;
    apps.intents.clear();
    Ok(apps)
}

fn read_folder(store: &ContentStore, root: RootId) -> Result<Apps> {
    let folder = store.capture(&root_target(root))?;
    let meta_file = folder.child("meta.json")?.ok_or(Error::Io)?;
    let metadata: Metadata =
        serde_json::from_slice(&meta_file.read_file_bounded(MAX_METADATA_BYTES)?)
            .map_err(|_| Error::Io)?;
    if metadata.next_generation == 0 || metadata.next_generation > MAX_INTEGER {
        return Err(Error::Io);
    }
    let directory = folder.child("apps")?.ok_or(Error::Io)?;
    if directory.inspect()?.details.kind() != NodeKind::Directory {
        return Err(Error::Io);
    }
    let mut installed = BTreeMap::new();
    let mut generations = HashSet::new();
    let mut offset = 0;
    loop {
        let page = directory.list(DirListOptions {
            offset,
            limit: NonZeroUsize::new(128).unwrap(),
        })?;
        for entry in page.entries {
            validate_id(&entry.name).map_err(|_| Error::Io)?;
            let meta = metadata.apps.get(&entry.name).ok_or(Error::Io)?;
            if entry.kind != NodeKind::Bundle
                || entry.cid.as_str() != meta.app_cid
                || meta.install_generation == 0
                || meta.install_generation >= metadata.next_generation
                || !generations.insert(meta.install_generation)
            {
                return Err(Error::Io);
            }
            let app = AppRef {
                app_id: entry.name.clone(),
                generation: meta.install_generation,
                app_cid: entry.cid,
            };
            let NodeDetails::Bundle(bundle) = directory
                .child(&entry.name)?
                .ok_or(Error::Io)?
                .inspect()?
                .details
            else {
                return Err(Error::Io);
            };
            installed.insert(
                entry.name,
                InstalledApp {
                    app,
                    installed_at: Time::parse(&meta.installed_at).map_err(|_| Error::Io)?,
                    bundle,
                },
            );
        }
        let Some(next) = page.next_offset else {
            break;
        };
        offset = next;
    }
    if installed.len() != metadata.apps.len() {
        return Err(Error::Io);
    }
    Ok(Apps {
        meta: metadata,
        meta_cid: meta_file.cid().clone(),
        head: folder.cid().clone(),
        installed,
        intents: BTreeMap::new(),
        cleanups: HashMap::new(),
    })
}

fn remove_entry(
    store: &ContentStore,
    root: RootId,
    apps: &mut Apps,
    intent: &AppRef,
    meta: Metadata,
    cid: Cid,
) -> Result<()> {
    let entry = app_path(&intent.app_id);
    let outcome = store.commit(CommitRequest {
        root_id: root,
        expected_head_cid: Some(&apps.head),
        changes: &[
            set(
                entry.clone(),
                intent.app_cid.clone(),
                WriteCondition::MustMatch(intent.app_cid.clone()),
            ),
            Change::Delete {
                path: entry,
                ignore_missing: false,
            },
            set(
                path("/meta.json"),
                cid.clone(),
                WriteCondition::MustMatch(apps.meta_cid.clone()),
            ),
        ],
    })?;
    apps.head = outcome.head_cid().clone();
    apps.meta_cid = cid;
    apps.meta = meta;
    apps.installed.remove(&intent.app_id);
    Ok(())
}

impl Host {
    pub fn app_list(
        &self,
        limit: Option<usize>,
        page_cursor: Option<&str>,
    ) -> Result<Snapshot<Page<InstalledApp>>> {
        self.app_list_with_budget(limit, page_cursor, |_| Ok(crate::PageBudget::default()))
    }

    pub fn app_list_with_budget(
        &self,
        limit: Option<usize>,
        page_cursor: Option<&str>,
        budget: impl FnOnce(u64) -> Result<crate::PageBudget>,
    ) -> Result<Snapshot<Page<InstalledApp>>> {
        self.0.events.snapshot_at(|cursor| {
            let gate = self.gate()?;
            self.ensure_open(&gate)?;
            let key = format!("apps:{}", gate.apps.head);
            crate::paginate(
                &key,
                limit,
                page_cursor,
                gate.apps.installed.values().cloned().collect(),
                budget(cursor)?,
            )
        })
    }

    pub async fn install_app(&self, app_id: String, cid: Cid) -> Result<Snapshot<InstalledApp>> {
        let host = self.clone();
        crate::blocking(move || {
            validate_id(&app_id)?;
            let cursor = host.0.events.cursor()?;
            let check = |apps: &Apps| {
                if apps.intents.contains_key(&app_id) {
                    return Err(Error::Uninstalling);
                }
                if apps.installed.contains_key(&app_id) {
                    return Err(Error::AlreadyInstalled);
                }
                Ok(())
            };
            let (mut meta, head) = {
                let gate = host.gate()?;
                check(&gate.apps)?;
                (gate.apps.meta.clone(), gate.apps.head.clone())
            };
            let source = host.0.store.capture(&Target::from_cid(cid.clone()))?;
            let NodeDetails::Bundle(bundle) = source.inspect()?.details else {
                return Err(Error::InvalidGraph);
            };
            let generation = meta.next_generation;
            meta.next_generation = generation
                .checked_add(1)
                .filter(|n| *n <= MAX_INTEGER)
                .ok_or(Error::GenerationExhausted)?;
            let installed_at = utc(now_ms()?)?;
            meta.apps.insert(
                app_id.clone(),
                AppMeta {
                    install_generation: generation,
                    app_cid: cid.to_string(),
                    installed_at: installed_at.to_string(),
                },
            );
            let next_cid = upload_metadata(&host.0.store, &meta)?;
            let mut gate = host.gate()?;
            host.ensure_open(&gate)?;
            check(&gate.apps)?;
            if gate.apps.head != head {
                return Err(Error::HeadMismatch);
            }
            let _root = host.0.roots.lock(RootName::Applications)?;
            let outcome = host
                .0
                .store
                .commit(CommitRequest {
                    root_id: host.0.roots.id(RootName::Applications),
                    expected_head_cid: Some(&head),
                    changes: &[
                        set(app_path(&app_id), cid.clone(), WriteCondition::MustNotExist),
                        set(
                            path("/meta.json"),
                            next_cid.clone(),
                            WriteCondition::MustMatch(gate.apps.meta_cid.clone()),
                        ),
                    ],
                })
                .map_err(Error::from);
            if matches!(outcome, Err(Error::Io)) {
                host.fail_closed(&mut gate);
            }
            let outcome = outcome?;
            drop(source);
            let installed = InstalledApp {
                app: AppRef {
                    app_id: app_id.clone(),
                    generation,
                    app_cid: cid,
                },
                installed_at,
                bundle,
            };
            gate.apps.head = outcome.head_cid().clone();
            gate.apps.meta = meta;
            gate.apps.meta_cid = next_cid;
            gate.apps
                .installed
                .insert(app_id.clone(), installed.clone());
            host.0.events.emit(Event::App { app_id });
            Ok(Snapshot {
                cursor,
                value: installed,
            })
        })
        .await
    }

    pub async fn uninstall_app(&self, app_id: String) -> Result<Snapshot<Uninstalled>> {
        validate_id(&app_id)?;
        let cursor = self.0.events.cursor()?;
        let host = self.clone();
        let mut result = crate::blocking(move || host.begin_uninstall(app_id)).await?;
        let value = result
            .wait_for(Option::is_some)
            .await
            .map_err(|_| Error::Io)?
            .as_ref()
            .ok_or(Error::Io)?
            .clone()?;
        Ok(Snapshot { cursor, value })
    }

    pub(crate) fn begin_uninstall(
        &self,
        id: String,
    ) -> Result<watch::Receiver<Option<Result<Uninstalled>>>> {
        self.0.events.cursor()?;
        let mut gate = self.gate()?;
        self.ensure_open(&gate)?;
        if let Some(existing) = gate.apps.cleanups.get(&id) {
            return Ok(existing.clone());
        }
        let (intent, invalidations) = if let Some(intent) = gate.apps.intents.get(&id) {
            (intent.clone(), None)
        } else {
            let app = gate.apps.lookup(&id)?.clone();
            let (written, events) = {
                let db = self.db()?;
                let events = config::uninstall_invalidation(&db, &app)?;
                let written = db.execute(
                    "INSERT INTO uninstalling (app_id,generation,cid) VALUES (?1,?2,?3)",
                    params![id, app.generation, app.app_cid.as_str()],
                );
                (written, events)
            };
            if written.is_err() {
                self.fail_closed(&mut gate);
                self.0.events.mark_gap();
                return Err(Error::Io);
            }
            gate.apps.intents.insert(id.clone(), app.clone());
            (app, Some(events))
        };
        let records = gate.instances.for_app(&intent);
        for record in &records {
            record.revoke();
            gate.relay.close_instance(record.id);
            gate.broadcast.close_instance(record.id);
            self.0.events.emit(Event::Instance {
                instance_id: record.id,
            });
        }
        if let Some(invalidations) = invalidations {
            self.0.events.emit(Event::App { app_id: id.clone() });
            for event in invalidations {
                if let Event::Service { service_id, .. } = &event {
                    gate.services.cancel_id(service_id);
                }
                self.0.events.emit(event);
            }
        }
        let (send, receive) = watch::channel(None);
        gate.apps.cleanups.insert(id.clone(), receive.clone());
        let host = self.clone();
        self.own_task(async move {
            let result = async {
                #[cfg(feature = "test-checkpoints")]
                {
                    let checks = host.0.checkpoints.clone();
                    crate::blocking(move || checks.reach("before-uninstall-converge")).await?;
                }
                let killed = host.converge_instances(records).await?;
                let worker = host.clone();
                crate::blocking(move || worker.finish_uninstall(&intent, killed)).await
            }
            .await;
            if let Ok(mut gate) = host.gate() {
                send.send_replace(Some(result));
                if gate
                    .apps
                    .cleanups
                    .get(&id)
                    .is_some_and(|r| r.same_channel(&send.subscribe()))
                {
                    gate.apps.cleanups.remove(&id);
                }
            }
        });
        Ok(receive)
    }

    fn finish_uninstall(&self, intent: &AppRef, killed: usize) -> Result<Uninstalled> {
        let id = &intent.app_id;
        let root = self.0.roots.id(RootName::Applications);
        loop {
            let (mut meta, head) = {
                let gate = self.gate()?;
                if gate.apps.intents.get(id) != Some(intent) {
                    return Err(Error::Io);
                }
                match gate.apps.installed.get(id) {
                    Some(app) if app.app == *intent => {
                        (gate.apps.meta.clone(), gate.apps.head.clone())
                    }
                    None => break,
                    _ => return Err(Error::Io),
                }
            };
            meta.apps.remove(id);
            let cid = upload_metadata(&self.0.store, &meta)?;
            let mut gate = self.gate()?;
            if gate.apps.head != head {
                continue;
            }
            let _root = self.0.roots.lock(RootName::Applications)?;
            remove_entry(&self.0.store, root, &mut gate.apps, intent, meta, cid)?;
            break;
        }
        let mut gate = self.gate()?;
        let mut db = self.db()?;
        let tx = db.transaction()?;
        let changes = config::clean_generation(&tx, intent)?;
        tx.execute(
            "DELETE FROM uninstalling WHERE app_id=?1 AND generation=?2",
            params![id, intent.generation],
        )?;
        tx.commit()?;
        gate.apps.intents.remove(id);
        gate.apps.cleanups.remove(id);
        for event in changes {
            if let Event::Service { service_id, .. } = &event {
                gate.services.forget(service_id);
            }
            self.0.events.emit(event);
        }
        self.0.events.emit(Event::App { app_id: id.clone() });
        Ok(Uninstalled {
            app_id: id.clone(),
            uninstalled_generation: intent.generation,
            killed_instances: killed,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn uninstall_cid_precondition_preserves_mismatched_entry_and_intent() {
        let state = tempfile::tempdir().unwrap();
        let host = crate::tests::host(state.path());
        let cid = crate::tests::make_bundle(&host).await;
        let app = host
            .install_app("app".into(), cid.clone())
            .await
            .unwrap()
            .value
            .app;
        let root = host.0.roots.id(RootName::Applications);
        let wrong = host.upload(b"different entry".as_slice()).unwrap().cid;
        let original_meta = host.gate().unwrap().apps.meta_cid.clone();
        {
            let mut gate = host.gate().unwrap();
            let commit = host
                .0
                .store
                .commit(CommitRequest {
                    root_id: root,
                    expected_head_cid: Some(&gate.apps.head),
                    changes: &[set(
                        app_path("app"),
                        wrong.clone(),
                        WriteCondition::MustMatch(cid),
                    )],
                })
                .unwrap();
            // Refresh only the HEAD so the in-batch CID precondition decides.
            gate.apps.head = commit.head_cid().clone();
        }
        assert_eq!(
            host.uninstall_app("app".into()).await,
            Err(Error::ConditionFailed)
        );
        let current = host.0.store.capture(&root_target(root)).unwrap();
        assert_eq!(
            current
                .child("apps")
                .unwrap()
                .unwrap()
                .child("app")
                .unwrap()
                .unwrap()
                .cid(),
            &wrong
        );
        assert_eq!(
            current.child("meta.json").unwrap().unwrap().cid(),
            &original_meta
        );
        assert_eq!(host.gate().unwrap().apps.intents.get("app"), Some(&app));
        let db = host.db().unwrap();
        let persisted: (u64, String) = db
            .query_row(
                "SELECT generation,cid FROM uninstalling WHERE app_id='app'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(persisted, (app.generation, app.app_cid.to_string()));
    }
}
