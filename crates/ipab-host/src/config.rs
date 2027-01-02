use crate::{
    apps::Apps,
    db, encoded_size,
    events::Event,
    instances::{Record, StopMode},
    AppRef, Error, Gate, Host, HostTarget, Page, Result, Snapshot,
};
use ipab_core_types::{Cid, ExitReason, InstanceState, NodeDetails};
use rusqlite::{params, Connection as Db, Transaction};
use serde::{Deserialize, Serialize};
use std::{
    collections::{HashMap, HashSet},
    hash::{BuildHasher, RandomState},
    sync::Arc,
    time::Duration,
};
use tokio::{
    sync::{oneshot, watch},
    time::Instant,
};

const REGISTRY_GET: &str = "SELECT record FROM registry WHERE tid=?1";
const REGISTRY_ALL: &str = "SELECT tid,record FROM registry ORDER BY tid";
const SERVICE_GET: &str = "SELECT record FROM services WHERE id=?1";
const SERVICE_ALL: &str = "SELECT id,record FROM services ORDER BY id";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Binding {
    title: Option<String>,
    description: Option<String>,
    members: Vec<Member>,
    default_app_id: Option<String>,
    rev: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Member {
    id: String,
    generation: u64,
}

impl From<&AppRef> for Member {
    fn from(app: &AppRef) -> Self {
        Self {
            id: app.app_id.clone(),
            generation: app.generation,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RegistryBinding {
    pub artifact_tid: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    pub app_ids: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub default_app_id: Option<String>,
    pub rev: u64,
}

#[derive(Clone, Debug)]
pub struct RegistryPut {
    pub artifact_tid: Cid,
    pub title: Option<String>,
    pub description: Option<String>,
    pub app_ids: Vec<String>,
    pub default_app_id: Option<String>,
    pub expected_rev: Option<u64>,
}

#[derive(Clone, Debug)]
pub enum RegistryQuery {
    Target(HostTarget),
    Tid(Cid),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolvedApp {
    pub artifact_tid: Cid,
    pub app: AppRef,
}

fn tid(cid: &Cid) -> Result<()> {
    let raw: cid::Cid = cid
        .as_str()
        .parse()
        .map_err(|_| Error::Invalid("artifactTid"))?;
    if raw.codec() != 0x71 {
        return Err(Error::Invalid("artifactTid"));
    }
    Ok(())
}

fn binding_view(key: &str, binding: &Binding) -> RegistryBinding {
    RegistryBinding {
        artifact_tid: key.to_owned(),
        title: binding.title.clone(),
        description: binding.description.clone(),
        app_ids: binding.members.iter().map(|m| m.id.clone()).collect(),
        default_app_id: binding.default_app_id.clone(),
        rev: binding.rev,
    }
}

fn filtered(binding: &mut Binding, mut valid: impl FnMut(&Member) -> bool) {
    binding.members.retain(&mut valid);
    if binding
        .default_app_id
        .as_ref()
        .is_some_and(|id| !binding.members.iter().any(|m| &m.id == id))
    {
        binding.default_app_id = None;
    }
}

fn save_binding(tx: &Transaction<'_>, id: &str, binding: &Binding) -> Result<()> {
    tx.execute("INSERT INTO registry (tid,record) VALUES (?1,?2) ON CONFLICT(tid) DO UPDATE SET record=excluded.record",
        params![id, serde_json::to_string(binding).map_err(|_| Error::Io)?])?;
    Ok(())
}

impl Host {
    pub fn registry_get(&self, artifact_tid: &Cid) -> Result<Snapshot<RegistryBinding>> {
        tid(artifact_tid)?;
        self.0.events.snapshot(|| {
            let gate = self.gate()?;
            self.ensure_open(&gate)?;
            let db = self.db()?;
            let key = artifact_tid.as_str();
            let mut binding: Binding =
                db::get_json(&db, REGISTRY_GET, key)?.ok_or(Error::NotFound)?;
            filtered(&mut binding, |m| {
                gate.apps.valid_generation(&m.id, m.generation)
            });
            if binding.members.is_empty() {
                return Err(Error::NotFound);
            }
            Ok(binding_view(key, &binding))
        })
    }

    pub fn registry_list(
        &self,
        limit: Option<usize>,
        cursor: Option<&str>,
    ) -> Result<Snapshot<Page<RegistryBinding>>> {
        self.registry_list_with_budget(limit, cursor, |_| Ok(crate::PageBudget::default()))
    }

    pub fn registry_list_with_budget(
        &self,
        limit: Option<usize>,
        cursor: Option<&str>,
        budget: impl FnOnce(u64) -> Result<crate::PageBudget>,
    ) -> Result<Snapshot<Page<RegistryBinding>>> {
        self.0.events.snapshot_at(|sample| {
            let gate = self.gate()?;
            self.ensure_open(&gate)?;
            let db = self.db()?;
            let key = list_key(&db, "registry", &gate.apps)?;
            let mut list = Vec::new();
            for (id, mut binding) in db::all_json::<Binding>(&db, REGISTRY_ALL)? {
                filtered(&mut binding, |m| {
                    gate.apps.valid_generation(&m.id, m.generation)
                });
                if !binding.members.is_empty() {
                    list.push(binding_view(&id, &binding));
                }
            }
            crate::paginate(&key, limit, cursor, list, budget(sample)?)
        })
    }

    pub fn registry_set(&self, input: RegistryPut) -> Result<Snapshot<RegistryBinding>> {
        tid(&input.artifact_tid)?;
        if input.app_ids.is_empty() {
            return Err(Error::Invalid("appIds"));
        }
        if input.app_ids.len() > 64 {
            return Err(Error::Limit);
        }
        let cursor = self.0.events.cursor()?;
        let gate = self.gate()?;
        self.ensure_open(&gate)?;
        let mut db = self.db()?;
        let tx = db.transaction()?;
        let id = input.artifact_tid.as_str();
        let prev: Option<Binding> = db::get_json(&tx, REGISTRY_GET, id)?;
        db::expect_rev(input.expected_rev, prev.map(|b| b.rev))?;
        let mut seen = HashSet::new();
        let mut members = Vec::new();
        for app in &input.app_ids {
            if seen.insert(app) {
                members.push(Member::from(gate.apps.lookup(app)?));
            }
        }
        if input
            .default_app_id
            .as_ref()
            .is_some_and(|app| !seen.contains(app))
        {
            return Err(Error::Invalid("defaultAppId"));
        }
        let rev = db::new_rev(&tx)?;
        let binding = Binding {
            title: input.title,
            description: input.description,
            members,
            default_app_id: input.default_app_id,
            rev,
        };
        let value = binding_view(id, &binding);
        if encoded_size(&value)? > 8 * 1024 {
            return Err(Error::Limit);
        }
        save_binding(&tx, id, &binding)?;
        tx.commit()?;
        self.0.events.emit(Event::Registry {
            artifact_tid: input.artifact_tid,
            rev,
        });
        Ok(Snapshot { cursor, value })
    }

    pub fn registry_delete(&self, artifact_tid: Cid, expected_rev: Option<u64>) -> Result<u64> {
        tid(&artifact_tid)?;
        let cursor = self.0.events.cursor()?;
        let gate = self.gate()?;
        self.ensure_open(&gate)?;
        let mut db = self.db()?;
        let tx = db.transaction()?;
        let id = artifact_tid.as_str();
        let previous: Binding = db::get_json(&tx, REGISTRY_GET, id)?.ok_or(Error::NotFound)?;
        db::expect_rev(expected_rev, Some(previous.rev))?;
        let rev = db::new_rev(&tx)?;
        tx.execute("DELETE FROM registry WHERE tid=?1", [id])?;
        tx.commit()?;
        self.0.events.emit(Event::Registry { artifact_tid, rev });
        Ok(cursor)
    }

    pub(crate) fn artifact_tid(&self, query: &RegistryQuery) -> Result<Cid> {
        match query {
            RegistryQuery::Tid(cid) => {
                tid(cid)?;
                Ok(cid.clone())
            }
            RegistryQuery::Target(target) => match self.capture(target)?.inspect()?.details {
                NodeDetails::Bundle(info) => Ok(info.tid),
                _ => Err(Error::Unmapped),
            },
        }
    }

    pub(crate) fn lookup_binding(
        &self,
        gate: &Gate,
        tid: &Cid,
        preferred: Option<&str>,
    ) -> Result<AppRef> {
        if let Some(app) = preferred {
            return Ok(gate.apps.lookup(app)?.clone());
        }
        let db = self.db()?;
        let binding: Binding =
            db::get_json(&db, REGISTRY_GET, tid.as_str())?.ok_or(Error::Unmapped)?;
        let default = binding.default_app_id.ok_or(Error::Unmapped)?;
        let member = binding
            .members
            .iter()
            .find(|m| m.id == default)
            .ok_or(Error::Io)?;
        let app = gate.apps.lookup(&default)?;
        if app.generation != member.generation {
            return Err(Error::Unmapped);
        }
        Ok(app.clone())
    }

    pub fn registry_resolve(
        &self,
        query: &RegistryQuery,
        preferred: Option<&str>,
    ) -> Result<Snapshot<ResolvedApp>> {
        self.0.events.snapshot(|| {
            let artifact_tid = self.artifact_tid(query)?;
            let gate = self.gate()?;
            self.ensure_open(&gate)?;
            let app = self.lookup_binding(&gate, &artifact_tid, preferred)?;
            Ok(ResolvedApp { artifact_tid, app })
        })
    }
}

fn list_key(db: &Db, namespace: &str, apps: &Apps) -> Result<String> {
    use std::hash::{Hash, Hasher};
    let rev: u64 = db.query_row("SELECT rev FROM config_rev WHERE singleton=1", [], |r| {
        r.get(0)
    })?;
    let mut hash = std::collections::hash_map::DefaultHasher::new();
    for (id, app) in &apps.intents {
        (id, app.generation).hash(&mut hash);
    }
    Ok(format!("{namespace}:{rev}:{}", hash.finish()))
}

#[derive(Clone, Debug)]
pub struct ServicePut {
    pub service_id: String,
    pub title: Option<String>,
    pub description: Option<String>,
    pub app_id: String,
    pub app_args: Vec<String>,
    pub enabled: bool,
    pub expected_rev: Option<u64>,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, Serialize)]
#[serde(tag = "state", content = "activeInstanceId", rename_all = "camelCase")]
pub enum ServiceRuntime {
    Stopped,
    Failed,
    Starting(String),
    Running(String),
    Stopping(String),
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ServiceInfo {
    pub service_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    pub app_id: String,
    pub install_generation: u64,
    pub app_args: Vec<String>,
    pub enabled: bool,
    pub runtime: ServiceRuntime,
    pub consecutive_failures: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_exit_reason: Option<String>,
    pub rev: u64,
}

#[derive(Clone, Serialize, Deserialize)]
struct Service {
    title: Option<String>,
    description: Option<String>,
    app: Member,
    app_args: Vec<String>,
    enabled: bool,
    failures: u32,
    failed: bool,
    last_exit_reason: Option<String>,
    deleting: bool,
    rev: u64,
}

const SERVICE_CONFIG_BYTES: usize = 48 * 1024;
const SERVICE_REASON_BYTES: usize = 2 * 1024;

// Measure the normalized PUT, not its CAS precondition or host-assigned fields.
// Switch operations do not reapply the PUT limit: changing true to false can
// add one byte, which fits alongside the bounded runtime fields in the view.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ServiceConfig<'a> {
    service_id: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    title: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    description: Option<&'a str>,
    app_id: &'a str,
    app_args: &'a [String],
    enabled: bool,
}

impl<'a> From<&'a ServicePut> for ServiceConfig<'a> {
    fn from(put: &'a ServicePut) -> Self {
        Self {
            service_id: &put.service_id,
            title: put.title.as_deref(),
            description: put.description.as_deref(),
            app_id: &put.app_id,
            app_args: &put.app_args,
            enabled: put.enabled,
        }
    }
}

fn bounded_exit_reason(reason: &str) -> &str {
    let mut remaining = SERVICE_REASON_BYTES - 2; // JSON string delimiters
    for (start, ch) in reason.char_indices() {
        let encoded_len = match ch {
            '"' | '\\' | '\u{08}' | '\u{0c}' | '\n' | '\r' | '\t' => 2,
            '\0'..='\u{1f}' => 6,
            _ => ch.len_utf8(),
        };
        match remaining.checked_sub(encoded_len) {
            Some(left) => remaining = left,
            None => return &reason[..start],
        }
    }
    reason
}

#[derive(Clone, Copy, Debug)]
pub struct RestartPolicy {
    pub max_failures: u32,
    pub initial_delay: Duration,
}

impl Default for RestartPolicy {
    fn default() -> Self {
        Self {
            max_failures: 5,
            initial_delay: Duration::from_secs(1),
        }
    }
}

#[derive(Default)]
pub(crate) struct Services {
    slots: HashMap<String, ServiceSlot>,
    next_epoch: u64,
    list_hasher: RandomState,
    #[cfg(test)]
    retry_checkpoint: Option<RetryCheckpoint>,
}

#[cfg(test)]
type RetryCheckpoint = Arc<dyn Fn(&str, u64) -> Box<dyn FnOnce()> + Send + Sync>;

#[derive(Default)]
struct ServiceSlot {
    active: Option<Arc<Record>>,
    deadline: Option<Instant>,
    timer: Option<(u64, oneshot::Sender<()>)>,
    delete: Option<watch::Receiver<Option<Result<()>>>>,
    fault: bool,
}

impl ServiceSlot {
    fn clear_timer(&mut self) {
        self.timer = None;
    }
}

fn service_id(id: &str) -> Result<()> {
    if id.is_empty() || id.chars().count() > 128 || id.contains('\0') {
        return Err(Error::Invalid("serviceId"));
    }
    Ok(())
}

fn service_view(id: &str, row: &Service, slot: Option<&ServiceSlot>) -> ServiceInfo {
    let runtime = if let Some(active) = slot.and_then(|s| s.active.as_ref()) {
        match active.state() {
            InstanceState::Starting => ServiceRuntime::Starting(active.id.to_string()),
            InstanceState::Running => ServiceRuntime::Running(active.id.to_string()),
            InstanceState::Stopping => ServiceRuntime::Stopping(active.id.to_string()),
        }
    } else if row.failed || slot.is_some_and(|s| s.fault) {
        ServiceRuntime::Failed
    } else {
        ServiceRuntime::Stopped
    };
    ServiceInfo {
        service_id: id.to_owned(),
        title: row.title.clone(),
        description: row.description.clone(),
        app_id: row.app.id.clone(),
        install_generation: row.app.generation,
        app_args: row.app_args.clone(),
        enabled: row.enabled,
        runtime,
        consecutive_failures: row.failures,
        last_exit_reason: row.last_exit_reason.clone(),
        rev: row.rev,
    }
}

fn save_service(tx: &Transaction<'_>, id: &str, row: &Service) -> Result<()> {
    tx.execute("INSERT INTO services (id,record) VALUES (?1,?2) ON CONFLICT(id) DO UPDATE SET record=excluded.record",
        params![id, serde_json::to_string(row).map_err(|_| Error::Io)?])?;
    Ok(())
}

fn emit_service(host: &Host, id: &str, rev: u64) {
    host.0.events.emit(Event::Service {
        service_id: id.to_owned(),
        rev,
    });
}

impl Host {
    pub fn service_get(&self, id: &str) -> Result<Snapshot<ServiceInfo>> {
        self.0.events.snapshot(|| {
            let gate = self.gate()?;
            self.ensure_open(&gate)?;
            let db = self.db()?;
            let row: Service = db::get_json(&db, SERVICE_GET, id)?.ok_or(Error::ServiceNotFound)?;
            Ok(service_view(id, &row, gate.services.slots.get(id)))
        })
    }

    pub fn service_list(
        &self,
        limit: Option<usize>,
        cursor: Option<&str>,
    ) -> Result<Snapshot<Page<ServiceInfo>>> {
        self.service_list_with_budget(limit, cursor, |_| Ok(crate::PageBudget::default()))
    }

    pub fn service_list_with_budget(
        &self,
        limit: Option<usize>,
        cursor: Option<&str>,
        budget: impl FnOnce(u64) -> Result<crate::PageBudget>,
    ) -> Result<Snapshot<Page<ServiceInfo>>> {
        self.0.events.snapshot_at(|sample| {
            let gate = self.gate()?;
            self.ensure_open(&gate)?;
            let db = self.db()?;
            let list: Vec<_> = db::all_json::<Service>(&db, SERVICE_ALL)?
                .into_iter()
                .map(|(id, row)| service_view(&id, &row, gate.services.slots.get(&id)))
                .collect();
            // Version the exact ordered projection being paged: instance liveness
            // may change without a durable update or a new configuration CAS rev.
            let version = gate.services.list_hasher.hash_one(&list);
            let key = format!("services:{version}");
            crate::paginate(&key, limit, cursor, list, budget(sample)?)
        })
    }

    pub fn service_set(&self, input: ServicePut) -> Result<Snapshot<ServiceInfo>> {
        service_id(&input.service_id)?;
        if input.app_args.iter().any(|v| v.contains('\0')) {
            return Err(Error::Invalid("appArgs"));
        }
        let cursor = self.0.events.cursor()?;
        let mut gate = self.gate()?;
        self.ensure_open(&gate)?;
        let mut db = self.db()?;
        let tx = db.transaction()?;
        let id = &input.service_id;
        let previous: Option<Service> = db::get_json(&tx, SERVICE_GET, id)?;
        if previous.as_ref().is_some_and(|s| s.deleting) {
            return Err(Error::ServiceState);
        }
        db::expect_rev(input.expected_rev, previous.as_ref().map(|s| s.rev))?;
        let app = Member::from(gate.apps.lookup(&input.app_id)?);
        let slot = gate.services.slots.get(id);
        if slot.is_some_and(|s| s.active.is_some())
            && previous.as_ref().is_some_and(|s| s.app != app)
        {
            return Err(Error::ServiceState);
        }
        if encoded_size(&ServiceConfig::from(&input))? > SERVICE_CONFIG_BYTES {
            return Err(Error::Limit);
        }
        let mut row = previous.unwrap_or(Service {
            title: None,
            description: None,
            app: app.clone(),
            app_args: vec![],
            enabled: false,
            failures: 0,
            failed: false,
            last_exit_reason: None,
            deleting: false,
            rev: 0,
        });
        row.app = app;
        row.title = input.title;
        row.description = input.description;
        row.app_args = input.app_args;
        row.enabled = input.enabled;
        row.rev = db::new_rev(&tx)?;
        save_service(&tx, id, &row)?;
        tx.commit()?;
        drop(db);
        let applied = self.apply_service_intent(&mut gate, id, &row, StopMode::default());
        emit_service(self, id, row.rev);
        applied?;
        Ok(Snapshot {
            cursor,
            value: service_view(id, &row, gate.services.slots.get(id)),
        })
    }

    pub fn service_enable(&self, id: &str, reset_failure: bool) -> Result<Snapshot<ServiceInfo>> {
        self.service_switch(id, true, reset_failure, StopMode::default())
    }

    pub fn service_disable(&self, id: &str, mode: StopMode) -> Result<Snapshot<ServiceInfo>> {
        self.service_switch(id, false, false, mode)
    }

    fn service_switch(
        &self,
        id: &str,
        enabled: bool,
        reset: bool,
        mode: StopMode,
    ) -> Result<Snapshot<ServiceInfo>> {
        mode.validate()?;
        let cursor = self.0.events.cursor()?;
        let mut gate = self.gate()?;
        self.ensure_open(&gate)?;
        let mut db = self.db()?;
        let tx = db.transaction()?;
        let mut row: Service = db::get_json(&tx, SERVICE_GET, id)?.ok_or(Error::ServiceNotFound)?;
        if row.deleting {
            return Err(Error::ServiceState);
        }
        if enabled {
            let app = gate.apps.lookup(&row.app.id)?;
            if !reset && (row.failed || gate.services.slots.get(id).is_some_and(|s| s.fault)) {
                return Err(Error::ServiceFailed);
            }
            if row.app.generation != app.generation {
                return Err(Error::NotInstalled);
            }
        }
        if reset {
            row.failed = false;
            row.failures = 0;
        }
        row.enabled = enabled;
        row.rev = db::new_rev(&tx)?;
        save_service(&tx, id, &row)?;
        tx.commit()?;
        drop(db);
        if reset {
            let slot = gate.services.slots.entry(id.to_owned()).or_default();
            slot.fault = false;
            slot.deadline = None;
        }
        let applied = self.apply_service_intent(&mut gate, id, &row, mode);
        emit_service(self, id, row.rev);
        applied?;
        Ok(Snapshot {
            cursor,
            value: service_view(id, &row, gate.services.slots.get(id)),
        })
    }

    fn apply_service_intent(
        &self,
        gate: &mut Gate,
        id: &str,
        row: &Service,
        mode: StopMode,
    ) -> Result<()> {
        let slot = gate.services.slots.entry(id.to_owned()).or_default();
        slot.clear_timer();
        if !row.enabled {
            slot.deadline = None;
            if let Some(record) = &slot.active {
                record.begin_stop(true);
                self.dispatch_stop(record.clone(), mode);
            }
            return Ok(());
        }
        self.schedule_service(gate, id, row)
    }

    pub(crate) fn activate_services(&self, gate: &mut Gate) -> Result<()> {
        let db = self.db()?;
        let rows: Vec<(String, Service)> = db::all_json(&db, SERVICE_ALL)?;
        for (id, row) in rows {
            self.schedule_service(gate, &id, &row)?;
        }
        Ok(())
    }

    pub(crate) fn cancel_service_timers(gate: &mut Gate) {
        for slot in gate.services.slots.values_mut() {
            slot.clear_timer();
            slot.deadline = None;
        }
    }

    fn schedule_service(&self, gate: &mut Gate, id: &str, row: &Service) -> Result<()> {
        if gate.closed
            || !row.enabled
            || row.failed
            || row.deleting
            || !gate.apps.valid_generation(&row.app.id, row.app.generation)
        {
            return Ok(());
        }
        let slot = gate.services.slots.entry(id.to_string()).or_default();
        if slot.active.is_some() || slot.fault {
            return Ok(());
        }
        slot.clear_timer();
        gate.services.next_epoch = gate
            .services
            .next_epoch
            .checked_add(1)
            .ok_or(Error::Limit)?;
        let epoch = gate.services.next_epoch;
        let when = slot.deadline.unwrap_or_else(Instant::now);
        let weak = Arc::downgrade(&self.0);
        let key = id.to_owned();
        let rev = row.rev;
        #[cfg(test)]
        let checkpoint = slot
            .deadline
            .and_then(|_| gate.services.retry_checkpoint.clone());
        let (cancel, cancelled) = oneshot::channel();
        self.own_task(async move {
            tokio::select! {
                biased;
                _ = cancelled => return,
                _ = tokio::time::sleep_until(when) => {}
            }
            if let Some(host) = weak.upgrade().map(Host) {
                let events = host.clone();
                if crate::blocking(move || {
                    #[cfg(test)]
                    let completion = checkpoint.map(|before| before(&key, epoch));
                    let result = host.reconcile_service(&key, rev, epoch);
                    #[cfg(test)]
                    if let Some(done) = completion {
                        done();
                    }
                    result
                })
                .await
                .is_err()
                {
                    events.0.events.mark_gap();
                    eprintln!("ipab-host: service reconciliation failed");
                }
            }
        });
        slot.timer = Some((epoch, cancel));
        Ok(())
    }

    fn reconcile_service(&self, id: &str, rev: u64, epoch: u64) -> Result<()> {
        let mut gate = self.gate()?;
        if gate.closed {
            return Ok(());
        }
        let Some(slot) = gate.services.slots.get_mut(id) else {
            return Ok(());
        };
        if slot.active.is_some()
            || slot.fault
            || slot.timer.as_ref().map(|(n, _)| *n) != Some(epoch)
        {
            return Ok(());
        }
        slot.timer = None;
        let row: Option<Service> = db::get_json(&*self.db()?, SERVICE_GET, id)?;
        let Some(row) = row else {
            return Ok(());
        };
        if row.rev != rev || !row.enabled || row.failed || row.deleting {
            return Ok(());
        }
        let Ok(app) = gate.apps.lookup(&row.app.id) else {
            return Ok(());
        };
        if app.generation != row.app.generation {
            return Ok(());
        }
        let app = app.clone();
        let args = row.app_args.clone();
        let record = match self.register_service(&mut gate, app, id.to_owned(), args) {
            Ok(record) => record,
            Err(_) => {
                return self.finish_service_run(
                    &mut gate,
                    id,
                    None,
                    RunOutcome {
                        active_stop: false,
                        success: false,
                        reason: "start rejected",
                    },
                )
            }
        };
        let slot = gate.services.slots.get_mut(id).ok_or(Error::Io)?;
        slot.deadline = None;
        slot.active = Some(record.clone());
        emit_service(self, id, rev);
        self.dispatch_start(record);
        Ok(())
    }

    pub(crate) fn service_changed(&self, id: &str) -> Result<()> {
        if let Some(row) = db::get_json::<Service>(&*self.db()?, SERVICE_GET, id)? {
            emit_service(self, id, row.rev);
        }
        Ok(())
    }

    pub(crate) fn service_exited(&self, record: &Record, reason: &ExitReason) -> Result<()> {
        let Some(id) = record.service_id() else {
            return Ok(());
        };
        let mut gate = self.gate()?;
        let success = matches!(reason, ExitReason::Code(0)) && record.was_ready();
        let reason = match reason {
            ExitReason::Code(code) => format!("exit code {code}"),
            ExitReason::Terminated { signal } => format!("terminated (signal: {signal:?})"),
            ExitReason::LaunchFailed(_) => "startup failed".into(),
            ExitReason::Cancelled => "cancelled".into(),
        };
        self.finish_service_run(
            &mut gate,
            id,
            Some(record),
            RunOutcome {
                active_stop: record.actively_stopped(),
                success,
                reason: &reason,
            },
        )
    }

    fn finish_service_run(
        &self,
        gate: &mut Gate,
        id: &str,
        record: Option<&Record>,
        outcome: RunOutcome<'_>,
    ) -> Result<()> {
        let Some(slot) = gate.services.slots.get_mut(id) else {
            return Ok(());
        };
        if slot.active.as_ref().map(|r| r.id) != record.map(|r| r.id) {
            return Ok(());
        }
        slot.active = None;
        let RunOutcome {
            active_stop,
            success,
            reason,
        } = outcome;
        let update = || -> Result<Option<Service>> {
            let mut db = self.db()?;
            let tx = db.transaction()?;
            let Some(mut row): Option<Service> = db::get_json(&tx, SERVICE_GET, id)? else {
                return Ok(None);
            };
            if row.deleting || !gate.apps.valid_generation(&row.app.id, row.app.generation) {
                emit_service(self, id, row.rev);
                return Ok(None);
            }
            if record.is_some_and(|record| row.app != Member::from(&record.app)) {
                emit_service(self, id, row.rev);
                return Ok(None);
            }
            row.last_exit_reason = Some(bounded_exit_reason(reason).to_owned());
            if !active_stop && !gate.closed {
                if success {
                    row.failures = 0;
                } else {
                    row.failures = row.failures.saturating_add(1);
                    row.failed = row.failures >= self.0.restart.max_failures;
                }
            }
            save_service(&tx, id, &row)?;
            tx.commit()?;
            Ok(Some(row))
        };
        let row = match update() {
            Ok(Some(row)) => row,
            Ok(None) => return Ok(()),
            Err(error) => {
                slot.fault = true;
                return Err(error);
            }
        };
        slot.deadline = if !active_stop && !success && row.enabled && !row.failed && !gate.closed {
            let multiplier = 1u32
                .checked_shl(row.failures.saturating_sub(1))
                .unwrap_or(u32::MAX);
            let delay = self
                .0
                .restart
                .initial_delay
                .saturating_mul(multiplier)
                .min(Duration::from_secs(3600));
            Some(Instant::now() + delay)
        } else {
            None
        };
        emit_service(self, id, row.rev);
        self.schedule_service(gate, id, &row)
    }

    pub async fn service_delete(&self, id: String) -> Result<u64> {
        let cursor = self.0.events.cursor()?;
        let host = self.clone();
        let mut wait = crate::blocking(move || host.begin_service_delete(id)).await?;
        wait.wait_for(Option::is_some)
            .await
            .map_err(|_| Error::Io)?
            .as_ref()
            .ok_or(Error::Io)?
            .clone()?;
        Ok(cursor)
    }

    fn begin_service_delete(&self, id: String) -> Result<watch::Receiver<Option<Result<()>>>> {
        let mut gate = self.gate()?;
        self.ensure_open(&gate)?;
        if let Some(wait) = gate.services.slots.get(&id).and_then(|s| s.delete.as_ref()) {
            return Ok(wait.clone());
        }
        let mut db = self.db()?;
        let tx = db.transaction()?;
        let mut row: Service =
            db::get_json(&tx, SERVICE_GET, &id)?.ok_or(Error::ServiceNotFound)?;
        if !row.deleting {
            row.deleting = true;
            row.enabled = false;
            row.rev = db::new_rev(&tx)?;
            save_service(&tx, &id, &row)?;
        }
        tx.commit()?;
        drop(db);
        let slot = gate.services.slots.entry(id.clone()).or_default();
        slot.clear_timer();
        slot.deadline = None;
        let records: Vec<_> = slot.active.iter().cloned().collect();
        for record in &records {
            record.revoke();
            self.0.events.emit(Event::Instance {
                instance_id: record.id,
            });
        }
        emit_service(self, &id, row.rev);
        let (send, receive) = watch::channel(None);
        slot.delete = Some(receive.clone());
        let host = self.clone();
        self.own_task(async move {
            let work = async {
                host.converge_instances(records).await?;
                let worker = host.clone();
                let key = id.clone();
                crate::blocking(move || worker.finish_service_delete(&key, row.rev)).await
            }
            .await;
            if let Ok(mut gate) = host.gate() {
                send.send_replace(Some(work));
                if let Some(slot) = gate.services.slots.get_mut(&id) {
                    if slot
                        .delete
                        .as_ref()
                        .is_some_and(|r| r.same_channel(&send.subscribe()))
                    {
                        slot.delete = None;
                    }
                }
            }
        });
        Ok(receive)
    }

    fn finish_service_delete(&self, id: &str, expected: u64) -> Result<()> {
        let mut gate = self.gate()?;
        let mut db = self.db()?;
        let tx = db.transaction()?;
        if let Some(row) = db::get_json::<Service>(&tx, SERVICE_GET, id)? {
            if row.rev != expected || !row.deleting {
                return Err(Error::ServiceState);
            }
            let rev = db::new_rev(&tx)?;
            tx.execute("DELETE FROM services WHERE id=?1", [id])?;
            tx.commit()?;
            emit_service(self, id, rev);
            gate.services.forget(id);
        }
        Ok(())
    }
}

struct RunOutcome<'a> {
    active_stop: bool,
    success: bool,
    reason: &'a str,
}

impl Services {
    pub(crate) fn cancel_id(&mut self, id: &str) {
        if let Some(slot) = self.slots.get_mut(id) {
            slot.clear_timer();
            slot.deadline = None;
        }
    }

    pub(crate) fn forget(&mut self, id: &str) {
        if let Some(mut slot) = self.slots.remove(id) {
            slot.clear_timer();
        }
    }

    pub(crate) fn cleanups(&self) -> Vec<watch::Receiver<Option<Result<()>>>> {
        self.slots
            .values()
            .filter_map(|slot| slot.delete.clone())
            .collect()
    }
}

fn clean(
    tx: &Transaction<'_>,
    mut valid: impl FnMut(&Member) -> bool,
    recovery: bool,
) -> Result<Vec<Event>> {
    let mut events = Vec::new();
    for (tid, mut row) in db::all_json::<Binding>(tx, REGISTRY_ALL)? {
        let previous = row.members.len();
        filtered(&mut row, &mut valid);
        if row.members.len() == previous {
            continue;
        }
        let rev = db::new_rev(tx)?;
        if row.members.is_empty() {
            tx.execute("DELETE FROM registry WHERE tid=?1", [&tid])?;
        } else {
            row.rev = rev;
            save_binding(tx, &tid, &row)?;
        }
        events.push(Event::Registry {
            artifact_tid: Cid::parse(&tid).map_err(|_| Error::Io)?,
            rev,
        });
    }
    for (id, row) in db::all_json::<Service>(tx, SERVICE_ALL)? {
        if (recovery && row.deleting) || !valid(&row.app) {
            let rev = db::new_rev(tx)?;
            tx.execute("DELETE FROM services WHERE id=?1", [&id])?;
            events.push(Event::Service {
                service_id: id,
                rev,
            });
        }
    }
    Ok(events)
}

pub(crate) fn clean_orphans(tx: &Transaction<'_>, apps: &Apps) -> Result<()> {
    clean(
        tx,
        |m| {
            apps.installed
                .get(&m.id)
                .is_some_and(|a| a.app.generation == m.generation)
        },
        true,
    )?;
    Ok(())
}

pub(crate) fn clean_generation(tx: &Transaction<'_>, app: &AppRef) -> Result<Vec<Event>> {
    clean(
        tx,
        |m| m.id != app.app_id || m.generation != app.generation,
        false,
    )
}

pub(crate) fn uninstall_invalidation(db: &Db, app: &AppRef) -> Result<Vec<Event>> {
    let member = Member::from(app);
    let mut events = Vec::new();
    for (tid, row) in db::all_json::<Binding>(db, REGISTRY_ALL)? {
        if row.members.contains(&member) {
            events.push(Event::Registry {
                artifact_tid: Cid::parse(&tid).map_err(|_| Error::Io)?,
                rev: row.rev,
            });
        }
    }
    for (id, row) in db::all_json::<Service>(db, SERVICE_ALL)? {
        if row.app == member {
            events.push(Event::Service {
                service_id: id,
                rev: row.rev,
            });
        }
    }
    Ok(events)
}

#[cfg(test)]
#[path = "service_tests.rs"]
mod service_tests;
