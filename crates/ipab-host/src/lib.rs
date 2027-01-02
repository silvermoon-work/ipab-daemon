//! Local domain orchestration for IPAB. The embedding daemon owns endpoint
//! transport, exclusive state-directory access and process recovery evidence.

mod apps;
mod config;
mod db;
mod delivery;
mod error;
mod events;
mod instances;
mod relay;
mod roots;
#[cfg(test)]
mod tests;

pub use apps::{AppRef, InstalledApp, Uninstalled};
pub use config::{
    RegistryBinding, RegistryPut, RegistryQuery, ResolvedApp, RestartPolicy, ServiceInfo,
    ServicePut, ServiceRuntime,
};
pub use delivery::AuthorityReceiver;
pub use error::{Error, Result};
pub use events::{AuthorityMessage, Event, EventConfig, EventTopic, ResyncReason};
pub use instances::{
    InstanceHello, InstanceKind, InstanceStart, InstanceView, LaunchTarget, LogLine, LogStream,
    Reuse, RuntimePolicy, StartOptions, StopMode,
};
pub use relay::{ApplicationError, ApplicationEvent, ApplicationReply, Outbound};
pub use roots::{
    DirectoryPage, HostTarget, LeaseBorrow, LeaseId, LeaseReceipt, PreparedTransfer, RootName,
    Uploaded, WritableRoot,
};

use ipab_core_instance::{InstanceConfig, InstanceManager, MaterializationLimits};
use ipab_core_store::{ContentStore, EventToken, RootEvent, RootEventHook, StoreConfig};
use ipab_core_types::Time;
use serde::Serialize;
use std::{
    fs,
    path::PathBuf,
    sync::{Arc, Mutex, MutexGuard, OnceLock},
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{runtime::Handle, task::JoinHandle};
use uuid::Uuid;

const MAX_INTEGER: u64 = (1 << 53) - 1;
pub(crate) const PAGE_BYTES: usize = 3_670_016 - 8_192;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Snapshot<T> {
    pub cursor: u64,
    pub value: T,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Page<T> {
    pub entries: Vec<T>,
    pub next_page_cursor: Option<String>,
}

/// Wire space available after encoding the response with an empty list and no
/// continuation token. The transport computes this from the sampled cursor.
#[derive(Clone, Copy)]
pub struct PageBudget {
    remaining: usize,
    include_token: bool,
}

impl PageBudget {
    pub fn framed(max_frame_bytes: usize, empty_frame_bytes: usize) -> Result<Self> {
        Ok(Self {
            remaining: max_frame_bytes
                .checked_sub(empty_frame_bytes)
                .ok_or(Error::Limit)?,
            include_token: true,
        })
    }

    fn fits(self, bytes: usize, token: Option<&str>) -> bool {
        let token_overhead = if self.include_token {
            token.map_or(0, |token| b",\"nextPageCursor\":\"\"".len() + token.len())
        } else {
            0
        };
        bytes
            .checked_add(token_overhead)
            .is_some_and(|used| used <= self.remaining)
    }
}

impl Default for PageBudget {
    fn default() -> Self {
        Self {
            remaining: PAGE_BYTES,
            include_token: false,
        }
    }
}

/// Opaque identity assigned by the host to one physical control connection.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Connection(pub(crate) Uuid);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProcessRecovery {
    Unknown,
    ConfirmedConverged,
}

pub struct HostConfig {
    pub state_dir: PathBuf,
    pub store: StoreConfig,
    pub instances: InstanceConfig,
    pub events: EventConfig,
    pub restart: RestartPolicy,
    #[cfg(feature = "test-checkpoints")]
    pub checkpoints: TestCheckpoints,
}

#[cfg(feature = "test-checkpoints")]
#[derive(Clone, Default)]
pub struct TestCheckpoints(pub Option<Arc<TestCheckpoint>>);

#[cfg(feature = "test-checkpoints")]
pub type TestCheckpoint = dyn Fn(&str) -> std::io::Result<()> + Send + Sync;

#[cfg(feature = "test-checkpoints")]
impl TestCheckpoints {
    fn reach(&self, name: &str) -> Result<()> {
        if let Some(check) = &self.0 {
            check(name)?;
        }
        Ok(())
    }
}

impl HostConfig {
    pub fn new(state_dir: PathBuf) -> Self {
        Self {
            store: StoreConfig::new(state_dir.join("content")),
            instances: InstanceConfig {
                workspace_root: state_dir.join("instances"),
                max_active_instances: 128,
                materialization: MaterializationLimits {
                    max_bundle_total_bytes: 128 * 1024 * 1024,
                    max_bundle_file_bytes: 64 * 1024 * 1024,
                    max_bundle_entries: 16_384,
                    max_bundle_depth: 64,
                    max_concurrent_materializations: 4,
                },
                timeouts: Default::default(),
            },
            state_dir,
            events: Default::default(),
            restart: Default::default(),
            #[cfg(feature = "test-checkpoints")]
            checkpoints: Default::default(),
        }
    }
}

#[derive(Default)]
struct StoreHook {
    bus: OnceLock<events::EventBus>,
}

impl RootEventHook for StoreHook {
    fn on_root_event(&self, event: &RootEvent) -> EventToken {
        self.bus
            .get()
            .map_or(EventToken(0), |bus| bus.on_root_event(event))
    }
}

pub struct RecoveredHost {
    config: InstanceConfig,
    store: Arc<ContentStore>,
    roots: roots::Roots,
    events: events::EventBus,
    db: rusqlite::Connection,
    apps: apps::Apps,
    staging_ttl: Duration,
    restart: RestartPolicy,
    #[cfg(feature = "test-checkpoints")]
    checkpoints: TestCheckpoints,
}

#[derive(Clone)]
pub struct Host(pub(crate) Arc<Inner>);

pub(crate) struct Inner {
    pub gate: Mutex<Gate>,
    db: Mutex<rusqlite::Connection>,
    pub store: Arc<ContentStore>,
    pub roots: roots::Roots,
    pub events: events::EventBus,
    pub manager: InstanceManager,
    pub endpoint: OnceLock<String>,
    pub handle: Handle,
    pub staging_ttl: Duration,
    pub restart: RestartPolicy,
    pub outbound: tokio::sync::watch::Sender<()>,
    tasks: Mutex<Vec<JoinHandle<()>>>,
    shutdown: tokio::sync::Mutex<()>,
    #[cfg(feature = "test-checkpoints")]
    checkpoints: TestCheckpoints,
}

pub(crate) struct Gate {
    pub closed: bool,
    pub apps: apps::Apps,
    pub services: config::Services,
    pub instances: instances::Instances,
    pub relay: relay::Relay,
    pub broadcast: relay::Broadcasts,
    pub authority: delivery::Authority,
}

impl Gate {
    pub fn authorize(&self, app: &AppRef) -> Result<()> {
        if self.closed {
            Err(Error::Forbidden)
        } else {
            self.apps.authorize(app)
        }
    }
}

impl Host {
    /// Requires exclusive directory ownership; this method performs blocking recovery.
    pub fn recover(mut config: HostConfig, recovery: ProcessRecovery) -> Result<RecoveredHost> {
        if recovery != ProcessRecovery::ConfirmedConverged {
            return Err(Error::RecoveryRequired);
        }
        if config.restart.max_failures == 0 || config.restart.initial_delay.is_zero() {
            return Err(Error::Invalid("restart policy"));
        }
        let host_dir = config.state_dir.join("host");
        fs::create_dir_all(&host_dir)?;
        let db_path = host_dir.join("host.sqlite3");
        config.store.data_dir = config.state_dir.join("content");
        let staging_ttl = config.store.staging_ttl;
        let hook = Arc::new(StoreHook::default());
        config.store.event_hook = hook.clone();
        let store = Arc::new(ContentStore::open(config.store)?);
        let has_roots = !store.list_roots()?.is_empty();
        if !db_path.try_exists()? && has_roots {
            return Err(Error::RecoveryRequired);
        }
        let mut db = db::open(&db_path, has_roots)?;
        let events = events::EventBus::open(&db_path, config.events)?;
        hook.bus.set(events.clone()).map_err(|_| Error::Io)?;
        let (roots, ready) = roots::recover(&store, &mut db)?;
        let apps = apps::recover(
            &store,
            roots.id(RootName::Applications),
            &mut db,
            ready,
            #[cfg(feature = "test-checkpoints")]
            &config.checkpoints,
        )?;
        events.set_roots(roots.ids);
        fs::create_dir_all(&config.instances.workspace_root)?;
        Ok(RecoveredHost {
            config: config.instances,
            store,
            roots,
            events,
            db,
            apps,
            staging_ttl,
            restart: config.restart,
            #[cfg(feature = "test-checkpoints")]
            checkpoints: config.checkpoints,
        })
    }

    pub fn cursor(&self) -> Result<u64> {
        self.0.events.cursor()
    }

    pub(crate) fn gate(&self) -> Result<MutexGuard<'_, Gate>> {
        self.0.gate.lock().map_err(|_| Error::Io)
    }

    pub(crate) fn db(&self) -> Result<MutexGuard<'_, rusqlite::Connection>> {
        self.0.db.lock().map_err(|_| Error::Io)
    }

    pub(crate) fn ensure_open(&self, gate: &Gate) -> Result<()> {
        if gate.closed {
            Err(Error::Forbidden)
        } else {
            Ok(())
        }
    }

    pub(crate) fn own_task(&self, task: impl std::future::Future<Output = ()> + Send + 'static) {
        let mut tasks = self.0.tasks.lock().expect("host task registry");
        tasks.retain(|task| !task.is_finished());
        tasks.push(self.0.handle.spawn(task));
    }

    pub(crate) fn fail_closed(&self, gate: &mut Gate) {
        gate.closed = true;
        Self::cancel_service_timers(gate);
        gate.authority.close();
        for record in gate.instances.begin_shutdown() {
            gate.relay.close_instance(record.id);
            gate.broadcast.close_instance(record.id);
        }
    }

    pub async fn shutdown(&self) -> Result<()> {
        let _shutdown = self.0.shutdown.lock().await;
        let (records, app_cleanups, service_cleanups) = {
            let mut gate = self.gate()?;
            gate.closed = true;
            Self::cancel_service_timers(&mut gate);
            gate.authority.close();
            let records = gate.instances.begin_shutdown();
            for record in &records {
                gate.relay.close_instance(record.id);
                gate.broadcast.close_instance(record.id);
            }
            (
                records,
                gate.apps.cleanups.values().cloned().collect::<Vec<_>>(),
                gate.services.cleanups(),
            )
        };
        self.0.manager.shutdown_all().await;
        self.converge_instances(records).await?;
        let mut failed = false;
        loop {
            let task = self.0.tasks.lock().map_err(|_| Error::Io)?.pop();
            let Some(task) = task else {
                break;
            };
            // Keep the join registered if shutdown's caller is cancelled.
            let mut join = ShutdownJoin {
                host: self,
                task: Some(task),
            };
            let result = join.task.as_mut().expect("registered task").await;
            join.task = None;
            failed |= result.is_err();
        }
        for mut cleanup in app_cleanups {
            failed |= !cleanup
                .wait_for(Option::is_some)
                .await
                .is_ok_and(|r| r.as_ref().is_some_and(|result| result.is_ok()));
        }
        for mut cleanup in service_cleanups {
            failed |= !cleanup
                .wait_for(Option::is_some)
                .await
                .is_ok_and(|r| r.as_ref().is_some_and(|result| result.is_ok()));
        }
        if failed {
            return Err(Error::Io);
        }
        Ok(())
    }
}

impl RecoveredHost {
    /// Activate only after the supplied endpoint can accept instance hello.
    pub fn activate(self, endpoint: String, policy: Arc<RuntimePolicy>) -> Result<Host> {
        if endpoint.is_empty() || endpoint.len() > 4096 || endpoint.contains('\0') {
            return Err(Error::Invalid("endpoint"));
        }
        let handle = Handle::try_current().map_err(|_| Error::Invalid("Tokio runtime"))?;
        let instances = instances::Instances::default();
        let adapter = Arc::new(instances::HostAdapter::new(instances.callbacks(), policy));
        let manager = InstanceManager::new(
            self.config,
            Arc::new(instances::StoreBundleSource(self.store.clone())),
            adapter.clone(),
            adapter.clone(),
        )
        .map_err(|_| Error::Io)?;
        let host = Host(Arc::new(Inner {
            db: Mutex::new(self.db),
            gate: Mutex::new(Gate {
                closed: false,
                apps: self.apps,
                services: Default::default(),
                instances,
                relay: Default::default(),
                broadcast: Default::default(),
                authority: Default::default(),
            }),
            store: self.store,
            roots: self.roots,
            events: self.events,
            manager,
            endpoint: OnceLock::from(endpoint),
            handle,
            staging_ttl: self.staging_ttl,
            restart: self.restart,
            outbound: tokio::sync::watch::channel(()).0,
            tasks: Mutex::new(Vec::new()),
            shutdown: tokio::sync::Mutex::new(()),
            #[cfg(feature = "test-checkpoints")]
            checkpoints: self.checkpoints,
        }));
        adapter.attach(Arc::downgrade(&host.0));
        {
            let mut gate = host.gate()?;
            host.activate_services(&mut gate)?;
        }
        Ok(host)
    }
}

struct ShutdownJoin<'a> {
    host: &'a Host,
    task: Option<JoinHandle<()>>,
}

impl Drop for ShutdownJoin<'_> {
    fn drop(&mut self) {
        if let Some(task) = self.task.take() {
            self.host
                .0
                .tasks
                .lock()
                .expect("host task registry")
                .push(task);
        }
    }
}

pub(crate) async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<T> {
    tokio::task::spawn_blocking(work)
        .await
        .map_err(|_| Error::Io)?
}

pub(crate) fn now_ms() -> Result<i64> {
    let since = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| Error::Io)?;
    i64::try_from(since.as_millis()).map_err(|_| Error::Io)
}

pub(crate) fn utc(ms: i64) -> Result<Time> {
    let date = chrono::DateTime::from_timestamp_millis(ms).ok_or(Error::Limit)?;
    Time::parse(&date.to_rfc3339_opts(chrono::SecondsFormat::Millis, true))
        .map_err(|_| Error::Limit)
}

pub(crate) fn encoded_size(value: &impl Serialize) -> Result<usize> {
    struct Count(usize);
    impl std::io::Write for Count {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0 = self
                .0
                .checked_add(bytes.len())
                .ok_or_else(|| std::io::Error::other("size"))?;
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut count = Count(0);
    serde_json::to_writer(&mut count, value).map_err(|_| Error::Io)?;
    Ok(count.0)
}

pub(crate) fn page_size(size: Option<usize>) -> Result<usize> {
    let size = size.unwrap_or(100);
    if !(1..=500).contains(&size) {
        return Err(Error::Limit);
    }
    Ok(size)
}

pub(crate) fn paginate<T: Serialize>(
    key: &str,
    limit: Option<usize>,
    cursor: Option<&str>,
    values: Vec<T>,
    budget: PageBudget,
) -> Result<Page<T>> {
    let limit = page_size(limit)?;
    let offset = roots::page_offset(key, cursor)?;
    if cursor.is_some() && offset >= values.len() {
        return Err(Error::InvalidPageCursor);
    }
    let total = values.len();
    page_prefix(
        key,
        offset,
        total,
        values.into_iter().skip(offset).take(limit),
        budget,
        encoded_size,
    )
}

pub(crate) fn page_prefix<T>(
    key: &str,
    offset: usize,
    total: usize,
    values: impl IntoIterator<Item = T>,
    budget: PageBudget,
    mut size: impl FnMut(&T) -> Result<usize>,
) -> Result<Page<T>> {
    let mut used = 0;
    let mut entries = Vec::new();
    let mut selected = 0;
    let mut next_page_cursor = None;
    for value in values {
        used += size(&value)? + usize::from(!entries.is_empty());
        if !budget.fits(used, None) {
            if selected == 0 {
                return Err(Error::Limit);
            }
            break;
        }
        entries.push(value);
        let next = offset.checked_add(entries.len()).ok_or(Error::Limit)?;
        let token = (next < total).then(|| roots::page_token(key, next));
        if budget.fits(used, token.as_deref()) {
            selected = entries.len();
            next_page_cursor = token;
        }
    }
    if selected == 0 && !entries.is_empty() {
        return Err(Error::Limit);
    }
    entries.truncate(selected);
    Ok(Page {
        entries,
        next_page_cursor,
    })
}
