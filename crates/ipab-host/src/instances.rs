use crate::{events::Event, AppRef, Connection, Error, Gate, Host, HostTarget, Inner, Result};
use arc_swap::ArcSwap;
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use ipab_core_instance::{
    BoxFuture, BundleEntry, BundleEntryKind, BundleSource, CancellationToken, CommandSpec,
    InstanceError, InstanceEventSink, InstanceInfo, LaunchContext, PreparedBundle, ProcessSpawner,
    RuntimeAdapter, SpawnReceipt, StartSpec, StdioConfig, StreamMode,
};
use ipab_core_store::{Captured, ContentStore, RawLink, StoreError};
use ipab_core_types::{
    BundleRelativePath, Cid, ExitReason, InstanceId, InstanceState, LaunchError, NodeDetails,
    StartupError, Target, Time,
};
use serde::Serialize;
use std::{
    collections::{HashMap, HashSet, VecDeque},
    io,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex, OnceLock, Weak,
    },
    time::{Duration, SystemTime},
};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWriteExt},
    sync::{watch, Notify},
    time::{self, Instant},
};
use uuid::Uuid;

const DEFAULT_IDLE_MS: u64 = 300_000;
const HELLO_WINDOW: Duration = Duration::from_secs(30);
const LOG_DRAIN_WINDOW: Duration = Duration::from_secs(1);
const STOPPED_HISTORY: usize = 1024;
const LOG_LINES: usize = 200;
const LOG_LINE_BYTES: usize = 2048;
const LOG_JSON_BYTES: usize = 65_536;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Reuse {
    #[default]
    Prefer,
    Never,
}

impl Host {
    pub fn open_connection(&self) -> Result<Connection> {
        let mut gate = self.0.gate.lock().unwrap();
        self.ensure_open(&gate)?;
        let id = Connection(Uuid::new_v4());
        gate.instances.connections.insert(id, Identity::Fresh);
        Ok(id)
    }

    /// Register the first received non-hello packet, even when request decoding fails.
    pub fn observe_packet(&self, connection: Connection) -> Result<()> {
        self.0
            .gate
            .lock()
            .unwrap()
            .instances
            .consume_packet(connection)
    }

    pub fn close_connection(&self, connection: Connection) {
        let mut gate = self.0.gate.lock().unwrap();
        let identity = gate.instances.connections.remove(&connection);
        gate.relay.close_connection(connection);
        gate.broadcast.close_connection(connection);
        gate.authority.close_connection(connection);
        gate.instances.wake_idle_checks();
        if let Some(Identity::Managed(id)) = identity {
            if let Some(record) = gate.instances.get(id) {
                record.request_stop(StopRequest::Kill, false, None);
                gate.relay.close_instance(id);
                gate.broadcast.close_instance(id);
                self.0.events.emit(Event::Instance { instance_id: id });
            }
        }
        self.0.outbound.send_replace(());
    }

    pub fn instance_hello(&self, connection: Connection, ticket: &str) -> Result<InstanceHello> {
        let mut gate = self.0.gate.lock().unwrap();
        let instances = &mut gate.instances;
        if !matches!(
            instances.connections.get(&connection),
            Some(Identity::Fresh)
        ) {
            return Err(Error::Forbidden);
        }
        // A bad hello is still the first packet. The app may try the ticket on a new connection.
        instances.consume_packet(connection)?;
        let cursor = self.0.events.cursor()?;
        if ticket.len() != 43 {
            return Err(Error::Forbidden);
        }
        let record = instances
            .tickets
            .get(ticket)
            .cloned()
            .ok_or(Error::Forbidden)?;
        let now = Instant::now();
        if !record.live.load(Ordering::Acquire)
            || !matches!(record.l0_running.get(), Some(running) if now < *running + HELLO_WINDOW)
            || gate.authorize(&record.app).is_err()
            || !gate.instances.service_entitled(&record)
        {
            return Err(Error::Forbidden);
        }
        {
            let mut c = record.control.lock().unwrap();
            if c.ready
                || c.ticket.as_deref() != Some(ticket)
                || !record.live.load(Ordering::Acquire)
            {
                return Err(Error::Forbidden);
            }
            c.ready = true;
            c.ticket = None;
            c.connection = Some(connection);
            c.last_activity = Some(now);
        }
        gate.instances.tickets.remove(ticket);
        gate.instances
            .connections
            .insert(connection, Identity::Managed(record.id));
        let mut view = record.view(false);
        // The hello linearized at the successful liveness check; an immediate exit is subsequent.
        view.state = InstanceState::Running;
        self.0.events.emit(Event::Instance {
            instance_id: record.id,
        });
        record.readiness.send_replace(Some(Ok(view.clone())));
        record.changed.notify_one();
        drop(gate);
        if let Some(id) = record.service_id() {
            if self.service_changed(id).is_err() {
                eprintln!("ipab-host: service readiness projection failed");
            }
        }
        Ok(InstanceHello {
            instance: view,
            cursor,
        })
    }

    pub fn instance_get(
        &self,
        id: InstanceId,
        include_logs: bool,
    ) -> Result<crate::Snapshot<InstanceView>> {
        self.0.events.snapshot(|| {
            let gate = self.gate()?;
            self.ensure_open(&gate)?;
            gate.instances
                .get(id)
                .map(|record| record.view(include_logs))
                .ok_or(Error::InstanceNotFound)
        })
    }

    pub fn instance_list(
        &self,
        kind: Option<InstanceKind>,
        app_id: Option<&str>,
        limit: Option<usize>,
        page: Option<&str>,
    ) -> Result<crate::Snapshot<crate::Page<InstanceView>>> {
        use std::hash::{Hash, Hasher};
        self.0.events.snapshot(|| {
            let gate = self.gate()?;
            self.ensure_open(&gate)?;
            let mut views: Vec<_> = gate
                .instances
                .active
                .values()
                .filter(|record| {
                    kind.is_none_or(|kind| {
                        (kind == InstanceKind::Service) == record.service_id.is_some()
                    }) && app_id.is_none_or(|id| record.app.app_id == id)
                })
                .map(|record| record.view(false))
                .collect();
            views.sort_unstable_by_key(|view| view.instance_id.0);
            let mut version = std::collections::hash_map::DefaultHasher::new();
            for view in &views {
                (view.instance_id, view.state as u8).hash(&mut version);
            }
            let key = format!("instances:{kind:?}:{app_id:?}:{}", version.finish());
            crate::paginate(&key, limit, page, views)
        })
    }

    pub async fn instance_stop(
        &self,
        id: InstanceId,
        mode: StopMode,
    ) -> Result<crate::Snapshot<InstanceId>> {
        mode.validate()?;
        let cursor = self.0.events.cursor()?;
        let stop = mode.request();
        let record = {
            let mut gate = self.0.gate.lock().unwrap();
            let record = gate.instances.get(id).ok_or_else(|| {
                if gate.instances.stopped.contains(&id) {
                    Error::Stopped
                } else {
                    Error::InstanceNotFound
                }
            })?;
            if !record.request_stop(stop, true, None) {
                return Err(Error::Stopped);
            }
            gate.relay.close_instance(id);
            gate.broadcast.close_instance(id);
            self.0.events.emit(Event::Instance { instance_id: id });
            record
        };
        self.apply_stop(&record, stop).await;
        if let Some(id) = record.service_id() {
            self.service_changed(id)?;
        }
        Ok(crate::Snapshot { cursor, value: id })
    }

    pub(crate) async fn converge_instances(&self, records: Vec<Arc<Record>>) -> Result<usize> {
        for record in &records {
            self.apply_stop(record, StopRequest::Kill).await;
        }
        let mut killed = 0;
        for record in &records {
            record.wait_terminal().await;
            killed += usize::from(record.kill_accepted.load(Ordering::Acquire));
        }
        Ok(killed)
    }

    async fn apply_stop(&self, record: &Record, stop: StopRequest) {
        match stop {
            StopRequest::Kill => {
                if record.l0_exit.get().is_none() && self.0.manager.kill(record.id).await.is_ok() {
                    record.kill_accepted.store(true, Ordering::Release);
                }
            }
            StopRequest::At(deadline) => {
                let _ = self.0.manager.stop(record.id, deadline.into_std()).await;
            }
        }
    }

    pub(crate) fn dispatch_start(&self, record: Arc<Record>) {
        let host = self.clone();
        self.own_task(async move { host.run_instance(record).await });
    }

    pub(crate) fn dispatch_stop(&self, record: Arc<Record>, mode: StopMode) {
        let stop = mode.request();
        record.request_stop(stop, true, None);
        self.0.events.emit(Event::Instance {
            instance_id: record.id,
        });
        let host = self.clone();
        self.own_task(async move { host.apply_stop(&record, stop).await });
    }

    pub(crate) fn register_service(
        &self,
        gate: &mut Gate,
        app: AppRef,
        id: String,
        args: Vec<String>,
    ) -> Result<Arc<Record>> {
        self.ensure_open(gate)?;
        gate.authorize(&app)?;
        let (record, _) =
            gate.instances
                .preregister(app, None, args, None, Reuse::Never, Some(id))?;
        self.0.events.emit(Event::Instance {
            instance_id: record.id,
        });
        Ok(record)
    }

    pub async fn instance_start(
        &self,
        launch: LaunchTarget,
        options: StartOptions,
    ) -> Result<InstanceStart> {
        let cursor = self.0.events.cursor()?;
        let host = self.clone();
        let (record, reused) = crate::blocking(move || {
            for _ in 0..8 {
                let basis = match &launch {
                    LaunchTarget::Target(target) => {
                        let captured = host.capture(target)?;
                        let details = captured.inspect()?.details;
                        Some((captured, details))
                    }
                    LaunchTarget::App { .. } => None,
                };
                let mut gate = host.gate()?;
                host.ensure_open(&gate)?;
                let _root = match (&launch, &basis) {
                    (LaunchTarget::Target(HostTarget::Root { root, .. }), Some((captured, _))) => {
                        let guard = host.0.roots.lock(*root)?;
                        let current = host.0.store.get_root(host.0.roots.id(*root))?;
                        if &current.head_cid != captured.origin_cid() {
                            continue;
                        }
                        Some(guard)
                    }
                    _ => None,
                };
                let (app, target) = match launch {
                    LaunchTarget::App { app_id, target } => {
                        (gate.apps.lookup(&app_id)?.clone(), target)
                    }
                    LaunchTarget::Target(target) => {
                        let Some((_, NodeDetails::Bundle(bundle))) = basis else {
                            return Err(Error::Unmapped);
                        };
                        (host.lookup_binding(&gate, &bundle.tid, None)?, Some(target))
                    }
                };
                gate.authorize(&app)?;
                let (record, reused) = gate.instances.preregister(
                    app,
                    target,
                    options.app_args,
                    options.idle_timeout_ms,
                    options.reuse,
                    None,
                )?;
                if !reused {
                    host.0.events.emit(Event::Instance {
                        instance_id: record.id,
                    });
                    host.dispatch_start(record.clone());
                }
                return Ok((record, reused));
            }
            Err(Error::HeadMismatch)
        })
        .await?;
        let instance = record.wait_ready().await?;
        Ok(InstanceStart {
            instance,
            reused,
            cursor,
        })
    }

    async fn run_instance(&self, record: Arc<Record>) {
        let can_start = {
            let gate = self.0.gate.lock().unwrap();
            let mut control = record.control.lock().unwrap();
            if control.claimed {
                return;
            }
            if !record.live.load(Ordering::Acquire)
                || gate.authorize(&record.app).is_err()
                || !gate.instances.service_entitled(&record)
            {
                false
            } else {
                control.claimed = true;
                true
            }
        };
        if !can_start {
            self.finish_instance(&record, ExitReason::Cancelled, Some(Error::Stopped))
                .await;
            return;
        }

        let run = self.0.manager.start(
            record.id,
            StartSpec {
                app_cid: record.app.app_cid.clone(),
                app_args: record.args.clone(),
                stdio: StdioConfig {
                    stdin: StreamMode::Piped,
                    stdout: StreamMode::Piped,
                    stderr: StreamMode::Piped,
                },
            },
        );
        let mut io = match run {
            Ok(started) => {
                record.control.lock().unwrap().accepted = true;
                started.io
            }
            Err(error) => {
                let public = match error {
                    InstanceError::InstanceLimitExceeded { .. } => Error::Capacity,
                    InstanceError::InvalidAppArgs(_) => Error::Startup {
                        kind: "invalidAppArgs",
                        logs: vec![],
                    },
                    InstanceError::Cancelled | InstanceError::ShuttingDown => Error::Stopped,
                    _ => Error::Startup {
                        kind: "launchRejected",
                        logs: vec![],
                    },
                };
                let reason = match error {
                    InstanceError::Startup(e) => ExitReason::LaunchFailed(e),
                    InstanceError::Cancelled | InstanceError::ShuttingDown => ExitReason::Cancelled,
                    e => ExitReason::LaunchFailed(StartupError::LaunchRejected(e.to_string())),
                };
                self.finish_instance(&record, reason, Some(public)).await;
                return;
            }
        };
        let stdout = io.stdout.take().expect("Piped stdout");
        let stderr = io.stderr.take().expect("Piped stderr");
        let mut stdin = io.stdin.take();
        let mut out = self
            .0
            .handle
            .spawn(drain_logs(stdout, LogStream::Stdout, record.clone()));
        let mut err = self
            .0
            .handle
            .spawn(drain_logs(stderr, LogStream::Stderr, record.clone()));

        let mut applied = None;
        let mut bootstrapped = false;
        let mut bootstrap = None;
        let exit = loop {
            let wake = record.changed.notified();
            if let Some(exit) = record.l0_exit.get() {
                break exit.clone();
            }
            let (ready, stop) = {
                let state = record.control.lock().unwrap();
                (state.ready, state.stop)
            };
            if let Some(stop) = stop {
                if applied != Some(stop) {
                    applied = Some(stop);
                    self.apply_stop(&record, stop).await;
                }
                wake.await;
                continue;
            }
            let Some(running) = record.l0_running.get() else {
                wake.await;
                continue;
            };
            let deadline = *running + HELLO_WINDOW;
            if !bootstrapped {
                bootstrapped = true;
                match self.issue_bootstrap(&record, deadline) {
                    Ok(Some(bytes)) => {
                        let mut stdin = stdin.take().expect("Piped stdin");
                        let host = Arc::downgrade(&self.0);
                        let record = record.clone();
                        let writer = self.0.handle.spawn(async move {
                            let result = time::timeout_at(deadline, async {
                                stdin.write_all(&bytes).await?;
                                stdin.shutdown().await
                            })
                            .await;
                            if !matches!(result, Ok(Ok(()))) {
                                if let Some(host) = host.upgrade().map(Host) {
                                    host.fail_bootstrap(&record, deadline, "spawnFailed");
                                }
                            }
                        });
                        bootstrap = Some(AbortOnDrop(writer));
                    }
                    Ok(None) => {}
                    Err(_) => {
                        self.fail_bootstrap(&record, deadline, "spawnFailed");
                        continue;
                    }
                }
            }
            let next = if ready {
                self.idle_deadline(&record)
            } else {
                Some(deadline)
            };
            let Some(next) = next else {
                wake.await;
                continue;
            };
            tokio::select! {
                _ = wake => {}
                _ = time::sleep_until(next) => {
                    if ready {
                        self.stop_if_idle(&record);
                    } else {
                        self.fail_bootstrap(&record, deadline, "helloTimeout");
                    }
                }
            }
        };
        if let Some(mut writer) = bootstrap {
            writer.0.abort();
            let _ = (&mut writer.0).await;
        }
        // L0 bounds transport draining. Allow the tail readers to finish publishing their lines.
        let deadline = Instant::now() + LOG_DRAIN_WINDOW;
        let _ = tokio::join!(
            finish_reader(&mut out, deadline),
            finish_reader(&mut err, deadline)
        );
        self.finish_instance(&record, exit, None).await;
    }

    fn issue_bootstrap(&self, record: &Arc<Record>, deadline: Instant) -> Result<Option<Vec<u8>>> {
        let mut random = [0; 32];
        getrandom::fill(&mut random).map_err(|_| Error::Io)?;
        let ticket = URL_SAFE_NO_PAD.encode(random);
        let endpoint = self.0.endpoint.get().ok_or(Error::Io)?;
        let mut bytes =
            serde_json::to_vec(&serde_json::json!({"endpoint":endpoint,"ticket":ticket}))
                .map_err(|_| Error::Io)?;
        bytes.push(b'\n');
        let mut gate = self.0.gate.lock().unwrap();
        if !record.live.load(Ordering::Acquire)
            || gate.authorize(&record.app).is_err()
            || !gate.instances.service_entitled(record)
        {
            return Ok(None);
        }
        if Instant::now() >= deadline {
            record.request_stop(StopRequest::Kill, false, Some("helloTimeout"));
            return Ok(None);
        }
        if gate.instances.tickets.contains_key(&ticket) {
            return Err(Error::Io);
        }
        record.control.lock().unwrap().ticket = Some(ticket.clone());
        gate.instances.tickets.insert(ticket, record.clone());
        Ok(Some(bytes))
    }

    fn fail_bootstrap(&self, record: &Record, deadline: Instant, kind: &'static str) {
        let mut gate = self.0.gate.lock().unwrap();
        if record.control.lock().unwrap().ready || !record.live.load(Ordering::Acquire) {
            return;
        }
        let kind = if Instant::now() >= deadline {
            "helloTimeout"
        } else {
            kind
        };
        record.request_stop(StopRequest::Kill, false, Some(kind));
        if let Some(ticket) = record.control.lock().unwrap().ticket.take() {
            gate.instances.tickets.remove(&ticket);
        }
        self.0.events.emit(Event::Instance {
            instance_id: record.id,
        });
    }

    fn idle_deadline(&self, record: &Record) -> Option<Instant> {
        let ttl = Duration::from_millis(record.idle.filter(|ms| *ms > 0)?);
        let gate = self.0.gate.lock().unwrap();
        let last = record.control.lock().unwrap().last_activity?;
        if gate.relay.pending(record.id) == 0 {
            Some(last + ttl)
        } else {
            // Normal relay paths wake the driver on completion; recheck on a bounded
            // interval also covers batched relay expiration and source shutdown.
            Some(Instant::now() + Duration::from_millis(100))
        }
    }

    fn stop_if_idle(&self, record: &Record) {
        let mut gate = self.0.gate.lock().unwrap();
        let Some(ttl) = record.idle.filter(|ms| *ms > 0).map(Duration::from_millis) else {
            return;
        };
        let due = record
            .control
            .lock()
            .unwrap()
            .last_activity
            .is_some_and(|last| last + ttl <= Instant::now());
        if due && gate.relay.pending(record.id) == 0 && record.live.load(Ordering::Acquire) {
            record.request_stop(StopRequest::Kill, false, None);
            gate.relay.close_instance(record.id);
            gate.broadcast.close_instance(record.id);
            self.0.events.emit(Event::Instance {
                instance_id: record.id,
            });
        }
    }

    async fn finish_instance(
        &self,
        record: &Arc<Record>,
        reason: ExitReason,
        early_error: Option<Error>,
    ) {
        let (terminal, startup_error) = {
            let mut gate = self.0.gate.lock().unwrap();
            if gate.instances.get(record.id).is_none() {
                return;
            }
            record.live.store(false, Ordering::Release);
            let state = record.control.lock().unwrap();
            let terminal = Terminal {
                reason,
                active_stop: state.active_stop,
            };
            let error = (!state.ready).then(|| {
                early_error.unwrap_or_else(|| {
                    if terminal.active_stop {
                        return Error::Stopped;
                    }
                    let kind = state.failure.unwrap_or(match &terminal.reason {
                        ExitReason::LaunchFailed(StartupError::SpawnFailed(_)) => "spawnFailed",
                        ExitReason::LaunchFailed(_) | ExitReason::Cancelled => "launchRejected",
                        _ => "spawnFailed",
                    });
                    Error::Startup {
                        kind,
                        logs: record.logs.lock().unwrap().snapshot(),
                    }
                })
            });
            if let Some(connection) = state.connection {
                gate.relay.close_connection(connection);
                gate.broadcast.close_connection(connection);
                gate.authority.close_connection(connection);
                gate.instances.wake_idle_checks();
            }
            drop(state);
            gate.relay.close_instance(record.id);
            gate.broadcast.close_instance(record.id);
            gate.instances.remove(record);
            self.0.events.emit(Event::Instance {
                instance_id: record.id,
            });
            self.0.outbound.send_replace(());
            (terminal, error)
        };
        if record.service_id.is_some() {
            let host = self.clone();
            let record = record.clone();
            let reason = terminal.reason.clone();
            if crate::blocking(move || host.service_exited(&record, &reason))
                .await
                .is_err()
            {
                eprintln!("ipab-host: service terminal projection failed");
            }
        }
        let mut gate = self.0.gate.lock().unwrap();
        if let Some(error) = startup_error {
            record.readiness.send_replace(Some(Err(error)));
        }
        record.terminal.send_replace(Some(terminal));
        gate.instances.settling.remove(&record.id);
    }
}

async fn finish_reader(reader: &mut tokio::task::JoinHandle<()>, deadline: Instant) {
    if time::timeout_at(deadline, &mut *reader).await.is_err() {
        reader.abort();
        let _ = reader.await;
    }
}

struct AbortOnDrop<T>(tokio::task::JoinHandle<T>);

impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StopMode {
    Graceful { timeout_ms: u64 },
    Force,
}

impl Default for StopMode {
    fn default() -> Self {
        Self::Graceful { timeout_ms: 5000 }
    }
}

impl StopMode {
    pub(crate) fn validate(self) -> Result<()> {
        match self {
            Self::Force
            | Self::Graceful {
                timeout_ms: 1..=300_000,
            } => Ok(()),
            _ => Err(Error::Invalid("timeoutMs")),
        }
    }

    fn request(self) -> StopRequest {
        match self {
            Self::Force => StopRequest::Kill,
            Self::Graceful { timeout_ms } => {
                StopRequest::At(Instant::now() + Duration::from_millis(timeout_ms))
            }
        }
    }
}

#[derive(Clone, Debug)]
pub enum LaunchTarget {
    App {
        app_id: String,
        target: Option<HostTarget>,
    },
    Target(HostTarget),
}

#[derive(Clone, Debug, Default)]
pub struct StartOptions {
    pub app_args: Vec<String>,
    pub reuse: Reuse,
    pub idle_timeout_ms: Option<u64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum LogStream {
    Stdout,
    Stderr,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct LogLine {
    pub stream: LogStream,
    pub text: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InstanceView {
    pub instance_id: InstanceId,
    pub app: AppRef,
    pub target: Option<HostTarget>,
    pub app_args: Vec<String>,
    pub idle_timeout_ms: Option<u64>,
    pub service_id: Option<String>,
    pub state: InstanceState,
    pub created_at: Time,
    pub logs: Option<Vec<LogLine>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InstanceKind {
    OnDemand,
    Service,
}

impl Serialize for InstanceView {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        let state = match self.state {
            InstanceState::Starting => "starting",
            InstanceState::Running => "running",
            InstanceState::Stopping => "stopping",
        };
        let mut view = serde_json::json!({
            "instanceId": self.instance_id.to_string(),
            "appId": self.app.app_id,
            "appCid": self.app.app_cid.as_str(),
            "installGeneration": self.app.generation,
            "appArgs": self.app_args,
            "createdAt": self.created_at.as_str(),
            "state": state,
        });
        if let Some(service) = &self.service_id {
            view["kind"] = "service".into();
            view["serviceId"] = service.as_str().into();
        } else {
            view["kind"] = "onDemand".into();
            view["idleTimeoutMs"] = self.idle_timeout_ms.unwrap_or(DEFAULT_IDLE_MS).into();
            if let Some(target) = &self.target {
                view["target"] = target_json(target);
            }
        }
        if let Some(logs) = &self.logs {
            view["logs"] = serde_json::json!(logs);
        }
        view.serialize(serializer)
    }
}

#[derive(Clone, Debug)]
pub struct InstanceStart {
    pub instance: InstanceView,
    pub reused: bool,
    pub cursor: u64,
}

#[derive(Clone, Debug)]
pub struct InstanceHello {
    pub instance: InstanceView,
    pub cursor: u64,
}

#[derive(Clone, Debug)]
pub(crate) struct Terminal {
    pub(crate) reason: ExitReason,
    pub(crate) active_stop: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct ReuseKey {
    app_id: String,
    generation: u64,
    target: Option<HostTarget>,
    args: Vec<String>,
    idle_ms: u64,
}

type RecordMap = HashMap<InstanceId, Arc<Record>>;
pub(crate) type CallbackMap = Arc<ArcSwap<RecordMap>>;

#[derive(Default)]
pub(crate) struct Instances {
    active: RecordMap,
    settling: RecordMap,
    reusable: HashMap<ReuseKey, InstanceId>,
    services: HashMap<String, InstanceId>,
    callbacks: CallbackMap,
    connections: HashMap<Connection, Identity>,
    tickets: HashMap<String, Arc<Record>>,
    stopped: HashSet<InstanceId>,
    stopped_order: VecDeque<InstanceId>,
    closing: bool,
}

#[derive(Clone, Copy)]
enum Identity {
    Fresh,
    Client,
    Managed(InstanceId),
}

struct Control {
    claimed: bool,
    accepted: bool,
    ready: bool,
    stop: Option<StopRequest>,
    active_stop: bool,
    failure: Option<&'static str>,
    ticket: Option<String>,
    connection: Option<Connection>,
    last_activity: Option<Instant>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum StopRequest {
    Kill,
    At(Instant),
}

pub(crate) struct Record {
    pub(crate) id: InstanceId,
    pub(crate) app: AppRef,
    pub(crate) service_id: Option<String>,
    pub(crate) live: Arc<AtomicBool>,
    kill_accepted: AtomicBool,
    target: Option<HostTarget>,
    args: Vec<String>,
    idle: Option<u64>,
    key: Option<ReuseKey>,
    created_at: Time,
    control: Mutex<Control>,
    l0_running: OnceLock<Instant>,
    l0_exit: OnceLock<ExitReason>,
    changed: Notify,
    readiness: watch::Sender<Option<Result<InstanceView>>>,
    terminal: watch::Sender<Option<Terminal>>,
    logs: Mutex<LogBuffer>,
}

impl Record {
    pub(crate) fn revoke(&self) {
        self.request_stop(StopRequest::Kill, true, None);
    }

    pub(crate) fn begin_stop(&self, active: bool) {
        let mut c = self.control.lock().unwrap();
        if self.live.swap(false, Ordering::AcqRel) {
            c.active_stop = active;
        }
        self.changed.notify_one();
    }

    pub(crate) fn was_ready(&self) -> bool {
        self.control.lock().unwrap().ready
    }

    pub(crate) fn actively_stopped(&self) -> bool {
        self.control.lock().unwrap().active_stop
    }

    pub(crate) fn service_id(&self) -> Option<&str> {
        self.service_id.as_deref()
    }

    pub(crate) fn state(&self) -> InstanceState {
        self.state_with(&self.control.lock().unwrap())
    }

    fn state_with(&self, control: &Control) -> InstanceState {
        if !self.live.load(Ordering::Acquire) {
            InstanceState::Stopping
        } else if control.ready {
            InstanceState::Running
        } else {
            InstanceState::Starting
        }
    }

    fn request_stop(&self, stop: StopRequest, active: bool, failure: Option<&'static str>) -> bool {
        let mut c = self.control.lock().unwrap();
        let first = self.live.swap(false, Ordering::AcqRel);
        if c.stop.is_none() {
            c.stop = Some(stop);
            if first {
                c.active_stop = active;
                c.failure = failure;
            }
        } else if matches!(stop, StopRequest::Kill) {
            c.stop = Some(stop);
        } else if let (Some(StopRequest::At(previous)), StopRequest::At(next)) = (c.stop, stop) {
            c.stop = Some(StopRequest::At(previous.min(next)));
        }
        self.changed.notify_one();
        first
    }

    pub(crate) fn activity(&self) {
        self.control.lock().unwrap().last_activity = Some(Instant::now());
        self.activity_changed();
    }

    pub(crate) fn activity_changed(&self) {
        self.changed.notify_one();
    }

    pub(crate) fn view(&self, include_logs: bool) -> InstanceView {
        let c = self.control.lock().unwrap();
        InstanceView {
            instance_id: self.id,
            app: self.app.clone(),
            target: self.target.clone(),
            app_args: self.args.clone(),
            idle_timeout_ms: self.idle,
            service_id: self.service_id.clone(),
            state: self.state_with(&c),
            created_at: self.created_at.clone(),
            logs: include_logs.then(|| self.logs.lock().unwrap().snapshot()),
        }
    }

    pub(crate) async fn wait_ready(&self) -> Result<InstanceView> {
        let mut rx = self.readiness.subscribe();
        let result = rx
            .wait_for(Option::is_some)
            .await
            .expect("record owns sender");
        result.as_ref().expect("readiness completed").clone()
    }

    pub(crate) async fn wait_terminal(&self) -> Terminal {
        let mut rx = self.terminal.subscribe();
        let result = rx
            .wait_for(Option::is_some)
            .await
            .expect("record owns sender");
        result.as_ref().expect("terminal completed").clone()
    }
}

impl Instances {
    fn wake_idle_checks(&self) {
        for record in self.active.values().filter(|record| record.idle.is_some()) {
            record.activity_changed();
        }
    }

    pub(crate) fn callbacks(&self) -> CallbackMap {
        self.callbacks.clone()
    }

    pub(crate) fn get(&self, id: InstanceId) -> Option<Arc<Record>> {
        self.active.get(&id).cloned()
    }

    pub(crate) fn for_app(&self, app: &AppRef) -> Vec<Arc<Record>> {
        self.active
            .values()
            .chain(self.settling.values())
            .filter(|r| {
                r.app.app_id == app.app_id
                    && r.app.generation == app.generation
                    && r.app.app_cid == app.app_cid
            })
            .cloned()
            .collect()
    }

    pub(crate) fn all(&self) -> Vec<Arc<Record>> {
        self.active
            .values()
            .chain(self.settling.values())
            .cloned()
            .collect()
    }

    pub(crate) fn begin_shutdown(&mut self) -> Vec<Arc<Record>> {
        self.closing = true;
        self.all().into_iter().inspect(|r| r.revoke()).collect()
    }

    pub(crate) fn preregister(
        &mut self,
        app: AppRef,
        target: Option<HostTarget>,
        app_args: Vec<String>,
        idle_timeout_ms: Option<u64>,
        reuse: Reuse,
        service_id: Option<String>,
    ) -> Result<(Arc<Record>, bool)> {
        if self.closing {
            return Err(Error::Stopped);
        }
        if service_id
            .as_ref()
            .is_some_and(|id| self.services.contains_key(id))
        {
            return Err(Error::ServiceState);
        }
        if app_args.iter().any(|arg| arg.contains('\0')) {
            return Err(Error::Startup {
                kind: "invalidAppArgs",
                logs: vec![],
            });
        }
        let idle = service_id
            .is_none()
            .then(|| idle_timeout_ms.unwrap_or(DEFAULT_IDLE_MS));
        if idle
            .filter(|ms| {
                *ms > (1_u64 << 53) - 1
                    || Instant::now()
                        .checked_add(Duration::from_millis(*ms))
                        .is_none()
            })
            .is_some()
        {
            return Err(Error::Limit);
        }
        let target_json = target.as_ref().map(target_json);
        let mut config = serde_json::json!({"appArgs":app_args});
        if let Some(target) = &target_json {
            config["target"] = target.clone();
        }
        if service_id.is_none() && json_len(&config)? > 48 * 1024 {
            return Err(Error::Limit);
        }
        let datetime = chrono::DateTime::<chrono::Utc>::from(SystemTime::now());
        let created_at =
            Time::parse(&datetime.to_rfc3339_opts(chrono::SecondsFormat::Millis, true))
                .map_err(|_| Error::Io)?;
        let id = InstanceId(Uuid::new_v4());
        let mut view = serde_json::json!({
            "instanceId":id.to_string(), "appId":app.app_id, "appCid":app.app_cid.as_str(),
            "installGeneration":app.generation, "appArgs":app_args, "state":"stopping",
            "createdAt":created_at.as_str()
        });
        if let Some(service) = &service_id {
            view["kind"] = "service".into();
            view["serviceId"] = service.as_str().into();
        } else {
            view["kind"] = "onDemand".into();
            view["idleTimeoutMs"] = idle.unwrap_or_default().into();
            if let Some(target) = target_json {
                view["target"] = target;
            }
        }
        if json_len(&view)? > 64 * 1024 {
            return Err(Error::Limit);
        }
        let key = idle
            .filter(|_| reuse == Reuse::Prefer)
            .map(|idle_ms| ReuseKey {
                app_id: app.app_id.clone(),
                generation: app.generation,
                target: target.clone(),
                args: app_args.clone(),
                idle_ms,
            });
        if let Some(r) = key
            .as_ref()
            .and_then(|k| self.reusable.get(k))
            .and_then(|id| self.get(*id))
        {
            if r.live.load(Ordering::Acquire) {
                return Ok((r, true));
            }
        }
        let record = Arc::new(Record {
            id,
            app,
            service_id,
            live: Arc::new(AtomicBool::new(true)),
            kill_accepted: AtomicBool::new(false),
            target,
            args: app_args,
            idle,
            key,
            created_at,
            control: Mutex::new(Control {
                claimed: false,
                accepted: false,
                ready: false,
                stop: None,
                active_stop: false,
                failure: None,
                ticket: None,
                connection: None,
                last_activity: None,
            }),
            l0_running: OnceLock::new(),
            l0_exit: OnceLock::new(),
            changed: Notify::new(),
            readiness: watch::channel(None).0,
            terminal: watch::channel(None).0,
            logs: Mutex::new(LogBuffer::default()),
        });
        if let Some(k) = &record.key {
            self.reusable.insert(k.clone(), id);
        }
        if let Some(service) = &record.service_id {
            self.services.insert(service.clone(), id);
        }
        self.active.insert(id, record.clone());
        self.callbacks.store(Arc::new(self.active.clone()));
        Ok((record, false))
    }

    fn remove(&mut self, record: &Record) {
        let id = record.id;
        if let Some(key) = &record.key {
            if self.reusable.get(key) == Some(&id) {
                self.reusable.remove(key);
            }
        }
        if let Some(service) = &record.service_id {
            if self.services.get(service) == Some(&id) {
                self.services.remove(service);
            }
        }
        if let Some(ticket) = record.control.lock().unwrap().ticket.take() {
            self.tickets.remove(&ticket);
        }
        if let Some(record) = self.active.remove(&id) {
            self.settling.insert(id, record);
        }
        self.callbacks.store(Arc::new(self.active.clone()));
        self.stopped.insert(id);
        self.stopped_order.push_back(id);
        if self.stopped_order.len() > STOPPED_HISTORY {
            self.stopped
                .remove(&self.stopped_order.pop_front().unwrap());
        }
    }

    fn service_entitled(&self, record: &Record) -> bool {
        record
            .service_id
            .as_ref()
            .is_none_or(|service| self.services.get(service) == Some(&record.id))
    }

    pub(crate) fn downlink(&self, id: InstanceId) -> Result<Arc<Record>> {
        let record = match self.get(id) {
            Some(record) => record,
            None if self.stopped.contains(&id) => return Err(Error::Stopped),
            None => return Err(Error::InstanceNotFound),
        };
        if !record.live.load(Ordering::Acquire) {
            return Err(Error::Stopped);
        }
        if !record.control.lock().unwrap().ready {
            return Err(Error::NotReady);
        }
        Ok(record)
    }

    /// A stale managed connection must never be mistaken for an unbound client.
    pub(crate) fn connection(&self, connection: Connection) -> Result<Option<Arc<Record>>> {
        match self.connections.get(&connection) {
            Some(Identity::Fresh | Identity::Client) => Ok(None),
            Some(Identity::Managed(id)) => {
                self.downlink(*id).map(Some).map_err(|_| Error::Forbidden)
            }
            None => Err(Error::Forbidden),
        }
    }

    pub(crate) fn consume_packet(&mut self, connection: Connection) -> Result<()> {
        match self.connections.get_mut(&connection) {
            Some(identity @ Identity::Fresh) => *identity = Identity::Client,
            Some(_) => {}
            None => return Err(Error::Forbidden),
        }
        Ok(())
    }
}

pub(crate) struct StoreBundleSource(pub(crate) Arc<ContentStore>);

type Links = Box<dyn Iterator<Item = std::result::Result<RawLink, StoreError>> + Send>;

struct Directory {
    content: Captured,
    path: String,
    links: Links,
}

struct BundleWalk {
    cancellation: CancellationToken,
    directories: Vec<Directory>,
}

fn invalid_bundle(error: impl std::fmt::Display) -> InstanceError {
    StartupError::InvalidBundle(error.to_string()).into()
}

impl BundleSource for StoreBundleSource {
    fn prepare_bundle<'a>(
        &'a self,
        app_cid: &'a Cid,
        cancellation: &'a CancellationToken,
    ) -> BoxFuture<'a, std::result::Result<PreparedBundle, InstanceError>> {
        Box::pin(async move {
            if cancellation.is_cancelled() {
                return Err(InstanceError::Cancelled);
            }
            let content = self
                .0
                .capture(&Target::from_cid(app_cid.clone()))
                .map_err(invalid_bundle)?;
            if cancellation.is_cancelled() {
                return Err(InstanceError::Cancelled);
            }
            let NodeDetails::Bundle(bundle) = content.inspect().map_err(invalid_bundle)?.details
            else {
                return Err(invalid_bundle("app is not a Bundle"));
            };
            let links = content.raw_dir_links().map_err(invalid_bundle)?;
            Ok(PreparedBundle {
                manifest: bundle.manifest,
                entries: Box::new(BundleWalk {
                    cancellation: cancellation.clone(),
                    directories: vec![Directory {
                        content: content.clone(),
                        path: String::new(),
                        links,
                    }],
                }),
                closure_guard: Box::new(content),
            })
        })
    }
}

impl BundleWalk {
    fn entry(&mut self) -> std::result::Result<Option<BundleEntry>, InstanceError> {
        while let Some(directory) = self.directories.last_mut() {
            if self.cancellation.is_cancelled() {
                return Err(InstanceError::Cancelled);
            }
            let Some(link) = directory.links.next() else {
                self.directories.pop();
                continue;
            };
            let name = link.map_err(invalid_bundle)?.name;
            let path = if directory.path.is_empty() {
                name.clone()
            } else {
                format!("{}/{name}", directory.path)
            };
            let relative_path = BundleRelativePath::parse(&path).map_err(invalid_bundle)?;
            let content = directory
                .content
                .child(&name)
                .map_err(invalid_bundle)?
                .ok_or_else(|| invalid_bundle("captured directory child is missing"))?;
            let kind = match content.inspect().map_err(invalid_bundle)?.details {
                NodeDetails::File { size_bytes } => BundleEntryKind::File {
                    declared_size_bytes: size_bytes,
                    reader: Box::new(content.open_file_reader(None).map_err(invalid_bundle)?),
                },
                NodeDetails::Directory | NodeDetails::Bundle(_) => {
                    let links = content.raw_dir_links().map_err(invalid_bundle)?;
                    self.directories.push(Directory {
                        content,
                        path,
                        links,
                    });
                    BundleEntryKind::Directory
                }
            };
            return Ok(Some(BundleEntry {
                relative_path,
                kind,
            }));
        }
        Ok(None)
    }
}

impl Iterator for BundleWalk {
    type Item = std::result::Result<BundleEntry, InstanceError>;

    fn next(&mut self) -> Option<Self::Item> {
        let result = self.entry().transpose();
        if matches!(result, Some(Err(_))) {
            self.directories.clear();
        }
        result
    }
}

pub type RuntimePolicy =
    dyn Fn(&LaunchContext) -> std::result::Result<CommandSpec, LaunchError> + Send + Sync;

pub(crate) struct HostAdapter {
    host: OnceLock<Weak<Inner>>,
    callbacks: CallbackMap,
    runtime: Arc<RuntimePolicy>,
}

impl HostAdapter {
    pub(crate) fn new(callbacks: CallbackMap, runtime: Arc<RuntimePolicy>) -> Self {
        Self {
            host: OnceLock::new(),
            callbacks,
            runtime,
        }
    }

    pub(crate) fn attach(&self, host: Weak<Inner>) {
        assert!(self.host.set(host).is_ok(), "adapter already attached");
    }
}

impl RuntimeAdapter for HostAdapter {
    fn launch<'a>(
        &'a self,
        ctx: LaunchContext,
        spawner: ProcessSpawner,
    ) -> BoxFuture<'a, std::result::Result<SpawnReceipt, LaunchError>> {
        Box::pin(async move {
            let spec = (self.runtime)(&ctx)?;
            let host = self
                .host
                .get()
                .and_then(Weak::upgrade)
                .ok_or(LaunchError::Cancelled)?;
            let gate = host.gate.lock().map_err(|_| LaunchError::Cancelled)?;
            let record = gate
                .instances
                .get(ctx.instance_id)
                .ok_or(LaunchError::Cancelled)?;
            if record.app.app_cid != ctx.app_cid
                || !record.live.load(Ordering::Acquire)
                || !record.control.lock().unwrap().claimed
                || gate.authorize(&record.app).is_err()
                || !gate.instances.service_entitled(&record)
            {
                return Err(LaunchError::Cancelled);
            }
            // Final authorization and the one-shot OS spawn share this gate.
            spawner.spawn(spec).map_err(|error| match error {
                InstanceError::Startup(StartupError::SpawnFailed(message)) => {
                    LaunchError::SpawnFailed(message)
                }
                InstanceError::Cancelled => LaunchError::Cancelled,
                error => LaunchError::SpawnFailed(error.to_string()),
            })
        })
    }
}

impl InstanceEventSink for HostAdapter {
    fn on_state_changed(&self, info: &InstanceInfo) {
        if info.state == InstanceState::Running {
            if let Some(record) = self.callbacks.load().get(&info.instance_id) {
                let _ = record.l0_running.set(Instant::now());
                record.changed.notify_one();
            }
        }
    }

    fn on_exit(&self, id: InstanceId, reason: ExitReason) {
        if let Some(record) = self.callbacks.load().get(&id) {
            record.live.store(false, Ordering::Release);
            let _ = record.l0_exit.set(reason);
            record.changed.notify_one();
        }
    }
}

struct LogBuffer {
    entries: VecDeque<(usize, LogLine)>,
    encoded: usize,
}

impl Default for LogBuffer {
    fn default() -> Self {
        Self {
            entries: VecDeque::new(),
            encoded: 2,
        }
    }
}

impl LogBuffer {
    fn push(&mut self, line: LogLine) {
        let bytes = serde_json::to_vec(&line)
            .expect("a log line is serializable")
            .len();
        self.encoded += bytes + usize::from(!self.entries.is_empty());
        self.entries.push_back((bytes, line));
        while self.entries.len() > LOG_LINES || self.encoded > LOG_JSON_BYTES {
            let (bytes, _) = self.entries.pop_front().unwrap();
            self.encoded -= bytes + usize::from(!self.entries.is_empty());
        }
    }

    fn snapshot(&self) -> Vec<LogLine> {
        self.entries.iter().map(|(_, line)| line.clone()).collect()
    }
}

async fn drain_logs(mut reader: impl AsyncRead + Unpin, stream: LogStream, record: Arc<Record>) {
    let mut chunk = [0u8; 8192];
    // Three extra bytes disambiguate a UTF-8 scalar crossing the truncation boundary.
    let mut prefix = Vec::with_capacity(LOG_LINE_BYTES + 3);
    let mut has_line = false;
    let mut truncated = false;
    let commit = |prefix: &mut Vec<u8>, truncated: bool| {
        if !truncated && prefix.last() == Some(&b'\r') {
            prefix.pop();
        }
        let mut text = String::from_utf8_lossy(prefix).into_owned();
        if text.len() > LOG_LINE_BYTES {
            let mut end = LOG_LINE_BYTES;
            while !text.is_char_boundary(end) {
                end -= 1;
            }
            text.truncate(end);
        }
        record.logs.lock().unwrap().push(LogLine { stream, text });
        prefix.clear();
    };
    loop {
        match reader.read(&mut chunk).await {
            Ok(0) => break,
            Ok(n) => {
                for &byte in &chunk[..n] {
                    if byte == b'\n' {
                        commit(&mut prefix, truncated);
                        has_line = false;
                        truncated = false;
                    } else {
                        has_line = true;
                        if prefix.len() < LOG_LINE_BYTES + 3 {
                            prefix.push(byte);
                        } else {
                            truncated = true;
                        }
                    }
                }
                tokio::task::consume_budget().await;
            }
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(_) => break,
        }
    }
    if has_line {
        commit(&mut prefix, truncated);
    }
}

fn json_len(value: &serde_json::Value) -> Result<usize> {
    serde_json::to_vec(value)
        .map(|encoded| encoded.len())
        .map_err(|_| Error::Io)
}

fn target_json(target: &HostTarget) -> serde_json::Value {
    match target {
        HostTarget::Root { root, path } => {
            serde_json::json!({"kind":"root", "root":root, "path":path.as_str()})
        }
        HostTarget::Cid { cid, path } => {
            let mut out = serde_json::json!({"kind":"cid", "cid":cid.as_str()});
            if !path.is_root() {
                out["path"] = path.as_str().into();
            }
            out
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{HostConfig, ProcessRecovery};
    use ipab_core_store::CommitRequest;
    use ipab_core_types::{Change, ContentPath, WriteCondition};
    use std::{
        env, fs,
        io::{Read, Write},
        path::PathBuf,
        sync::atomic::AtomicUsize,
    };

    const RENDEZVOUS: &str = "IPAB_HOST_FIXTURE_RENDEZVOUS";
    const MODE: &str = "IPAB_HOST_FIXTURE_MODE";

    #[test]
    fn child_fixture() {
        let Some(path) = env::var_os(RENDEZVOUS) else {
            return;
        };
        let mut stdin = String::new();
        io::stdin().read_to_string(&mut stdin).unwrap();
        assert!(stdin.ends_with('\n'));
        assert_eq!(stdin.lines().count(), 1);
        let bootstrap: serde_json::Value = serde_json::from_str(&stdin).unwrap();
        let fields = bootstrap.as_object().unwrap();
        assert_eq!(fields.len(), 2);
        assert_eq!(fields["endpoint"], "test-only-endpoint");
        let ticket = fields["ticket"].as_str().unwrap();
        assert_eq!(URL_SAFE_NO_PAD.decode(ticket).unwrap().len(), 32);
        assert!(!env::vars().any(|(_, value)| value.contains(ticket)));
        assert!(!env::args().any(|arg| arg.contains(ticket)));
        if env::var(MODE).as_deref() == Ok("exit") {
            io::stderr().write_all(b"fatal fixture detail\n").unwrap();
            std::process::exit(7);
        }
        std::thread::scope(|scope| {
            scope.spawn(|| {
                let mut stdout = io::stdout().lock();
                for _ in 0..900 {
                    stdout.write_all(&[b'a'; 1000]).unwrap();
                    stdout.write_all(b"\n").unwrap();
                }
            });
            scope.spawn(|| {
                let mut stderr = io::stderr().lock();
                for _ in 0..900 {
                    stderr.write_all(&[b'b'; 1000]).unwrap();
                    stderr.write_all(b"\n").unwrap();
                }
            });
        });
        {
            let mut stdout = io::stdout().lock();
            stdout.write_all(b"invalid: \xff\n").unwrap();
            stdout.write_all(&[b'x'; LOG_LINE_BYTES - 1]).unwrap();
            stdout
                .write_all("界tail\nstdout finished\n".as_bytes())
                .unwrap();
            stdout.flush().unwrap();
        }
        io::stderr().write_all(b"stderr finished\n").unwrap();
        let path = PathBuf::from(path);
        let pending = path.with_extension("writing");
        fs::write(&pending, stdin).unwrap();
        fs::rename(pending, path).unwrap();
        loop {
            std::thread::park();
        }
    }

    struct StateDir(PathBuf);

    impl Drop for StateDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn app_bundle(store: &ContentStore) -> Cid {
        let (root, _) = store.create_root(None).unwrap();
        let mut changes = vec![Change::Mkdir {
            path: ContentPath::parse("/nested").unwrap(),
        }];
        for (path, bytes) in [
            (
                "/.bundle.yaml",
                &b"entry: nested/entry.bin\ntype: type.yaml\n"[..],
            ),
            (
                "/type.yaml",
                &b"contentType: application/octet-stream\n"[..],
            ),
            ("/nested/entry.bin", &b"fixture executable selector"[..]),
        ] {
            changes.push(Change::Set {
                path: ContentPath::parse(path).unwrap(),
                cid: store.upload_file(bytes).unwrap().cid,
                condition: WriteCondition::MustNotExist,
            });
        }
        store
            .commit(CommitRequest {
                root_id: root.root_id,
                expected_head_cid: Some(&root.head_cid),
                changes: &changes,
            })
            .unwrap()
            .head_cid()
            .clone()
    }

    async fn until<T>(mut condition: impl FnMut() -> Option<T>) -> T {
        time::timeout(Duration::from_secs(12), async {
            loop {
                if let Some(result) = condition() {
                    return result;
                }
                time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("fixture condition not observed")
    }

    async fn fixture_host() -> (StateDir, Host, PathBuf, Arc<AtomicUsize>) {
        let state = StateDir(
            env::current_dir()
                .unwrap()
                .join(format!("host-lifecycle-{}", Uuid::new_v4())),
        );
        let rendezvous = state.0.join("fixture-handshake");
        let fixture_file = rendezvous.to_str().unwrap().to_owned();
        let executable = env::current_exe().unwrap();
        let launches = Arc::new(AtomicUsize::new(0));
        let counted = launches.clone();
        let runtime: Arc<RuntimePolicy> = Arc::new(move |ctx| {
            assert_eq!(
                fs::read(&ctx.entry_path).unwrap(),
                b"fixture executable selector"
            );
            counted.fetch_add(1, Ordering::Relaxed);
            Ok(CommandSpec {
                program: executable.clone(),
                args: vec![
                    "--exact".into(),
                    "instances::tests::child_fixture".into(),
                    "--nocapture".into(),
                ],
                extra_env: [
                    (RENDEZVOUS.into(), fixture_file.clone()),
                    (
                        MODE.into(),
                        ctx.app_args.first().cloned().unwrap_or_default(),
                    ),
                ]
                .into(),
            })
        });
        let host = Host::recover(
            HostConfig::new(state.0.clone()),
            ProcessRecovery::ConfirmedConverged,
        )
        .unwrap()
        .activate("test-only-endpoint".into(), runtime)
        .unwrap();
        host.install_app("fixture".into(), app_bundle(&host.0.store))
            .await
            .unwrap();
        (state, host, rendezvous, launches)
    }

    fn launch() -> LaunchTarget {
        LaunchTarget::App {
            app_id: "fixture".into(),
            target: None,
        }
    }

    async fn bootstrap_ticket(rendezvous: &std::path::Path) -> String {
        let bootstrap: serde_json::Value =
            serde_json::from_slice(&until(|| fs::read(rendezvous).ok()).await).unwrap();
        bootstrap["ticket"].as_str().unwrap().to_owned()
    }

    #[test]
    fn reuse_keeps_target_and_argument_order_and_never_occupies_the_preferred_slot() {
        let mut instances = Instances::default();
        let app = AppRef {
            app_id: "fixture".into(),
            generation: 1,
            app_cid: Cid::parse("bafkreihdwdcefgh4dqkjv67uzcmw7ojee6xedzdetojuzjevtenxquvyku")
                .unwrap(),
        };
        let mut register = |generation, target, args: [&str; 2], idle, reuse| {
            instances
                .preregister(
                    AppRef {
                        generation,
                        ..app.clone()
                    },
                    Some(HostTarget::root(crate::RootName::Shared, target).unwrap()),
                    args.into_iter().map(str::to_owned).collect(),
                    idle,
                    reuse,
                    None,
                )
                .unwrap()
        };
        let (preferred, reused) = register(1, "/a", ["x", "y"], None, Reuse::Prefer);
        assert!(!reused);
        for (generation, path, args, idle, reuse) in [
            (2, "/a", ["x", "y"], None, Reuse::Prefer),
            (1, "/b", ["x", "y"], None, Reuse::Prefer),
            (1, "/a", ["y", "x"], None, Reuse::Prefer),
            (1, "/a", ["x", "y"], Some(0), Reuse::Prefer),
            (1, "/a", ["x", "y"], None, Reuse::Never),
        ] {
            let (other, reused) = register(generation, path, args, idle, reuse);
            assert!(!reused);
            assert_ne!(other.id, preferred.id);
        }
        let (same, reused) = register(1, "/a", ["x", "y"], Some(DEFAULT_IDLE_MS), Reuse::Prefer);
        assert!(reused && Arc::ptr_eq(&same, &preferred));
        preferred.revoke();
        let (replacement, reused) = register(1, "/a", ["x", "y"], None, Reuse::Prefer);
        assert!(!reused && replacement.id != preferred.id);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn l0_bootstrap_shares_start_and_keeps_tail_on_exit() {
        let (_state, host, rendezvous, launches) = fixture_host().await;
        for (app_args, expected) in [
            (
                vec!["\0".into()],
                Error::Startup {
                    kind: "invalidAppArgs",
                    logs: vec![],
                },
            ),
            (vec!["\"".repeat(30_000)], Error::Limit),
        ] {
            let result = host
                .instance_start(
                    launch(),
                    StartOptions {
                        app_args,
                        ..Default::default()
                    },
                )
                .await;
            assert_eq!(result.unwrap_err(), expected);
        }
        assert_eq!(launches.load(Ordering::Relaxed), 0);
        let start = |options| {
            let host = host.clone();
            let launch = launch();
            tokio::spawn(async move { host.instance_start(launch, options).await })
        };
        let creator = start(StartOptions::default());
        let secret = bootstrap_ticket(&rendezvous).await;
        let ticket = secret.as_str();
        let record = host.0.gate.lock().unwrap().instances.all().pop().unwrap();
        let follower = start(StartOptions {
            idle_timeout_ms: Some(DEFAULT_IDLE_MS),
            ..Default::default()
        });
        let another = start(StartOptions::default());
        until(|| (record.readiness.receiver_count() == 3).then_some(())).await;
        creator.abort();
        assert!(creator.await.unwrap_err().is_cancelled());
        let first = host.open_connection().unwrap();
        assert!(matches!(
            host.instance_hello(first, "bad"),
            Err(Error::Forbidden)
        ));
        assert!(matches!(
            host.instance_hello(first, ticket),
            Err(Error::Forbidden)
        ));
        let non_first = host.open_connection().unwrap();
        host.observe_packet(non_first).unwrap();
        assert!(matches!(
            host.instance_hello(non_first, ticket),
            Err(Error::Forbidden)
        ));
        let client = host.open_connection().unwrap();
        assert_eq!(
            host.instance_notify(client, record.id, "fixture.run".into(), None),
            Err(Error::NotReady)
        );
        let mut authority = host
            .subscribe_authority(
                client,
                None,
                Some(vec![crate::EventTopic::Instance {
                    instance_id: Some(record.id),
                }]),
            )
            .unwrap()
            .value;
        let application = host
            .subscribe_application(client, Some(record.id))
            .unwrap()
            .value;
        let managed = host.open_connection().unwrap();
        assert_eq!(
            host.instance_hello(managed, ticket)
                .unwrap()
                .instance
                .instance_id,
            record.id
        );
        let replay = host.open_connection().unwrap();
        assert!(matches!(
            host.instance_hello(replay, ticket),
            Err(Error::Forbidden)
        ));
        for opened in [follower, another] {
            let result = opened.await.unwrap().unwrap();
            assert!(result.reused);
            assert_eq!(result.instance.instance_id, record.id);
        }
        let notify = serde_json::json!({"value":"queued"});
        host.instance_notify(
            client,
            record.id,
            "fixture.run".into(),
            Some(notify.clone()),
        )
        .unwrap();
        assert!(matches!(
            host.take_instance_outbound(client),
            Err(Error::Forbidden)
        ));
        let outbound = host.take_instance_outbound(managed).unwrap().unwrap();
        assert_eq!(outbound.method, "fixture.run");
        assert_eq!(outbound.params, Some(notify));
        assert!(outbound.id.is_none());
        assert!(host.take_instance_outbound(managed).unwrap().is_none());
        assert_eq!(
            host.publish_application(client, "fixture.changed".into(), None),
            Err(Error::Forbidden)
        );
        host.publish_application(managed, "fixture.changed".into(), None)
            .unwrap();
        assert!(matches!(
            time::timeout(Duration::from_secs(12), authority.recv()).await.unwrap(),
            Some(crate::AuthorityMessage::Event {event, ..})
                if matches!(&*event, Event::Instance {instance_id} if *instance_id == record.id)
        ));
        let event = host.poll_application(client).unwrap().unwrap();
        assert_eq!(event.subscription_id, application);
        assert_eq!(event.instance_id(), record.id);
        assert_eq!(event.name(), "fixture.changed");
        let payload = serde_json::Value::String("b".repeat(48 * 1024));
        for _ in 0..32 {
            host.publish_application(managed, "fixture.flood".into(), Some(payload.clone()))
                .unwrap();
        }
        let mut fs = host
            .subscribe_authority(
                client,
                None,
                Some(vec![crate::EventTopic::Fs {
                    roots: Some(vec![crate::RootName::Local]),
                }]),
            )
            .unwrap()
            .value;
        let change = |path| Change::Mkdir {
            path: ContentPath::parse(path).unwrap(),
        };
        host.write(
            managed,
            crate::WritableRoot::Local,
            None,
            vec![change("/authorized")],
        )
        .await
        .unwrap();
        assert!(matches!(
            time::timeout(Duration::from_secs(12), fs.recv()).await.unwrap(),
            Some(crate::AuthorityMessage::Event {event, ..})
                if matches!(&*event, Event::Fs {root: crate::RootName::Local})
        ));
        let mut retained = 0;
        while host.poll_application(client).unwrap().is_some() {
            retained += 1;
        }
        assert!(
            (1..32).contains(&retained),
            "the application queue must actually overflow"
        );
        assert_eq!(launches.load(Ordering::Relaxed), 1);
        let logs = until(|| {
            let logs = record.view(true).logs.unwrap();
            (logs.iter().any(|line| line.text == "stdout finished")
                && logs.iter().any(|line| line.text == "stderr finished"))
            .then_some(logs)
        })
        .await;
        assert!(logs.len() <= LOG_LINES);
        assert!(serde_json::to_vec(&logs).unwrap().len() <= LOG_JSON_BYTES);
        assert!(logs
            .iter()
            .any(|l| l.stream == LogStream::Stderr && l.text == "stderr finished"));
        assert!(logs.iter().any(|l| l.text == "invalid: �"));
        assert!(logs
            .iter()
            .any(|l| l.text == "x".repeat(LOG_LINE_BYTES - 1)));
        assert!(!logs.iter().any(|l| l.text.contains(ticket)));
        host.close_connection(managed);
        assert!(matches!(
            host.write(
                managed,
                crate::WritableRoot::Local,
                None,
                vec![change("/revoked")]
            )
            .await,
            Err(Error::Forbidden)
        ));
        assert!(matches!(
            host.stat(&HostTarget::root(crate::RootName::Local, "/revoked").unwrap()),
            Err(Error::ContentNotFound)
        ));
        assert!(!outbound.is_live());
        assert!(!event.is_live());
        assert!(matches!(
            host.0.gate.lock().unwrap().instances.connection(managed),
            Err(Error::Forbidden)
        ));
        time::timeout(Duration::from_secs(12), record.wait_terminal())
            .await
            .unwrap();

        let early = time::timeout(
            Duration::from_secs(12),
            host.instance_start(
                launch(),
                StartOptions {
                    app_args: vec!["exit".into()],
                    ..Default::default()
                },
            ),
        )
        .await
        .unwrap();
        assert!(
            matches!(early, Err(Error::Startup { kind: "spawnFailed", logs })
                    if logs.iter().any(|l| l.stream == LogStream::Stderr && l.text == "fatal fixture detail"))
        );
        assert_eq!(launches.load(Ordering::Relaxed), 2);
        host.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn l0_ticket_deadline_and_pending_work_control_reaping() {
        let (_state, host, rendezvous, _) = fixture_host().await;
        let start = |idle_timeout_ms| {
            let host = host.clone();
            tokio::spawn(async move {
                host.instance_start(
                    launch(),
                    StartOptions {
                        idle_timeout_ms,
                        ..Default::default()
                    },
                )
                .await
            })
        };
        let no_hello = start(Some(0));
        let expired = bootstrap_ticket(&rendezvous).await;
        let late = host.open_connection().unwrap();
        time::pause();
        time::advance(HELLO_WINDOW + Duration::from_millis(1)).await;
        assert!(matches!(
            host.instance_hello(late, &expired),
            Err(Error::Forbidden)
        ));
        time::resume();
        let failed = time::timeout(Duration::from_secs(12), no_hello)
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(
            failed,
            Err(Error::Startup {
                kind: "helloTimeout",
                ..
            })
        ));
        fs::remove_file(&rendezvous).unwrap();

        let on_demand = start(Some(1_000));
        let ticket = bootstrap_ticket(&rendezvous).await;
        let managed = host.open_connection().unwrap();
        let source = host.open_connection().unwrap();
        time::pause();
        let id = host
            .instance_hello(managed, &ticket)
            .unwrap()
            .instance
            .instance_id;
        let (record, request, _receiver) = {
            let mut gate = host.0.gate.lock().unwrap();
            let record = gate.instances.downlink(id).unwrap();
            let (request, receive) = gate
                .relay
                .enqueue_request(
                    source,
                    id,
                    "work".into(),
                    None,
                    Instant::now() + Duration::from_secs(30),
                    serde_json::json!(1),
                    record.live.clone(),
                )
                .unwrap();
            record.activity();
            (record, request, receive)
        };
        time::advance(Duration::from_millis(1_001)).await;
        host.stop_if_idle(&record);
        assert_eq!(record.state(), InstanceState::Running);
        assert!(host.0.gate.lock().unwrap().relay.cancel(id, request));
        record.activity_changed();
        time::resume();
        assert_eq!(on_demand.await.unwrap().unwrap().instance.instance_id, id);
        time::timeout(Duration::from_secs(12), record.wait_terminal())
            .await
            .unwrap();
        assert!(matches!(
            host.0.gate.lock().unwrap().instances.connection(managed),
            Err(Error::Forbidden)
        ));
        host.shutdown().await.unwrap();
    }
}
