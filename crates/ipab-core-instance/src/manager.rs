use crate::{
    materialize::{self, Workspace},
    slot::{Phase, Slot},
    BundleSource, ClosureGuard, InstanceConfig, InstanceError, InstanceEventSink, InstanceInfo,
    InstanceIo, LaunchContext, ProcessSpawner, RuntimeAdapter, SpawnReceipt, StartSpec,
    StartedInstance,
};
use ipab_core_types::{ExitReason, InstanceId, InstanceState, StartupError, Time};
use std::{
    collections::HashMap,
    fs,
    sync::{Arc, Mutex},
    time::{Duration, Instant as StdInstant, SystemTime, UNIX_EPOCH},
};
use tokio::{
    runtime::Handle,
    sync::{watch, Semaphore},
    task::{JoinError, JoinHandle},
    time::Instant,
};

#[derive(Clone)]
pub struct InstanceManager {
    inner: Arc<Inner>,
}

struct Inner {
    config: InstanceConfig,
    bundles: Arc<dyn BundleSource>,
    runtime: Arc<dyn RuntimeAdapter>,
    events: Arc<dyn InstanceEventSink>,
    permits: Arc<Semaphore>,
    admission: Mutex<Admission>,
    closed: watch::Sender<bool>,
}

#[derive(PartialEq, Eq)]
enum ManagerPhase {
    Open,
    Closing,
    Closed,
}

struct Admission {
    phase: ManagerPhase,
    generation: u64,
    slots: HashMap<InstanceId, Arc<Slot>>,
}

impl InstanceManager {
    pub fn new(
        mut config: InstanceConfig,
        bundles: Arc<dyn BundleSource>,
        runtime: Arc<dyn RuntimeAdapter>,
        events: Arc<dyn InstanceEventSink>,
    ) -> Result<Self, InstanceError> {
        let m = &config.materialization;
        if config.max_active_instances == 0
            || m.max_bundle_total_bytes == 0
            || m.max_bundle_file_bytes == 0
            || m.max_bundle_file_bytes > m.max_bundle_total_bytes
            || m.max_bundle_entries == 0
            || m.max_bundle_depth == 0
            || !(1..=Semaphore::MAX_PERMITS).contains(&m.max_concurrent_materializations)
        {
            return Err(InstanceError::InvalidConfig(
                "invalid capacity or materialization budget".into(),
            ));
        }
        let now = Instant::now();
        if [
            config.timeouts.prepare_timeout,
            config.timeouts.launch_timeout,
            config.timeouts.io_drain_timeout,
        ]
        .iter()
        .any(|duration| duration.is_zero() || now.checked_add(*duration).is_none())
        {
            return Err(InstanceError::InvalidConfig("invalid phase timeout".into()));
        }
        let metadata = fs::symlink_metadata(&config.workspace_root).map_err(config_error)?;
        if !materialize::ordinary_dir(&metadata) {
            return Err(InstanceError::InvalidConfig(
                "workspace root is not an ordinary directory".into(),
            ));
        }
        config.workspace_root = config.workspace_root.canonicalize().map_err(config_error)?;
        let permits = Arc::new(Semaphore::new(m.max_concurrent_materializations));
        Ok(Self {
            inner: Arc::new(Inner {
                config,
                bundles,
                runtime,
                events,
                permits,
                admission: Mutex::new(Admission {
                    phase: ManagerPhase::Open,
                    generation: 0,
                    slots: HashMap::new(),
                }),
                closed: watch::channel(false).0,
            }),
        })
    }

    pub fn start(
        &self,
        instance_id: InstanceId,
        spec: StartSpec,
    ) -> Result<StartedInstance, InstanceError> {
        let mut admission = self.inner.admission.lock().expect("admission mutex");
        if admission.phase != ManagerPhase::Open {
            return Err(InstanceError::ShuttingDown);
        }
        if admission.slots.contains_key(&instance_id) {
            return Err(InstanceError::DuplicateInstanceId(instance_id));
        }
        let max_active_instances = self.inner.config.max_active_instances;
        if admission.slots.len() >= max_active_instances {
            return Err(InstanceError::InstanceLimitExceeded {
                max_active_instances,
            });
        }
        if spec.app_args.iter().any(|arg| arg.contains('\0')) {
            return Err(InstanceError::InvalidAppArgs(
                "argument contains NUL".into(),
            ));
        }
        let runtime = Handle::try_current()
            .map_err(|_| InstanceError::InvalidConfig("start requires a Tokio runtime".into()))?;
        let generation = admission
            .generation
            .checked_add(1)
            .ok_or_else(|| InstanceError::InvalidConfig("instance generation exhausted".into()))?;
        let info = InstanceInfo {
            instance_id,
            app_cid: spec.app_cid.clone(),
            state: InstanceState::Starting,
            accepted_at: utc_now()?,
        };
        let slot = Arc::new(Slot::new(
            info.clone(),
            generation,
            runtime.clone(),
            spec.stdio,
            Instant::now() + self.inner.config.timeouts.prepare_timeout,
            self.inner.config.timeouts.io_drain_timeout,
        ));
        let io = InstanceIo::new(&slot, spec.stdio);
        admission.generation = generation;
        admission.slots.insert(instance_id, slot.clone());
        drop(admission);
        runtime.spawn(supervise(self.inner.clone(), slot, spec));
        Ok(StartedInstance { info, io })
    }

    fn slot(&self, id: InstanceId) -> Result<Arc<Slot>, InstanceError> {
        self.inner
            .admission
            .lock()
            .expect("admission mutex")
            .slots
            .get(&id)
            .cloned()
            .ok_or(InstanceError::NotFound(id))
    }

    pub fn inspect(&self, instance_id: InstanceId) -> Result<InstanceInfo, InstanceError> {
        Ok(self.slot(instance_id)?.with(|s, _| s.info.clone()))
    }

    pub fn list(&self) -> Vec<InstanceInfo> {
        let slots = self
            .inner
            .admission
            .lock()
            .expect("admission mutex")
            .slots
            .values()
            .cloned()
            .collect::<Vec<_>>();
        slots
            .iter()
            .map(|slot| slot.with(|s, _| s.info.clone()))
            .collect()
    }

    pub async fn stop(
        &self,
        instance_id: InstanceId,
        deadline: StdInstant,
    ) -> Result<(), InstanceError> {
        let slot = self.slot(instance_id)?;
        slot.with(|s, wakes| s.stop(deadline.into(), wakes));
        slot.changed.notify_one();
        Ok(())
    }

    pub async fn kill(&self, instance_id: InstanceId) -> Result<(), InstanceError> {
        revoke(self.slot(instance_id)?.as_ref());
        Ok(())
    }

    pub async fn shutdown_all(&self) {
        let mut closed = self.inner.closed.subscribe();
        let (slots, now_closed) = {
            let mut admission = self.inner.admission.lock().expect("admission mutex");
            if admission.phase == ManagerPhase::Open {
                admission.phase = ManagerPhase::Closing;
                let now_closed = admission.close_if_empty();
                (
                    admission.slots.values().cloned().collect::<Vec<_>>(),
                    now_closed,
                )
            } else {
                (Vec::new(), false)
            }
        };
        if now_closed {
            self.inner.closed.send_replace(true);
        }
        // Revoke the snapshot before the first suspension. Supervisors own the cleanup.
        for slot in slots {
            revoke(&slot);
        }
        let _ = closed.wait_for(|done| *done).await;
    }
}

fn revoke(slot: &Slot) {
    slot.with(|s, wakes| {
        s.expire(wakes);
        s.force(None, wakes);
    });
    slot.changed.notify_one();
}

impl Admission {
    fn close_if_empty(&mut self) -> bool {
        if self.phase == ManagerPhase::Closing && self.slots.is_empty() {
            self.phase = ManagerPhase::Closed;
            true
        } else {
            false
        }
    }
}

impl Inner {
    fn remove(&self, slot: &Slot) {
        let mut admission = self.admission.lock().expect("admission mutex");
        if admission
            .slots
            .get(&slot.id)
            .is_some_and(|current| current.generation == slot.generation)
        {
            admission.slots.remove(&slot.id);
        }
        let closed = admission.close_if_empty();
        drop(admission);
        if closed {
            self.closed.send_replace(true);
        }
    }
}

#[derive(Default)]
struct Resources {
    workspace: Option<Arc<Workspace>>,
    guard: Option<ClosureGuard>,
}

fn config_error(err: std::io::Error) -> InstanceError {
    InstanceError::InvalidConfig(format!("workspace root: {err}"))
}

fn utc_now() -> Result<Time, InstanceError> {
    let error =
        |e: &dyn std::error::Error| InstanceError::InvalidConfig(format!("system clock: {e}"));
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|e| error(&e))?;
    let seconds = now.as_secs();
    // Convert Unix days to a Gregorian date using March-based 400-year eras.
    let days = seconds / 86_400 + 719_468;
    let era = days / 146_097;
    let day_in_era = days % 146_097;
    let year_in_era =
        (day_in_era - day_in_era / 1460 + day_in_era / 36_524 - day_in_era / 146_096) / 365;
    let day_in_year = day_in_era - (365 * year_in_era + year_in_era / 4 - year_in_era / 100);
    let march_month = (5 * day_in_year + 2) / 153;
    let day = day_in_year - (153 * march_month + 2) / 5 + 1;
    let month = (march_month + 2) % 12 + 1;
    let year = era * 400 + year_in_era + u64::from(month <= 2);
    let hour = seconds / 3600 % 24;
    let min = seconds / 60 % 60;
    let sec = seconds % 60;
    let ms = now.subsec_millis();
    Time::parse(&format!(
        "{year:04}-{month:02}-{day:02}T{hour:02}:{min:02}:{sec:02}.{ms:03}Z"
    ))
    .map_err(|e| error(&e))
}

fn failed(error: InstanceError) -> ExitReason {
    match error {
        InstanceError::Startup(e) => ExitReason::LaunchFailed(e),
        InstanceError::Cancelled => ExitReason::Cancelled,
        other => ExitReason::LaunchFailed(StartupError::MaterializeFailed(other.to_string())),
    }
}

fn materialize_failed(error: impl std::fmt::Display) -> InstanceError {
    StartupError::MaterializeFailed(error.to_string()).into()
}

// This boundary retains the join right even after revoking the slot. Only async work
// may be aborted; a running synchronous iterator or Read cannot be interrupted.
async fn preparing<T: Send + 'static>(
    slot: &Slot,
    mut task: JoinHandle<T>,
    abortable: bool,
) -> Result<T, InstanceError> {
    let until = slot.with(|s, _| s.prepare_until);
    loop {
        if !slot.with(|s, wakes| {
            s.expire(wakes);
            s.phase == Phase::Preparing
        }) {
            if abortable {
                task.abort();
            }
            // Return a racing successful result so the supervisor can retain its resources.
            return task.await.map_err(materialize_failed);
        }
        tokio::select! {
            result = &mut task => return result.map_err(materialize_failed),
            _ = slot.changed.notified() => {},
            _ = tokio::time::sleep_until(until) => {},
        }
    }
}

async fn prepare(
    inner: &Inner,
    slot: &Arc<Slot>,
    spec: StartSpec,
    resources: &mut Resources,
) -> Result<LaunchContext, InstanceError> {
    let until = slot.with(|s, _| s.prepare_until);
    let acquire = inner.permits.clone().acquire_owned();
    tokio::pin!(acquire);
    let _permit = loop {
        if !slot.with(|s, wakes| {
            s.expire(wakes);
            s.phase == Phase::Preparing
        }) {
            return Err(InstanceError::Cancelled);
        }
        tokio::select! {
            biased;
            _ = tokio::time::sleep_until(until) => {},
            _ = slot.changed.notified() => {},
            result = &mut acquire => break result.expect("materialization semaphore never closes"),
        }
    };
    let cid = spec.app_cid.clone();
    let bundles = inner.bundles.clone();
    let token = slot.cancellation.clone();
    let source_slot = slot.clone();
    let prepared = preparing(
        slot,
        tokio::spawn(async move {
            if !source_slot.with(|s, wakes| {
                s.expire(wakes);
                s.phase == Phase::Preparing
            }) {
                return Err(InstanceError::Cancelled);
            }
            bundles.prepare_bundle(&cid, &token).await
        }),
        true,
    )
    .await??;
    resources.guard = Some(prepared.closure_guard);
    if slot.cancellation.is_cancelled() {
        return Err(InstanceError::Cancelled);
    }
    let root = inner.config.workspace_root.clone();
    let (id, generation) = (slot.id, slot.generation);
    let workspace = Arc::new(
        preparing(
            slot,
            tokio::task::spawn_blocking(move || Workspace::create(&root, id, generation)),
            false,
        )
        .await?
        .map_err(materialize_failed)?,
    );
    resources.workspace = Some(workspace.clone());
    let cwd = workspace.path().to_owned();
    let limits = inner.config.materialization.clone();
    let entry = prepared.manifest.entry.clone();
    let token = slot.cancellation.clone();
    let entry_path = preparing(
        slot,
        tokio::task::spawn_blocking(move || {
            materialize::write(workspace.path(), &entry, prepared.entries, &limits, &token)
        }),
        false,
    )
    .await??;
    Ok(LaunchContext {
        instance_id: id,
        app_cid: spec.app_cid,
        manifest: prepared.manifest,
        workspace_dir: cwd,
        entry_path,
        app_args: spec.app_args,
    })
}

fn dispatch_states(inner: &Inner, slot: &Slot) {
    let states = slot.with(|s, _| std::mem::take(&mut s.pending_states));
    for info in states.iter().flatten() {
        inner.events.on_state_changed(info);
    }
}

fn launch_exit(
    result: Result<Result<SpawnReceipt, crate::LaunchError>, JoinError>,
) -> Result<SpawnReceipt, ExitReason> {
    result
        .map_err(|error| {
            ExitReason::LaunchFailed(StartupError::LaunchRejected(format!(
                "adapter task failed: {error}"
            )))
        })?
        .map_err(ExitReason::from)
}

async fn supervise(inner: Arc<Inner>, slot: Arc<Slot>, spec: StartSpec) {
    dispatch_states(&inner, &slot);
    let mut resources = Resources::default();
    let mut launch = match prepare(&inner, &slot, spec, &mut resources).await {
        Ok(ctx) => {
            let until = Instant::now() + inner.config.timeouts.launch_timeout;
            if slot.with(|s, wakes| s.make_spawnable(ctx.workspace_dir.clone(), until, wakes)) {
                let spawner = ProcessSpawner::new(&slot);
                let adapter = inner.runtime.clone();
                let launch_slot = slot.clone();
                Some(tokio::spawn(async move {
                    if !launch_slot.with(|s, wakes| {
                        s.expire(wakes);
                        s.phase == Phase::Spawnable
                    }) {
                        return Err(crate::LaunchError::Cancelled);
                    }
                    adapter.launch(ctx, spawner).await
                }))
            } else {
                None
            }
        }
        Err(error) => {
            slot.with(|s, wakes| {
                s.expire(wakes);
                s.force(Some(failed(error)), wakes);
            });
            None
        }
    };
    loop {
        let (finished, awaiting, next) = slot.with(|s, wakes| {
            s.observe(wakes);
            (s.finished(), s.awaits_launch(), s.next_wake())
        });
        dispatch_states(&inner, &slot);
        if !awaiting {
            if let Some(worker) = &launch {
                worker.abort();
            }
        }
        if finished {
            break;
        }
        tokio::select! {
            result = async { launch.as_mut().expect("active launch").await }, if launch.is_some() => {
                launch = None;
                slot.with(|s, wakes| s.launch_result(&slot, launch_exit(result), wakes));
            },
            _ = slot.changed.notified() => {},
            _ = tokio::time::sleep_until(next) => {},
        }
    }
    if let Some(worker) = launch {
        let _ = worker.await;
    }
    if let Some(workspace) = resources.workspace.take() {
        loop {
            let dir = workspace.clone();
            match tokio::task::spawn_blocking(move || dir.remove()).await {
                Ok(Ok(())) => break,
                Ok(Err(err)) => eprintln!("ipab-core-instance: remove workspace: {err}"),
                Err(err) => eprintln!("ipab-core-instance: workspace cleanup task: {err}"),
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
    if std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        drop(resources.guard.take())
    }))
    .is_err()
    {
        eprintln!("ipab-core-instance: closure guard panicked during release");
    }
    deliver_exit(&inner, &slot);
}

fn deliver_exit(inner: &Inner, slot: &Slot) {
    let reason = slot.with(|s, _| {
        s.phase = Phase::Exited;
        s.exit.take().expect("terminal instance exit reason")
    });
    dispatch_states(inner, slot);
    inner.events.on_exit(slot.id, reason);
    inner.remove(slot);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        BoxFuture, CancellationToken, CommandSpec, LaunchError, PreparedBundle, StdioConfig,
        StreamMode,
    };
    use ipab_core_types::Cid;
    use tokio::sync::mpsc;

    const NULL_STDIO: StdioConfig = StdioConfig {
        stdin: StreamMode::Null,
        stdout: StreamMode::Null,
        stderr: StreamMode::Null,
    };
    struct Unused;
    impl BundleSource for Unused {
        fn prepare_bundle<'a>(
            &'a self,
            _: &'a Cid,
            _: &'a CancellationToken,
        ) -> BoxFuture<'a, Result<PreparedBundle, InstanceError>> {
            panic!("unused source")
        }
    }
    impl RuntimeAdapter for Unused {
        fn launch<'a>(
            &'a self,
            _: LaunchContext,
            _: ProcessSpawner,
        ) -> BoxFuture<'a, Result<SpawnReceipt, LaunchError>> {
            panic!("unused adapter")
        }
    }
    struct Sink(mpsc::UnboundedSender<Result<InstanceState, ExitReason>>);
    impl InstanceEventSink for Sink {
        fn on_state_changed(&self, info: &InstanceInfo) {
            self.0.send(Ok(info.state)).unwrap();
        }
        fn on_exit(&self, _: InstanceId, exit: ExitReason) {
            self.0.send(Err(exit)).unwrap();
        }
    }
    fn info() -> InstanceInfo {
        InstanceInfo {
            instance_id: InstanceId::parse("00000000-0000-4000-8000-000000000001").unwrap(),
            app_cid: Cid::parse("bafkreihdwdcefgh4dqkjv67uzcmw7ojee6xedzdetojuzjevtenxquvyku")
                .unwrap(),
            state: InstanceState::Starting,
            accepted_at: utc_now().unwrap(),
        }
    }

    #[tokio::test]
    async fn full_state_mailbox_cannot_displace_terminal_event() {
        let (tx, mut events) = mpsc::unbounded_channel();
        let manager = InstanceManager::new(
            InstanceConfig {
                workspace_root: std::env::temp_dir(),
                max_active_instances: 1,
                materialization: crate::MaterializationLimits {
                    max_bundle_total_bytes: 1,
                    max_bundle_file_bytes: 1,
                    max_bundle_entries: 1,
                    max_bundle_depth: 1,
                    max_concurrent_materializations: 1,
                },
                timeouts: Default::default(),
            },
            Arc::new(Unused),
            Arc::new(Unused),
            Arc::new(Sink(tx)),
        )
        .unwrap();
        let slot = Arc::new(Slot::new(
            info(),
            1,
            Handle::current(),
            NULL_STDIO,
            Instant::now() + Duration::from_secs(1),
            Duration::from_secs(1),
        ));
        manager
            .inner
            .admission
            .lock()
            .unwrap()
            .slots
            .insert(slot.id, slot.clone());
        slot.with(|s, wakes| {
            s.publish(InstanceState::Running);
            s.publish(InstanceState::Stopping);
            assert_eq!(
                s.pending_states.iter().flatten().count(),
                s.pending_states.len()
            );
            s.force(Some(ExitReason::Terminated { signal: None }), wakes);
        });
        deliver_exit(&manager.inner, &slot);
        assert_eq!(events.try_recv().unwrap(), Ok(InstanceState::Starting));
        assert_eq!(events.try_recv().unwrap(), Ok(InstanceState::Running));
        assert_eq!(events.try_recv().unwrap(), Ok(InstanceState::Stopping));
        assert_eq!(
            events.try_recv().unwrap(),
            Err(ExitReason::Terminated { signal: None })
        );
        assert!(events.try_recv().is_err());
        assert!(manager.list().is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn absolute_deadline_forces_tree_before_reap_and_rejects_late_receipt() {
        let pipes = StdioConfig {
            stdin: StreamMode::Piped,
            stdout: StreamMode::Piped,
            stderr: StreamMode::Piped,
        };
        for reverse in [false, true] {
            let cwd = std::env::temp_dir();
            let slot = Arc::new(Slot::new(
                info(),
                1,
                Handle::current(),
                pipes,
                Instant::now() + Duration::from_secs(1),
                Duration::from_secs(1),
            ));
            assert!(slot.with(|s, w| s.make_spawnable(
                cwd,
                Instant::now() + Duration::from_secs(1),
                w
            )));
            let receipt = ProcessSpawner::new(&slot)
                .spawn(CommandSpec {
                    program: std::env::current_exe().unwrap(),
                    // The child remains live while this test performs the deadline transition.
                    args: vec!["--exact".into(), "manager::tests::parked_fixture".into()],
                    extra_env: [("IPAB_TEST_PARK".into(), "1".into())].into(),
                })
                .unwrap();
            let mut receipt = Some(receipt);
            let _unpolled = InstanceIo::new(&slot, pipes);
            let now = Instant::now();
            let early = now + Duration::from_millis(40);
            let late = now + Duration::from_secs(5);
            let (first, second) = if reverse {
                (late, early)
            } else {
                (early, late)
            };
            slot.with(|s, w| {
                assert_eq!(s.ports.os_ends(), 3);
                if reverse {
                    s.launch_result(&slot, Ok(receipt.take().unwrap()), w);
                    assert_eq!(s.phase, Phase::Running);
                }
                s.stop(first, w);
                s.stop(second, w);
                assert_eq!(s.phase, Phase::Stopping);
            });
            tokio::time::advance(Duration::from_millis(39)).await;
            slot.with(|s, w| {
                s.expire(w);
                assert_eq!(s.phase, Phase::Stopping);
                if reverse {
                    assert_eq!(s.ports.os_ends(), 3);
                }
            });
            tokio::time::advance(Duration::from_millis(1)).await;
            slot.with(|s, w| {
                s.expire(w);
                assert_eq!(s.phase, Phase::Terminating);
                assert!(s.kill_requested());
                assert_eq!(s.ports.os_ends(), 0);
                if let Some(receipt) = receipt.take() {
                    s.launch_result(&slot, Ok(receipt), w);
                }
                assert_ne!(s.info.state, InstanceState::Running);
            });
            while !slot.with(|s, w| {
                s.observe(w);
                s.finished()
            }) {
                tokio::task::yield_now().await;
            }
        }
    }

    #[test]
    fn parked_fixture() {
        if std::env::var_os("IPAB_TEST_PARK").is_some() {
            loop {
                std::thread::park();
            }
        }
    }
}
