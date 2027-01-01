use crate::{
    io::{Ports, Wakes},
    process::{self, ManagedTree},
    CancellationToken, CommandSpec, InstanceError, InstanceInfo, StdioConfig,
};

#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Step {
    InputClosed,
    AllClosed,
    TreeReaped,
    WorkerJoined,
    WorkspaceDeleted,
    GuardReleased,
    ExitDelivered,
    Removed,
}
use ipab_core_types::{ExitReason, InstanceId, InstanceState, StartupError};
use std::{
    path::PathBuf,
    sync::{Arc, Mutex, Weak},
    time::Duration,
};
use tokio::{runtime::Handle, sync::Notify, time::Instant};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Phase {
    Preparing,
    Spawnable,
    Spawned,
    Running,
    Stopping,
    Revoked,
    Terminating,
    Exited,
}

#[derive(Clone, Copy)]
enum Finish {
    Forced,
    AwaitingReceipt,
    ConfirmedShort,
    Drain(Instant),
}

pub(crate) struct Slot {
    pub(crate) generation: u64,
    pub(crate) id: InstanceId,
    pub(crate) changed: Notify,
    pub(crate) cancellation: CancellationToken,
    runtime: Handle,
    stdio: StdioConfig,
    state: Mutex<State>,
}

pub(crate) struct State {
    #[cfg(test)]
    pub(crate) trace: Vec<Step>,
    pub(crate) phase: Phase,
    pub(crate) info: InstanceInfo,
    pub(crate) ports: Ports,
    pub(crate) pending_states: [Option<InstanceInfo>; 3],
    pub(crate) exit: Option<ExitReason>,
    pub(crate) prepare_until: Instant,
    token: CancellationToken,
    launch_until: Option<Instant>,
    stop_until: Option<Instant>,
    drain_timeout: Duration,
    finish: Option<Finish>,
    cwd: Option<PathBuf>,
    tree: Option<ManagedTree>,
}

impl Slot {
    pub(crate) fn new(
        info: InstanceInfo,
        generation: u64,
        runtime: Handle,
        stdio: StdioConfig,
        prepare_until: Instant,
        drain_timeout: Duration,
    ) -> Self {
        let cancellation = CancellationToken::default();
        Self {
            generation,
            id: info.instance_id,
            changed: Notify::new(),
            runtime,
            stdio,
            cancellation: cancellation.clone(),
            state: Mutex::new(State {
                #[cfg(test)]
                trace: Vec::new(),
                phase: Phase::Preparing,
                pending_states: [Some(info.clone()), None, None],
                info,
                exit: None,
                ports: Ports::new(stdio),
                token: cancellation,
                prepare_until,
                launch_until: None,
                stop_until: None,
                drain_timeout,
                finish: None,
                cwd: None,
                tree: None,
            }),
        }
    }

    pub(crate) fn with<T>(&self, op: impl FnOnce(&mut State, &mut Wakes) -> T) -> T {
        let mut wakes = Wakes::default();
        let result = op(&mut self.state.lock().expect("slot mutex"), &mut wakes);
        wakes.wake();
        result
    }
}

impl State {
    pub(crate) fn publish(&mut self, state: InstanceState) {
        self.info.state = state;
        let index = match state {
            InstanceState::Starting => 0,
            InstanceState::Running => 1,
            InstanceState::Stopping => 2,
        };
        self.pending_states[index] = Some(self.info.clone());
    }

    pub(crate) fn make_spawnable(
        &mut self,
        cwd: PathBuf,
        until: Instant,
        wakes: &mut Wakes,
    ) -> bool {
        self.expire(wakes);
        if self.phase != Phase::Preparing {
            return false;
        }
        self.phase = Phase::Spawnable;
        self.cwd = Some(cwd);
        self.launch_until = Some(until);
        true
    }

    pub(crate) fn expire(&mut self, wakes: &mut Wakes) {
        let now = Instant::now();
        if self.phase == Phase::Preparing && now >= self.prepare_until {
            self.force(
                Some(ExitReason::LaunchFailed(StartupError::PrepareTimeout)),
                wakes,
            );
        } else if self.awaits_launch() && self.launch_until.is_some_and(|until| now >= until) {
            self.force(
                Some(ExitReason::LaunchFailed(StartupError::LaunchTimeout)),
                wakes,
            );
        } else if self
            .stop_until
            .is_some_and(|until| self.phase == Phase::Stopping && now >= until)
        {
            self.force(None, wakes);
        } else if matches!(self.finish, Some(Finish::Drain(until)) if now >= until)
            && !self.ports.outputs_closed()
        {
            self.ports.close_all(wakes);
            #[cfg(test)]
            self.trace.push(Step::AllClosed);
        }
    }

    pub(crate) fn force(&mut self, reason: Option<ExitReason>, wakes: &mut Wakes) {
        if matches!(self.phase, Phase::Revoked | Phase::Exited)
            || matches!(self.finish, Some(Finish::Forced))
        {
            return;
        }
        if matches!(self.phase, Phase::Preparing | Phase::Spawnable) {
            self.phase = Phase::Revoked;
        } else {
            self.phase = Phase::Terminating;
        }
        self.token.cancel();
        self.finish = Some(Finish::Forced);
        self.exit = reason.or_else(|| {
            if self.info.state == InstanceState::Starting {
                Some(ExitReason::Cancelled)
            } else if self.tree.is_some() {
                None
            } else {
                self.exit
                    .take()
                    .or(Some(ExitReason::Terminated { signal: None }))
            }
        });
        self.ports.close_all(wakes);
        #[cfg(test)]
        self.trace.push(Step::AllClosed);
        self.kill_tree();
    }

    fn kill_tree(&mut self) {
        if let Some(tree) = &mut self.tree {
            if let Err(error) = tree.kill() {
                eprintln!("ipab-core-instance: terminate process tree: {error}");
            }
        }
    }

    pub(crate) fn stop(&mut self, deadline: Instant, wakes: &mut Wakes) {
        self.expire(wakes);
        match self.phase {
            Phase::Preparing | Phase::Spawnable => self.force(None, wakes),
            Phase::Spawned | Phase::Running | Phase::Stopping if deadline <= Instant::now() => {
                self.force(None, wakes)
            }
            Phase::Spawned | Phase::Running => {
                if self.phase == Phase::Spawned {
                    self.ports.close_all(wakes);
                }
                self.phase = Phase::Stopping;
                self.stop_until = Some(deadline);
                self.publish(InstanceState::Stopping);
                if let Some(tree) = &self.tree {
                    if let Err(error) = tree.stop() {
                        eprintln!("ipab-core-instance: request process tree stop: {error}");
                        self.force(None, wakes);
                    }
                }
            }
            Phase::Stopping => self.stop_until = self.stop_until.map(|old| old.min(deadline)),
            Phase::Terminating
                if matches!(
                    self.finish,
                    Some(Finish::AwaitingReceipt | Finish::ConfirmedShort)
                ) =>
            {
                self.force(None, wakes)
            }
            _ => {}
        }
    }

    pub(crate) fn awaits_launch(&self) -> bool {
        matches!(self.phase, Phase::Spawnable | Phase::Spawned)
            || matches!(self.finish, Some(Finish::AwaitingReceipt))
    }

    pub(crate) fn keep_launch_worker(&self) -> bool {
        self.awaits_launch()
            || (self.phase == Phase::Stopping
                && self
                    .launch_until
                    .is_some_and(|until| Instant::now() < until))
    }

    pub(crate) fn launch_result(
        &mut self,
        slot: &Arc<Slot>,
        result: Result<SpawnReceipt, ExitReason>,
        wakes: &mut Wakes,
    ) {
        if !self.awaits_launch() {
            return;
        }
        self.observe(wakes);
        if !self.awaits_launch() {
            return;
        }
        match result {
            Ok(receipt)
                if receipt.instance_id == slot.id
                    && receipt.generation == slot.generation
                    && receipt.slot.ptr_eq(&Arc::downgrade(slot)) =>
            {
                if self.phase == Phase::Spawned {
                    self.phase = Phase::Running;
                    self.publish(InstanceState::Running);
                    self.ports.authorize_all(wakes);
                } else if matches!(self.finish, Some(Finish::AwaitingReceipt)) {
                    self.finish = Some(Finish::ConfirmedShort);
                    self.observe(wakes);
                } else {
                    self.invalid_receipt(wakes);
                }
            }
            Ok(_) => self.invalid_receipt(wakes),
            Err(reason) => self.force(Some(reason), wakes),
        }
    }

    fn invalid_receipt(&mut self, wakes: &mut Wakes) {
        self.force(
            Some(ExitReason::LaunchFailed(StartupError::LaunchRejected(
                "mismatched spawn receipt".into(),
            ))),
            wakes,
        );
    }

    pub(crate) fn observe(&mut self, wakes: &mut Wakes) {
        self.expire(wakes);
        if matches!(
            self.phase,
            Phase::Spawned | Phase::Running | Phase::Stopping
        ) {
            match self.tree.as_ref().expect("spawned tree").exited() {
                Ok(true) => {
                    let finish = if self.phase == Phase::Spawned {
                        Finish::AwaitingReceipt
                    } else {
                        Finish::Drain(Instant::now() + self.drain_timeout)
                    };
                    self.phase = Phase::Terminating;
                    self.finish = Some(finish);
                    self.ports.close_input(wakes);
                    #[cfg(test)]
                    self.trace.push(Step::InputClosed);
                    self.ports.pause_outputs();
                }
                Ok(false) => {}
                Err(error) => {
                    eprintln!("ipab-core-instance: observe leader exit: {error}");
                    self.force(Some(ExitReason::Terminated { signal: None }), wakes);
                }
            }
        }
        if self.phase != Phase::Terminating {
            return;
        }
        if let Some(tree) = &mut self.tree {
            let result = tree.kill().and_then(|()| tree.reap());
            match result {
                Ok(Some(status)) => {
                    if self.exit.is_none() {
                        self.exit = Some(if matches!(self.finish, Some(Finish::Forced)) {
                            match status {
                                ExitReason::Terminated { .. } => status,
                                _ => ExitReason::Terminated { signal: None },
                            }
                        } else {
                            status
                        });
                    }
                    self.tree = None;
                    #[cfg(test)]
                    self.trace.push(Step::TreeReaped);
                }
                Ok(None) => return,
                Err(error) => {
                    eprintln!("ipab-core-instance: reap process tree: {error}");
                    return;
                }
            }
        }
        match self.finish {
            Some(Finish::ConfirmedShort) => {
                self.finish = Some(Finish::Drain(Instant::now() + self.drain_timeout));
                self.ports.authorize_outputs(wakes);
            }
            Some(Finish::Drain(until)) if Instant::now() < until => {
                self.ports.authorize_outputs(wakes)
            }
            _ => {}
        }
    }

    pub(crate) fn next_wake(&self) -> Instant {
        let mut next = if self.tree.is_some() {
            Instant::now() + Duration::from_millis(10)
        } else {
            Instant::now() + Duration::from_secs(60 * 60)
        };
        for deadline in [
            self.launch_until.filter(|_| self.keep_launch_worker()),
            self.stop_until.filter(|_| self.phase == Phase::Stopping),
            match self.finish {
                Some(Finish::Drain(until)) if !self.ports.outputs_closed() => Some(until),
                _ => None,
            },
        ]
        .into_iter()
        .flatten()
        {
            next = next.min(deadline);
        }
        next
    }

    pub(crate) fn finished(&self) -> bool {
        self.phase == Phase::Revoked
            || (self.phase == Phase::Terminating
                && self.tree.is_none()
                && self.ports.outputs_closed()
                && !matches!(
                    self.finish,
                    Some(Finish::AwaitingReceipt | Finish::ConfirmedShort)
                ))
    }

    #[cfg(test)]
    pub(crate) fn kill_requested(&self) -> bool {
        self.tree.as_ref().is_some_and(ManagedTree::kill_requested)
    }

    #[cfg(test)]
    pub(crate) fn drain_deadline(&self) -> Option<Instant> {
        match self.finish {
            Some(Finish::Drain(until)) => Some(until),
            _ => None,
        }
    }
}

/// An opaque acknowledgement, not ownership of a process or its I/O.
#[derive(Debug)]
pub struct SpawnReceipt {
    instance_id: InstanceId,
    generation: u64,
    slot: Weak<Slot>,
}

#[cfg(test)]
impl SpawnReceipt {
    pub(crate) fn matching(slot: &Arc<Slot>) -> Self {
        Self {
            instance_id: slot.id,
            generation: slot.generation,
            slot: Arc::downgrade(slot),
        }
    }
}

/// A single-use, revocable ability to start a managed process.
pub struct ProcessSpawner {
    slot: Weak<Slot>,
    instance_id: InstanceId,
    generation: u64,
}

impl ProcessSpawner {
    pub(crate) fn new(slot: &Arc<Slot>) -> Self {
        Self {
            slot: Arc::downgrade(slot),
            instance_id: slot.id,
            generation: slot.generation,
        }
    }

    pub fn spawn(self, spec: CommandSpec) -> Result<SpawnReceipt, InstanceError> {
        let slot = self.slot.upgrade().ok_or(InstanceError::Cancelled)?;
        let _runtime = slot.runtime.enter();
        let result = slot.with(|s, wakes| {
            s.expire(wakes);
            if slot.id != self.instance_id
                || slot.generation != self.generation
                || s.phase != Phase::Spawnable
            {
                return Err(InstanceError::Cancelled);
            }
            match process::spawn(
                spec,
                s.cwd.as_deref().expect("spawnable workspace"),
                slot.stdio,
            ) {
                Ok((tree, pipes)) => {
                    s.tree = Some(tree);
                    s.ports.attach(pipes);
                    s.phase = Phase::Spawned;
                    Ok(SpawnReceipt {
                        instance_id: self.instance_id,
                        generation: self.generation,
                        slot: self.slot,
                    })
                }
                Err(err) => {
                    let error = StartupError::SpawnFailed(err.to_string());
                    s.force(Some(ExitReason::LaunchFailed(error.clone())), wakes);
                    Err(error.into())
                }
            }
        });
        slot.changed.notify_one();
        result
    }
}
