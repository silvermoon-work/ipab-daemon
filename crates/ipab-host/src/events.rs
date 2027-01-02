use std::{
    collections::VecDeque,
    path::Path,
    sync::{
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
        mpsc, Arc, Mutex, OnceLock, Weak,
    },
    thread::{self, JoinHandle, Thread},
    time::{Duration, Instant},
};

use crossbeam_queue::ArrayQueue;
use ipab_core_store::{EventToken, RootEvent, RootEventHook};
use ipab_core_types::{Cid, InstanceId, RootId};
use rusqlite::{Connection, TransactionBehavior};
use serde::{Deserialize, Serialize, Serializer};
use tokio::sync::watch;

use crate::{Error, Result, RootName, Snapshot};

const MAX_CURSOR: u64 = (1 << 53) - 1;
const RETRY: Duration = Duration::from_millis(25);

#[derive(Clone, Copy, Debug)]
pub struct EventConfig {
    pub segment_size: u64,
    pub ingress_capacity: usize,
    pub ring_capacity: usize,
}

impl Default for EventConfig {
    fn default() -> Self {
        Self {
            segment_size: 65_536,
            ingress_capacity: 4096,
            ring_capacity: 4096,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(
    tag = "topic",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum Event {
    Fs {
        root: RootName,
    },
    App {
        app_id: String,
    },
    Registry {
        #[serde(serialize_with = "serialize_id")]
        artifact_tid: Cid,
        rev: u64,
    },
    Service {
        service_id: String,
        rev: u64,
    },
    Instance {
        #[serde(serialize_with = "serialize_id")]
        instance_id: InstanceId,
    },
}

fn serialize_id<S: Serializer>(
    id: &impl std::fmt::Display,
    serializer: S,
) -> std::result::Result<S::Ok, S::Error> {
    serializer.collect_str(id)
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(from = "WireTopic")]
pub enum EventTopic {
    Fs { roots: Option<Vec<RootName>> },
    App,
    Registry,
    Service,
    Instance { instance_id: Option<InstanceId> },
}

#[derive(Deserialize)]
#[serde(
    tag = "topic",
    rename_all = "camelCase",
    rename_all_fields = "camelCase",
    deny_unknown_fields
)]
enum WireTopic {
    Fs {
        #[serde(default, deserialize_with = "deserialize_present")]
        roots: Option<Vec<RootName>>,
    },
    App {},
    Registry {},
    Service {},
    Instance {
        #[serde(default, deserialize_with = "deserialize_instance_id")]
        instance_id: Option<InstanceId>,
    },
}

impl From<WireTopic> for EventTopic {
    fn from(topic: WireTopic) -> Self {
        match topic {
            WireTopic::Fs { roots } => Self::Fs { roots },
            WireTopic::App {} => Self::App,
            WireTopic::Registry {} => Self::Registry,
            WireTopic::Service {} => Self::Service,
            WireTopic::Instance { instance_id } => Self::Instance { instance_id },
        }
    }
}

fn deserialize_present<'de, T: Deserialize<'de>, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<Option<T>, D::Error> {
    T::deserialize(deserializer).map(Some)
}

fn deserialize_instance_id<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<Option<InstanceId>, D::Error> {
    let id = String::deserialize(deserializer)?;
    InstanceId::parse(&id)
        .map(Some)
        .map_err(serde::de::Error::custom)
}

impl EventTopic {
    fn matches(&self, event: &Event) -> bool {
        match (self, event) {
            (Self::Fs { roots }, Event::Fs { root }) => {
                roots.as_ref().is_none_or(|roots| roots.contains(root))
            }
            (
                Self::Instance { instance_id },
                Event::Instance {
                    instance_id: actual,
                },
            ) => instance_id.as_ref().is_none_or(|wanted| wanted == actual),
            (Self::App, Event::App { .. })
            | (Self::Registry, Event::Registry { .. })
            | (Self::Service, Event::Service { .. }) => true,
            _ => false,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum ResyncReason {
    BufferOverflow,
    GapDetected,
    SlowConsumer,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AuthorityMessage {
    Event {
        cursor: u64,
        event: Arc<Event>,
    },
    Resync {
        reason: ResyncReason,
        current_cursor: u64,
    },
}

#[derive(Clone)]
pub struct EventBus {
    shared: Arc<Shared>,
    _workers: Arc<Workers>,
}

struct Workers {
    shared: Arc<Shared>,
    publisher: Option<JoinHandle<()>>,
    reservation: Option<JoinHandle<()>>,
}

impl Drop for Workers {
    fn drop(&mut self) {
        self.shared.closed.store(true, Ordering::Release);
        self.shared.wake();
        if let Some(publisher) = self.publisher.take() {
            let _ = publisher.join();
        }
        if let Some(reservation) = self.reservation.take() {
            let _ = reservation.join();
        }
    }
}

struct Shared {
    ingress: ArrayQueue<Ingress>,
    ingress_free: AtomicUsize,
    roots: OnceLock<[RootId; 3]>,
    token: AtomicU64,
    fault: AtomicU64,
    closed: AtomicBool,
    state: Mutex<State>,
    changed: watch::Sender<()>,
    worker: OnceLock<Thread>,
}

struct State {
    current: u64,
    floor: u64,
    epoch: u64,
    ring: VecDeque<Published>,
    root_tokens: [u64; 3],
}

struct Ingress {
    event: Event,
    token: Option<EventToken>,
}

struct Published {
    event: Arc<Event>,
    token: Option<EventToken>,
}

impl State {
    fn oldest(&self) -> u64 {
        self.current + 1 - self.ring.len() as u64
    }
}

impl Shared {
    fn wake(&self) {
        if let Some(worker) = self.worker.get() {
            worker.unpark();
        }
    }

    fn mark_gap(&self) {
        let _ = self
            .fault
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |epoch| {
                epoch.checked_add(1)
            });
        self.wake();
    }

    fn fault(&self) -> u64 {
        self.fault.load(Ordering::Acquire)
    }

    fn pop(&self) -> Option<Ingress> {
        let event = self.ingress.pop()?;
        self.ingress_free.fetch_add(1, Ordering::Release);
        Some(event)
    }
}

impl EventBus {
    pub(crate) fn mark_gap(&self) {
        self.shared.mark_gap();
    }

    pub fn open(db_path: &Path, config: EventConfig) -> Result<Self> {
        Self::open_with_reserve_hook(db_path, config, || {})
    }

    fn open_with_reserve_hook(
        db_path: &Path,
        config: EventConfig,
        before_renewal: impl FnMut() + Send + 'static,
    ) -> Result<Self> {
        if config.segment_size == 0 || config.ingress_capacity == 0 || config.ring_capacity == 0 {
            return Err(Error::Invalid("event config"));
        }

        let mut db = Connection::open(db_path).map_err(|_| Error::Io)?;
        db.busy_timeout(Duration::from_millis(100))
            .map_err(|_| Error::Io)?;
        db.pragma_update(None, "synchronous", "FULL")
            .map_err(|_| Error::Io)?;
        Self::initialize(&mut db)?;
        let (previous, reserved) = reserve(&mut db, None, config.segment_size)?;
        let baseline = previous + 1;

        let (changes, _) = watch::channel(());
        let shared = Arc::new(Shared {
            ingress: ArrayQueue::new(config.ingress_capacity),
            ingress_free: AtomicUsize::new(config.ingress_capacity),
            roots: OnceLock::new(),
            token: AtomicU64::new(0),
            fault: AtomicU64::new(0),
            closed: AtomicBool::new(false),
            state: Mutex::new(State {
                current: baseline,
                floor: baseline,
                epoch: 0,
                ring: VecDeque::with_capacity(config.ring_capacity),
                root_tokens: [0; 3],
            }),
            changed: changes,
            worker: OnceLock::new(),
        });
        let (request_tx, request_rx) = mpsc::channel::<(u64, Thread)>();
        let (response_tx, response_rx) = mpsc::channel();
        let reservation = thread::Builder::new()
            .name("ipab-event-reservation".into())
            .spawn(move || {
                let mut before_renewal = before_renewal;
                while let Ok((old, publisher)) = request_rx.recv() {
                    before_renewal();
                    let result = reserve(&mut db, Some(old), config.segment_size).map(|(_, hi)| hi);
                    if response_tx.send(result).is_err() {
                        return;
                    }
                    publisher.unpark();
                }
            })
            .map_err(|_| Error::Io)?;
        let weak = Arc::downgrade(&shared);
        let worker = thread::Builder::new()
            .name("ipab-event-publisher".into())
            .spawn(move || publish(weak, config, reserved, request_tx, response_rx))
            .map_err(|_| Error::Io)?;
        let _ = shared.worker.set(worker.thread().clone());
        let workers = Workers {
            shared: shared.clone(),
            publisher: Some(worker),
            reservation: Some(reservation),
        };
        Ok(Self {
            shared,
            _workers: Arc::new(workers),
        })
    }

    fn initialize(db: &mut Connection) -> Result<()> {
        let tx = db
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::Io)?;
        let exists: bool = tx
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name = 'cursor_state')",
                [],
                |row| row.get(0),
            )
            .map_err(|_| Error::Io)?;
        if !exists {
            tx.execute_batch(
                "CREATE TABLE cursor_state (
                     singleton INTEGER PRIMARY KEY CHECK(singleton = 1),
                     reserved_hi INTEGER NOT NULL
                 );
                 INSERT INTO cursor_state (singleton, reserved_hi) VALUES (1, 0);",
            )
            .map_err(|_| Error::Io)?;
        }
        tx.commit().map_err(|_| Error::Io)
    }

    /// Install the recovered IDs in `[shared, local, applications]` order, before serving.
    pub fn set_roots(&self, roots: [RootId; 3]) {
        let _ = self.shared.roots.set(roots);
    }

    /// A full queue invalidates continuity; mutation producers never await publication.
    pub fn emit(&self, event: Event) {
        self.enqueue(Ingress { event, token: None });
    }

    fn enqueue(&self, event: Ingress) {
        let shared = &self.shared;
        // Count slots being written or released too, so a producer cannot wait for a pop.
        if shared
            .ingress_free
            .fetch_update(Ordering::Acquire, Ordering::Relaxed, |free| {
                free.checked_sub(1)
            })
            .is_err()
        {
            shared.mark_gap();
        } else if shared.ingress.push(event).is_err() {
            shared.ingress_free.fetch_add(1, Ordering::Release);
            shared.mark_gap();
        } else {
            shared.wake();
        }
    }

    pub(crate) fn sample(&self) -> Result<(u64, u64)> {
        let first = self.shared.fault();
        let state = self.shared.state.lock().map_err(|_| Error::Io)?;
        if first != state.epoch || first != self.shared.fault() || first == u64::MAX {
            return Err(Error::Io);
        }
        Ok((state.current, state.epoch))
    }

    pub fn cursor(&self) -> Result<u64> {
        self.sample().map(|(cursor, _)| cursor)
    }

    pub(crate) async fn root_cursor(
        &self,
        root: RootName,
        token: EventToken,
        epoch: u64,
    ) -> Result<u64> {
        let mut changed = self.shared.changed.subscribe();
        loop {
            changed.borrow_and_update();
            {
                let state = self.shared.state.lock().map_err(|_| Error::Io)?;
                if state.epoch != epoch || self.shared.fault() != epoch || token.0 == 0 {
                    return Err(Error::Io);
                }
                if state.root_tokens[root as usize] >= token.0 {
                    return state
                        .ring
                        .iter()
                        .rposition(|entry| entry.token == Some(token))
                        .map(|index| state.oldest() + index as u64)
                        .ok_or(Error::Io);
                }
            }
            changed.changed().await.map_err(|_| Error::Io)?;
        }
    }

    pub fn snapshot<T>(&self, read: impl FnOnce() -> Result<T>) -> Result<Snapshot<T>> {
        self.snapshot_at(|_| read())
    }

    pub(crate) fn snapshot_at<T>(
        &self,
        read: impl FnOnce(u64) -> Result<T>,
    ) -> Result<Snapshot<T>> {
        let (cursor, epoch) = self.sample()?;
        let value = read(cursor)?;
        if self.shared.fault() != epoch {
            return Err(Error::Io);
        }
        Ok(Snapshot { cursor, value })
    }

    pub fn subscribe(
        &self,
        after: Option<u64>,
        topics: Option<Vec<EventTopic>>,
    ) -> Result<AuthoritySubscription> {
        let changes = self.shared.changed.subscribe();
        let state = self.shared.state.lock().map_err(|_| Error::Io)?;
        let epoch = self.shared.fault();
        let after = after.unwrap_or(state.current);
        if epoch == u64::MAX
            || epoch != state.epoch
            || after > state.current
            || after < state.floor
            || (after < state.current && after + 1 < state.oldest())
        {
            return Err(Error::Resync);
        }
        Ok(AuthoritySubscription {
            shared: Arc::downgrade(&self.shared),
            changes,
            topics,
            epoch,
            next: after + 1,
            cursor: state.current,
            closed: false,
        })
    }
}

impl RootEventHook for EventBus {
    fn on_root_event(&self, event: &RootEvent) -> EventToken {
        let Ok(previous) =
            self.shared
                .token
                .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |token| {
                    token.checked_add(1)
                })
        else {
            self.shared.mark_gap();
            return EventToken(u64::MAX);
        };
        let root_id = match event {
            RootEvent::Created { root_id, .. }
            | RootEvent::HeadChanged { root_id, .. }
            | RootEvent::Deleted { root_id, .. } => root_id,
        };
        // Initialization and temporary roots have no public topic to invalidate.
        if let Some([shared, local, applications]) = self.shared.roots.get() {
            let root = if root_id == shared {
                Some(RootName::Shared)
            } else if root_id == local {
                Some(RootName::Local)
            } else if root_id == applications {
                Some(RootName::Applications)
            } else {
                None
            };
            if let Some(root) = root {
                self.enqueue(Ingress {
                    event: Event::Fs { root },
                    token: Some(EventToken(previous + 1)),
                });
            }
        }
        EventToken(previous + 1)
    }
}

fn reserve(db: &mut Connection, expected: Option<u64>, size: u64) -> Result<(u64, u64)> {
    let tx = db
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(|_| Error::Io)?;
    let old: u64 = tx
        .query_row(
            "SELECT reserved_hi FROM cursor_state WHERE singleton = 1",
            [],
            |row| row.get(0),
        )
        .map_err(|_| Error::Io)?;
    if old > MAX_CURSOR || expected.is_some_and(|expected| old != expected) {
        return Err(Error::Io);
    }
    let end = old.saturating_add(size).min(MAX_CURSOR);
    if end == old {
        return Err(Error::Limit);
    }
    tx.execute(
        "UPDATE cursor_state SET reserved_hi = ?1 WHERE singleton = 1",
        [end],
    )
    .map_err(|_| Error::Io)?;
    tx.commit().map_err(|_| Error::Io)?;
    Ok((old, end))
}

fn publish(
    weak: Weak<Shared>,
    config: EventConfig,
    mut reserved: u64,
    request: mpsc::Sender<(u64, Thread)>,
    response: mpsc::Receiver<Result<u64>>,
) {
    let mut pending = false;
    let mut retry_at = None;
    let mut notified_epoch = 0;
    let mut reservation_closed = false;
    let mut batch = Vec::with_capacity(64);
    let mut spare_ring = VecDeque::with_capacity(config.ring_capacity);
    while let Some(shared) = weak.upgrade() {
        if shared.closed.load(Ordering::Acquire) {
            return;
        }
        if pending {
            match response.try_recv() {
                Ok(Ok(end)) => {
                    reserved = end;
                    pending = false;
                    retry_at = None;
                }
                Ok(Err(_)) => {
                    pending = false;
                    retry_at = Some(Instant::now() + RETRY);
                }
                Err(mpsc::TryRecvError::Empty) => {}
                Err(mpsc::TryRecvError::Disconnected) => {
                    pending = false;
                    reservation_closed = true;
                }
            }
        }

        let Ok(state) = shared.state.lock() else {
            return;
        };
        let mut available = reserved - state.current;
        let epoch = state.epoch;
        drop(state);
        let mut fault = shared.fault();
        if fault == epoch && available == 0 && !shared.ingress.is_empty() {
            shared.mark_gap();
            fault = shared.fault();
        }
        if fault != notified_epoch {
            notified_epoch = fault;
            shared.changed.send_replace(());
        }
        let mut clean = fault == epoch && fault != u64::MAX;
        if !clean && fault != u64::MAX && available != 0 {
            // Drop only the captured prefix; concurrently appended work follows the fence.
            let count = shared.ingress.len();
            for _ in 0..count {
                let _ = shared.pop();
            }
            let Ok(mut recovered) = shared.state.lock() else {
                return;
            };
            recovered.current += 1;
            recovered.floor = recovered.current;
            std::mem::swap(&mut recovered.ring, &mut spare_ring);
            recovered.epoch = fault;
            drop(recovered);
            spare_ring.clear();
            available -= 1;
            clean = true;
            shared.changed.send_replace(());
        } else if clean {
            for _ in 0..available.min(64) {
                if shared.fault() != fault {
                    break;
                }
                let Some(event) = shared.pop() else {
                    break;
                };
                batch.push(Published {
                    event: Arc::new(event.event),
                    token: event.token,
                });
            }
            if !batch.is_empty() && shared.fault() == fault {
                let Ok(mut state) = shared.state.lock() else {
                    return;
                };
                for event in batch.drain(..) {
                    if let (Event::Fs { root }, Some(token)) = (&*event.event, event.token) {
                        state.root_tokens[*root as usize] = token.0;
                    }
                    if state.ring.len() == config.ring_capacity {
                        state.ring.pop_front();
                    }
                    state.ring.push_back(event);
                    state.current += 1;
                    available -= 1;
                }
                drop(state);
                shared.changed.send_replace(());
            }
            batch.clear();
        }
        if !pending
            && !reservation_closed
            && reserved < MAX_CURSOR
            && available <= config.segment_size / 4
            && retry_at.is_none_or(|time| Instant::now() >= time)
        {
            pending = request.send((reserved, thread::current())).is_ok();
            reservation_closed = !pending;
            retry_at = None;
        }
        let more_work = notified_epoch != shared.fault() || (clean && !shared.ingress.is_empty());
        drop(shared);
        if more_work {
            continue;
        }
        if let Some(retry_at) = retry_at {
            thread::park_timeout(retry_at.saturating_duration_since(Instant::now()));
        } else {
            thread::park();
        }
    }
}

/// A single ordered ring reader. Dropping it unsubscribes; terminal messages are delivered once.
#[derive(Debug)]
pub struct AuthoritySubscription {
    shared: Weak<Shared>,
    changes: watch::Receiver<()>,
    topics: Option<Vec<EventTopic>>,
    epoch: u64,
    next: u64,
    pub cursor: u64,
    closed: bool,
}

impl AuthoritySubscription {
    pub fn try_recv(&mut self) -> Option<AuthorityMessage> {
        if self.closed {
            return None;
        }
        let Some(shared) = self.shared.upgrade() else {
            self.closed = true;
            return None;
        };
        if shared.closed.load(Ordering::Acquire) {
            self.closed = true;
            return None;
        }
        let mut through = None;
        loop {
            let Ok(state) = shared.state.lock() else {
                self.closed = true;
                return None;
            };
            let failure = if shared.fault() != self.epoch {
                Some(ResyncReason::GapDetected)
            } else if self.next < state.oldest() {
                Some(ResyncReason::BufferOverflow)
            } else {
                None
            };
            if let Some(reason) = failure {
                return self.terminate(reason, state.current);
            }
            if self.next > *through.get_or_insert(state.current) {
                return None;
            }
            let cursor = self.next;
            let event = Arc::clone(&state.ring[(cursor - state.oldest()) as usize].event);
            drop(state);
            self.next += 1;
            if self
                .topics
                .as_ref()
                .is_none_or(|topics| topics.iter().any(|t| t.matches(&event)))
            {
                return Some(AuthorityMessage::Event { cursor, event });
            }
        }
    }

    pub async fn recv(&mut self) -> Option<AuthorityMessage> {
        loop {
            // Observe first, then check the ring; publication between them cannot be missed.
            self.changes.borrow_and_update();
            if let Some(message) = self.try_recv() {
                return Some(message);
            }
            if self.closed || self.changes.changed().await.is_err() {
                self.closed = true;
                return None;
            }
        }
    }

    /// Invalidate when the connection's authority-only outbox cannot accept delivery.
    pub fn slow_consumer(&mut self) -> Option<AuthorityMessage> {
        let shared = self.shared.upgrade()?;
        let state = shared.state.lock().ok()?;
        self.terminate(
            if shared.fault() == self.epoch {
                ResyncReason::SlowConsumer
            } else {
                ResyncReason::GapDetected
            },
            state.current,
        )
    }

    fn terminate(&mut self, reason: ResyncReason, current_cursor: u64) -> Option<AuthorityMessage> {
        if self.closed {
            return None;
        }
        self.closed = true;
        Some(AuthorityMessage::Resync {
            reason,
            current_cursor,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ipab_core_store::{ContentStore, StoreConfig};

    const TIMEOUT: Duration = Duration::from_secs(5);

    fn app(name: &str) -> Event {
        Event::App {
            app_id: name.into(),
        }
    }

    fn wait_for(mut ready: impl FnMut() -> bool) {
        let deadline = Instant::now() + TIMEOUT;
        while !ready() {
            assert!(Instant::now() < deadline, "event operation timed out");
            thread::sleep(Duration::from_millis(1));
        }
    }

    async fn next(sub: &mut AuthoritySubscription) -> AuthorityMessage {
        tokio::time::timeout(TIMEOUT, sub.recv())
            .await
            .expect("event delivery timed out")
            .expect("subscription closed")
    }

    fn message(cursor: u64, event: Event) -> AuthorityMessage {
        AuthorityMessage::Event {
            cursor,
            event: Arc::new(event),
        }
    }

    #[test]
    fn topic_filters_reject_unrelated_fields() {
        assert_eq!(
            serde_json::from_str::<EventTopic>(r#"{"topic":"app"}"#).unwrap(),
            EventTopic::App
        );
        for invalid in [
            r#"{"topic":"app","roots":[]}"#,
            r#"{"topic":"registry","instanceId":"00112233-4455-6677-8899-aabbccddeeff"}"#,
            r#"{"topic":"fs","roots":null}"#,
        ] {
            assert!(serde_json::from_str::<EventTopic>(invalid).is_err());
        }
    }

    #[tokio::test]
    async fn root_receipt_cannot_cross_a_publication_gap() {
        let dir = tempfile::tempdir_in(".").unwrap();
        let bus = EventBus::open(&dir.path().join("host.sqlite3"), EventConfig::default()).unwrap();
        let (cursor, epoch) = bus.sample().unwrap();
        let mut watcher = bus.subscribe(Some(cursor), None).unwrap();
        bus.mark_gap();
        assert!(matches!(
            bus.root_cursor(RootName::Shared, EventToken(1), epoch)
                .await,
            Err(Error::Io)
        ));
        assert!(matches!(
            next(&mut watcher).await,
            AuthorityMessage::Resync {
                reason: ResyncReason::GapDetected,
                ..
            }
        ));
    }

    #[tokio::test]
    async fn snapshot_replay_and_filtering_share_one_continuous_watermark() {
        let dir = tempfile::tempdir_in(".").unwrap();
        let bus = EventBus::open(
            &dir.path().join("host.sqlite3"),
            EventConfig {
                ring_capacity: 4,
                ..EventConfig::default()
            },
        )
        .unwrap();
        let baseline = bus.cursor().unwrap();
        let fs = Event::Fs {
            root: RootName::Shared,
        };
        let snapshot = bus
            .snapshot(|| {
                bus.emit(fs.clone());
                wait_for(|| bus.cursor() == Ok(baseline + 1));
                Ok("updated state")
            })
            .unwrap();
        assert_eq!(
            (snapshot.cursor, snapshot.value),
            (baseline, "updated state")
        );
        bus.emit(app("editor"));
        wait_for(|| bus.cursor() == Ok(baseline + 2));

        let mut all = bus.subscribe(Some(snapshot.cursor), None).unwrap();
        let wanted = InstanceId::parse("00112233-4455-6677-8899-aabbccddeeff").unwrap();
        let mut filtered = bus
            .subscribe(
                Some(snapshot.cursor),
                Some(vec![
                    EventTopic::Fs {
                        roots: Some(vec![RootName::Shared]),
                    },
                    EventTopic::Instance {
                        instance_id: Some(wanted),
                    },
                ]),
            )
            .unwrap();
        assert_eq!(all.cursor, baseline + 2);

        let registry = Event::Registry {
            artifact_tid: Cid::parse("bafkreiaaaebagbafaydqqcikbmga2dqpcaireeyuculbogazdinryhi6ae")
                .unwrap(),
            rev: 1,
        };
        bus.emit(registry.clone());
        assert_eq!(next(&mut all).await, message(baseline + 1, fs.clone()));
        assert_eq!(next(&mut filtered).await, message(baseline + 1, fs));

        let service = Event::Service {
            service_id: "s".into(),
            rev: 2,
        };
        let instance = Event::Instance {
            instance_id: wanted,
        };
        bus.emit(service.clone());
        bus.emit(instance.clone());
        assert_eq!(next(&mut all).await, message(baseline + 2, app("editor")));
        assert_eq!(
            next(&mut all).await,
            message(baseline + 3, registry.clone())
        );
        assert_eq!(next(&mut all).await, message(baseline + 4, service.clone()));
        assert_eq!(
            next(&mut all).await,
            message(baseline + 5, instance.clone())
        );
        assert_eq!(
            next(&mut filtered).await,
            message(baseline + 5, instance.clone())
        );

        assert!(matches!(
            bus.subscribe(Some(baseline), None),
            Err(Error::Resync)
        ));
        assert!(matches!(
            bus.subscribe(Some(baseline + 6), None),
            Err(Error::Resync)
        ));
        let mut edge = bus.subscribe(Some(baseline + 1), None).unwrap();
        assert_eq!(next(&mut edge).await, message(baseline + 2, app("editor")));
        let mut live = bus.subscribe(Some(baseline + 5), None).unwrap();
        assert_eq!(live.try_recv(), None);
        bus.emit(app("live"));
        assert_eq!(next(&mut live).await, message(baseline + 6, app("live")));
        assert_eq!(next(&mut edge).await, message(baseline + 3, registry));
        assert_eq!(next(&mut edge).await, message(baseline + 4, service));
        assert_eq!(next(&mut edge).await, message(baseline + 5, instance));
        assert_eq!(next(&mut edge).await, message(baseline + 6, app("live")));
        assert!(matches!(
            live.slow_consumer(),
            Some(AuthorityMessage::Resync {
                reason: ResyncReason::SlowConsumer,
                ..
            })
        ));
        assert_eq!(live.recv().await, None);
    }

    #[tokio::test]
    async fn restart_discards_even_unused_numbers_from_the_durable_segment() {
        let dir = tempfile::tempdir_in(".").unwrap();
        let db = dir.path().join("host.sqlite3");
        let config = EventConfig {
            segment_size: 8,
            ..EventConfig::default()
        };
        {
            let bus = EventBus::open(&db, config).unwrap();
            let mut sub = bus.subscribe(None, None).unwrap();
            bus.emit(app("before restart"));
            assert_eq!(next(&mut sub).await, message(2, app("before restart")));
        }
        let bus = EventBus::open(&db, config).unwrap();
        assert_eq!(bus.cursor(), Ok(9));
        for old in [2, 8, 10] {
            assert!(matches!(bus.subscribe(Some(old), None), Err(Error::Resync)));
        }
        let mut sub = bus.subscribe(Some(9), None).unwrap();
        bus.emit(app("after restart"));
        assert_eq!(next(&mut sub).await, message(10, app("after restart")));
    }

    #[tokio::test]
    async fn stalled_renewal_never_blocks_l0_and_exhaustion_requires_a_fence() {
        let dir = tempfile::tempdir_in(".").unwrap();
        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let mut first = true;
        let bus = EventBus::open_with_reserve_hook(
            &dir.path().join("host.sqlite3"),
            EventConfig {
                segment_size: 4,
                ingress_capacity: 1,
                ..EventConfig::default()
            },
            move || {
                if std::mem::take(&mut first) {
                    let _ = entered_tx.send(());
                    let _ = release_rx.recv_timeout(TIMEOUT);
                }
            },
        )
        .unwrap();
        let mut store_config = StoreConfig::new(dir.path().join("store"));
        store_config.event_hook = Arc::new(bus.clone());
        let store = ContentStore::open(store_config).unwrap();
        let (shared, first_token) = store.create_root(None).unwrap();
        let (local, _) = store.create_root(None).unwrap();
        let (applications, _) = store.create_root(None).unwrap();
        bus.set_roots([shared.root_id, local.root_id, applications.root_id]);
        let (_temporary, temporary_token) = store.create_root(None).unwrap();
        assert_eq!(bus.cursor(), Ok(1));

        let mut sub = bus.subscribe(None, None).unwrap();
        bus.emit(app("2"));
        assert_eq!(next(&mut sub).await, message(2, app("2")));
        bus.emit(app("3"));
        assert_eq!(next(&mut sub).await, message(3, app("3")));
        entered_rx
            .recv_timeout(TIMEOUT)
            .expect("renewal did not start");

        let (done_tx, done_rx) = mpsc::channel();
        let delete = thread::spawn(move || {
            let _ = done_tx.send(store.delete_root(shared.root_id));
        });
        let token = done_rx
            .recv_timeout(TIMEOUT)
            .expect("L0 blocked on reservation")
            .unwrap();
        delete.join().unwrap();
        assert!(token > temporary_token && temporary_token > first_token);
        assert_eq!(
            next(&mut sub).await,
            message(
                4,
                Event::Fs {
                    root: RootName::Shared
                }
            )
        );

        assert!(matches!(
            bus.snapshot(|| {
                bus.emit(app("lost"));
                wait_for(|| bus.shared.fault() != 0);
                let exhausted_epoch = bus.shared.fault();
                bus.emit(app("also lost to ingress overflow"));
                assert!(bus.shared.fault() > exhausted_epoch);
                Ok(())
            }),
            Err(Error::Io)
        ));
        assert_eq!(bus.cursor(), Err(Error::Io));
        assert!(matches!(bus.subscribe(None, None), Err(Error::Resync)));
        assert_eq!(
            next(&mut sub).await,
            AuthorityMessage::Resync {
                reason: ResyncReason::GapDetected,
                current_cursor: 4
            }
        );
        assert_eq!(sub.recv().await, None);

        release_tx.send(()).unwrap();
        wait_for(|| bus.cursor() == Ok(5));
        assert!(matches!(bus.subscribe(Some(4), None), Err(Error::Resync)));
        let mut recovered = bus.subscribe(Some(5), None).unwrap();
        bus.emit(app("preserved"));
        assert_eq!(next(&mut recovered).await, message(6, app("preserved")));
    }

    #[tokio::test]
    async fn ring_overwrite_invalidates_lagging_readers() {
        let dir = tempfile::tempdir_in(".").unwrap();
        let bus = EventBus::open(
            &dir.path().join("host.sqlite3"),
            EventConfig {
                ingress_capacity: 1,
                ring_capacity: 1,
                ..EventConfig::default()
            },
        )
        .unwrap();
        let mut lagging = bus.subscribe(None, None).unwrap();
        bus.emit(app("first"));
        wait_for(|| bus.cursor() == Ok(2));
        bus.emit(app("second"));
        wait_for(|| bus.cursor() == Ok(3));
        assert_eq!(
            next(&mut lagging).await,
            AuthorityMessage::Resync {
                reason: ResyncReason::BufferOverflow,
                current_cursor: 3
            }
        );
        assert_eq!(lagging.recv().await, None);
    }

    #[tokio::test]
    async fn safe_integer_exhaustion_fails_closed_without_reusing_a_cursor() {
        let dir = tempfile::tempdir_in(".").unwrap();
        let db = dir.path().join("host.sqlite3");
        let mut seed = Connection::open(&db).unwrap();
        EventBus::initialize(&mut seed).unwrap();
        seed.execute("UPDATE cursor_state SET reserved_hi = ?1", [MAX_CURSOR - 2])
            .unwrap();
        drop(seed);
        let bus = EventBus::open(&db, EventConfig::default()).unwrap();
        let mut sub = bus.subscribe(None, None).unwrap();
        assert_eq!(sub.cursor, MAX_CURSOR - 1);
        bus.emit(app("last"));
        assert_eq!(next(&mut sub).await, message(MAX_CURSOR, app("last")));
        bus.emit(app("too late"));
        assert_eq!(
            next(&mut sub).await,
            AuthorityMessage::Resync {
                reason: ResyncReason::GapDetected,
                current_cursor: MAX_CURSOR
            }
        );
        assert_eq!(bus.cursor(), Err(Error::Io));
        assert!(matches!(
            EventBus::open(&db, EventConfig::default()),
            Err(Error::Limit)
        ));
    }
}
