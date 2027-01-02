//! AppGate-owned downlink routing and best-effort application broadcasts.

use crate::{Connection, Error};
use ipab_core_types::InstanceId;
use serde::{ser::SerializeStruct, Deserialize, Serialize, Serializer};
use serde_json::Value;
use std::{
    collections::{HashMap, HashSet, VecDeque},
    io::{self, Write},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
};
use tokio::{sync::oneshot, time::Instant};
use uuid::Uuid;

const RELAY_FRAME: usize = 7 * 512 * 1024;
const RELAY_BYTES: usize = 8 * 1024 * 1024;
const EVENT_BYTES: usize = 64 * 1024;
const BROADCAST_BYTES: usize = 1024 * 1024;
const QUEUE_ITEMS: usize = 64;
const IN_FLIGHT: usize = 64;
const MAX_ID: u64 = (1 << 53) - 1;
const EVENT_ENVELOPE_BYTES: usize =
    b"{\"jsonrpc\":\"2.0\",\"method\":\"events.notify\",\"params\":{\"event\":}}\n".len();

type Result<T> = std::result::Result<T, Error>;
type RelayKey = (InstanceId, u64);
pub type RelayReceiver = oneshot::Receiver<Result<ApplicationReply>>;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ApplicationError {
    pub code: i64,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data: Option<Value>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum ApplicationReply {
    Success(Value),
    Error(ApplicationError),
}

impl Serialize for ApplicationReply {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        let mut object = serializer.serialize_struct("ApplicationReply", 2)?;
        match self {
            Self::Success(value) => {
                object.serialize_field("ok", &true)?;
                object.serialize_field("result", value)?;
            }
            Self::Error(error) => {
                object.serialize_field("ok", &false)?;
                object.serialize_field("error", error)?;
            }
        }
        object.end()
    }
}

#[derive(Debug)]
pub struct Outbound {
    pub id: Option<u64>,
    pub method: String,
    pub params: Option<Value>,
    target_live: Arc<AtomicBool>,
    target_open: Arc<AtomicBool>,
    pending: Option<Arc<AtomicBool>>,
    deadline: Option<Instant>,
}

impl Outbound {
    /// Check again immediately before handing a dequeued item to the transport.
    pub fn is_live(&self) -> bool {
        self.is_live_at(Instant::now())
    }

    fn is_live_at(&self, now: Instant) -> bool {
        live(&self.target_live)
            && live(&self.target_open)
            && self.pending.as_ref().is_none_or(|pending| live(pending))
            && self.deadline.is_none_or(|deadline| now < deadline)
    }

    fn frame(&self) -> MessageFrame<'_> {
        MessageFrame {
            jsonrpc: "2.0",
            method: "instance.message",
            id: self.id,
            params: MessageParams {
                method: &self.method,
                params: self.params.as_ref(),
            },
        }
    }
}

impl Serialize for Outbound {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        self.frame().serialize(serializer)
    }
}

#[derive(Serialize)]
struct MessageFrame<'a> {
    jsonrpc: &'static str,
    method: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    id: Option<u64>,
    params: MessageParams<'a>,
}

#[derive(Serialize)]
struct MessageParams<'a> {
    method: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    params: Option<&'a Value>,
}

#[derive(Serialize)]
struct ReplyFrame<'a> {
    jsonrpc: &'static str,
    id: &'a Value,
    result: &'a ApplicationReply,
}

struct Pending {
    source: Connection,
    original_id: Value,
    deadline: Instant,
    sender: oneshot::Sender<Result<ApplicationReply>>,
    target_live: Arc<AtomicBool>,
    pending: Arc<AtomicBool>,
    delivered: bool,
}

struct QueuedOutbound {
    source: Connection,
    message: Outbound,
}

struct Target {
    last_id: u64,
    pending: HashMap<u64, Pending>,
    queue: BoundedQueue<QueuedOutbound>,
    open: Arc<AtomicBool>,
}

impl Default for Target {
    fn default() -> Self {
        Self {
            last_id: 0,
            pending: HashMap::new(),
            queue: BoundedQueue::default(),
            open: Arc::new(AtomicBool::new(true)),
        }
    }
}

#[derive(Default)]
pub(crate) struct Relay {
    targets: HashMap<InstanceId, Target>,
    sources: HashMap<Connection, HashSet<RelayKey>>,
}

impl Relay {
    // Callers validate source ownership and target readiness under AppGate, and the
    // RPC layer validates the original request ID before passing it here.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn enqueue_request(
        &mut self,
        source: Connection,
        instance: InstanceId,
        method: String,
        params: Option<Value>,
        deadline: Instant,
        original_request_id: Value,
        target_live: Arc<AtomicBool>,
    ) -> Result<(u64, RelayReceiver)> {
        validate_method(&method)?;
        if !live(&target_live) {
            return Err(Error::Stopped);
        }
        let target = self.targets.entry(instance).or_default();
        let id = target.last_id + 1;
        if id > MAX_ID {
            return Err(Error::Limit);
        }
        let pending = Arc::new(AtomicBool::new(true));
        let message = Outbound {
            id: Some(id),
            method,
            params,
            target_live: Arc::clone(&target_live),
            target_open: Arc::clone(&target.open),
            pending: Some(Arc::clone(&pending)),
            deadline: Some(deadline),
        };
        let bytes = encoded_bytes(&message, RELAY_FRAME, 1)?;
        if !live(&target_live) {
            return Err(Error::Stopped);
        }
        if self.sources.get(&source).map_or(0, HashSet::len) >= IN_FLIGHT
            || target.pending.len() >= IN_FLIGHT
            || !target
                .queue
                .push(QueuedOutbound { source, message }, bytes, RELAY_BYTES)
        {
            return Err(Error::Backpressure);
        }
        let (sender, receiver) = oneshot::channel();
        target.last_id = id;
        target.pending.insert(
            id,
            Pending {
                source,
                original_id: original_request_id,
                deadline,
                sender,
                target_live,
                pending,
                delivered: false,
            },
        );
        self.sources
            .entry(source)
            .or_default()
            .insert((instance, id));
        Ok((id, receiver))
    }

    pub(crate) fn enqueue_notify(
        &mut self,
        source: Connection,
        instance: InstanceId,
        method: String,
        params: Option<Value>,
        target_live: Arc<AtomicBool>,
    ) -> Result<()> {
        validate_method(&method)?;
        if !live(&target_live) {
            return Err(Error::Stopped);
        }
        let target = self.targets.entry(instance).or_default();
        let message = Outbound {
            id: None,
            method,
            params,
            target_live,
            target_open: Arc::clone(&target.open),
            pending: None,
            deadline: None,
        };
        let bytes = encoded_bytes(&message, RELAY_FRAME, 1)?;
        if !message.is_live() {
            return Err(Error::Stopped);
        }
        if target
            .queue
            .push(QueuedOutbound { source, message }, bytes, RELAY_BYTES)
        {
            Ok(())
        } else {
            Err(Error::Backpressure)
        }
    }

    pub(crate) fn take_outbound(&mut self, instance: InstanceId, now: Instant) -> Option<Outbound> {
        loop {
            let target = self.targets.get_mut(&instance)?;
            let message = target.queue.pop()?.message;
            if let Some(id) = message.id {
                let Some(pending) = target.pending.get_mut(&id) else {
                    continue;
                };
                if !message.is_live_at(now) || pending.sender.is_closed() {
                    self.cancel(instance, id);
                    continue;
                }
                pending.delivered = true;
                return Some(message);
            } else if message.is_live_at(now) {
                return Some(message);
            }
        }
    }

    // Only the current main connection may call this for its bound instance.
    pub(crate) fn complete(
        &mut self,
        instance: InstanceId,
        id: u64,
        reply: ApplicationReply,
        now: Instant,
    ) -> bool {
        let Some(pending) = self.targets.get(&instance).and_then(|t| t.pending.get(&id)) else {
            return false;
        };
        if now >= pending.deadline || !live(&pending.target_live) || pending.sender.is_closed() {
            self.cancel(instance, id);
            return false;
        }
        if !pending.delivered {
            return false;
        }
        let budget = encoded_bytes(
            &ReplyFrame {
                jsonrpc: "2.0",
                id: &pending.original_id,
                result: &reply,
            },
            RELAY_FRAME,
            1,
        );
        if !live(&pending.target_live) {
            self.cancel(instance, id);
            return false;
        }
        self.finish(instance, id, budget.map(|_| reply))
    }

    pub(crate) fn cancel(&mut self, instance: InstanceId, id: u64) -> bool {
        self.finish(instance, id, Err(Error::RelayTimeout))
    }

    pub(crate) fn close_connection(&mut self, connection: Connection) {
        if let Some(keys) = self.sources.remove(&connection) {
            for (instance, id) in keys {
                self.cancel(instance, id);
            }
        }
        for target in self.targets.values_mut() {
            target.queue.retain(|queued| queued.source != connection);
        }
    }

    pub(crate) fn close_instance(&mut self, instance: InstanceId) {
        if let Some(target) = self.targets.remove(&instance) {
            target.open.store(false, Ordering::Release);
            for (id, pending) in target.pending {
                self.resolve(instance, id, pending, Err(Error::RelayTimeout));
            }
        }
    }

    pub(crate) fn pending(&self, instance: InstanceId) -> usize {
        self.targets.get(&instance).map_or(0, |t| t.pending.len())
    }

    fn finish(&mut self, instance: InstanceId, id: u64, result: Result<ApplicationReply>) -> bool {
        let Some(target) = self.targets.get_mut(&instance) else {
            return false;
        };
        let Some(pending) = target.pending.remove(&id) else {
            return false;
        };
        if !pending.delivered {
            target.queue.retain(|queued| queued.message.id != Some(id));
        }
        self.resolve(instance, id, pending, result);
        true
    }

    fn resolve(
        &mut self,
        instance: InstanceId,
        id: u64,
        pending: Pending,
        result: Result<ApplicationReply>,
    ) {
        pending.pending.store(false, Ordering::Release);
        if let Some(keys) = self.sources.get_mut(&pending.source) {
            keys.remove(&(instance, id));
            if keys.is_empty() {
                self.sources.remove(&pending.source);
            }
        }
        let _ = pending.sender.send(result);
    }
}

fn validate_method(method: &str) -> Result<()> {
    if method.is_empty()
        || matches!(
            method.split_once('.').map(|(prefix, _)| prefix),
            Some("system" | "fs" | "app" | "registry" | "service" | "instance" | "events")
        )
    {
        Err(Error::Invalid("application method"))
    } else {
        Ok(())
    }
}

fn live(live: &AtomicBool) -> bool {
    live.load(Ordering::Acquire)
}

#[derive(Debug)]
struct ApplicationData {
    instance: InstanceId,
    name: String,
    payload: Option<Value>,
    live: Arc<AtomicBool>,
    open: Arc<AtomicBool>,
}

#[derive(Clone, Debug)]
pub struct ApplicationEvent {
    pub subscription_id: String,
    data: Arc<ApplicationData>,
}

impl ApplicationEvent {
    pub fn instance_id(&self) -> InstanceId {
        self.data.instance
    }

    pub fn name(&self) -> &str {
        &self.data.name
    }

    pub fn payload(&self) -> Option<&Value> {
        self.data.payload.as_ref()
    }

    /// Check again immediately before the transport writes this event.
    pub fn is_live(&self) -> bool {
        live(&self.data.live) && live(&self.data.open)
    }
}

impl Serialize for ApplicationEvent {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        EventBody {
            kind: "application",
            subscription_id: &self.subscription_id,
            instance_id: self.instance_id(),
            name: self.name(),
            payload: self.payload(),
        }
        .serialize(serializer)
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct EventBody<'a> {
    kind: &'static str,
    subscription_id: &'a str,
    #[serde(serialize_with = "serialize_instance")]
    instance_id: InstanceId,
    name: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    payload: Option<&'a Value>,
}

fn serialize_instance<S: Serializer>(
    instance: &InstanceId,
    serializer: S,
) -> std::result::Result<S::Ok, S::Error> {
    serializer.collect_str(instance)
}

#[derive(Default)]
struct Subscriber {
    filters: HashMap<String, Option<InstanceId>>,
    queue: BoundedQueue<ApplicationEvent>,
}

#[derive(Default)]
pub(crate) struct Broadcasts {
    subscribers: HashMap<Connection, Subscriber>,
    buckets: HashMap<InstanceId, TokenBucket>,
}

impl Broadcasts {
    pub(crate) fn subscribe(
        &mut self,
        connection: Connection,
        filter: Option<InstanceId>,
    ) -> String {
        let id = Uuid::new_v4().to_string();
        self.subscribers
            .entry(connection)
            .or_default()
            .filters
            .insert(id.clone(), filter);
        id
    }

    pub(crate) fn unsubscribe(&mut self, connection: Connection, id: &str) -> bool {
        let Some(subscriber) = self.subscribers.get_mut(&connection) else {
            return false;
        };
        if subscriber.filters.remove(id).is_none() {
            return false;
        }
        subscriber.queue.retain(|event| event.subscription_id != id);
        if subscriber.filters.is_empty() {
            self.subscribers.remove(&connection);
        }
        true
    }

    // The caller supplies the actual live instance identity of the authenticated connection.
    pub(crate) fn publish(
        &mut self,
        instance: InstanceId,
        source_live: Arc<AtomicBool>,
        name: String,
        payload: Option<Value>,
        now: Instant,
    ) -> Result<()> {
        if !live(&source_live) {
            return Err(Error::Forbidden);
        }
        if !(1..=128).contains(&name.chars().take(129).count()) {
            return Err(Error::Invalid("application event name"));
        }
        // Subscription UUID strings all have identical encoded lengths, including when no one subscribes.
        let bytes = encoded_bytes(
            &EventBody {
                kind: "application",
                subscription_id: "00000000-0000-0000-0000-000000000000",
                instance_id: instance,
                name: &name,
                payload: payload.as_ref(),
            },
            EVENT_BYTES,
            0,
        )? + EVENT_ENVELOPE_BYTES;
        if !live(&source_live) {
            return Err(Error::Forbidden);
        }
        let bucket = self
            .buckets
            .entry(instance)
            .or_insert_with(|| TokenBucket::new(now));
        if !bucket.consume(now) {
            return Err(Error::RateLimited);
        }
        let data = Arc::new(ApplicationData {
            instance,
            name,
            payload,
            live: source_live,
            open: Arc::clone(&bucket.open),
        });
        for subscriber in self.subscribers.values_mut() {
            subscriber.queue.retain(ApplicationEvent::is_live);
            for (id, filter) in &subscriber.filters {
                if filter.is_none_or(|filter| filter == instance)
                    && !subscriber.queue.push(
                        ApplicationEvent {
                            subscription_id: id.clone(),
                            data: Arc::clone(&data),
                        },
                        bytes,
                        BROADCAST_BYTES,
                    )
                {
                    break;
                }
            }
        }
        Ok(())
    }

    pub(crate) fn poll(&mut self, connection: Connection) -> Option<ApplicationEvent> {
        let queue = &mut self.subscribers.get_mut(&connection)?.queue;
        while let Some(event) = queue.pop() {
            if event.is_live() {
                return Some(event);
            }
        }
        None
    }

    pub(crate) fn close_connection(&mut self, connection: Connection) {
        self.subscribers.remove(&connection);
    }

    pub(crate) fn close_instance(&mut self, instance: InstanceId) {
        if let Some(bucket) = self.buckets.remove(&instance) {
            bucket.open.store(false, Ordering::Release);
        }
        for subscriber in self.subscribers.values_mut() {
            subscriber
                .queue
                .retain(|event| event.instance_id() != instance);
        }
    }
}

struct TokenBucket {
    last: Instant,
    credit: u64,
    open: Arc<AtomicBool>,
}

impl TokenBucket {
    const TOKEN: u64 = 1_000_000_000;
    const BURST: u64 = 64 * Self::TOKEN;

    fn new(now: Instant) -> Self {
        Self {
            last: now,
            credit: Self::BURST,
            open: Arc::new(AtomicBool::new(true)),
        }
    }

    fn consume(&mut self, now: Instant) -> bool {
        if now > self.last {
            let accrued = ((now - self.last).as_nanos().saturating_mul(32))
                .min(u128::from(Self::BURST)) as u64;
            self.last = now;
            self.credit = (self.credit + accrued).min(Self::BURST);
        }
        if self.credit < Self::TOKEN {
            return false;
        }
        self.credit -= Self::TOKEN;
        true
    }
}

struct BoundedQueue<T> {
    items: VecDeque<(T, usize)>,
    bytes: usize,
}

impl<T> Default for BoundedQueue<T> {
    fn default() -> Self {
        Self {
            items: VecDeque::new(),
            bytes: 0,
        }
    }
}

impl<T> BoundedQueue<T> {
    fn push(&mut self, value: T, bytes: usize, budget: usize) -> bool {
        if self.items.len() >= QUEUE_ITEMS || bytes > budget - self.bytes {
            return false;
        }
        self.items.push_back((value, bytes));
        self.bytes += bytes;
        true
    }

    fn pop(&mut self) -> Option<T> {
        let (value, bytes) = self.items.pop_front()?;
        self.bytes -= bytes;
        Some(value)
    }

    fn retain(&mut self, mut f: impl FnMut(&T) -> bool) {
        self.items.retain(|(item, bytes)| {
            if f(item) {
                true
            } else {
                self.bytes -= bytes;
                false
            }
        });
    }
}

fn encoded_bytes<T: Serialize>(value: &T, limit: usize, overhead: usize) -> Result<usize> {
    struct Counter {
        bytes: usize,
        limit: usize,
        exceeded: bool,
    }

    impl Write for Counter {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            if bytes.len() > self.limit - self.bytes {
                self.exceeded = true;
                return Err(io::Error::other("JSON encoding exceeds budget"));
            }
            self.bytes += bytes.len();
            Ok(bytes.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    let mut count = Counter {
        bytes: overhead,
        limit,
        exceeded: false,
    };
    match serde_json::to_writer(&mut count, value) {
        Ok(()) => Ok(count.bytes),
        Err(_) if count.exceeded => Err(Error::Limit),
        Err(_) => Err(Error::Io),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::time::Duration;

    fn connection(id: u128) -> Connection {
        Connection(Uuid::from_u128(id))
    }

    fn instance(id: u128) -> InstanceId {
        InstanceId(Uuid::from_u128(id))
    }

    fn alive() -> Arc<AtomicBool> {
        Arc::new(AtomicBool::new(true))
    }

    fn request(
        relay: &mut Relay,
        source: u128,
        target: u128,
        deadline: Instant,
        live: &Arc<AtomicBool>,
    ) -> Result<(u64, RelayReceiver)> {
        relay.enqueue_request(
            connection(source),
            instance(target),
            "document.read".into(),
            None,
            deadline,
            json!("caller"),
            Arc::clone(live),
        )
    }

    #[test]
    fn relay_correlates_out_of_order_application_replies_once() {
        let mut relay = Relay::default();
        let now = Instant::now();
        let deadline = now + Duration::from_secs(30);
        let live = alive();
        let target = instance(1);
        let (first, mut result_a) = request(&mut relay, 1, 1, deadline, &live).unwrap();
        let (second, mut result_b) = request(&mut relay, 2, 1, deadline, &live).unwrap();
        let (third, mut result_c) = request(&mut relay, 1, 2, deadline, &live).unwrap();
        assert_eq!(first, third, "the key also includes the target instance");
        let success = ApplicationReply::Success(json!({"found": true}));
        let error = ApplicationReply::Error(ApplicationError {
            code: 123,
            message: "application rejected".into(),
            data: None,
        });
        assert!(!relay.complete(target, first, success.clone(), now));
        assert_eq!(relay.take_outbound(target, now).unwrap().id, Some(first));
        assert_eq!(relay.take_outbound(target, now).unwrap().id, Some(second));
        assert!(!relay.complete(instance(3), first, success.clone(), now));
        assert!(relay.complete(target, second, error.clone(), now));
        assert!(relay.complete(target, first, success.clone(), now));
        assert!(!relay.complete(target, first, error.clone(), now));
        assert_eq!(result_b.try_recv().unwrap().unwrap(), error);
        assert_eq!(result_a.try_recv().unwrap().unwrap(), success);
        assert_eq!(relay.pending(target), 0);
        assert_eq!(relay.pending(instance(2)), 1);
        assert_eq!(
            relay.take_outbound(instance(2), now).unwrap().id,
            Some(third)
        );
        assert!(relay.complete(instance(2), third, success.clone(), now));
        assert_eq!(result_c.try_recv().unwrap().unwrap(), success);
    }

    #[test]
    fn relay_expiration_disconnect_and_exit_revoke_queued_and_taken_items() {
        let mut relay = Relay::default();
        let now = Instant::now();
        let deadline = now + Duration::from_secs(30);
        let live = alive();
        let target = instance(1);
        let (first, mut expired) = request(&mut relay, 1, 1, now, &live).unwrap();
        let (second, mut disconnected) = request(&mut relay, 1, 1, deadline, &live).unwrap();
        let (third, mut exited) = request(&mut relay, 2, 1, deadline, &live).unwrap();
        let handed_off = relay.take_outbound(target, now).unwrap();
        assert_eq!(expired.try_recv().unwrap(), Err(Error::RelayTimeout));
        assert!(!relay.cancel(target, first));
        assert_eq!(handed_off.id, Some(second));
        assert!(handed_off.is_live());
        relay
            .enqueue_notify(connection(1), target, "event".into(), None, live.clone())
            .unwrap();
        relay.close_connection(connection(1));
        assert!(!handed_off.is_live());
        assert_eq!(disconnected.try_recv().unwrap(), Err(Error::RelayTimeout));
        assert_eq!(relay.pending(target), 1);
        live.store(false, Ordering::Release);
        assert!(relay.take_outbound(target, now).is_none());
        relay.close_instance(target);
        assert_eq!(exited.try_recv().unwrap(), Err(Error::RelayTimeout));
        assert!(!relay.complete(target, third, ApplicationReply::Success(Value::Null), now));
    }

    #[test]
    fn relay_limits_frames_and_queued_bytes_and_reclaims_capacity() {
        let mut relay = Relay::default();
        let now = Instant::now();
        let target = instance(1);
        let sender = connection(1);
        let live = alive();
        for method in [
            "",
            "system.x",
            "fs.x",
            "app.x",
            "registry.x",
            "service.x",
            "instance.x",
            "events.x",
        ] {
            assert_eq!(
                relay.enqueue_notify(sender, target, method.into(), None, live.clone()),
                Err(Error::Invalid("application method"))
            );
        }
        // Escaped quotes consume two bytes per input character.
        let three_mib = Value::String("\"".repeat(3 * 512 * 1024));
        relay
            .enqueue_notify(connection(2), instance(2), "event".into(), None, alive())
            .unwrap();
        let taken_notify = relay.take_outbound(instance(2), now).unwrap();
        relay.close_instance(instance(2));
        assert!(!taken_notify.is_live());
        for _ in 0..2 {
            relay
                .enqueue_notify(
                    sender,
                    target,
                    "send".into(),
                    Some(three_mib.clone()),
                    live.clone(),
                )
                .unwrap();
        }
        assert_eq!(
            relay.enqueue_notify(
                sender,
                target,
                "send".into(),
                Some(three_mib.clone()),
                live.clone()
            ),
            Err(Error::Backpressure)
        );
        let popped = relay.take_outbound(target, now).unwrap();
        assert!(popped.id.is_none());
        let expected = serde_json::to_vec(&popped).unwrap().len() + 1;
        assert_eq!(relay.targets[&target].queue.bytes, expected);
        relay
            .enqueue_notify(sender, target, "send".into(), Some(three_mib), live.clone())
            .unwrap();
        assert_eq!(
            relay.enqueue_notify(
                sender,
                target,
                "large".into(),
                Some(Value::String("x".repeat(RELAY_FRAME))),
                live.clone()
            ),
            Err(Error::Limit)
        );
        relay.close_connection(sender);
        assert_eq!(relay.targets[&target].queue.bytes, 0);

        let deadline = now + Duration::from_secs(30);
        let original = json!("a".repeat(125));
        let (id, mut result) = relay
            .enqueue_request(
                sender,
                target,
                "read".into(),
                None,
                deadline,
                original.clone(),
                live,
            )
            .unwrap();
        assert!(relay.take_outbound(target, now).is_some());
        let overhead = serde_json::to_vec(&ReplyFrame {
            jsonrpc: "2.0",
            id: &original,
            result: &ApplicationReply::Success(json!("")),
        })
        .unwrap()
        .len()
            + 1;
        let oversized = ApplicationReply::Success(json!("z".repeat(RELAY_FRAME - overhead + 1)));
        assert!(relay.complete(target, id, oversized, now));
        assert_eq!(result.try_recv().unwrap(), Err(Error::Limit));
    }

    #[test]
    fn relay_source_and_target_limits_apply_even_after_dequeue() {
        let mut relay = Relay::default();
        let now = Instant::now();
        let deadline = now + Duration::from_secs(30);
        let live = alive();
        let target = instance(1);
        let mut inflight = Vec::new();
        for i in 0..IN_FLIGHT {
            inflight.push(request(&mut relay, 1, 1, deadline, &live).unwrap());
            assert_eq!(
                relay.take_outbound(target, now).unwrap().id,
                Some(i as u64 + 1)
            );
        }
        assert!(matches!(
            request(&mut relay, 1, 2, deadline, &live),
            Err(Error::Backpressure)
        ));
        assert!(matches!(
            request(&mut relay, 2, 1, deadline, &live),
            Err(Error::Backpressure)
        ));
        assert!(relay.cancel(target, inflight.remove(0).0));
        assert!(request(&mut relay, 1, 2, deadline, &live).is_ok());
        assert!(request(&mut relay, 2, 1, deadline, &live).is_ok());
    }

    #[test]
    fn broadcast_is_live_only_filtered_owned_and_without_a_cursor() {
        let mut bus = Broadcasts::default();
        let now = Instant::now();
        let live = alive();
        let connection_a = connection(1);
        let connection_b = connection(2);
        let target = instance(1);
        bus.publish(target, live.clone(), "before".into(), None, now)
            .unwrap();
        let id = bus.subscribe(connection_a, Some(target));
        bus.subscribe(connection_b, Some(instance(2)));
        assert!(bus.poll(connection_a).is_none());
        assert!(!bus.unsubscribe(connection_b, &id));
        bus.publish(
            target,
            live.clone(),
            "notice".into(),
            Some(json!({"example": 1})),
            now,
        )
        .unwrap();
        assert!(bus.poll(connection_b).is_none());
        let handed_off = bus.poll(connection_a).unwrap();
        assert_eq!(
            serde_json::to_value(&handed_off).unwrap(),
            json!({
                "kind": "application", "subscriptionId": id, "instanceId": target.to_string(),
                "name": "notice", "payload": {"example": 1}
            })
        );
        bus.publish(target, live.clone(), "queued".into(), None, now)
            .unwrap();
        live.store(false, Ordering::Release);
        assert!(!handed_off.is_live());
        assert!(bus.poll(connection_a).is_none());
        assert_eq!(
            bus.publish(target, live.clone(), "exit".into(), None, now),
            Err(Error::Forbidden)
        );
        assert!(bus.unsubscribe(connection_a, &id));
    }

    #[test]
    fn broadcast_validates_wire_event_bytes_and_limits_each_connection_and_instance() {
        let mut bus = Broadcasts::default();
        let slow = connection(1);
        let fast = connection(2);
        let source_a = instance(1);
        let source_b = instance(2);
        let live = alive();
        let live_b = alive();
        let now = Instant::now();
        let id = bus.subscribe(slow, None);
        bus.subscribe(fast, Some(source_b));
        let overhead = serde_json::to_vec(&EventBody {
            kind: "application",
            subscription_id: &id,
            instance_id: source_a,
            name: "event",
            payload: Some(&json!("")),
        })
        .unwrap()
        .len();
        let max = "x".repeat(EVENT_BYTES - overhead);
        assert_eq!(
            bus.publish(
                source_a,
                live.clone(),
                "event".into(),
                Some(json!(format!("{max}x"))),
                now
            ),
            Err(Error::Limit)
        );
        for _ in 0..64 {
            bus.publish(
                source_a,
                live.clone(),
                "event".into(),
                Some(json!(&max)),
                now,
            )
            .unwrap();
        }
        let item_bytes = EVENT_BYTES + EVENT_ENVELOPE_BYTES;
        let queue = &bus.subscribers[&slow].queue;
        assert_eq!(queue.items.len(), BROADCAST_BYTES / item_bytes);
        assert_eq!(queue.bytes, queue.items.len() * item_bytes);
        assert_eq!(
            bus.publish(source_a, live.clone(), "event".into(), None, now),
            Err(Error::RateLimited)
        );
        bus.publish(
            source_b,
            live_b,
            "other instance".into(),
            Some(json!(&max[..max.len() - 10])),
            now,
        )
        .unwrap();
        let other = bus.poll(fast).unwrap();
        assert_eq!(other.instance_id(), source_b);
        assert_eq!(
            serde_json::to_vec(&bus.poll(slow).unwrap()).unwrap().len(),
            EVENT_BYTES
        );
        let refill = now + Duration::from_micros(31_250);
        bus.publish(source_a, live, "refill".into(), None, refill)
            .unwrap();
        bus.close_instance(source_a);
        assert!(bus.poll(slow).is_none());
        bus.close_instance(source_b);
        assert!(!other.is_live());
        bus.close_connection(fast);
        assert!(!bus.subscribers.contains_key(&fast));
    }
}
