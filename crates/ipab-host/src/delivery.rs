use crate::{
    events::AuthoritySubscription, ApplicationEvent, ApplicationReply, AuthorityMessage,
    Connection, Error, EventTopic, Host, Inner, Outbound, Result, Snapshot,
};
use ipab_core_types::InstanceId;
use serde_json::Value;
use std::{collections::HashMap, sync::Weak, time::Duration};
use tokio::{sync::watch, time::Instant};
use uuid::Uuid;

#[derive(Default)]
pub(crate) struct Authority {
    live: HashMap<Connection, HashMap<Uuid, watch::Sender<()>>>,
}

impl Authority {
    pub(crate) fn close_connection(&mut self, connection: Connection) {
        self.live.remove(&connection);
    }

    pub(crate) fn close(&mut self) {
        self.live.clear();
    }

    fn remove(&mut self, connection: Connection, id: Uuid) -> bool {
        let Some(watches) = self.live.get_mut(&connection) else {
            return false;
        };
        let removed = watches.remove(&id).is_some();
        if watches.is_empty() {
            self.live.remove(&connection);
        }
        removed
    }
}

pub struct AuthorityReceiver {
    pub subscription_id: Uuid,
    inner: AuthoritySubscription,
    alive: watch::Receiver<()>,
    owner: Connection,
    host: Weak<Inner>,
}

impl AuthorityReceiver {
    /// Check authority before polling the separate application queue.
    pub fn try_recv(&mut self) -> Option<AuthorityMessage> {
        if self.alive.has_changed().is_err() {
            return None;
        }
        let message = self.inner.try_recv();
        if matches!(message, Some(AuthorityMessage::Resync { .. })) {
            self.close();
        }
        message
    }

    pub async fn recv(&mut self) -> Option<AuthorityMessage> {
        let message = tokio::select! {
            biased;
            _ = self.alive.changed() => None,
            message = self.inner.recv() => message,
        };
        if message.is_none() || matches!(message, Some(AuthorityMessage::Resync { .. })) {
            self.close();
        }
        message
    }

    pub fn slow_consumer(&mut self) -> Option<AuthorityMessage> {
        if self.alive.has_changed().is_err() {
            return None;
        }
        let message = self.inner.slow_consumer();
        self.close();
        message
    }

    fn close(&self) {
        if let Some(inner) = self.host.upgrade() {
            if let Ok(mut gate) = inner.gate.lock() {
                gate.authority.remove(self.owner, self.subscription_id);
            }
        }
    }
}

impl Drop for AuthorityReceiver {
    fn drop(&mut self) {
        self.close();
    }
}

impl Host {
    pub fn subscribe_authority(
        &self,
        connection: Connection,
        after: Option<u64>,
        topics: Option<Vec<EventTopic>>,
    ) -> Result<Snapshot<AuthorityReceiver>> {
        let mut gate = self.gate()?;
        self.ensure_open(&gate)?;
        gate.instances.consume_packet(connection)?;
        gate.instances.connection(connection)?;
        let inner = self.0.events.subscribe(after, topics)?;
        let subscription_id = Uuid::new_v4();
        let (send, alive) = watch::channel(());
        gate.authority
            .live
            .entry(connection)
            .or_default()
            .insert(subscription_id, send);
        Ok(Snapshot {
            cursor: inner.cursor,
            value: AuthorityReceiver {
                subscription_id,
                inner,
                alive,
                owner: connection,
                host: std::sync::Arc::downgrade(&self.0),
            },
        })
    }

    pub fn subscribe_application(
        &self,
        connection: Connection,
        instance: Option<InstanceId>,
    ) -> Result<Snapshot<String>> {
        let mut gate = self.gate()?;
        self.ensure_open(&gate)?;
        gate.instances.consume_packet(connection)?;
        gate.instances.connection(connection)?;
        let cursor = self.0.events.cursor()?;
        Ok(Snapshot {
            cursor,
            value: gate.broadcast.subscribe(connection, instance),
        })
    }

    pub fn unsubscribe(&self, connection: Connection, subscription: &str) -> Result<bool> {
        let mut gate = self.gate()?;
        self.ensure_open(&gate)?;
        gate.instances.consume_packet(connection)?;
        gate.instances.connection(connection)?;
        let authority = Uuid::parse_str(subscription)
            .ok()
            .is_some_and(|id| gate.authority.remove(connection, id));
        Ok(authority || gate.broadcast.unsubscribe(connection, subscription))
    }

    pub fn publish_application(
        &self,
        connection: Connection,
        name: String,
        payload: Option<Value>,
    ) -> Result<()> {
        let mut gate = self.gate()?;
        self.ensure_open(&gate)?;
        gate.instances.consume_packet(connection)?;
        let record = gate
            .instances
            .connection(connection)?
            .ok_or(Error::Forbidden)?;
        gate.authorize(&record.app)?;
        gate.broadcast.publish(
            record.id,
            record.live.clone(),
            name,
            payload,
            Instant::now(),
        )?;
        self.0.outbound.send_replace(());
        Ok(())
    }

    pub fn poll_application(&self, connection: Connection) -> Result<Option<ApplicationEvent>> {
        let mut gate = self.gate()?;
        self.ensure_open(&gate)?;
        gate.instances.connection(connection)?;
        Ok(gate.broadcast.poll(connection))
    }

    /// Wake-up hint for application and relay queues. Subscribe before polling.
    pub fn outbound_changes(&self) -> watch::Receiver<()> {
        self.0.outbound.subscribe()
    }

    pub fn instance_notify(
        &self,
        from: Connection,
        target: InstanceId,
        method: String,
        params: Option<Value>,
    ) -> Result<()> {
        let mut gate = self.gate()?;
        self.ensure_open(&gate)?;
        gate.instances.consume_packet(from)?;
        gate.instances.connection(from)?;
        let record = gate.instances.downlink(target)?;
        gate.authorize(&record.app)?;
        gate.relay
            .enqueue_notify(from, target, method, params, record.live.clone())?;
        record.activity();
        self.0.outbound.send_replace(());
        Ok(())
    }

    pub async fn instance_request(
        &self,
        from: Connection,
        target: InstanceId,
        method: String,
        params: Option<Value>,
        original_id: Value,
        timeout_ms: Option<u64>,
    ) -> Result<ApplicationReply> {
        let timeout_ms = timeout_ms.unwrap_or(30_000);
        if !(1..=300_000).contains(&timeout_ms) {
            return Err(Error::Invalid("request timeout"));
        }
        let deadline = Instant::now() + Duration::from_millis(timeout_ms);
        let (id, response) = {
            let mut gate = self.gate()?;
            self.ensure_open(&gate)?;
            gate.instances.consume_packet(from)?;
            gate.instances.connection(from)?;
            let record = gate.instances.downlink(target)?;
            gate.authorize(&record.app)?;
            let request = gate.relay.enqueue_request(
                from,
                target,
                method,
                params,
                deadline,
                original_id,
                record.live.clone(),
            )?;
            record.activity();
            self.0.outbound.send_replace(());
            request
        };
        let _cancel = CancelRelay {
            host: self,
            target,
            id,
        };
        tokio::time::timeout_at(deadline, response)
            .await
            .map_err(|_| Error::RelayTimeout)?
            .map_err(|_| Error::RelayTimeout)?
    }

    pub fn take_instance_outbound(&self, connection: Connection) -> Result<Option<Outbound>> {
        let mut gate = self.gate()?;
        self.ensure_open(&gate)?;
        let record = gate
            .instances
            .connection(connection)?
            .ok_or(Error::Forbidden)?;
        gate.authorize(&record.app)?;
        Ok(gate.relay.take_outbound(record.id, Instant::now()))
    }

    pub fn complete_instance_request(
        &self,
        connection: Connection,
        id: u64,
        reply: ApplicationReply,
    ) -> Result<bool> {
        let mut gate = self.gate()?;
        self.ensure_open(&gate)?;
        let record = gate
            .instances
            .connection(connection)?
            .ok_or(Error::Forbidden)?;
        gate.authorize(&record.app)?;
        let matched = gate.relay.complete(record.id, id, reply, Instant::now());
        record.activity_changed();
        Ok(matched)
    }
}

struct CancelRelay<'a> {
    host: &'a Host,
    target: InstanceId,
    id: u64,
}

impl Drop for CancelRelay<'_> {
    fn drop(&mut self) {
        if let Ok(mut gate) = self.host.gate() {
            if gate.relay.cancel(self.target, self.id) {
                if let Some(record) = gate.instances.get(self.target) {
                    record.activity_changed();
                }
            }
        }
    }
}
