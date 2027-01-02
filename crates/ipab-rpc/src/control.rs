use crate::{
    codec::{self, EncodeError, Frame, Packet, Reply, RequestId},
    dispatch::Output,
    error::{Domain, Fault, Result},
    wire::{self, Method},
    RpcServer, Server, MAX_FRAME, MAX_RELAY_FRAME,
};
use futures_util::{stream::FuturesUnordered, StreamExt};
use ipab_host::{ApplicationEvent, AuthorityMessage, AuthorityReceiver, Connection};
use serde_json::{json, Value};
use std::{collections::HashSet, future::Future, io, pin::Pin, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncRead, AsyncWrite, AsyncWriteExt, BufReader},
    sync::mpsc,
    task::JoinSet,
    time::{interval, timeout},
};
use tokio_util::sync::CancellationToken;

const WRITE_TIMEOUT: Duration = Duration::from_secs(10);
const CALLS_PER_CONNECTION: usize = 64;

struct Control<'a> {
    server: &'a Arc<Server>,
    owner: Connection,
    cancel: CancellationToken,
}

impl Drop for Control<'_> {
    fn drop(&mut self) {
        self.cancel.cancel();
        self.server.transfers.close(self.owner);
        self.server.host.close_connection(self.owner);
    }
}

struct Response {
    bytes: Vec<u8>,
    authority: Option<AuthorityReceiver>,
    application: Option<String>,
    unsubscribe: Option<String>,
    close: bool,
    bind: bool,
}

impl Response {
    fn new(
        id: Option<&RequestId>,
        method: Option<Method>,
        result: Result<Output>,
    ) -> io::Result<Self> {
        let mut authority = None;
        let mut application = None;
        let bytes = match result {
            Ok(out) if method.is_some_and(|m| m.result_valid(&out.result)) => {
                let frame = Reply::new(id.expect("response to a call"), &out.result);
                let limit = if matches!(
                    method,
                    Some(
                        Method::List
                            | Method::AppList
                            | Method::RegistryList
                            | Method::ServiceList
                            | Method::InstanceList
                            | Method::Request
                    )
                ) {
                    MAX_RELAY_FRAME
                } else {
                    MAX_FRAME
                };
                match codec::encode(&frame, limit) {
                    Ok(bytes) => {
                        authority = out.authority;
                        if method == Some(Method::Subscribe) && authority.is_none() {
                            application = out.result["subscriptionId"].as_str().map(str::to_owned);
                        }
                        bytes
                    }
                    Err(EncodeError::Limit) => error_frame(id, Domain::Limit.into())?,
                    Err(error) => return Err(io::Error::other(error)),
                }
            }
            Ok(_) => error_frame(id, Domain::Io.into())?,
            Err(fault) => error_frame(id, fault)?,
        };
        Ok(Self {
            bytes,
            authority,
            application,
            unsubscribe: None,
            close: false,
            bind: false,
        })
    }
}

fn error_frame(id: Option<&RequestId>, fault: Fault) -> io::Result<Vec<u8>> {
    codec::encode(&json!({"jsonrpc":"2.0","id":id,"error":fault}), MAX_FRAME)
        .map_err(io::Error::other)
}

impl RpcServer {
    /// Serve one bidirectional NDJSON control connection until EOF or shutdown.
    pub async fn serve_control<T: AsyncRead + AsyncWrite + Unpin + Send>(
        &self,
        stream: T,
    ) -> io::Result<()> {
        let _task = self.enter()?;
        let server = &self.0;
        let owner = server.host.open_connection().map_err(io::Error::other)?;
        let conn = Control {
            server,
            owner,
            cancel: server.stop.child_token(),
        };
        let (read, write) = tokio::io::split(stream);
        let (tx, rx) = mpsc::channel(2);
        let reap = async {
            let mut clock = interval(Duration::from_secs(1));
            loop {
                clock.tick().await;
                server.transfers.reap(owner);
            }
        };
        tokio::select! {
            biased;
            _ = conn.cancel.cancelled() => Ok(()),
            result = conn.receive(BufReader::new(read), tx) => result,
            result = conn.send(write, rx) => result,
            never = reap => never,
        }
    }
}

impl Control<'_> {
    async fn receive(
        &self,
        mut read: BufReader<impl AsyncRead + Unpin>,
        tx: mpsc::Sender<Response>,
    ) -> io::Result<()> {
        let host = &self.server.host;
        let observe = || host.observe_packet(self.owner).map_err(io::Error::other);
        let mut calls = JoinSet::<io::Result<()>>::new();
        let mut bound = false;
        loop {
            let frame = codec::read(&mut read);
            tokio::pin!(frame);
            let frame = loop {
                tokio::select! {
                    biased;
                    result = calls.join_next(), if !calls.is_empty() => {
                        result.expect("nonempty task set").map_err(io::Error::other)??;
                    }
                    result = &mut frame => break result?,
                }
            };
            let packet = match frame {
                Frame::Eof | Frame::Incomplete => return Ok(()),
                Frame::Oversized => {
                    observe()?;
                    if !bound {
                        let mut response = Response::new(None, None, Err(Domain::Limit.into()))?;
                        response.close = true;
                        enqueue(&tx, response).await?;
                        return std::future::pending().await;
                    }
                    return Ok(());
                }
                Frame::Line(line) => codec::decode(&line),
            };
            match packet {
                Packet::Ignore => observe()?,
                Packet::Reply(id, reply) => {
                    observe()?;
                    if bound {
                        match host.complete_instance_request(self.owner, id, reply) {
                            Ok(_)
                            | Err(ipab_host::Error::Forbidden | ipab_host::Error::Uninstalling) => {
                            }
                            Err(error) => return Err(io::Error::other(error)),
                        }
                    }
                }
                Packet::Reject(id, fault) => {
                    observe()?;
                    enqueue(&tx, Response::new(id.as_ref(), None, Err(fault))?).await?;
                }
                Packet::Call { id, method, params } => {
                    let method = match Method::call(&method) {
                        Ok(method) => method,
                        Err(fault) => {
                            observe()?;
                            enqueue(&tx, Response::new(Some(&id), None, Err(fault))?).await?;
                            continue;
                        }
                    };
                    let params = match method.params(params) {
                        Ok(params) => params,
                        Err(fault) => {
                            observe()?;
                            enqueue(&tx, Response::new(Some(&id), Some(method), Err(fault))?)
                                .await?;
                            continue;
                        }
                    };
                    if method == Method::Hello {
                        let result = host
                            .instance_hello(self.owner, wire::text(&params["ticket"]))
                            .map(|hello| {
                                json!({"cursor":hello.cursor,"instance":hello.instance}).into()
                            })
                            .map_err(Fault::from);
                        let bind = result.is_ok();
                        let mut response = Response::new(Some(&id), Some(method), result)?;
                        response.bind = bind;
                        bound |= bind;
                        enqueue(&tx, response).await?;
                        continue;
                    }
                    observe()?;
                    if matches!(method, Method::Subscribe | Method::Unsubscribe) {
                        let unsubscribe = (method == Method::Unsubscribe)
                            .then(|| wire::text(&params["subscriptionId"]).to_owned());
                        let result = self
                            .server
                            .dispatch(self.owner, &self.cancel, &id, method, params)
                            .await;
                        let unsubscribe = result.is_ok().then_some(unsubscribe).flatten();
                        let mut response = Response::new(Some(&id), Some(method), result)?;
                        response.unsubscribe = unsubscribe;
                        enqueue(&tx, response).await?;
                        continue;
                    }
                    if calls.len() >= CALLS_PER_CONNECTION {
                        let fault = if matches!(method, Method::Request | Method::Notify) {
                            Domain::Backpressure
                        } else {
                            Domain::Limit
                        };
                        tx.try_send(Response::new(Some(&id), Some(method), Err(fault.into()))?)
                            .map_err(|_| {
                                io::Error::new(
                                    io::ErrorKind::WouldBlock,
                                    "control writer saturated",
                                )
                            })?;
                        continue;
                    }
                    let owner = self.owner;
                    let server = self.server.clone();
                    let cancel = self.cancel.clone();
                    let tx = tx.clone();
                    calls.spawn(async move {
                        let result = server.dispatch(owner, &cancel, &id, method, params).await;
                        let permit = tx.reserve().await.map_err(|_| {
                            io::Error::new(io::ErrorKind::BrokenPipe, "control writer closed")
                        })?;
                        permit.send(Response::new(Some(&id), Some(method), result)?);
                        Ok(())
                    });
                }
            }
        }
    }

    async fn send(
        &self,
        mut write: impl AsyncWrite + Unpin,
        mut rx: mpsc::Receiver<Response>,
    ) -> io::Result<()> {
        let host = &self.server.host;
        let mut outbound = host.outbound_changes();
        let mut subscriptions = FuturesUnordered::new();
        let mut announced = HashSet::new();
        let mut unannounced = None;
        let mut response = None;
        let mut bound = false;
        loop {
            let next_response = response.take().or_else(|| rx.try_recv().ok());
            if let Some(response) = next_response {
                put(&mut write, &response.bytes).await?;
                if response.close {
                    return Ok(());
                }
                bound |= response.bind;
                if let Some(id) = response.unsubscribe {
                    announced.remove(&id);
                    if unannounced
                        .as_ref()
                        .is_some_and(|event: &ApplicationEvent| event.subscription_id == id)
                    {
                        unannounced = None;
                    }
                }
                if let Some(sub) = response.authority {
                    subscriptions.push(authority(sub));
                }
                if let Some(id) = response.application {
                    announced.insert(id);
                }
            }
            // Poll authority before the best-effort application queue.
            let next = subscriptions.next();
            tokio::pin!(next);
            if let Some((sub, event)) = futures_util::FutureExt::now_or_never(next).flatten() {
                if let Some(event) = event {
                    let frame = authority_frame(&sub, event);
                    put_value(&mut write, &frame, MAX_FRAME).await?;
                    if frame["method"] == Method::Event.name() {
                        subscriptions.push(authority(sub));
                    }
                }
                continue;
            }
            if bound {
                match host.take_instance_outbound(self.owner) {
                    Ok(Some(message)) => {
                        let bytes =
                            codec::encode(&message, MAX_RELAY_FRAME).map_err(io::Error::other)?;
                        if message.is_live() {
                            put(&mut write, &bytes).await?;
                        }
                        continue;
                    }
                    Ok(None)
                    | Err(ipab_host::Error::Forbidden | ipab_host::Error::Uninstalling) => {}
                    Err(error) => return Err(io::Error::other(error)),
                }
            }
            let pending: Option<ApplicationEvent> = match unannounced.take() {
                Some(event) => Some(event),
                None => host
                    .poll_application(self.owner)
                    .map_err(io::Error::other)?,
            };
            if let Some(event) = pending {
                if event.is_live() {
                    if announced.contains(&event.subscription_id) {
                        put_value(
                            &mut write,
                            &notification(Method::Event, json!({"event":event})),
                            MAX_FRAME,
                        )
                        .await?;
                        continue;
                    }
                    unannounced = Some(event);
                }
            }
            tokio::select! {
                biased;
                reply = rx.recv() => {
                    let Some(reply) = reply else { return Ok(()) };
                    response = Some(reply);
                }
                notice = subscriptions.next(), if !subscriptions.is_empty() => {
                    if let Some((sub, Some(event))) = notice {
                        let frame = authority_frame(&sub, event);
                        put_value(&mut write, &frame, MAX_FRAME).await?;
                        if frame["method"] == Method::Event.name() { subscriptions.push(authority(sub)); }
                    }
                }
                result = outbound.changed() => {
                    result.map_err(io::Error::other)?;
                }
            }
        }
    }
}

type AuthorityFuture =
    Pin<Box<dyn Future<Output = (AuthorityReceiver, Option<AuthorityMessage>)> + Send>>;

fn authority(mut sub: AuthorityReceiver) -> AuthorityFuture {
    Box::pin(async move {
        let event = sub.recv().await;
        (sub, event)
    })
}

fn authority_frame(sub: &AuthorityReceiver, event: AuthorityMessage) -> Value {
    let subscription = sub.subscription_id.to_string();
    match event {
        AuthorityMessage::Event { cursor, event } => {
            let mut value = json!(event.as_ref());
            value["kind"] = "authority".into();
            value["subscriptionId"] = subscription.into();
            value["cursor"] = cursor.into();
            notification(Method::Event, json!({"event":value}))
        }
        AuthorityMessage::Resync {
            reason,
            current_cursor,
        } => notification(
            Method::Resync,
            json!({
                "subscriptionId":subscription,"reason":reason,"currentCursor":current_cursor,
            }),
        ),
    }
}

fn notification(method: Method, params: Value) -> Value {
    json!({"jsonrpc":"2.0","method":method.name(),"params":params})
}

async fn enqueue(tx: &mpsc::Sender<Response>, response: Response) -> io::Result<()> {
    tx.send(response)
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "control writer closed"))
}

async fn put_value(
    io: &mut (impl AsyncWrite + Unpin),
    value: &Value,
    limit: usize,
) -> io::Result<()> {
    let bytes = codec::encode(value, limit).map_err(io::Error::other)?;
    put(io, &bytes).await
}

async fn put(io: &mut (impl AsyncWrite + Unpin), bytes: &[u8]) -> io::Result<()> {
    timeout(WRITE_TIMEOUT, async {
        io.write_all(bytes).await?;
        io.flush().await
    })
    .await
    .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "control writer stalled"))?
}
