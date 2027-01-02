use crate::{
    error::{Domain, Fault, Result},
    wire::StreamSpec,
    RpcServer, Server, MAX_CONCURRENT_STREAMS, MAX_STREAM_FRAME,
};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use chrono::{DateTime, SecondsFormat, Utc};
use ipab_core_store::{Captured, CapturedReader};
use ipab_core_types::{ByteRange, NodeDetails, NodeKind};
use ipab_host::{Connection, Host, HostTarget, PreparedTransfer, Uploaded};
use serde_json::{json, Value};
use std::{
    collections::{HashMap, VecDeque},
    io::{self, Read, Write},
    sync::{Arc, Mutex},
    time::{Duration, SystemTime},
};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    sync::{mpsc, watch},
    time::{timeout, Instant},
};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

const MAGIC: &[u8; 5] = b"IPAB\x01";
const TICKET_TTL: Duration = Duration::from_secs(30);
const IDLE: Duration = Duration::from_secs(60);

type Ticket = [u8; 32];
type StreamId = Uuid;

enum Work {
    Upload {
        car: bool,
        declared: Option<u64>,
    },
    File {
        reader: CapturedReader,
        capture: Arc<Captured>,
    },
    Car(Arc<Captured>),
}

enum Completed {
    Upload(PreparedTransfer),
    Download,
}

enum Phase {
    Preparing,
    Issued {
        ticket: Ticket,
        expires: Instant,
        work: Work,
    },
    Active,
    SendingUploadAck,
    Ready {
        value: Completed,
        expires: Instant,
    },
}

struct Transfer {
    phase: Phase,
    cancel: CancellationToken,
    changed: watch::Sender<()>,
}

#[derive(Default)]
struct Owner {
    entries: HashMap<StreamId, Transfer>,
    failures: VecDeque<(StreamId, Instant, Fault)>,
}

#[derive(Default)]
struct Table {
    owners: HashMap<Connection, Owner>,
    tickets: HashMap<Ticket, (Connection, StreamId)>,
}

#[derive(Default)]
pub(crate) struct Transfers(Mutex<Table>);

impl Table {
    fn remove(&mut self, owner: Connection, id: StreamId) -> Option<Transfer> {
        let transfer = self.owners.get_mut(&owner)?.entries.remove(&id)?;
        if let Phase::Issued { ticket, .. } = transfer.phase {
            self.tickets.remove(&ticket);
        }
        transfer.cancel.cancel();
        Some(transfer)
    }
}

impl Transfers {
    fn table(&self) -> std::sync::MutexGuard<'_, Table> {
        self.0.lock().expect("Transfer table")
    }

    pub(crate) fn reap(&self, owner: Connection) {
        let mut table = self.table();
        let now = Instant::now();
        let Some(streams) = table.owners.get_mut(&owner) else {
            return;
        };
        streams.failures.retain(|(_, expires, _)| now < *expires);
        let expired: Vec<_> = streams
            .entries
            .iter()
            .filter_map(|(&id, transfer)| match transfer.phase {
                Phase::Issued { expires, .. } | Phase::Ready { expires, .. } if now >= expires => {
                    Some(id)
                }
                _ => None,
            })
            .collect();
        let removed: Vec<_> = expired
            .into_iter()
            .filter_map(|id| table.remove(owner, id))
            .collect();
        drop(table);
        drop(removed);
    }

    pub(crate) fn close(&self, owner: Connection) {
        let mut table = self.table();
        if let Some(streams) = table.owners.remove(&owner) {
            for transfer in streams.entries.values() {
                if let Phase::Issued { ticket, .. } = transfer.phase {
                    table.tickets.remove(&ticket);
                }
            }
            drop(table);
            for (_, transfer) in streams.entries {
                transfer.cancel.cancel();
            }
        }
    }

    pub(crate) fn abort(&self, owner: Connection, id: StreamId) -> Result<Value> {
        self.reap(owner);
        let removed = self.table().remove(owner, id);
        removed.ok_or(Domain::StreamNotFound)?;
        Ok(json!({}))
    }

    async fn finish(&self, owner: Connection, id: StreamId) -> Result<Completed> {
        loop {
            self.reap(owner);
            let mut changed = {
                let mut table = self.table();
                let streams = table.owners.get_mut(&owner).ok_or(Domain::StreamNotFound)?;
                if let Some(index) = streams
                    .failures
                    .iter()
                    .position(|(failed, _, _)| *failed == id)
                {
                    return Err(streams.failures.remove(index).expect("known index").2);
                }
                let transfer = streams.entries.get(&id).ok_or(Domain::StreamNotFound)?;
                match transfer.phase {
                    Phase::Ready { .. } => {
                        let ready = table.remove(owner, id).expect("known stream");
                        let Phase::Ready { value, .. } = ready.phase else {
                            unreachable!()
                        };
                        return Ok(value);
                    }
                    Phase::SendingUploadAck => transfer.changed.subscribe(),
                    _ => return Err(Domain::StreamIncomplete.into()),
                }
            };
            // Upload completion is published immediately after sending its ACK.
            let _ = changed.changed().await;
        }
    }

    fn claim(&self, ticket: Ticket) -> Option<(Connection, StreamId, Work, CancellationToken)> {
        let mut table = self.table();
        let (owner, id) = table.tickets.remove(&ticket)?;
        let transfer = table.owners.get_mut(&owner)?.entries.get_mut(&id)?;
        let Phase::Issued { expires, work, .. } =
            std::mem::replace(&mut transfer.phase, Phase::Active)
        else {
            return None;
        };
        if Instant::now() >= expires || transfer.cancel.is_cancelled() {
            table.remove(owner, id);
            drop(table);
            return None;
        }
        Some((owner, id, work, transfer.cancel.clone()))
    }

    fn sending_upload_ack(&self, owner: Connection, id: StreamId) -> Result<()> {
        let mut table = self.table();
        let transfer = table
            .owners
            .get_mut(&owner)
            .and_then(|o| o.entries.get_mut(&id))
            .ok_or(Domain::StreamNotFound)?;
        transfer.phase = Phase::SendingUploadAck;
        Ok(())
    }

    fn complete(&self, owner: Connection, id: StreamId, result: Result<Completed>) {
        let mut table = self.table();
        let Some(transfer) = table
            .owners
            .get_mut(&owner)
            .and_then(|o| o.entries.get_mut(&id))
        else {
            return;
        };
        match result {
            Ok(value) => {
                transfer.phase = Phase::Ready {
                    value,
                    expires: Instant::now() + IDLE,
                };
                transfer.changed.send_replace(());
            }
            Err(fault) => {
                table.remove(owner, id);
                let failures = &mut table
                    .owners
                    .get_mut(&owner)
                    .expect("owner present")
                    .failures;
                if failures.len() == MAX_CONCURRENT_STREAMS {
                    failures.pop_front();
                }
                failures.push_back((id, Instant::now() + IDLE, fault));
            }
        }
    }
}

struct Active<'a> {
    transfers: &'a Transfers,
    owner: Connection,
    id: StreamId,
}

impl Drop for Active<'_> {
    fn drop(&mut self) {
        let mut table = self.transfers.table();
        if table
            .owners
            .get(&self.owner)
            .and_then(|o| o.entries.get(&self.id))
            .is_some_and(|stream| {
                matches!(
                    stream.phase,
                    Phase::Active | Phase::SendingUploadAck | Phase::Preparing
                )
            })
        {
            table.remove(self.owner, self.id);
        }
    }
}

impl Server {
    pub(crate) async fn finish_stream(&self, owner: Connection, id: StreamId) -> Result<Value> {
        match self.transfers.finish(owner, id).await? {
            Completed::Upload(prepared) => {
                let host = self.host.clone();
                self.blocking(move || {
                    let stage = host.stage_transfer(prepared)?;
                    let mut receipt = uploaded(&host, stage)?;
                    receipt["direction"] = "upload".into();
                    Ok(receipt)
                })
                .await
            }
            Completed::Download => Ok(json!({"direction":"download","completed":true})),
        }
    }

    pub(crate) async fn open_stream(
        &self,
        owner: Connection,
        cancel: &CancellationToken,
        spec: StreamSpec,
    ) -> Result<Value> {
        self.transfers.reap(owner);
        let id = Uuid::new_v4();
        {
            let mut table = self.transfers.table();
            if cancel.is_cancelled() {
                return Err(Domain::StreamNotFound.into());
            }
            let streams = table.owners.entry(owner).or_default();
            if streams.entries.len() >= MAX_CONCURRENT_STREAMS {
                return Err(Domain::Limit.into());
            }
            streams.entries.insert(
                id,
                Transfer {
                    phase: Phase::Preparing,
                    cancel: cancel.child_token(),
                    changed: watch::channel(()).0,
                },
            );
        }
        let _reservation = Active {
            transfers: &self.transfers,
            owner,
            id,
        };
        let mut ticket = [0; 32];
        getrandom::fill(&mut ticket).map_err(|_| Domain::Io)?;
        let host = self.host.clone();
        let max = self.config.max_stream_bytes;
        let (work, car, length) = match spec {
            StreamSpec::Upload { car, declared } => {
                if declared.is_some_and(|size| size > max) {
                    return Err(Domain::Limit.into());
                }
                (Work::Upload { car, declared }, None, None)
            }
            StreamSpec::File { target, range } => {
                let (work, length) = self
                    .blocking(move || open_file(&host, &target, range, max))
                    .await?;
                (work, Some(false), Some(length))
            }
            StreamSpec::Car { target } => {
                let capture = self.blocking(move || Ok(host.capture(&target)?)).await?;
                (Work::Car(Arc::new(capture)), Some(true), None)
            }
        };
        let expires_at = DateTime::<Utc>::from(SystemTime::now() + TICKET_TTL);
        let mut value = json!({
            "direction": if car.is_some() { "download" } else { "upload" },
            "streamId": id.to_string(),
            "dataEndpoint": self.config.data_endpoint,
            "ticket": URL_SAFE_NO_PAD.encode(ticket),
            "ticketExpiresAt": expires_at.to_rfc3339_opts(SecondsFormat::Millis, true),
            "maxTotalBytes": max,
        });
        if let Some(car) = car {
            value["car"] = car.into();
        }
        if let Some(length) = length {
            value["totalSizeBytes"] = length.into();
        }
        let mut table = self.transfers.table();
        if table.tickets.contains_key(&ticket) {
            return Err(Domain::Io.into());
        }
        let stream = table
            .owners
            .get_mut(&owner)
            .and_then(|o| o.entries.get_mut(&id))
            .filter(|stream| !stream.cancel.is_cancelled())
            .ok_or(Domain::StreamNotFound)?;
        stream.phase = Phase::Issued {
            ticket,
            expires: Instant::now() + TICKET_TTL,
            work,
        };
        table.tickets.insert(ticket, (owner, id));
        Ok(value)
    }
}

fn open_file(
    host: &Host,
    target: &HostTarget,
    range: Option<ByteRange>,
    max: u64,
) -> Result<(Work, u64)> {
    let capture = host.capture(target)?;
    let NodeDetails::File { size_bytes } = capture.inspect()?.details else {
        return Err(Fault::PARAMS);
    };
    if matches!(range, Some(ByteRange::Inclusive { end_inclusive, .. }) if end_inclusive >= size_bytes)
        || matches!(range, Some(ByteRange::From { start }) if start >= size_bytes)
    {
        return Err(Domain::InvalidRange.into());
    }
    let reader = capture.open_file_reader(range)?;
    let length = reader.metadata().length;
    if length > max {
        return Err(Domain::Limit.into());
    }
    Ok((
        Work::File {
            reader,
            capture: Arc::new(capture),
        },
        length,
    ))
}

impl RpcServer {
    /// Serve one data connection. Invalid handshakes close without a reply.
    pub async fn serve_data<T: AsyncRead + AsyncWrite + Unpin + Send>(
        &self,
        mut io: T,
    ) -> io::Result<()> {
        let _task = self.enter()?;
        let server = &self.0;
        let mut header = [0; 37];
        let valid = tokio::select! {
            biased;
            _ = server.stop.cancelled() => return Ok(()),
            result = timeout(TICKET_TTL, io.read_exact(&mut header)) => matches!(result, Ok(Ok(_))),
        };
        if !valid || &header[..5] != MAGIC {
            return Ok(());
        }
        let ticket = header[5..].try_into().expect("32 byte ticket");
        let Some((owner, id, work, cancel)) = server.transfers.claim(ticket) else {
            return Ok(());
        };
        let active = Active {
            transfers: &server.transfers,
            owner,
            id,
        };
        let result = tokio::select! {
            biased;
            _ = server.stop.cancelled() => return Ok(()),
            _ = cancel.cancelled() => return Ok(()),
            result = active.run(server, &mut io, work) => result,
        };
        server.transfers.complete(owner, id, result);
        Ok(())
    }
}

impl Active<'_> {
    async fn run(
        &self,
        server: &Server,
        io: &mut (impl AsyncRead + AsyncWrite + Unpin),
        work: Work,
    ) -> Result<Completed> {
        send(io, &[0]).await?;
        let max = server.config.max_stream_bytes;
        match work {
            Work::Upload { car, declared } => {
                let (tx, rx) = mpsc::channel(1);
                let host = server.host.clone();
                let save = server.blocking(move || {
                    let reader = UploadReader {
                        rx,
                        current: io::Cursor::new(Vec::new()),
                        ended: false,
                    };
                    Ok(host.prepare_transfer(reader, car)?)
                });
                let prepared = {
                    let acquire = receive_upload(io, tx, max, declared);
                    tokio::pin!(acquire, save);
                    tokio::select! {
                        biased;
                        result = &mut acquire => {
                            result?;
                            idle(&mut save).await??
                        }
                        result = &mut save => {
                            let receipt = result?;
                            acquire.await?;
                            receipt
                        }
                    }
                };
                self.transfers.sending_upload_ack(self.owner, self.id)?;
                send(io, &[0]).await?;
                Ok(Completed::Upload(prepared))
            }
            download => {
                let _pin = match &download {
                    Work::File { capture, .. } | Work::Car(capture) => capture.clone(),
                    Work::Upload { .. } => unreachable!(),
                };
                let (tx, mut rx) = mpsc::channel(1);
                let produce = server.blocking(move || {
                    let mut writer = DownloadWriter {
                        tx,
                        total: 0,
                        max,
                        exceeded: false,
                    };
                    let result = match download {
                        Work::File { mut reader, .. } => io::copy(&mut reader, &mut writer)
                            .map(|_| ())
                            .map_err(|_| Domain::StreamIncomplete.into()),
                        Work::Car(capture) => capture
                            .export_car(&mut writer)
                            .map(|_| ())
                            .map_err(Fault::from),
                        Work::Upload { .. } => unreachable!(),
                    };
                    if writer.exceeded {
                        Err(Domain::Limit.into())
                    } else {
                        result
                    }
                });
                let send_frames = async {
                    while let Some(bytes) = idle(rx.recv()).await? {
                        send(io, &(bytes.len() as u32).to_be_bytes()).await?;
                        send(io, &bytes).await?;
                    }
                    Ok(())
                };
                tokio::try_join!(send_frames, produce)?;
                send(io, &[0; 4]).await?;
                let mut ack = [0; 1];
                receive(io, &mut ack).await?;
                if ack != [0] {
                    return Err(Domain::StreamIncomplete.into());
                }
                Ok(Completed::Download)
            }
        }
    }
}

pub(crate) fn uploaded(host: &Host, receipt: Uploaded) -> Result<Value> {
    let kind = host
        .capture(&HostTarget::cid(receipt.cid.clone()))?
        .inspect()?
        .details
        .kind();
    Ok(json!({
        "cid":receipt.cid.as_str(), "kind":kind_name(kind), "sizeBytes":receipt.size_bytes,
        "stagingExpiresAt":receipt.staging_expires_at.as_str(),
    }))
}

pub(crate) fn kind_name(kind: NodeKind) -> &'static str {
    match kind {
        NodeKind::File => "file",
        NodeKind::Directory => "directory",
        NodeKind::Bundle => "bundle",
    }
}

async fn idle<T>(work: impl std::future::Future<Output = T>) -> Result<T> {
    timeout(IDLE, work)
        .await
        .map_err(|_| Domain::StreamIncomplete.into())
}

async fn receive(io: &mut (impl AsyncRead + Unpin), mut bytes: &mut [u8]) -> Result<()> {
    while !bytes.is_empty() {
        let n = idle(io.read(bytes))
            .await?
            .map_err(|_| Domain::StreamIncomplete)?;
        if n == 0 {
            return Err(Domain::StreamIncomplete.into());
        }
        bytes = &mut bytes[n..];
    }
    Ok(())
}

async fn send(io: &mut (impl AsyncWrite + Unpin), mut bytes: &[u8]) -> Result<()> {
    while !bytes.is_empty() {
        let n = idle(io.write(bytes))
            .await?
            .map_err(|_| Domain::StreamIncomplete)?;
        if n == 0 {
            return Err(Domain::StreamIncomplete.into());
        }
        bytes = &bytes[n..];
    }
    idle(io.flush())
        .await?
        .map_err(|_| Domain::StreamIncomplete.into())
}

enum Chunk {
    Data(Vec<u8>),
    End,
}

async fn receive_upload(
    io: &mut (impl AsyncRead + Unpin),
    tx: mpsc::Sender<Chunk>,
    max: u64,
    declared: Option<u64>,
) -> Result<()> {
    let mut total = 0_u64;
    loop {
        let mut prefix = [0; 4];
        receive(io, &mut prefix).await?;
        let size = u32::from_be_bytes(prefix) as usize;
        if size == 0 {
            if declared.is_some_and(|bytes| total != bytes) {
                return Err(Domain::StreamIncomplete.into());
            }
            idle(tx.send(Chunk::End))
                .await?
                .map_err(|_| Domain::StreamIncomplete)?;
            return Ok(());
        }
        if size > MAX_STREAM_FRAME {
            return Err(Domain::Limit.into());
        }
        total = stream_total(total, size, max).ok_or(Domain::Limit)?;
        if declared.is_some_and(|bytes| total > bytes) {
            return Err(Domain::StreamIncomplete.into());
        }
        let slot = idle(tx.reserve())
            .await?
            .map_err(|_| Domain::StreamIncomplete)?;
        let mut data = vec![0; size];
        receive(io, &mut data).await?;
        slot.send(Chunk::Data(data));
    }
}

fn stream_total(total: u64, chunk: usize, max: u64) -> Option<u64> {
    total
        .checked_add(chunk as u64)
        .filter(|&bytes| bytes <= max)
}

struct UploadReader {
    rx: mpsc::Receiver<Chunk>,
    current: io::Cursor<Vec<u8>>,
    ended: bool,
}

impl Read for UploadReader {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if self.ended || buf.is_empty() {
            return Ok(0);
        }
        loop {
            let read = Read::read(&mut self.current, buf)?;
            if read != 0 {
                return Ok(read);
            }
            match self.rx.blocking_recv() {
                Some(Chunk::Data(bytes)) => self.current = io::Cursor::new(bytes),
                Some(Chunk::End) => {
                    self.ended = true;
                    return Ok(0);
                }
                None => {
                    return Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "data stream cancelled",
                    ))
                }
            }
        }
    }
}

struct DownloadWriter {
    tx: mpsc::Sender<Vec<u8>>,
    total: u64,
    max: u64,
    exceeded: bool,
}

impl Write for DownloadWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let count = buf.len().min(MAX_STREAM_FRAME);
        let total = stream_total(self.total, count, self.max).ok_or_else(|| {
            self.exceeded = true;
            io::Error::other("stream limit")
        })?;
        if count != 0 {
            self.tx
                .blocking_send(buf[..count].to_vec())
                .map_err(|_| io::ErrorKind::BrokenPipe)?;
        }
        self.total = total;
        Ok(count)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::ReadBuf;

    #[tokio::test]
    async fn upload_stops_reading_before_unreserved_payload_and_resumes() {
        use std::{
            pin::Pin,
            task::{Context, Poll},
        };

        struct Input<'a> {
            bytes: &'a [u8],
            read: &'a std::cell::Cell<usize>,
        }
        impl AsyncRead for Input<'_> {
            fn poll_read(
                mut self: Pin<&mut Self>,
                _: &mut Context<'_>,
                out: &mut ReadBuf<'_>,
            ) -> Poll<io::Result<()>> {
                let size = out.remaining().min(self.bytes.len());
                out.put_slice(&self.bytes[..size]);
                self.bytes = &self.bytes[size..];
                self.read.set(self.read.get() + size);
                Poll::Ready(Ok(()))
            }
        }

        let read = std::cell::Cell::new(0);
        let mut input = Input {
            bytes: b"\0\0\0\x03abc\0\0\0\x03def\0\0\0\0",
            read: &read,
        };
        let (tx, rx) = mpsc::channel(1);
        let receive = receive_upload(&mut input, tx, 6, Some(6));
        tokio::pin!(receive);
        assert!(futures_util::poll!(&mut receive).is_pending());
        assert_eq!(read.get(), 11, "only the first payload and next header fit");
        let consume = tokio::task::spawn_blocking(move || {
            let mut reader = UploadReader {
                rx,
                current: io::Cursor::new(Vec::new()),
                ended: false,
            };
            let mut bytes = Vec::new();
            reader.read_to_end(&mut bytes).unwrap();
            bytes
        });
        receive.await.unwrap();
        assert_eq!(read.get(), 18);
        assert_eq!(consume.await.unwrap(), b"abcdef");
    }

    #[tokio::test]
    async fn download_production_waits_for_one_slot_and_counts_past_u32() {
        let (tx, mut rx) = mpsc::channel(1);
        let (produced, mut count) = mpsc::unbounded_channel();
        let (attempt, blocked) = tokio::sync::oneshot::channel();
        let max = u32::MAX as u64 + 2;
        let worker = tokio::task::spawn_blocking(move || {
            let mut writer = DownloadWriter {
                tx,
                total: u32::MAX.into(),
                max,
                exceeded: false,
            };
            writer.write_all(b"a").unwrap();
            produced.send(writer.total).unwrap();
            attempt.send(()).unwrap();
            writer.write_all(b"b").unwrap();
            produced.send(writer.total).unwrap();
            assert!(writer.write_all(b"c").is_err());
            assert!(writer.exceeded);
        });
        assert_eq!(count.recv().await, Some(max - 1));
        blocked.await.unwrap();
        assert!(timeout(Duration::from_millis(20), count.recv())
            .await
            .is_err());
        assert_eq!(rx.recv().await.unwrap(), b"a");
        assert_eq!(count.recv().await, Some(max));
        assert_eq!(rx.recv().await.unwrap(), b"b");
        worker.await.unwrap();
        assert_eq!(rx.recv().await, None);
        assert_eq!(stream_total(u64::MAX, 1, u64::MAX), None);
    }
}
