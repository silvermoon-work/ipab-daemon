use crate::{
    process::{flush_input, revoke_input, Input, Output, Pipes},
    slot::Slot,
    StdioConfig, StreamMode,
};
use std::{
    io,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll, Waker},
};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

struct Port<T> {
    end: Option<T>,
    closed: bool,
    authorized: bool,
    waiter: Option<Waker>,
}

impl<T> Port<T> {
    fn new(mode: StreamMode) -> Self {
        Self {
            end: None,
            closed: mode == StreamMode::Null,
            authorized: false,
            waiter: None,
        }
    }

    fn attach(&mut self, end: Option<T>) {
        if !self.closed {
            self.end = end;
        }
    }

    fn authorize(&mut self, wakes: &mut Wakes) {
        if !self.closed && !self.authorized {
            debug_assert!(self.end.is_some());
            self.authorized = true;
            wakes.push(self.waiter.take());
        }
    }

    fn close(&mut self, wakes: &mut Wakes) {
        self.closed = true;
        self.authorized = false;
        drop(self.end.take());
        wakes.push(self.waiter.take());
    }

    fn poll<R>(
        &mut self,
        cx: &mut Context<'_>,
        closed: impl FnOnce() -> io::Result<R>,
        poll: impl FnOnce(&mut T, &mut Context<'_>) -> Poll<io::Result<R>>,
    ) -> Poll<io::Result<R>> {
        if self.closed {
            return Poll::Ready(closed());
        }
        let result = if self.authorized {
            poll(
                self.end.as_mut().expect("authorized port has an OS end"),
                cx,
            )
        } else {
            Poll::Pending
        };
        if result.is_pending()
            && self
                .waiter
                .as_ref()
                .is_none_or(|w| !w.will_wake(cx.waker()))
        {
            self.waiter = Some(cx.waker().clone());
        }
        result
    }
}

#[derive(Default)]
pub(crate) struct Wakes(Vec<Waker>);

impl Wakes {
    fn push(&mut self, waker: Option<Waker>) {
        self.0.extend(waker);
    }

    pub(crate) fn wake(self) {
        for waker in self.0 {
            waker.wake();
        }
    }
}

#[derive(Clone, Copy)]
enum Stream {
    Stdin,
    Stdout,
    Stderr,
}

pub(crate) struct Ports {
    stdin: Port<Input>,
    stdout: Port<Output>,
    stderr: Port<Output>,
}

impl Ports {
    pub(crate) fn new(config: StdioConfig) -> Self {
        Self {
            stdin: Port::new(config.stdin),
            stdout: Port::new(config.stdout),
            stderr: Port::new(config.stderr),
        }
    }

    pub(crate) fn attach(&mut self, pipes: Pipes) {
        self.stdin.attach(pipes.stdin);
        self.stdout.attach(pipes.stdout);
        self.stderr.attach(pipes.stderr);
    }

    pub(crate) fn authorize_all(&mut self, wakes: &mut Wakes) {
        self.stdin.authorize(wakes);
        self.authorize_outputs(wakes);
    }

    pub(crate) fn authorize_outputs(&mut self, wakes: &mut Wakes) {
        self.stdout.authorize(wakes);
        self.stderr.authorize(wakes);
    }

    pub(crate) fn pause_outputs(&mut self) {
        self.stdout.authorized = false;
        self.stderr.authorized = false;
    }

    pub(crate) fn close_input(&mut self, wakes: &mut Wakes) {
        if let Some(input) = &self.stdin.end {
            revoke_input(input);
        }
        self.stdin.close(wakes);
    }

    pub(crate) fn close_all(&mut self, wakes: &mut Wakes) {
        self.close_input(wakes);
        self.stdout.close(wakes);
        self.stderr.close(wakes);
    }

    pub(crate) fn outputs_closed(&self) -> bool {
        self.stdout.closed && self.stderr.closed
    }

    #[cfg(test)]
    pub(crate) fn os_ends(&self) -> usize {
        [
            self.stdin.end.is_some(),
            self.stdout.end.is_some(),
            self.stderr.end.is_some(),
        ]
        .into_iter()
        .filter(|present| *present)
        .count()
    }

    fn close(&mut self, stream: Stream, wakes: &mut Wakes) {
        match stream {
            Stream::Stdin => self.close_input(wakes),
            Stream::Stdout => self.stdout.close(wakes),
            Stream::Stderr => self.stderr.close(wakes),
        }
    }
}

struct Endpoint {
    slot: Arc<Slot>,
    stream: Stream,
}

impl Endpoint {
    fn close(&self) {
        self.slot
            .with(|state, wakes| state.ports.close(self.stream, wakes));
        self.slot.changed.notify_one();
    }

    fn read(&self, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        if buf.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        let (result, closed) = self.slot.with(|state, wakes| {
            state.expire(wakes);
            let port = match self.stream {
                Stream::Stdout => &mut state.ports.stdout,
                Stream::Stderr => &mut state.ports.stderr,
                Stream::Stdin => unreachable!("stdin is write-only"),
            };
            let before = buf.filled().len();
            let result = port.poll(cx, || Ok(()), |pipe, cx| Pin::new(pipe).poll_read(cx, buf));
            if matches!(result, Poll::Ready(Ok(()))) && buf.filled().len() == before
                || matches!(&result, Poll::Ready(Err(e)) if e.kind() == io::ErrorKind::BrokenPipe)
            {
                let already_closed = port.closed;
                port.close(wakes);
                (Poll::Ready(Ok(())), !already_closed)
            } else {
                (result, false)
            }
        });
        if closed {
            self.slot.changed.notify_one();
        }
        result
    }

    fn write<R>(
        &self,
        cx: &mut Context<'_>,
        poll: impl FnOnce(Pin<&mut Input>, &mut Context<'_>) -> Poll<io::Result<R>>,
    ) -> Poll<io::Result<R>> {
        self.slot.with(|state, wakes| {
            state.expire(wakes);
            state.ports.stdin.poll(
                cx,
                || Err(io::ErrorKind::BrokenPipe.into()),
                |pipe, cx| poll(Pin::new(pipe), cx),
            )
        })
    }
}

impl Drop for Endpoint {
    fn drop(&mut self) {
        self.close();
    }
}

/// Write-only, revocable connection to the instance's standard input.
pub struct InstanceStdin(Endpoint);
/// Read-only, revocable connection to the instance's standard output.
pub struct InstanceStdout(Endpoint);
/// Read-only, revocable connection to the instance's standard error.
pub struct InstanceStderr(Endpoint);

pub struct InstanceIo {
    pub stdin: Option<InstanceStdin>,
    pub stdout: Option<InstanceStdout>,
    pub stderr: Option<InstanceStderr>,
}

impl InstanceIo {
    pub(crate) fn new(slot: &Arc<Slot>, config: StdioConfig) -> Self {
        let endpoint = |mode, stream| {
            (mode == StreamMode::Piped).then(|| Endpoint {
                slot: slot.clone(),
                stream,
            })
        };
        Self {
            stdin: endpoint(config.stdin, Stream::Stdin).map(InstanceStdin),
            stdout: endpoint(config.stdout, Stream::Stdout).map(InstanceStdout),
            stderr: endpoint(config.stderr, Stream::Stderr).map(InstanceStderr),
        }
    }
}

impl AsyncWrite for InstanceStdin {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        #[cfg(windows)]
        let bytes = &bytes[..bytes.len().min(8192)];
        self.0.write(cx, |p, cx| p.poll_write(cx, bytes))
    }
    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.0.write(cx, flush_input)
    }
    fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.0.close();
        Poll::Ready(Ok(()))
    }
}

impl AsyncRead for InstanceStdout {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        self.0.read(cx, buf)
    }
}

impl AsyncRead for InstanceStderr {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        self.0.read(cx, buf)
    }
}
