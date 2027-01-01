use ipab_core_instance::*;
use ipab_core_types::{
    BundleRelativePath, Cid, ExitReason, InstanceId, InstanceState, Manifest, StartupError,
};
use std::{
    collections::HashSet,
    ffi::OsString,
    fs,
    future::{poll_fn, Future},
    io::{self, Read, Write},
    path::{Path, PathBuf},
    pin::Pin,
    process::{Command, Stdio},
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    task::{Context, Poll, Wake, Waker},
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    sync::{mpsc, oneshot},
};

const PIPES: StdioConfig = StdioConfig {
    stdin: StreamMode::Piped,
    stdout: StreamMode::Piped,
    stderr: StreamMode::Piped,
};
const NULL: StdioConfig = StdioConfig {
    stdin: StreamMode::Null,
    stdout: StreamMode::Null,
    stderr: StreamMode::Null,
};
const OUT: &[u8] = b"standard output\0\xff";
const ERR: &[u8] = b"standard error\0\xfe";

fn fixture(mode: &str, args: Vec<OsString>) {
    match mode {
        "echo" => {
            io::copy(&mut io::stdin().lock(), &mut io::stdout().lock()).unwrap();
        }
        "wait-eof" => {
            assert_eq!(
                io::copy(&mut io::stdin().lock(), &mut io::sink()).unwrap(),
                0
            );
            io::stderr().write_all(ERR).unwrap();
        }
        "abandoned-output" => {
            assert_eq!(
                io::copy(&mut io::stdin().lock(), &mut io::sink()).unwrap(),
                0
            );
            let check = |mut output: Box<dyn Write>| {
                let error = output.write_all(&[0; 128 * 1024]).unwrap_err();
                assert_eq!(error.kind(), io::ErrorKind::BrokenPipe);
            };
            if args[0] == "stdout" {
                check(Box::new(io::stdout().lock()));
                io::stderr().write_all(ERR).unwrap();
            } else {
                check(Box::new(io::stderr().lock()));
                io::stdout().write_all(OUT).unwrap();
            }
        }
        "gated-dual-output" | "short-dual-output" | "descendant" => {
            if mode == "gated-dual-output" {
                io::stdin().read_exact(&mut [0]).unwrap();
            }
            if mode == "descendant" {
                let mut holder = Command::new(std::env::current_exe().unwrap())
                    .args(["--fixture", "holder"])
                    .stdin(Stdio::null())
                    .spawn()
                    .unwrap();
                // The live descendant has inherited both output handles at creation.
                assert!(holder.try_wait().unwrap().is_none());
                io::stderr().write_all(&holder.id().to_le_bytes()).unwrap();
                io::stdin().read_exact(&mut [0]).unwrap();
            }
            io::stdout().write_all(OUT).unwrap();
            io::stderr().write_all(ERR).unwrap();
        }
        "holder" => loop {
            std::thread::park();
        },
        "flood" => {
            ignore_term();
            io::stderr().write_all(b"!").unwrap();
            let mut out = io::stdout().lock();
            loop {
                if out.write_all(&[0; 8192]).is_err() {
                    std::thread::park();
                }
            }
        }
        "ignore-sigterm" => {
            ignore_term();
            io::stderr().write_all(b"!").unwrap();
            loop {
                std::thread::park();
            }
        }
        "ready-ignore" => {
            ignore_term();
            drop(fs::File::create(&args[0]).unwrap());
            loop {
                std::thread::park();
            }
        }
        "graceful" => {
            #[cfg(unix)]
            {
                extern "C" fn exit(_: libc::c_int) {
                    // SAFETY: _exit is async-signal-safe and uses no borrowed state.
                    unsafe { libc::_exit(42) }
                }
                // SAFETY: the handler has the expected ABI and is async-signal-safe.
                unsafe {
                    assert_ne!(
                        libc::signal(libc::SIGTERM, exit as libc::sighandler_t),
                        libc::SIG_ERR
                    );
                }
            }
            io::stderr().write_all(b"!").unwrap();
            io::stdin().read_exact(&mut [0]).unwrap();
        }
        "env-cwd" => {
            let cwd = std::env::current_dir().unwrap();
            assert_eq!(
                cwd.canonicalize().unwrap(),
                Path::new(&args[0]).canonicalize().unwrap()
            );
            assert_eq!(&args[1..], &["space and \"quotes\"\\", "", "tail\\\\"]);
            for (key, _) in std::env::vars() {
                assert!(
                    matches!(
                        key.to_ascii_uppercase().as_str(),
                        "LANG" | "SYSTEMROOT" | "COMSPEC" | "CONTROLLED"
                    ),
                    "{key}"
                );
            }
            assert_eq!(std::env::var("CONTROLLED").unwrap(), "literal value");
            assert_eq!(
                fs::write("entry", b"change").unwrap_err().kind(),
                io::ErrorKind::PermissionDenied
            );
            assert_eq!(
                fs::write("new", b"change").unwrap_err().kind(),
                io::ErrorKind::PermissionDenied
            );
            assert_eq!(fs::read("entry").unwrap(), b"seed");
        }
        _ => panic!("unknown fixture {mode}"),
    }
}

fn ignore_term() {
    #[cfg(unix)]
    // SAFETY: SIG_IGN is a valid disposition in this disposable fixture process.
    unsafe {
        assert_ne!(libc::signal(libc::SIGTERM, libc::SIG_IGN), libc::SIG_ERR);
    }
}

static NEXT_ROOT: AtomicUsize = AtomicUsize::new(0);
struct Root(PathBuf);
impl Root {
    fn new() -> Self {
        loop {
            let n = NEXT_ROOT.fetch_add(1, Ordering::Relaxed);
            let path = std::env::temp_dir().join(format!("ipab-test-{}-{n}", std::process::id()));
            match fs::create_dir(&path) {
                Ok(()) => return Self(path.canonicalize().unwrap()),
                Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {}
                Err(e) => panic!("test root: {e}"),
            }
        }
    }
    fn empty(&self) -> bool {
        fs::read_dir(&self.0).unwrap().next().is_none()
    }
}
impl Drop for Root {
    fn drop(&mut self) {
        if let Err(error) = fs::remove_dir(&self.0) {
            eprintln!("test workspace not empty: {}: {error}", self.0.display());
        }
    }
}

fn bounded() -> Duration {
    Duration::from_secs(5)
}
fn config(root: &Root) -> InstanceConfig {
    InstanceConfig {
        workspace_root: root.0.clone(),
        max_active_instances: 128,
        materialization: MaterializationLimits {
            max_bundle_total_bytes: 128,
            max_bundle_file_bytes: 64,
            max_bundle_entries: 16,
            max_bundle_depth: 4,
            max_concurrent_materializations: 4,
        },
        timeouts: InstanceTimeouts {
            prepare_timeout: bounded(),
            launch_timeout: bounded(),
            io_drain_timeout: Duration::from_millis(250),
        },
    }
}
fn id(n: u32) -> InstanceId {
    InstanceId::parse(&format!("00000000-0000-4000-8000-{n:012x}")).unwrap()
}
fn spec(stdio: StdioConfig) -> StartSpec {
    StartSpec {
        app_cid: Cid::parse("bafkreihdwdcefgh4dqkjv67uzcmw7ojee6xedzdetojuzjevtenxquvyku").unwrap(),
        app_args: Vec::new(),
        stdio,
    }
}
fn path(p: &str) -> BundleRelativePath {
    BundleRelativePath::parse(p).unwrap()
}
fn file(p: &str, len: u64, data: impl Read + Send + 'static) -> Result<BundleEntry, InstanceError> {
    Ok(BundleEntry {
        relative_path: path(p),
        kind: BundleEntryKind::File {
            declared_size_bytes: len,
            reader: Box::new(data),
        },
    })
}
fn bundle(
    entries: impl Iterator<Item = Result<BundleEntry, InstanceError>> + Send + 'static,
    guard: ClosureGuard,
) -> PreparedBundle {
    PreparedBundle {
        manifest: Manifest {
            entry: path("entry"),
            r#type: path("type"),
            title: None,
            description: None,
            preview: None,
        },
        entries: Box::new(entries),
        closure_guard: guard,
    }
}
fn seed() -> PreparedBundle {
    bundle(
        std::iter::once(file("entry", 4, &b"seed"[..])),
        Box::new(()),
    )
}

type Preparation = BoxFuture<'static, Result<PreparedBundle, InstanceError>>;
type Scenario = fn() -> BoxFuture<'static, ()>;
struct Source(Box<dyn Fn(CancellationToken) -> Preparation + Send + Sync>);
impl BundleSource for Source {
    fn prepare_bundle<'a>(
        &'a self,
        _: &'a Cid,
        token: &'a CancellationToken,
    ) -> BoxFuture<'a, Result<PreparedBundle, InstanceError>> {
        self.0(token.clone())
    }
}
fn source(f: impl Fn(CancellationToken) -> Preparation + Send + Sync + 'static) -> Arc<Source> {
    Arc::new(Source(Box::new(f)))
}
fn ordinary() -> Arc<Source> {
    source(|_| Box::pin(async { Ok(seed()) }))
}
type Launch = BoxFuture<'static, Result<SpawnReceipt, LaunchError>>;
struct Adapter(Box<dyn Fn(LaunchContext, ProcessSpawner) -> Launch + Send + Sync>);
impl RuntimeAdapter for Adapter {
    fn launch<'a>(
        &'a self,
        ctx: LaunchContext,
        spawner: ProcessSpawner,
    ) -> BoxFuture<'a, Result<SpawnReceipt, LaunchError>> {
        self.0(ctx, spawner)
    }
}
fn adapter(
    f: impl Fn(LaunchContext, ProcessSpawner) -> Launch + Send + Sync + 'static,
) -> Arc<Adapter> {
    Arc::new(Adapter(Box::new(f)))
}
fn command(mode: &str) -> CommandSpec {
    CommandSpec {
        program: std::env::current_exe().unwrap(),
        args: vec!["--fixture".into(), mode.into()],
        extra_env: Default::default(),
    }
}
fn spawn(spawner: ProcessSpawner, spec: CommandSpec) -> Result<SpawnReceipt, LaunchError> {
    spawner.spawn(spec).map_err(|e| match e {
        InstanceError::Startup(StartupError::SpawnFailed(s)) => LaunchError::SpawnFailed(s),
        InstanceError::Cancelled => LaunchError::Cancelled,
        other => panic!("unexpected spawn error: {other}"),
    })
}
fn native(mode: &'static str) -> Arc<Adapter> {
    adapter(move |_, spawner| Box::pin(async move { spawn(spawner, command(mode)) }))
}

#[derive(Debug, PartialEq, Eq)]
enum Event {
    State(InstanceId, InstanceState),
    Exit(InstanceId, ExitReason),
}
struct Events(mpsc::UnboundedSender<Event>);
impl InstanceEventSink for Events {
    fn on_state_changed(&self, info: &InstanceInfo) {
        let _ = self.0.send(Event::State(info.instance_id, info.state));
    }
    fn on_exit(&self, id: InstanceId, reason: ExitReason) {
        let _ = self.0.send(Event::Exit(id, reason));
    }
}
type Receiver = mpsc::UnboundedReceiver<Event>;
fn manager(
    cfg: InstanceConfig,
    source: Arc<Source>,
    adapter: Arc<Adapter>,
) -> (InstanceManager, Receiver) {
    let (tx, rx) = mpsc::unbounded_channel();
    (
        InstanceManager::new(cfg, source, adapter, Arc::new(Events(tx))).unwrap(),
        rx,
    )
}
async fn next(rx: &mut Receiver) -> Event {
    rx.recv().await.expect("event stream open")
}
async fn starting(rx: &mut Receiver, id: InstanceId) {
    assert_eq!(next(rx).await, Event::State(id, InstanceState::Starting));
}
async fn running(rx: &mut Receiver, id: InstanceId) {
    assert_eq!(next(rx).await, Event::State(id, InstanceState::Running));
}
async fn exit(rx: &mut Receiver, id: InstanceId) -> ExitReason {
    match next(rx).await {
        Event::Exit(found, reason) => {
            assert_eq!(found, id);
            reason
        }
        other => panic!("exit expected, got {other:?}"),
    }
}
async fn gone(manager: &InstanceManager, id: InstanceId) {
    while manager.inspect(id).is_ok() {
        tokio::task::yield_now().await;
    }
    assert!(matches!(
        manager.inspect(id),
        Err(InstanceError::NotFound(_))
    ));
}
async fn no_io(io: &mut InstanceIo) {
    assert_eq!(
        io.stdin
            .as_mut()
            .unwrap()
            .write(b"!")
            .await
            .unwrap_err()
            .kind(),
        io::ErrorKind::BrokenPipe
    );
    assert_eq!(io.stdout.as_mut().unwrap().read(&mut [0]).await.unwrap(), 0);
    assert_eq!(io.stderr.as_mut().unwrap().read(&mut [0]).await.unwrap(), 0);
}
async fn dual(io: &mut InstanceIo, expected: &[u8]) {
    let mut out = Vec::new();
    let mut err = Vec::new();
    let (a, b) = tokio::join!(
        io.stdout.as_mut().unwrap().read_to_end(&mut out),
        io.stderr.as_mut().unwrap().read_to_end(&mut err),
    );
    a.unwrap();
    b.unwrap();
    assert_eq!(out, expected);
    assert_eq!(err, ERR);
}

async fn admission() {
    let root = Root::new();
    let (tx, _) = mpsc::unbounded_channel();
    let invalid: &[fn(&mut InstanceConfig)] = &[
        |c| c.max_active_instances = 0,
        |c| c.materialization.max_bundle_total_bytes = 0,
        |c| c.materialization.max_bundle_file_bytes = 0,
        |c| c.materialization.max_bundle_file_bytes = 129,
        |c| c.materialization.max_bundle_entries = 0,
        |c| c.materialization.max_bundle_depth = 0,
        |c| c.materialization.max_concurrent_materializations = 0,
        |c| c.materialization.max_concurrent_materializations = usize::MAX,
        |c| c.timeouts.launch_timeout = Duration::MAX,
        |c| c.timeouts.prepare_timeout = Duration::ZERO,
        |c| c.timeouts.io_drain_timeout = Duration::ZERO,
        |c| c.workspace_root.push("missing"),
    ];
    for change in invalid {
        let mut cfg = config(&root);
        change(&mut cfg);
        assert!(matches!(
            InstanceManager::new(
                cfg,
                ordinary(),
                native("echo"),
                Arc::new(Events(tx.clone()))
            ),
            Err(InstanceError::InvalidConfig(_))
        ));
    }
    let mut cfg = config(&root);
    cfg.max_active_instances = 1;
    let (enter_tx, mut entered) = mpsc::unbounded_channel();
    let source = source(move |_| {
        enter_tx.send(()).unwrap();
        Box::pin(std::future::pending())
    });
    let (a, mut ae) = manager(cfg.clone(), source.clone(), native("echo"));
    let (b, mut be) = manager(cfg, source, native("echo"));
    let id_a = id(1);
    let id_b = id(2);
    let mut invalid = spec(NULL);
    invalid.app_args = vec!["\0".into()];
    assert!(matches!(
        a.start(id_a, invalid.clone()),
        Err(InstanceError::InvalidAppArgs(_))
    ));
    a.start(id_a, spec(NULL)).unwrap();
    b.start(id_a, spec(NULL)).unwrap();
    entered.recv().await.unwrap();
    entered.recv().await.unwrap();
    assert!(matches!(
        a.start(id_a, invalid.clone()),
        Err(InstanceError::DuplicateInstanceId(_))
    ));
    assert!(matches!(
        a.start(id_b, invalid.clone()),
        Err(InstanceError::InstanceLimitExceeded { .. })
    ));
    assert_eq!(a.list(), [a.inspect(id_a).unwrap()]);
    assert_eq!(a.inspect(id_a).unwrap().state, InstanceState::Starting);
    a.shutdown_all().await;
    assert!(matches!(
        a.start(id_a, invalid),
        Err(InstanceError::ShuttingDown)
    ));
    assert!(matches!(
        a.kill(id_a).await,
        Err(InstanceError::NotFound(_))
    ));
    assert!(matches!(
        a.stop(id_a, Instant::now()).await,
        Err(InstanceError::NotFound(_))
    ));
    assert!(b.inspect(id_a).is_ok());
    b.shutdown_all().await;
    for rx in [&mut ae, &mut be] {
        starting(rx, id_a).await;
        assert_eq!(exit(rx, id_a).await, ExitReason::Cancelled);
        assert!(rx.try_recv().is_err());
    }
    assert!(root.empty());
}

fn one_shot<T: Send + 'static>(value: T) -> impl Fn() -> T + Send + Sync {
    let slot = std::sync::Mutex::new(Some(value));
    move || slot.lock().unwrap().take().expect("one invocation")
}

struct Counter(AtomicUsize);
impl Wake for Counter {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}
fn pending<T>(future: Pin<&mut impl Future<Output = T>>) -> Arc<Counter> {
    let probe = Arc::new(Counter(AtomicUsize::new(0)));
    let waker = Waker::from(probe.clone());
    assert!(future.poll(&mut Context::from_waker(&waker)).is_pending());
    probe
}

async fn binding() {
    let root = Root::new();
    let (m, mut rx) = manager(config(&root), ordinary(), native("wait-eof"));
    for bits in 0..8 {
        let mode = |bit| {
            if bits & bit != 0 {
                StreamMode::Piped
            } else {
                StreamMode::Null
            }
        };
        let id = id(bits + 1);
        let started = m
            .start(
                id,
                spec(StdioConfig {
                    stdin: mode(1),
                    stdout: mode(2),
                    stderr: mode(4),
                }),
            )
            .unwrap();
        assert_eq!(
            [
                started.io.stdin.is_some(),
                started.io.stdout.is_some(),
                started.io.stderr.is_some()
            ],
            [bits & 1 != 0, bits & 2 != 0, bits & 4 != 0]
        );
        drop(started);
        starting(&mut rx, id).await;
        loop {
            if let Event::Exit(_, reason) = next(&mut rx).await {
                assert!(!matches!(reason, ExitReason::LaunchFailed(_)), "{reason:?}");
                break;
            }
        }
    }
    for shutdown in [false, true] {
        let (give, get) = oneshot::channel();
        let once = one_shot(get);
        let (m, mut rx) = manager(
            config(&root),
            ordinary(),
            adapter(move |_, spawner| {
                let get = once();
                Box::pin(async move {
                    get.await.unwrap();
                    let mut cmd = command("abandoned-output");
                    cmd.args
                        .push(if shutdown { "stdout" } else { "stderr" }.into());
                    spawn(spawner, cmd)
                })
            }),
        );
        let id = id(9);
        let mut io = m.start(id, spec(PIPES)).unwrap().io;
        if shutdown {
            let stdin = io.stdin.as_mut().unwrap();
            stdin.shutdown().await.unwrap();
            stdin.shutdown().await.unwrap();
            assert_eq!(
                stdin.write(b"x").await.unwrap_err().kind(),
                io::ErrorKind::BrokenPipe
            );
            drop(io.stdout.take());
        } else {
            drop(io.stdin.take());
            drop(io.stderr.take());
        }
        give.send(()).unwrap();
        if let Some(stderr) = &mut io.stderr {
            let mut bytes = Vec::new();
            stderr.read_to_end(&mut bytes).await.unwrap();
            assert_eq!(bytes, ERR);
        } else {
            let mut bytes = Vec::new();
            io.stdout
                .as_mut()
                .unwrap()
                .read_to_end(&mut bytes)
                .await
                .unwrap();
            assert_eq!(bytes, OUT);
        }
        starting(&mut rx, id).await;
        loop {
            if let Event::Exit(_, reason) = next(&mut rx).await {
                assert_eq!(reason, ExitReason::Code(0));
                break;
            }
        }
        m.shutdown_all().await;
    }
    let (give, get) = oneshot::channel();
    let once = one_shot(get);
    let (m, mut rx) = manager(
        config(&root),
        ordinary(),
        adapter(move |_, spawner| {
            let get = once();
            Box::pin(async move {
                let receipt = spawn(spawner, command("gated-dual-output"))?;
                get.await.unwrap();
                Ok(receipt)
            })
        }),
    );
    let id = id(10);
    let InstanceIo {
        stdin,
        stdout,
        stderr,
    } = m.start(id, spec(PIPES)).unwrap().io;
    let (mut stdin, mut stdout, mut stderr) = (stdin.unwrap(), stdout.unwrap(), stderr.unwrap());
    let (mut out, mut err) = (Vec::new(), Vec::new());
    let mut write = Box::pin(stdin.write_all(b"!"));
    let mut read_out = Box::pin(stdout.read_to_end(&mut out));
    let mut read_err = Box::pin(stderr.read_to_end(&mut err));
    let probes = [
        pending(write.as_mut()),
        pending(read_out.as_mut()),
        pending(read_err.as_mut()),
    ];
    give.send(()).unwrap();
    starting(&mut rx, id).await;
    running(&mut rx, id).await;
    assert!(probes.iter().all(|p| p.0.load(Ordering::SeqCst) > 0));
    write.await.unwrap();
    read_out.await.unwrap();
    read_err.await.unwrap();
    assert_eq!(out, OUT);
    assert_eq!(err, ERR);
    assert_eq!(exit(&mut rx, id).await, ExitReason::Code(0));
    m.shutdown_all().await;

    let (m, mut rx) = manager(config(&root), ordinary(), native("echo"));
    let mut io = m.start(id, spec(PIPES)).unwrap().io;
    let mut stdin = io.stdin.take().unwrap();
    let mut stdout = io.stdout.take().unwrap();
    let payload = vec![0xa5; 256 * 1024];
    let mut bytes = Vec::new();
    tokio::try_join!(
        async {
            stdin.write_all(&payload).await?;
            stdin.flush().await?;
            stdin.shutdown().await
        },
        stdout.read_to_end(&mut bytes),
    )
    .unwrap();
    assert_eq!(bytes, payload);
    starting(&mut rx, id).await;
    running(&mut rx, id).await;
    assert_eq!(exit(&mut rx, id).await, ExitReason::Code(0));
    m.shutdown_all().await;
    assert!(root.empty());
}

async fn natural_exit() {
    let root = Root::new();
    for short in [false, true] {
        for read in [false, true] {
            let (confirm, gate) = oneshot::channel();
            let gate = one_shot(gate);
            let (m, mut rx) = manager(
                config(&root),
                ordinary(),
                adapter(move |_, spawner| {
                    let gate = gate();
                    Box::pin(async move {
                        let receipt = spawn(
                            spawner,
                            command(if short {
                                "short-dual-output"
                            } else {
                                "gated-dual-output"
                            }),
                        )?;
                        gate.await.unwrap();
                        Ok(receipt)
                    })
                }),
            );
            let id = id(1);
            let mut io = m.start(id, spec(PIPES)).unwrap().io;
            starting(&mut rx, id).await;
            if short {
                // stdin is unbound; BrokenPipe before releasing the receipt proves observed leader exit.
                assert_eq!(
                    io.stdin
                        .as_mut()
                        .unwrap()
                        .write(b"?")
                        .await
                        .unwrap_err()
                        .kind(),
                    io::ErrorKind::BrokenPipe
                );
                let mut out = [0];
                pending(Box::pin(io.stdout.as_mut().unwrap().read(&mut out)).as_mut());
                confirm.send(()).unwrap();
            } else {
                confirm.send(()).unwrap();
                running(&mut rx, id).await;
                io.stdin.as_mut().unwrap().write_all(b"!").await.unwrap();
            }
            if read {
                dual(&mut io, OUT).await;
            }
            assert_eq!(exit(&mut rx, id).await, ExitReason::Code(0));
            no_io(&mut io).await;
            gone(&m, id).await;
            assert!(root.empty());
        }
    }
    let (m, mut rx) = manager(config(&root), ordinary(), native("descendant"));
    let id = id(2);
    let mut io = m.start(id, spec(PIPES)).unwrap().io;
    starting(&mut rx, id).await;
    running(&mut rx, id).await;
    let pid = io.stderr.as_mut().unwrap().read_u32_le().await.unwrap();
    let holder = ProcessWitness::open(pid);
    assert!(!holder.exited());
    io.stdin.as_mut().unwrap().write_all(b"!").await.unwrap();
    dual(&mut io, OUT).await;
    assert_eq!(exit(&mut rx, id).await, ExitReason::Code(0));
    let until = Instant::now() + Duration::from_secs(1);
    while !holder.exited() {
        assert!(
            Instant::now() < until,
            "descendant survived leader termination"
        );
        tokio::task::yield_now().await;
    }
    gone(&m, id).await;
    assert!(root.empty());
}

#[cfg(windows)]
struct ProcessWitness(std::os::windows::io::OwnedHandle);
#[cfg(windows)]
impl ProcessWitness {
    fn open(pid: u32) -> Self {
        use std::os::windows::io::FromRawHandle;
        use windows_sys::Win32::System::Threading::{OpenProcess, PROCESS_SYNCHRONIZE};
        // SAFETY: request a non-inheritable wait-only handle to the reported child PID.
        let raw = unsafe { OpenProcess(PROCESS_SYNCHRONIZE, 0, pid) };
        assert!(!raw.is_null(), "{}", io::Error::last_os_error());
        // SAFETY: OpenProcess transferred unique ownership of the valid handle.
        Self(unsafe { std::os::windows::io::OwnedHandle::from_raw_handle(raw) })
    }
    fn exited(&self) -> bool {
        use std::os::windows::io::AsRawHandle;
        use windows_sys::Win32::{
            Foundation::{WAIT_OBJECT_0, WAIT_TIMEOUT},
            System::Threading::WaitForSingleObject,
        };
        // SAFETY: wait on the retained handle; zero timeout makes this a nonblocking probe.
        match unsafe { WaitForSingleObject(self.0.as_raw_handle(), 0) } {
            WAIT_OBJECT_0 => true,
            WAIT_TIMEOUT => false,
            other => panic!("unexpected process wait result {other}"),
        }
    }
}

#[cfg(unix)]
struct ProcessWitness(u32);
#[cfg(unix)]
impl ProcessWitness {
    fn open(pid: u32) -> Self {
        Self(pid)
    }
    fn exited(&self) -> bool {
        // SAFETY: signal zero only queries the reported real child PID.
        if unsafe { libc::kill(self.0 as libc::pid_t, 0) } != 0 {
            let error = io::Error::last_os_error();
            assert_eq!(error.raw_os_error(), Some(libc::ESRCH));
            return true;
        }
        #[cfg(target_os = "linux")]
        {
            // Non-child zombies are reaped by their adopter, not by the manager.
            match fs::read_to_string(format!("/proc/{}/stat", self.0)) {
                Ok(status) => {
                    matches!(
                        status.rsplit_once(") ").unwrap().1.as_bytes()[0],
                        b'Z' | b'X'
                    )
                }
                Err(error) if error.kind() == io::ErrorKind::NotFound => true,
                Err(error) => panic!("descendant status: {error}"),
            }
        }
        #[cfg(not(target_os = "linux"))]
        false
    }
}

async fn launch_faults() {
    let root = Root::new();
    for (error, expected) in [
        (
            LaunchError::Rejected("rejected".into()),
            ExitReason::LaunchFailed(StartupError::LaunchRejected("rejected".into())),
        ),
        (
            LaunchError::SpawnFailed("failed".into()),
            ExitReason::LaunchFailed(StartupError::SpawnFailed("failed".into())),
        ),
        (LaunchError::Cancelled, ExitReason::Cancelled),
    ] {
        let (m, mut rx) = manager(
            config(&root),
            ordinary(),
            adapter(move |_, _| {
                let error = error.clone();
                Box::pin(async { Err(error) })
            }),
        );
        let id = id(1);
        let mut io = m.start(id, spec(PIPES)).unwrap().io;
        starting(&mut rx, id).await;
        assert_eq!(exit(&mut rx, id).await, expected);
        no_io(&mut io).await;
        gone(&m, id).await;
    }
    for mode in 0..6 {
        let (m, mut rx) = manager(
            config(&root),
            ordinary(),
            adapter(move |ctx, s| {
                Box::pin(async move {
                    if mode == 0 {
                        let _receipt = spawn(s, command("holder"))?;
                        panic!("injected post-spawn panic");
                    }
                    let mut cmd = command("holder");
                    match mode {
                        1 => cmd.program = ctx.workspace_dir.join("missing-executable"),
                        2 => {
                            cmd.extra_env
                                .insert("ipab_kernel_endpoint".into(), "not allowed".into());
                        }
                        3 => cmd.program = PathBuf::from("relative-executable"),
                        4 => {
                            cmd.extra_env.insert("INVALID=KEY".into(), "value".into());
                        }
                        _ => {
                            cmd.extra_env
                                .insert("VALID_KEY".into(), "nul\0value".into());
                        }
                    }
                    spawn(s, cmd)
                })
            }),
        );
        let id = id(1);
        let mut io = m.start(id, spec(PIPES)).unwrap().io;
        starting(&mut rx, id).await;
        match exit(&mut rx, id).await {
            ExitReason::LaunchFailed(StartupError::LaunchRejected(message)) if mode == 0 => {
                assert!(message.contains("panicked"))
            }
            ExitReason::LaunchFailed(StartupError::SpawnFailed(_)) if mode > 0 => {}
            other => panic!("wrong fault result: {other:?}"),
        }
        no_io(&mut io).await;
        gone(&m, id).await;
        assert!(root.empty());
    }
    let (tx, mut late) = mpsc::unbounded_channel();
    let mut cfg = config(&root);
    cfg.timeouts.launch_timeout = Duration::from_millis(150);
    let (m, mut rx) = manager(
        cfg,
        ordinary(),
        adapter(move |_, s| {
            tx.send(s).unwrap();
            Box::pin(std::future::pending())
        }),
    );
    let id = id(1);
    let mut io = m.start(id, spec(PIPES)).unwrap().io;
    let escaped = late.recv().await.unwrap();
    starting(&mut rx, id).await;
    assert_eq!(
        exit(&mut rx, id).await,
        ExitReason::LaunchFailed(StartupError::LaunchTimeout)
    );
    assert!(matches!(
        escaped.spawn(command("holder")),
        Err(InstanceError::Cancelled)
    ));
    no_io(&mut io).await;
    gone(&m, id).await;
}

struct ObservedDrop(mpsc::UnboundedSender<&'static str>, PathBuf);
impl Drop for ObservedDrop {
    fn drop(&mut self) {
        assert!(
            fs::read_dir(&self.1).unwrap().next().is_none(),
            "workspace must be deleted before unpin"
        );
        self.0.send("unpin").unwrap();
    }
}

async fn late_receipts() {
    let root = Root::new();
    for (action, short) in (0..6).flat_map(|action| [(action, false), (action, true)]) {
        let marker = root.0.join("stop-ready");
        let marker_path = marker.clone();
        let (release, gate) = oneshot::channel::<()>();
        let (enter, mut spawned) = mpsc::unbounded_channel();
        let (cancelled, mut cancelled_rx) = mpsc::unbounded_channel();
        struct Witness(mpsc::UnboundedSender<&'static str>);
        impl Drop for Witness {
            fn drop(&mut self) {
                self.0.send("dropped").unwrap();
            }
        }
        let once = one_shot(gate);
        let mut cfg = config(&root);
        if action == 2 {
            cfg.timeouts.launch_timeout = Duration::from_millis(300);
        }
        let (m, mut rx) = manager(
            cfg,
            ordinary(),
            adapter(move |_, s| {
                let gate = once();
                let enter = enter.clone();
                let tx = cancelled.clone();
                let marker_path = marker_path.clone();
                Box::pin(async move {
                    let witness = Witness(tx.clone());
                    let mut cmd = command(if short {
                        "short-dual-output"
                    } else if action == 0 {
                        "ready-ignore"
                    } else {
                        "holder"
                    });
                    if action == 0 && !short {
                        cmd.args.push(marker_path.to_string_lossy().into_owned());
                    }
                    let receipt = spawn(s, cmd)?;
                    enter.send(()).unwrap();
                    let _ = gate.await;
                    tx.send("returned").unwrap();
                    match action {
                        4 => Err(LaunchError::Rejected("after spawn".into())),
                        5 => panic!("after spawn"),
                        _ => {
                            drop(witness);
                            Ok(receipt)
                        }
                    }
                })
            }),
        );
        let id = id(1);
        let InstanceIo {
            stdin,
            stdout,
            stderr,
        } = m.start(id, spec(PIPES)).unwrap().io;
        let (mut stdin, mut stdout, mut stderr) =
            (stdin.unwrap(), stdout.unwrap(), stderr.unwrap());
        spawned.recv().await.unwrap();
        starting(&mut rx, id).await;
        assert_eq!(m.list(), [m.inspect(id).unwrap()]);
        if short {
            assert_eq!(
                stdin.write(b"!").await.unwrap_err().kind(),
                io::ErrorKind::BrokenPipe
            );
        }
        if action == 0 && !short {
            while !marker.exists() {
                tokio::task::yield_now().await;
            }
            fs::remove_file(&marker).unwrap();
        }
        let (mut out, mut err) = ([0], [0]);
        let mut input = Box::pin(stdin.write(b"?"));
        let mut output = Box::pin(stdout.read(&mut out));
        let mut diagnostic = Box::pin(stderr.read(&mut err));
        let write_wake = (!short).then(|| pending(input.as_mut()));
        let read_wakes = [pending(output.as_mut()), pending(diagnostic.as_mut())];
        let mut release = Some(release);
        match action {
            0 => m
                .stop(id, Instant::now() + Duration::from_millis(500))
                .await
                .unwrap(),
            1 => m.kill(id).await.unwrap(),
            2 => {}
            3 => m.shutdown_all().await,
            _ => release.take().unwrap().send(()).unwrap(),
        }
        if action == 0 && !short {
            assert_eq!(
                next(&mut rx).await,
                Event::State(id, InstanceState::Stopping)
            );
            release.take().unwrap().send(()).unwrap();
        }
        if action < 4 && (action != 0 || short) {
            assert_eq!(cancelled_rx.recv().await.unwrap(), "dropped");
            // Drop proves the adapter was irreversibly cut off before it could return a late receipt.
        } else {
            assert_eq!(cancelled_rx.recv().await.unwrap(), "returned");
            assert_eq!(cancelled_rx.recv().await.unwrap(), "dropped");
        }
        let reason = exit(&mut rx, id).await;
        if action == 2 {
            assert_eq!(
                reason,
                ExitReason::LaunchFailed(StartupError::LaunchTimeout)
            );
        }
        assert!(read_wakes
            .iter()
            .chain(write_wake.iter())
            .all(|probe| probe.0.load(Ordering::SeqCst) > 0));
        assert_eq!(input.await.unwrap_err().kind(), io::ErrorKind::BrokenPipe);
        assert_eq!(output.await.unwrap(), 0);
        assert_eq!(diagnostic.await.unwrap(), 0);
        no_io(&mut InstanceIo {
            stdin: Some(stdin),
            stdout: Some(stdout),
            stderr: Some(stderr),
        })
        .await;
        gone(&m, id).await;
        assert!(root.empty());
    }
}

async fn deadlines_and_revocation() {
    let root = Root::new();
    for action in 0..7 {
        let (tx, mut order) = mpsc::unbounded_channel();
        let path = root.0.clone();
        let source = source(move |_| {
            let guard = ObservedDrop(tx.clone(), path.clone());
            Box::pin(async move {
                Ok(bundle(
                    std::iter::once(file("entry", 0, io::empty())),
                    Box::new(guard),
                ))
            })
        });
        let (m, mut rx) = manager(
            config(&root),
            source,
            native(if action == 6 { "graceful" } else { "flood" }),
        );
        let id = id(1);
        let mut io = m.start(id, spec(PIPES)).unwrap().io;
        starting(&mut rx, id).await;
        running(&mut rx, id).await;
        assert_eq!(io.stderr.as_mut().unwrap().read_u8().await.unwrap(), b'!');
        let before = Instant::now();
        let early = before + Duration::from_millis(60);
        let late = before + Duration::from_secs(3);
        match action {
            0 => {
                m.stop(id, early).await.unwrap();
                m.stop(id, late).await.unwrap();
            }
            1 => {
                m.stop(id, late).await.unwrap();
                m.stop(id, early).await.unwrap();
            }
            2 => {
                m.stop(id, before).await.unwrap();
            }
            3 => m.kill(id).await.unwrap(),
            4 => m.shutdown_all().await,
            5 => {
                m.stop(id, early).await.unwrap();
                let data = vec![1; 1024 * 1024];
                assert_eq!(
                    io.stdin
                        .as_mut()
                        .unwrap()
                        .write_all(&data)
                        .await
                        .unwrap_err()
                        .kind(),
                    io::ErrorKind::BrokenPipe
                );
            }
            _ => {
                m.stop(id, late).await.unwrap();
                #[cfg(windows)]
                io.stdin.as_mut().unwrap().write_all(b"!").await.unwrap();
            }
        }
        if matches!(action, 0 | 1 | 5 | 6) {
            assert_eq!(
                next(&mut rx).await,
                Event::State(id, InstanceState::Stopping)
            );
        }
        let reason = exit(&mut rx, id).await;
        assert_eq!(order.try_recv().unwrap(), "unpin");
        if action == 6 {
            assert_eq!(reason, ExitReason::Code(if cfg!(unix) { 42 } else { 0 }));
        } else {
            assert_eq!(
                reason,
                ExitReason::Terminated {
                    signal: if cfg!(unix) { Some(9) } else { None }
                }
            );
        }
        assert!(before.elapsed() < Duration::from_secs(2));
        assert!(
            before.elapsed()
                >= Duration::from_millis(if matches!(action, 0 | 1 | 5) { 60 } else { 0 })
        );
        // No I/O polling or Drop is necessary for the order or completion above.
        no_io(&mut io).await;
        gone(&m, id).await;
    }
}

async fn materialization() {
    let root = Root::new();
    let mut cfg = config(&root);
    cfg.materialization.max_bundle_total_bytes = 8;
    cfg.materialization.max_bundle_file_bytes = 4;
    cfg.materialization.max_bundle_entries = 2;
    cfg.materialization.max_bundle_depth = 2;
    let launches = adapter(|ctx, s| {
        Box::pin(async move {
            let mut cmd = command("env-cwd");
            cmd.args.push(ctx.workspace_dir.to_str().unwrap().into());
            cmd.args.extend(ctx.app_args);
            cmd.extra_env
                .insert("CONTROLLED".into(), "literal value".into());
            spawn(s, cmd)
        })
    });
    let enter = Arc::new(AtomicUsize::new(0));
    for case in 0..12 {
        let count = enter.clone();
        let source = source(move |_| {
            let count = count.clone();
            Box::pin(async move {
                let mut n = 0;
                Ok(bundle(
                    std::iter::from_fn(move || {
                        let current = n;
                        n += 1;
                        count.fetch_add(1, Ordering::SeqCst);
                        match (case, current) {
                            (0, 0) => Some(file("entry", 4, &b"seed"[..])),
                            (0, 1) => Some(file("dir/file", 4, &b"seed"[..])),
                            (1, _) => Some(file(&format!("file{current}"), 0, io::empty())),
                            (2, 0) => Some(file("entry", 5, &b"seed!"[..])),
                            (3, 0) => Some(file("entry", 3, &b"seed"[..])),
                            (4, 0) => Some(file("entry", 4, &b"a"[..])),
                            (5, 0) => Some(file("a/b/c", 0, io::empty())),
                            (6, 0) => Some(file("CON.txt", 0, io::empty())),
                            (7, 0) => Some(Ok(BundleEntry {
                                relative_path: path("entry"),
                                kind: BundleEntryKind::Symlink("outside".into()),
                            })),
                            (8, 0 | 1) => Some(file("entry", 0, io::empty())),
                            (9, 0) => Some(file("no-entry", 0, io::empty())),
                            (10, 0) => Some(file("entry", 0, io::empty())),
                            (10, 1) => Some(file("entry/sub", 0, io::empty())),
                            (11, 0) => Some(file("entry", 4, &b"seed"[..])),
                            (11, 1) => Some(file("other", 4, &b"seed"[..])),
                            _ => None,
                        }
                    }),
                    Box::new(()),
                ))
            })
        });
        let mut case_config = cfg.clone();
        if case == 11 {
            case_config.materialization.max_bundle_total_bytes = 7;
        }
        let (m, mut rx) = manager(case_config, source, launches.clone());
        let id = id(1);
        let mut spec = spec(StdioConfig {
            stderr: StreamMode::Piped,
            ..NULL
        });
        spec.app_args = vec![
            "space and \"quotes\"\\".into(),
            "".into(),
            "tail\\\\".into(),
        ];
        let mut io = m.start(id, spec).unwrap().io;
        starting(&mut rx, id).await;
        let mut event = next(&mut rx).await;
        if case == 0 {
            let mut diagnostic = String::new();
            io.stderr
                .as_mut()
                .unwrap()
                .read_to_string(&mut diagnostic)
                .await
                .unwrap();
            assert!(diagnostic.is_empty(), "{diagnostic}");
            if event == Event::State(id, InstanceState::Running) {
                event = next(&mut rx).await;
            }
            assert_eq!(event, Event::Exit(id, ExitReason::Code(0)));
        } else if matches!(case, 1 | 2 | 5 | 11) {
            assert!(
                matches!(
                    event,
                    Event::Exit(
                        _,
                        ExitReason::LaunchFailed(StartupError::BundleBudgetExceeded(_))
                    )
                ),
                "{event:?}"
            );
        } else {
            assert!(
                matches!(
                    event,
                    Event::Exit(_, ExitReason::LaunchFailed(StartupError::InvalidBundle(_)))
                ),
                "{event:?}"
            );
        }
        if case == 1 {
            assert_eq!(enter.load(Ordering::SeqCst), 6);
        }
        gone(&m, id).await;
        assert!(root.empty());
    }
    for p in ["../entry", "/entry", "C:/entry", "a/../entry"] {
        assert!(BundleRelativePath::parse(p).is_err());
    }
}

async fn prepare_queue() {
    let root = Root::new();
    let mut cfg = config(&root);
    cfg.materialization.max_concurrent_materializations = 1;
    cfg.timeouts.prepare_timeout = Duration::from_millis(200);
    let (tx, mut in_read) = mpsc::unbounded_channel();
    let (pin_drop, mut drops) = mpsc::unbounded_channel();
    let (release, gate) = std::sync::mpsc::channel();
    let gate = one_shot(gate);
    let workspaces = root.0.clone();
    struct BlockedRead(
        std::sync::mpsc::Receiver<()>,
        mpsc::UnboundedSender<CancellationToken>,
        CancellationToken,
    );
    impl Read for BlockedRead {
        fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
            self.1.send(self.2.clone()).unwrap();
            self.0.recv().unwrap();
            assert!(self.2.is_cancelled());
            Ok(0)
        }
    }
    let hits = Arc::new(AtomicUsize::new(0));
    let h = hits.clone();
    let source = source(move |token| {
        h.fetch_add(1, Ordering::SeqCst);
        let reader = BlockedRead(gate(), tx.clone(), token);
        let guard = ObservedDrop(pin_drop.clone(), workspaces.clone());
        Box::pin(async {
            Ok(bundle(
                std::iter::once(file("entry", 0, reader)),
                Box::new(guard),
            ))
        })
    });
    let (m, mut rx) = manager(cfg, source, native("echo"));
    let InstanceIo {
        stdin,
        stdout,
        stderr,
    } = m.start(id(1), spec(PIPES)).unwrap().io;
    let (mut stdin, mut stdout, mut stderr) = (stdin.unwrap(), stdout.unwrap(), stderr.unwrap());
    let token = in_read.recv().await.unwrap();
    m.start(id(2), spec(NULL)).unwrap();
    starting(&mut rx, id(1)).await;
    starting(&mut rx, id(2)).await;
    let (mut out, mut err) = ([0], [0]);
    let mut write = Box::pin(stdin.write(b"?"));
    let mut read_out = Box::pin(stdout.read(&mut out));
    let mut read_err = Box::pin(stderr.read(&mut err));
    let wakes = [
        pending(write.as_mut()),
        pending(read_out.as_mut()),
        pending(read_err.as_mut()),
    ];
    while wakes
        .iter()
        .any(|probe| probe.0.load(Ordering::SeqCst) == 0)
    {
        tokio::task::yield_now().await;
    }
    assert_eq!(write.await.unwrap_err().kind(), io::ErrorKind::BrokenPipe);
    assert_eq!(read_out.await.unwrap(), 0);
    assert_eq!(read_err.await.unwrap(), 0);
    assert!(token.is_cancelled());
    assert_eq!(
        exit(&mut rx, id(2)).await,
        ExitReason::LaunchFailed(StartupError::PrepareTimeout)
    );
    assert_eq!(hits.load(Ordering::SeqCst), 1);
    assert!(!root.empty());
    assert!(drops.try_recv().is_err());
    release.send(()).unwrap();
    assert_eq!(
        exit(&mut rx, id(1)).await,
        ExitReason::LaunchFailed(StartupError::PrepareTimeout)
    );
    assert_eq!(drops.try_recv().unwrap(), "unpin");
    gone(&m, id(1)).await;
}

async fn prepare_revocation_and_panics() {
    struct PanicReader;
    impl Read for PanicReader {
        fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
            panic!("injected Read panic")
        }
    }
    let root = Root::new();
    for fault in 0..3 {
        let (release, gate) = oneshot::channel();
        let gate = one_shot(gate);
        let (entered, mut observed) = mpsc::unbounded_channel();
        let source = source(move |token| {
            let entered = entered.clone();
            let gate = gate();
            Box::pin(async move {
                entered.send(token).unwrap();
                gate.await.unwrap();
                if fault == 1 {
                    panic!("injected source panic");
                }
                Ok(bundle(
                    std::iter::once(file("entry", 0, PanicReader)),
                    Box::new(()),
                ))
            })
        });
        let runtime = adapter(|_, _| panic!("failed preparation must not launch"));
        let (m, mut rx) = manager(config(&root), source, runtime);
        let id = id(1);
        let InstanceIo {
            stdin,
            stdout,
            stderr,
        } = m.start(id, spec(PIPES)).unwrap().io;
        let token = observed.recv().await.unwrap();
        let (mut stdin, mut stdout, mut stderr) =
            (stdin.unwrap(), stdout.unwrap(), stderr.unwrap());
        let (mut a, mut b) = ([0], [0]);
        let mut write = Box::pin(stdin.write(b"x"));
        let mut read_out = Box::pin(stdout.read(&mut a));
        let mut read_err = Box::pin(stderr.read(&mut b));
        let probes = [
            pending(write.as_mut()),
            pending(read_out.as_mut()),
            pending(read_err.as_mut()),
        ];
        if fault == 0 {
            m.kill(id).await.unwrap();
        } else {
            release.send(()).unwrap();
        }
        starting(&mut rx, id).await;
        let reason = exit(&mut rx, id).await;
        if fault == 0 {
            assert_eq!(reason, ExitReason::Cancelled);
        } else {
            assert!(
                matches!(reason, ExitReason::LaunchFailed(StartupError::MaterializeFailed(message)) if message.contains("panicked"))
            );
        }
        assert!(token.is_cancelled());
        assert!(probes.iter().all(|p| p.0.load(Ordering::SeqCst) > 0));
        assert_eq!(write.await.unwrap_err().kind(), io::ErrorKind::BrokenPipe);
        assert_eq!(read_out.await.unwrap(), 0);
        assert_eq!(read_err.await.unwrap(), 0);
        gone(&m, id).await;
        assert!(root.empty());
    }
}

async fn foreign_receipt() {
    for short in [false, true] {
        assert_foreign_receipt(short).await;
    }
}

async fn assert_foreign_receipt(short: bool) {
    let a_root = Root::new();
    let b_root = Root::new();
    let id = id(1);
    let (send, receive) = oneshot::channel();
    let send = one_shot(send);
    let (a, mut ae) = manager(
        config(&a_root),
        ordinary(),
        adapter(move |_, spawner| {
            let send = send();
            Box::pin(async move {
                send.send(spawn(spawner, command("holder"))?).unwrap();
                std::future::pending().await
            })
        }),
    );
    let receive = one_shot(receive);
    let (release, gate) = oneshot::channel();
    let gate = one_shot(gate);
    let (b, mut be) = manager(
        config(&b_root),
        ordinary(),
        adapter(move |_, spawner| {
            let receive = receive();
            let gate = gate();
            Box::pin(async move {
                let _receipt = spawn(
                    spawner,
                    command(if short { "short-dual-output" } else { "holder" }),
                )?;
                gate.await.unwrap();
                Ok(receive.await.unwrap())
            })
        }),
    );
    a.start(id, spec(NULL)).unwrap();
    let mut io = b.start(id, spec(PIPES)).unwrap().io;
    starting(&mut be, id).await;
    if short {
        assert_eq!(
            io.stdin
                .as_mut()
                .unwrap()
                .write(b"!")
                .await
                .unwrap_err()
                .kind(),
            io::ErrorKind::BrokenPipe
        );
    }
    let InstanceIo {
        stdin,
        stdout,
        stderr,
    } = &mut io;
    let (mut out, mut err) = ([0], [0]);
    let mut write = Box::pin(stdin.as_mut().unwrap().write(b"?"));
    let mut read_out = Box::pin(stdout.as_mut().unwrap().read(&mut out));
    let mut read_err = Box::pin(stderr.as_mut().unwrap().read(&mut err));
    let write_wake = (!short).then(|| pending(write.as_mut()));
    let reads = [pending(read_out.as_mut()), pending(read_err.as_mut())];
    release.send(()).unwrap();
    assert!(
        matches!(exit(&mut be, id).await, ExitReason::LaunchFailed(StartupError::LaunchRejected(message)) if message.contains("receipt"))
    );
    assert!(reads
        .iter()
        .chain(write_wake.iter())
        .all(|probe| probe.0.load(Ordering::SeqCst) > 0));
    assert_eq!(write.await.unwrap_err().kind(), io::ErrorKind::BrokenPipe);
    assert_eq!(read_out.await.unwrap(), 0);
    assert_eq!(read_err.await.unwrap(), 0);
    no_io(&mut io).await;
    assert_eq!(a.inspect(id).unwrap().state, InstanceState::Starting);
    a.shutdown_all().await;
    starting(&mut ae, id).await;
    assert_eq!(exit(&mut ae, id).await, ExitReason::Cancelled);
    gone(&b, id).await;
    assert!(a_root.empty() && b_root.empty());
}

async fn close_race() {
    let root = Root::new();
    let (m, mut rx) = manager(
        config(&root),
        source(|_| Box::pin(std::future::pending())),
        native("echo"),
    );
    m.start(id(1), spec(NULL)).unwrap();
    let gate = Arc::new(tokio::sync::Barrier::new(34));
    let mut tasks = Vec::new();
    for n in 2..34 {
        let m = m.clone();
        let gate = gate.clone();
        tasks.push(tokio::spawn(async move {
            gate.wait().await;
            match m.start(id(n), spec(NULL)) {
                Ok(_) => Some(id(n)),
                Err(InstanceError::ShuttingDown) => None,
                Err(e) => panic!("bad admission result: {e}"),
            }
        }));
    }
    let first = m.clone();
    let close_gate = gate.clone();
    let (entered, closed_started) = oneshot::channel();
    let waiter = tokio::spawn(async move {
        close_gate.wait().await;
        let mut first = Box::pin(first.shutdown_all());
        let _ = poll_fn(|cx| Poll::Ready(first.as_mut().poll(cx))).await;
        entered.send(()).unwrap();
        std::future::pending::<()>().await;
    });
    gate.wait().await;
    closed_started.await.unwrap();
    waiter.abort();
    assert!(matches!(
        m.start(id(34), spec(NULL)),
        Err(InstanceError::ShuttingDown)
    ));
    let mut admitted = HashSet::from([id(1)]);
    for task in tasks {
        admitted.extend(task.await.unwrap());
    }
    tokio::join!(m.shutdown_all(), m.shutdown_all());
    let (mut starts, mut exits) = (HashSet::new(), HashSet::new());
    while let Ok(event) = rx.try_recv() {
        match event {
            Event::State(id, InstanceState::Starting) => {
                assert!(starts.insert(id) && !exits.contains(&id));
            }
            Event::Exit(id, ExitReason::Cancelled) => {
                assert!(exits.insert(id) && starts.contains(&id));
            }
            other => panic!("unexpected event: {other:?}"),
        }
    }
    assert_eq!(admitted, starts);
    assert_eq!(admitted, exits);
    assert!(m.list().is_empty());
    assert!(root.empty());
}

fn main() {
    let mut args = std::env::args_os().skip(1);
    let first = args.next();
    if first.as_deref() == Some("--fixture".as_ref()) {
        fixture(args.next().unwrap().to_str().unwrap(), args.collect());
        return;
    }
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let cases: &[(&str, Scenario)] = &[
            ("admission", || Box::pin(admission())),
            ("binding", || Box::pin(binding())),
            ("natural_exit", || Box::pin(natural_exit())),
            ("launch_faults", || Box::pin(launch_faults())),
            ("late_receipts", || Box::pin(late_receipts())),
            ("deadlines_and_revocation", || {
                Box::pin(deadlines_and_revocation())
            }),
            ("materialization", || Box::pin(materialization())),
            ("prepare_queue", || Box::pin(prepare_queue())),
            ("prepare_revocation_and_panics", || {
                Box::pin(prepare_revocation_and_panics())
            }),
            ("foreign_receipt", || Box::pin(foreign_receipt())),
            ("close_race", || Box::pin(close_race())),
        ];
        for (name, case) in cases {
            if first.as_ref().is_some_and(|filter| {
                !filter.to_string_lossy().starts_with('-')
                    && !name.contains(filter.to_string_lossy().as_ref())
            }) {
                continue;
            }
            println!("running {name}");
            tokio::time::timeout(Duration::from_secs(15), case())
                .await
                .unwrap_or_else(|_| panic!("{name} hung"));
            println!("passed {name}");
        }
    });
}
