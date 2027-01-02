#![allow(dead_code)]

mod native;
use ipab_os_service::EndpointNames;
#[cfg(all(windows, feature = "test-checkpoints"))]
pub use native::JobWitness;
#[cfg(unix)]
pub use native::Witness;
pub use native::{is_live, link_dir};
use serde_json::{json, Value};
use std::{
    collections::VecDeque,
    fs, io,
    path::{Path, PathBuf},
    process::Stdio,
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader, WriteHalf},
    process::{Child, Command},
    sync::mpsc,
    time::{sleep, timeout, Instant},
};

#[cfg(unix)]
pub type Stream = tokio::net::UnixStream;
#[cfg(windows)]
pub type Stream = tokio::net::windows::named_pipe::NamedPipeClient;

pub const IO: Duration = Duration::from_secs(40);

pub async fn open(name: &str) -> io::Result<Stream> {
    #[cfg(unix)]
    {
        Stream::connect(name).await
    }
    #[cfg(windows)]
    {
        tokio::net::windows::named_pipe::ClientOptions::new().open(name)
    }
}

pub async fn connect(name: &str) -> Stream {
    let deadline = Instant::now() + IO;
    loop {
        match open(name).await {
            Ok(stream) => return stream,
            Err(e) if Instant::now() >= deadline => panic!("endpoint did not become usable: {e}"),
            Err(_) => sleep(Duration::from_millis(15)).await,
        }
    }
}

pub async fn until(what: &str, mut predicate: impl FnMut() -> bool) {
    let deadline = Instant::now() + IO;
    while !predicate() {
        assert!(Instant::now() < deadline, "deadline waiting for {what}");
        sleep(Duration::from_millis(15)).await;
    }
}

pub struct Peer {
    write: WriteHalf<Stream>,
    incoming: mpsc::UnboundedReceiver<Value>,
    deferred: VecDeque<Value>,
    next: u64,
}

impl Peer {
    pub async fn at(name: &str) -> Self {
        let (read, write) = tokio::io::split(connect(name).await);
        let (send, incoming) = mpsc::unbounded_channel();
        tokio::spawn(async move {
            let mut lines = BufReader::new(read).lines();
            loop {
                tokio::select! {
                    _ = send.closed() => break,
                    line = lines.next_line() => {
                        let Ok(Some(line)) = line else { break };
                        let Ok(frame) = serde_json::from_str(&line) else { panic!("malformed server frame") };
                        if send.send(frame).is_err() { break; }
                    }
                }
            }
        });
        Self {
            write,
            incoming,
            deferred: VecDeque::new(),
            next: 1,
        }
    }

    pub async fn send(&mut self, method: &str, params: Value) -> u64 {
        let id = self.next;
        self.next += 1;
        let mut data = serde_json::to_vec(
            &json!({"jsonrpc":"2.0", "method":method, "params":params, "id":id}),
        )
        .unwrap();
        data.push(b'\n');
        timeout(IO, self.write.write_all(&data))
            .await
            .unwrap()
            .unwrap();
        id
    }

    pub async fn receive(&mut self, accept: impl Fn(&Value) -> bool) -> Value {
        if let Some(index) = self.deferred.iter().position(&accept) {
            return self.deferred.remove(index).unwrap();
        }
        timeout(IO, async {
            loop {
                let frame = self.incoming.recv().await.expect("RPC transport closed");
                if accept(&frame) {
                    return frame;
                }
                self.deferred.push_back(frame);
            }
        })
        .await
        .expect("RPC response deadline")
    }

    pub async fn pending(&mut self, accept: impl Fn(&Value) -> bool) {
        let result = timeout(Duration::from_millis(150), self.receive(accept)).await;
        assert!(
            result.is_err(),
            "message arrived before the barrier was released"
        );
    }

    pub async fn response(&mut self, id: u64) -> Value {
        self.receive(|frame| frame["id"] == id).await
    }

    pub async fn ok(&mut self, method: &str, params: Value) -> Value {
        let id = self.send(method, params).await;
        let frame = self.response(id).await;
        assert!(
            frame.get("result").is_some(),
            "{method}: RPC error code {}, startup kind {}",
            frame["error"]["code"],
            frame["error"]["data"]["details"]["kind"]
        );
        frame["result"].clone()
    }

    pub async fn error(&mut self, method: &str, params: Value, code: i64) {
        let id = self.send(method, params).await;
        assert_eq!(self.response(id).await["error"]["code"], code, "{method}");
    }
}

pub struct Case {
    pub tmp: tempfile::TempDir,
    pub state: PathBuf,
    pub gates: PathBuf,
}

impl Case {
    pub fn new() -> Self {
        let base = if cfg!(unix) {
            PathBuf::from("/tmp").canonicalize().unwrap()
        } else {
            std::env::temp_dir().canonicalize().unwrap()
        };
        #[cfg(windows)]
        let base = PathBuf::from(base.to_str().unwrap().trim_start_matches(r"\\?\"));
        let tmp = tempfile::Builder::new()
            .prefix("ipd")
            .tempdir_in(base)
            .unwrap();
        let state = tmp.path().join("s");
        let gates = tmp.path().join("g");
        fs::create_dir(&gates).unwrap();
        Self { tmp, state, gates }
    }

    pub fn names(&self) -> EndpointNames {
        EndpointNames::for_state_dir(&self.state).unwrap()
    }

    pub fn path(&self, name: &str) -> PathBuf {
        self.tmp.path().join(name)
    }

    pub fn spawn(&self) -> Daemon {
        self.spawn_with_stdio(Stdio::null(), Stdio::inherit())
    }

    pub fn spawn_with_stdio(&self, stdout: Stdio, stderr: Stdio) -> Daemon {
        native::prepare_console();
        let mut command = Command::new(env!("CARGO_BIN_EXE_ipabd"));
        command
            .arg("--state-dir")
            .arg(&self.state)
            .kill_on_drop(true)
            .env("IPABD_TEST_CHECKPOINTS", &self.gates)
            .stdin(Stdio::null())
            .stdout(stdout)
            .stderr(stderr);
        native::new_group(&mut command);
        Daemon(command.spawn().unwrap())
    }

    pub async fn ready(&self, daemon: &mut Daemon) -> Peer {
        until("state directory", || {
            assert!(
                daemon.0.try_wait().unwrap().is_none(),
                "ipabd exited during startup"
            );
            self.state.is_dir()
        })
        .await;
        let mut peer = Peer::at(&self.names().control).await;
        let info = peer.ok("system.info", json!({})).await;
        assert!(info["serverVersion"].is_string() && info["apiVersion"].is_string());
        assert_eq!(info["store"]["available"], true);
        assert_eq!(info["limits"]["maxFrameBytes"], 4 * 1024 * 1024);
        assert!(info["cursor"].is_u64());
        peer
    }

    pub fn pause(&self, point: &str) {
        fs::write(self.gates.join(format!("{point}.pause")), b"").unwrap();
    }
    pub fn resume(&self, point: &str) {
        fs::remove_file(self.gates.join(format!("{point}.pause"))).unwrap();
    }
    pub async fn reached(&self, point: &str) {
        until(point, || {
            self.gates.join(format!("{point}.reached")).is_file()
        })
        .await;
    }
}

pub struct Daemon(pub Child);

impl Daemon {
    pub async fn stop(&mut self) {
        native::shutdown(self.0.id().expect("running daemon"));
        assert!(
            self.wait().await.success(),
            "daemon did not shut down cleanly"
        );
    }
    pub async fn kill(&mut self) {
        self.0.kill().await.unwrap();
    }
    pub async fn wait(&mut self) -> std::process::ExitStatus {
        timeout(IO, self.0.wait())
            .await
            .expect("daemon exit deadline")
            .unwrap()
    }
}

pub async fn import(client: &mut Peer, path: &Path) -> Value {
    client.ok("fs.importPath", json!({"localPath":path})).await["cid"].clone()
}

pub async fn fixture(case: &Case, client: &mut Peer) -> Value {
    let folder = case.path("fixture");
    fs::create_dir(&folder).unwrap();
    fs::write(
        folder.join(".bundle.yaml"),
        b"entry: app.mjs\ntype: type.yaml\n",
    )
    .unwrap();
    fs::write(folder.join("type.yaml"), b"contentType: text/plain\n").unwrap();
    fs::write(folder.join("app.mjs"), include_bytes!("../fixture.mjs")).unwrap();
    import(client, &folder).await
}

pub async fn install(client: &mut Peer, app: &str, cid: &Value) -> Value {
    client
        .ok("app.install", json!({"appId":app, "appCid":cid}))
        .await
}

pub fn launch(app: &str, args: Value) -> Value {
    json!({"launch":{"kind":"app", "appId":app}, "appArgs":args, "reuse":"never"})
}

pub fn marker(path: &Path) -> Vec<Value> {
    match fs::read_to_string(path) {
        Ok(text) => text
            .split_inclusive('\n')
            .filter(|line| line.ends_with('\n'))
            .map(|l| serde_json::from_str(l).expect("valid fixture witness"))
            .collect(),
        Err(e) if e.kind() == io::ErrorKind::NotFound => vec![],
        Err(e) => panic!("read fixture witness: {e}"),
    }
}

pub async fn service_state(client: &mut Peer, service: &str, desired: &str) -> Value {
    timeout(IO, async {
        loop {
            let result = client.ok("service.get", json!({"serviceId":service})).await;
            if result["service"]["runtime"]["state"] == desired {
                return result["service"].clone();
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("service {service} did not reach {desired}"))
}

pub fn cid_target(cid: &Value) -> Value {
    json!({"kind":"cid", "cid":cid})
}
pub fn root_target(root: &str, path: &str) -> Value {
    json!({"kind":"root", "root":root,"path":path})
}
