use crate::{
    codec,
    error::{Fault, DOMAINS},
    wire::{Direction, Method, OPENRPC},
    RpcConfig, RpcServer, MAX_FRAME, MAX_RELAY_FRAME,
};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use ipab_core_instance::CommandSpec;
use ipab_host::{Host, HostConfig, ProcessRecovery};
use serde_json::{json, Value};
use std::{collections::HashSet, io::Read, path::Path, sync::Arc, time::Duration};
use tempfile::TempDir;
use tokio::{
    io::{
        AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader,
        DuplexStream,
    },
    task::JoinHandle,
    time::{sleep, timeout},
};

const WAIT: Duration = Duration::from_secs(15);
const CHILD_PATH: &str = "IPAB_RPC_TEST_BOOTSTRAP";
const PORTABLE_RAW: &str = "bafkreihdwdcefgh4dqkjv67uzcmw7ojee6xedzdetojuzjevtenxquvyku";

struct Contract {
    doc: Value,
    successes: HashSet<String>,
}

impl Contract {
    fn new() -> Self {
        Self {
            doc: serde_json::from_str(OPENRPC).unwrap(),
            successes: HashSet::new(),
        }
    }

    fn method(&self, name: &str) -> &Value {
        self.doc["methods"]
            .as_array()
            .unwrap()
            .iter()
            .find(|m| m["name"] == name)
            .unwrap()
    }

    fn check(&self, schema: &Value, value: &Value) {
        let validator = self.validator(schema);
        if let Err(error) = validator.validate(value) {
            panic!(
                "contract mismatch at {}: {error}; schema: {schema}",
                error.instance_path
            );
        }
    }

    fn validator(&self, schema: &Value) -> jsonschema::Validator {
        let mut schema = schema.clone();
        schema["components"] = self.doc["components"].clone();
        jsonschema::draft7::new(&schema).unwrap()
    }

    fn params(&self, method: &str) -> Value {
        let mut schema =
            json!({"type":"object","additionalProperties":false,"required":[],"properties":{}});
        for param in self.method(method)["params"].as_array().unwrap() {
            let name = param["name"].as_str().unwrap();
            schema["properties"][name] = param["schema"].clone();
            if param["required"] == true {
                schema["required"].as_array_mut().unwrap().push(name.into());
            }
        }
        schema
    }

    fn success(&mut self, method: &str, params: &Value, result: &Value) {
        self.check(&self.params(method), params);
        self.check(&self.method(method)["result"]["schema"], result);
        self.successes.insert(method.to_owned());
    }

    fn server_call(&mut self, method: &str, frame: &Value, id: bool) {
        assert_eq!(frame["jsonrpc"], "2.0");
        assert_eq!(frame["method"], method);
        assert_eq!(frame.get("id").is_some(), id);
        self.check(&self.params(method), &frame["params"]);
        self.successes.insert(method.to_owned());
    }

    fn error(&self, method: &str, frame: &Value, name: &str) {
        let expected = self.method(method)["errors"]
            .as_array()
            .unwrap()
            .iter()
            .map(|refer| {
                self.doc
                    .pointer(refer["$ref"].as_str().unwrap().strip_prefix('#').unwrap())
                    .unwrap()
            })
            .find(|error| error["data"]["code"] == name)
            .unwrap_or_else(|| panic!("{method}: {name} not declared"));
        assert_eq!(frame["error"]["code"], expected["code"]);
        assert_eq!(frame["error"]["data"]["code"], expected["data"]["code"]);
        assert_eq!(
            frame["error"]["data"]["retryable"],
            expected["data"]["retryable"]
        );
        assert!(frame["error"]["message"]
            .as_str()
            .is_some_and(|m| !m.is_empty()));
    }
}

struct Peer {
    io: BufReader<DuplexStream>,
    task: JoinHandle<std::io::Result<()>>,
    id: u64,
}

impl Peer {
    fn connect(server: &RpcServer) -> Self {
        let (client, transport) = tokio::io::duplex(64 * 1024);
        let server = server.clone();
        let task = tokio::spawn(async move { server.serve_control(transport).await });
        Self {
            io: BufReader::new(client),
            task,
            id: 0,
        }
    }

    async fn write(&mut self, frame: &Value) {
        let mut bytes = serde_json::to_vec(frame).unwrap();
        bytes.push(b'\n');
        timeout(WAIT, self.io.write_all(&bytes))
            .await
            .unwrap()
            .unwrap();
    }

    async fn read(&mut self) -> Value {
        let mut bytes = Vec::new();
        assert_ne!(
            timeout(WAIT, self.io.read_until(b'\n', &mut bytes))
                .await
                .unwrap()
                .unwrap(),
            0
        );
        assert!(bytes.len() <= MAX_FRAME);
        serde_json::from_slice(&bytes).unwrap()
    }

    async fn send(&mut self, name: &str, params: Value) {
        self.id += 1;
        self.write(&json!({"jsonrpc":"2.0","id":self.id,"method":name,"params":params}))
            .await;
    }

    async fn call(&mut self, name: &str, params: Value) -> Value {
        self.send(name, params).await;
        let got = self.read().await;
        assert_eq!(got["id"], self.id, "{name}: {got}");
        got
    }

    async fn ok(&mut self, contract: &mut Contract, method: &str, params: Value) -> Value {
        let result = self.call(method, params.clone()).await;
        assert!(result.get("result").is_some(), "{method}: {result}");
        contract.success(method, &params, &result["result"]);
        result["result"].clone()
    }

    async fn close(self) {
        drop(self.io);
        timeout(WAIT, self.task).await.unwrap().unwrap().unwrap();
    }
}

fn host(temp: &TempDir, boot: Option<&Path>) -> Host {
    configured_host(temp, boot, |_| {})
}

fn configured_host(
    temp: &TempDir,
    boot: Option<&Path>,
    configure: impl FnOnce(&mut HostConfig),
) -> Host {
    let boot = boot.map(Path::to_owned);
    let mut config = HostConfig::new(temp.path().join("state"));
    configure(&mut config);
    Host::recover(config, ProcessRecovery::ConfirmedConverged)
        .unwrap()
        .activate(
            "test-control".into(),
            Arc::new(move |_| {
                let dir = boot.as_ref().expect("managed test runtime");
                let file = dir.join(uuid::Uuid::new_v4().to_string());
                Ok(CommandSpec {
                    program: std::env::current_exe().unwrap(),
                    args: vec![
                        "--exact".into(),
                        "tests::managed_child".into(),
                        "--nocapture".into(),
                    ],
                    extra_env: [(CHILD_PATH.into(), file.to_str().unwrap().into())].into(),
                })
            }),
        )
        .unwrap()
}

#[test]
fn managed_child() {
    let Some(filename) = std::env::var_os(CHILD_PATH) else {
        return;
    };
    let mut ticket = Vec::new();
    std::io::stdin().read_to_end(&mut ticket).unwrap();
    let filename = std::path::PathBuf::from(filename);
    if filename.with_file_name("exit-before-hello.flag").is_file() {
        return;
    }
    let temp = filename.with_extension("writing");
    std::fs::write(&temp, ticket).unwrap();
    std::fs::rename(temp, filename).unwrap();
    for _ in 0..220 {
        eprintln!("{}", "\u{263a}".repeat(900));
    }
    loop {
        std::thread::park();
    }
}

#[tokio::test]
async fn startup_timeout_and_service_failure_reset() {
    let temp = tempfile::tempdir().unwrap();
    let boot = temp.path().join("boot");
    let folder = temp.path().join("bundle");
    std::fs::create_dir(&boot).unwrap();
    std::fs::create_dir(&folder).unwrap();
    std::fs::write(
        folder.join(".bundle.yaml"),
        b"entry: entry.txt\ntype: type.yaml\n",
    )
    .unwrap();
    std::fs::write(folder.join("entry.txt"), b"fixture").unwrap();
    std::fs::write(folder.join("type.yaml"), b"contentType: text/plain").unwrap();
    let host = configured_host(&temp, Some(&boot), |config| config.restart.max_failures = 1);
    let server = RpcServer::new(host.clone(), RpcConfig::new("test-data".into())).unwrap();
    let mut peer = Peer::connect(&server);
    let mut c = Contract::new();
    let bundle = peer
        .ok(&mut c, "fs.importPath", json!({"localPath":folder}))
        .await;
    peer.ok(
        &mut c,
        "app.install",
        json!({"appId":"app","appCid":bundle["cid"]}),
    )
    .await;
    peer.send(
        "instance.start",
        json!({"launch":{"kind":"app","appId":"app"}}),
    )
    .await;
    let expired = next_boot(&boot).await;
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(31)).await;
    tokio::time::resume();
    let failure = peer.read().await;
    c.error("instance.start", &failure, "instance.startupFailed");
    assert_eq!(failure["error"]["data"]["details"]["kind"], "helloTimeout");
    let mut late = Peer::connect(&server);
    c.error(
        "instance.hello",
        &late
            .call("instance.hello", json!({"ticket":expired["ticket"]}))
            .await,
        "auth.forbidden",
    );
    late.close().await;

    let service = json!({"serviceId":"unit"});
    let exit = boot.join("exit-before-hello.flag");
    std::fs::write(&exit, []).unwrap();
    c.error(
        "instance.start",
        &peer
            .call(
                "instance.start",
                json!({"launch":{"kind":"app","appId":"app"}}),
            )
            .await,
        "instance.startupFailed",
    );
    peer.ok(
        &mut c,
        "service.set",
        json!({"serviceId":"unit","appId":"app"}),
    )
    .await;
    peer.ok(&mut c, "service.enable", service.clone()).await;
    let failed = timeout(WAIT, async {
        loop {
            let result = peer.ok(&mut c, "service.get", service.clone()).await;
            if result["service"]["runtime"]["state"] == "failed" {
                break result["service"].clone();
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(failed["enabled"], true);
    c.error(
        "service.enable",
        &peer.call("service.enable", service.clone()).await,
        "service.failed",
    );
    std::fs::remove_file(exit).unwrap();
    peer.ok(
        &mut c,
        "service.enable",
        json!({"serviceId":"unit","resetFailure":true}),
    )
    .await;
    let mut app = Peer::connect(&server);
    let intro = next_boot(&boot).await;
    app.ok(&mut c, "instance.hello", json!({"ticket":intro["ticket"]}))
        .await;
    timeout(WAIT, async {
        loop {
            let result = peer.ok(&mut c, "service.get", service.clone()).await;
            if result["service"]["runtime"]["state"] == "running" {
                assert_eq!(result["service"]["consecutiveFailures"], 0);
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    peer.ok(&mut c, "service.disable", service).await;
    app.close().await;
    peer.close().await;
    server.shutdown().await;
    host.shutdown().await.unwrap();
}

async fn next_boot(dir: &Path) -> Value {
    timeout(WAIT, async {
        loop {
            if let Some(path) = std::fs::read_dir(dir)
                .unwrap()
                .flatten()
                .map(|file| file.path())
                .find(|file| file.extension().is_none())
            {
                let bytes = std::fs::read(&path).unwrap();
                std::fs::remove_file(path).unwrap();
                break serde_json::from_slice(&bytes).unwrap();
            }
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap()
}

async fn data(server: &RpcServer, ticket: &Value) -> DuplexStream {
    let (mut client, transport) = tokio::io::duplex(64 * 1024);
    let server = server.clone();
    tokio::spawn(async move {
        server.serve_data(transport).await.unwrap();
    });
    handshake(&mut client, ticket).await;
    client
}

async fn handshake(io: &mut (impl AsyncRead + AsyncWrite + Unpin), ticket: &Value) {
    let mut bytes = b"IPAB\x01".to_vec();
    bytes.extend(URL_SAFE_NO_PAD.decode(ticket.as_str().unwrap()).unwrap());
    assert_eq!(bytes.len(), 37);
    io.write_all(&bytes).await.unwrap();
    assert_eq!(timeout(WAIT, io.read_u8()).await.unwrap().unwrap(), 0);
}

async fn upload(io: &mut (impl AsyncRead + AsyncWrite + Unpin), bytes: &[u8]) {
    for chunk in bytes.chunks(1024 * 1024) {
        io.write_u32(chunk.len() as u32).await.unwrap();
        io.write_all(chunk).await.unwrap();
    }
    io.write_u32(0).await.unwrap();
    assert_eq!(timeout(WAIT, io.read_u8()).await.unwrap().unwrap(), 0);
}

async fn download(io: &mut (impl AsyncRead + AsyncWrite + Unpin)) -> Vec<u8> {
    let mut out = Vec::new();
    loop {
        let size = timeout(WAIT, io.read_u32()).await.unwrap().unwrap() as usize;
        if size == 0 {
            break;
        }
        assert!(size <= 1024 * 1024);
        let start = out.len();
        out.resize(start + size, 0);
        io.read_exact(&mut out[start..]).await.unwrap();
    }

    io.write_u8(0).await.unwrap();
    out
}

async fn rejected_ticket(server: &RpcServer, ticket: &Value) {
    let (mut client, transport) = tokio::io::duplex(64);
    let server = server.clone();
    let task = tokio::spawn(async move { server.serve_data(transport).await.unwrap() });
    let mut bytes = b"IPAB\x01".to_vec();
    bytes.extend(URL_SAFE_NO_PAD.decode(ticket.as_str().unwrap()).unwrap());
    client.write_all(&bytes).await.unwrap();
    assert_eq!(client.read(&mut [0; 1]).await.unwrap(), 0);
    task.await.unwrap();
}

#[test]
fn frozen_catalog_and_closed_output_branches() {
    let contract = Contract::new();
    assert_eq!(contract.doc["openrpc"], "1.3.2");
    assert_eq!(contract.doc["info"]["version"], "1.0.0");
    assert_eq!(
        contract.doc["components"]["schemas"]
            .as_object()
            .unwrap()
            .len(),
        35
    );
    let names: HashSet<_> = Method::ALL.iter().map(|m| m.name()).collect();
    let specs = contract.doc["methods"].as_array().unwrap();
    let declared = specs
        .iter()
        .map(|m| m["name"].as_str().unwrap())
        .collect::<HashSet<_>>();
    assert_eq!(specs.len(), 37);
    assert_eq!(declared.len(), specs.len());
    assert_eq!(names, declared);
    assert_eq!(
        names
            .iter()
            .map(|name| name.split_once('.').unwrap().0)
            .collect::<HashSet<_>>()
            .len(),
        7
    );
    assert_eq!(
        Method::ALL
            .iter()
            .filter(|m| m.direction() == Direction::Call)
            .count(),
        34
    );
    for method in Method::ALL {
        let spec = contract.method(method.name());
        assert_eq!(spec["paramStructure"], "by-name");
        assert_eq!(
            spec["x-direction"],
            match method.direction() {
                Direction::Call => "client-to-server",
                Direction::Instance => "server-to-instance",
                Direction::Peer => "server-to-peer",
            }
        );
        assert_eq!(
            spec["x-notification"].as_bool().unwrap_or(false),
            method.direction() == Direction::Peer
        );
        for entry in spec["errors"].as_array().into_iter().flatten() {
            assert!(contract
                .doc
                .pointer(entry["$ref"].as_str().unwrap().strip_prefix('#').unwrap())
                .is_some());
        }
        contract.validator(&contract.params(method.name()));
        contract.validator(&spec["result"]["schema"]);
    }
    let errors = contract.doc["components"]["errors"].as_object().unwrap();
    assert_eq!(DOMAINS.len(), 31);
    assert_eq!(errors.len(), 31);
    let mut observed = HashSet::new();
    for domain in DOMAINS {
        let frame = serde_json::to_value(Fault::from(*domain)).unwrap();
        let (key, spec) = errors
            .iter()
            .find(|(_, e)| e["code"] == frame["code"])
            .unwrap();
        assert!(observed.insert(key));
        assert_eq!(spec["data"], frame["data"]);
    }
    for (schema, bad) in [
        (
            "DirEntry",
            json!({"kind":"directory","name":"x","cid":PORTABLE_RAW,"sizeBytes":0}),
        ),
        ("NodeDetails", json!({"kind":"bundle","sizeBytes":0})),
        (
            "ServiceRuntime",
            json!({"state":"stopped","activeInstanceId":"x"}),
        ),
        ("InstanceInfo", json!({"kind":"service","idleTimeoutMs":5})),
        (
            "EventNotification",
            json!({"kind":"application","subscriptionId":"x","instanceId":"y","name":"z","cursor":3}),
        ),
    ] {
        assert!(!contract
            .validator(&contract.doc["components"]["schemas"][schema])
            .is_valid(&bad));
    }
}

#[tokio::test]
async fn ndjson_bounds_id_paths_and_notification_side_effects() {
    let temp = tempfile::tempdir().unwrap();
    let host = host(&temp, None);
    let server = RpcServer::new(host.clone(), RpcConfig::new("test-data".into())).unwrap();
    let mut peer = Peer::connect(&server);
    let before = host.cursor().unwrap();
    for (line, code) in [
        ("[]", -32600),
        ("{", -32700),
        (
            r#"{"jsonrpc":"2.0","id":1,"id":2,"method":"system.info","params":{}}"#,
            -32600,
        ),
        (
            r#"{"jsonrpc":"2.0","id":1e5,"method":"system.info","params":{}}"#,
            -32600,
        ),
        (
            r#"{"jsonrpc":"2.0","id":9007199254740992,"method":"system.info","params":{}}"#,
            -32600,
        ),
        (
            r#"{"jsonrpc":"2.0","id":null,"method":"system.info","params":{}}"#,
            -32600,
        ),
        (
            r#"{"jsonrpc":"2.0","id":1,"method":"system.info","params":[]}"#,
            -32602,
        ),
        (
            r#"{"jsonrpc":"2.0","id":1,"method":"system.gc","params":{"maxBlocks":9007199254740992}}"#,
            -32602,
        ),
        (
            r#"{"jsonrpc":"2.0","id":1,"method":"instance.message","params":{}}"#,
            -32601,
        ),
    ] {
        peer.io
            .write_all(format!("{line}\n").as_bytes())
            .await
            .unwrap();
        let rsp = peer.read().await;
        assert_eq!(rsp["error"]["code"], code, "{line}");
        if code == -32600 {
            assert!(rsp["id"].is_null());
        }
    }
    for (bytes, code) in [(126, None), (127, Some(-32600))] {
        let id = "a".repeat(bytes);
        peer.write(&json!({"jsonrpc":"2.0","id":id,"method":"system.info","params":{}}))
            .await;
        let response = peer.read().await;
        if let Some(code) = code {
            assert_eq!(response["error"]["code"], code);
            assert!(response["id"].is_null());
        } else {
            assert_eq!(response["id"], id);
        }
    }
    let path = format!("/{}", "\u{e9}".repeat(2048));
    assert_eq!(
        peer.call(
            "fs.stat",
            json!({"target":{"kind":"root","root":"shared","path":path}})
        )
        .await["error"]["code"],
        -32600
    );
    peer.io.write_all(br#"{"jsonrpc":"2.0","method":"fs.write","params":{"root":"shared","changes":[{"op":"mkdir","path":"/silent"}]}}
{"jsonrpc":"2.0","id":"barrier","method":"system.info","params":{}}
"#).await.unwrap();
    assert_eq!(peer.read().await["id"], "barrier");
    assert_eq!(host.cursor().unwrap(), before);
    let base = b"{\"jsonrpc\":\"2.0\",\"id\":0,\"method\":\"system.info\",\"params\":{}}";
    for size in [MAX_FRAME, MAX_FRAME + 1] {
        let mut frame = base.to_vec();
        frame.resize(size - 1, b' ');
        frame.push(b'\n');
        if let Err(error) = peer.io.write_all(&frame).await {
            assert_eq!(size, MAX_FRAME + 1);
            assert_eq!(error.kind(), std::io::ErrorKind::BrokenPipe);
        }
        let response = peer.read().await;
        if size == MAX_FRAME {
            assert_eq!(response["id"], 0);
        } else {
            assert_eq!(response["error"]["code"], -32005);
        }
    }
    assert_eq!(
        timeout(WAIT, peer.io.read_u8())
            .await
            .unwrap()
            .unwrap_err()
            .kind(),
        std::io::ErrorKind::UnexpectedEof
    );
    for limit in [MAX_RELAY_FRAME, MAX_FRAME] {
        let mut frame = json!({"jsonrpc":"2.0","id":"\\\"","result":""});
        let overhead = codec::encode(&frame, MAX_FRAME).unwrap().len();
        frame["result"] = "a".repeat(limit - overhead).into();
        assert_eq!(codec::encode(&frame, limit).unwrap().len(), limit);
        frame["result"] = "a".repeat(limit - overhead + 1).into();
        assert!(matches!(
            codec::encode(&frame, limit),
            Err(codec::EncodeError::Limit)
        ));
    }
    peer.close().await;
    server.shutdown().await;
    host.shutdown().await.unwrap();
}

#[tokio::test]
async fn real_host_all_methods_and_directive_290() {
    let temp = tempfile::tempdir().unwrap();
    let boot = temp.path().join("boot");
    std::fs::create_dir(&boot).unwrap();
    let host = host(&temp, Some(&boot));
    let server = RpcServer::new(host.clone(), RpcConfig::new("test-data".into())).unwrap();
    let mut c = Contract::new();
    let mut peer = Peer::connect(&server);
    let info = peer.ok(&mut c, "system.info", json!({})).await;
    assert_eq!(info["limits"]["maxStreamBytes"], 8_589_934_592_u64);
    peer.ok(&mut c, "system.gc", json!({})).await;
    let folder = temp.path().join("bundle");
    std::fs::create_dir(&folder).unwrap();
    std::fs::write(
        folder.join(".bundle.yaml"),
        b"entry: entry.txt\ntype: type.yaml\n",
    )
    .unwrap();
    std::fs::write(folder.join("entry.txt"), b"fixture").unwrap();
    std::fs::write(folder.join("type.yaml"), b"contentType: text/plain").unwrap();
    let imported = peer
        .ok(&mut c, "fs.importPath", json!({"localPath":folder}))
        .await;
    assert_eq!(imported["kind"], "bundle");
    let bundle = &imported["cid"];
    let target = json!({"kind":"cid","cid":bundle});
    let stat = peer.ok(&mut c, "fs.stat", json!({"target":target})).await;
    let tid = &stat["details"]["bundle"]["tid"];
    peer.ok(
        &mut c,
        "fs.exportPath",
        json!({"target":target,"localPath":temp.path().join("copy")}),
    )
    .await;
    assert_eq!(
        std::fs::read(temp.path().join("copy").join("entry.txt")).unwrap(),
        b"fixture"
    );
    let out = peer
        .ok(&mut c, "fs.list", json!({"target":target,"limit":1}))
        .await;
    assert_eq!(out["entries"].as_array().unwrap().len(), 1);
    let page = out["nextPageCursor"].clone();
    let next = peer
        .ok(
            &mut c,
            "fs.list",
            json!({"target":target,"pageCursor":page,"limit":1}),
        )
        .await;
    assert_ne!(next["entries"][0]["name"], out["entries"][0]["name"]);

    let mut watcher = Peer::connect(&server);
    let sub = watcher.ok(&mut c, "events.subscribe", json!({"subscription":{"kind":"authority","topics":[{"topic":"fs","roots":["shared"]}]}})).await;
    let changed = peer.ok(&mut c, "fs.write", json!({"root":"shared","changes":[{"op":"set","path":"/bundle","cid":bundle,"condition":{"kind":"mustNotExist"}}]})).await;
    assert_eq!(changed["changed"], true);
    let event = watcher.read().await;
    c.server_call("events.notify", &event, false);
    assert_eq!(
        event["params"]["event"]["subscriptionId"],
        sub["subscriptionId"]
    );
    watcher
        .ok(
            &mut c,
            "events.unsubscribe",
            json!({"subscriptionId":sub["subscriptionId"]}),
        )
        .await;

    let car_range =
        json!({"spec":{"direction":"download","target":target,"car":true,"range":{"start":0}}});
    assert!(!c.validator(&c.params("fs.openStream")).is_valid(&car_range));
    let rejected = peer.call("fs.openStream", car_range).await;
    assert_eq!(
        rejected["error"],
        json!({"code":-32602,"message":"Invalid params"})
    );
    let file = json!({"kind":"cid","cid":bundle,"path":"/entry.txt"});
    for range in [
        json!({"start":3,"endInclusive":2}),
        json!({"start":0,"endInclusive":7}),
    ] {
        let params =
            json!({"spec":{"direction":"download","target":file,"car":false,"range":range}});
        c.check(&c.params("fs.openStream"), &params);
        c.error(
            "fs.openStream",
            &peer.call("fs.openStream", params).await,
            "fs.invalidRange",
        );
    }

    finish_contract_fixture(
        (host, server, c, peer, watcher),
        (&boot, bundle, tid, target, file),
    )
    .await;
}

#[tokio::test(start_paused = true)]
async fn stream_ownership_expiry_and_failure_cleanup() {
    let temp = tempfile::tempdir().unwrap();
    let host = host(&temp, None);
    let mut config = RpcConfig::new("test-data".into());
    config.max_stream_bytes = 8;
    let server = RpcServer::new(host.clone(), config).unwrap();
    let mut owner = Peer::connect(&server);
    let mut other = Peer::connect(&server);
    let contract = Contract::new();
    let issue = json!({"spec":{"direction":"upload"}});
    let expires = owner.call("fs.openStream", issue.clone()).await["result"].clone();
    tokio::time::advance(Duration::from_secs(30)).await;
    rejected_ticket(&server, &expires["ticket"]).await;
    contract.error(
        "fs.finishStream",
        &owner
            .call("fs.finishStream", json!({"streamId":expires["streamId"]}))
            .await,
        "fs.streamNotFound",
    );

    for (bytes, code) in [
        (&b"\x00\x00"[..], "fs.streamIncomplete"),
        (&b"\x00\x00\x00\x03x"[..], "fs.streamIncomplete"),
        (&b"\x00\x00\x00\x09"[..], "common.limitExceeded"),
        (&b"\x00\x10\x00\x01"[..], "common.limitExceeded"),
    ] {
        let issued = owner.call("fs.openStream", issue.clone()).await["result"].clone();
        let stream = json!({"streamId":issued["streamId"]});
        let mut active = data(&server, &issued["ticket"]).await;
        rejected_ticket(&server, &issued["ticket"]).await;
        contract.error(
            "fs.abortStream",
            &other.call("fs.abortStream", stream.clone()).await,
            "fs.streamNotFound",
        );
        active.write_all(bytes).await.unwrap();
        active.shutdown().await.unwrap();
        assert_eq!(active.read(&mut [0; 1]).await.unwrap(), 0);
        contract.error(
            "fs.finishStream",
            &owner.call("fs.finishStream", stream.clone()).await,
            code,
        );
        contract.error(
            "fs.finishStream",
            &owner.call("fs.finishStream", stream).await,
            "fs.streamNotFound",
        );
    }
    let declared = owner
        .call(
            "fs.openStream",
            json!({"spec":{"direction":"upload","declaredSizeBytes":2}}),
        )
        .await["result"]
        .clone();
    let mut active = data(&server, &declared["ticket"]).await;
    active.write_u32(0).await.unwrap();
    assert_eq!(active.read(&mut [0; 1]).await.unwrap(), 0);
    contract.error(
        "fs.finishStream",
        &owner
            .call("fs.finishStream", json!({"streamId":declared["streamId"]}))
            .await,
        "fs.streamIncomplete",
    );

    let idle = owner.call("fs.openStream", issue.clone()).await["result"].clone();
    let mut active = data(&server, &idle["ticket"]).await;
    tokio::time::advance(Duration::from_secs(60)).await;
    assert_eq!(active.read(&mut [0; 1]).await.unwrap(), 0);
    contract.error(
        "fs.finishStream",
        &owner
            .call("fs.finishStream", json!({"streamId":idle["streamId"]}))
            .await,
        "fs.streamIncomplete",
    );

    // An acknowledged but unfinished upload is pinned without a durable staging window.
    let prepared = owner.call("fs.openStream", issue.clone()).await["result"].clone();
    let mut transport = data(&server, &prepared["ticket"]).await;
    upload(&mut transport, b"abcdefgh").await;
    assert_eq!(transport.read(&mut [0; 1]).await.unwrap(), 0);
    let target =
        json!({"kind":"cid","cid":"bafkreie4k3gfdm3uyo5breqq2w3njp2xpegtkhewyr6aegioz4pegbrvvm"});
    owner.call("system.gc", json!({})).await;
    assert_eq!(
        owner.call("fs.stat", json!({"target":target})).await["result"]["details"]["sizeBytes"],
        8
    );
    assert_eq!(
        owner
            .call("fs.abortStream", json!({"streamId":prepared["streamId"]}))
            .await["result"],
        json!({})
    );
    owner.call("system.gc", json!({})).await;
    contract.error(
        "fs.stat",
        &owner.call("fs.stat", json!({"target":target})).await,
        "fs.notFound",
    );

    let mut issued = Vec::new();
    for _ in 0..4 {
        let rsp = owner.call("fs.openStream", issue.clone()).await;
        assert!(rsp.get("result").is_some(), "{rsp}");
        issued.push(rsp["result"].clone());
    }
    contract.error(
        "fs.openStream",
        &owner.call("fs.openStream", issue.clone()).await,
        "common.limitExceeded",
    );
    let mut active = data(&server, &issued[0]["ticket"]).await;
    owner.close().await;
    assert_eq!(active.read(&mut [0; 1]).await.unwrap(), 0);
    for stream in &issued[1..] {
        rejected_ticket(&server, &stream["ticket"]).await;
    }
    assert!(other
        .call("fs.openStream", issue)
        .await
        .get("result")
        .is_some());
    other.close().await;
    server.shutdown().await;
    host.shutdown().await.unwrap();
}

#[tokio::test]
async fn authority_replay_and_overflow_are_distinct_from_application_delivery() {
    let temp = tempfile::tempdir().unwrap();
    let host = configured_host(&temp, None, |c| c.events.ring_capacity = 2);
    let server = RpcServer::new(host.clone(), RpcConfig::new("test-data".into())).unwrap();
    let mut control = Peer::connect(&server);
    let mut c = Contract::new();
    let start = control.ok(&mut c, "system.info", json!({})).await["cursor"]
        .as_u64()
        .unwrap();
    for i in 0..3 {
        control
            .ok(
                &mut c,
                "fs.write",
                json!({"root":"local","changes":[{"op":"mkdir","path":format!("/{i}")}]}),
            )
            .await;
    }
    timeout(WAIT, async {
        while host.cursor().unwrap() < start + 3 {
            sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap();
    c.error(
        "events.subscribe",
        &control
            .call(
                "events.subscribe",
                json!({"subscription":{"kind":"authority","after":start}}),
            )
            .await,
        "events.resyncRequired",
    );
    c.error(
        "events.subscribe",
        &control
            .call(
                "events.subscribe",
                json!({"subscription":{"kind":"authority","after":start+4}}),
            )
            .await,
        "events.resyncRequired",
    );
    let subscription = control
        .ok(
            &mut c,
            "events.subscribe",
            json!({"subscription":{"kind":"authority","after":start+1}}),
        )
        .await;
    for cursor in [start + 2, start + 3] {
        let message = control.read().await;
        c.server_call("events.notify", &message, false);
        assert_eq!(message["params"]["event"]["cursor"], cursor);
        assert_eq!(
            message["params"]["event"]["subscriptionId"],
            subscription["subscriptionId"]
        );
    }
    control
        .ok(
            &mut c,
            "events.unsubscribe",
            json!({"subscriptionId":subscription["subscriptionId"]}),
        )
        .await;

    // An unbuffered transport stalls on the first event while the Host ring advances.
    let (client, remote) = tokio::io::duplex(1);
    let server2 = server.clone();
    let task = tokio::spawn(async move { server2.serve_control(remote).await });
    let mut slow = Peer {
        io: BufReader::new(client),
        id: 0,
        task,
    };
    let sub = slow
        .ok(
            &mut c,
            "events.subscribe",
            json!({"subscription":{"kind":"authority"}}),
        )
        .await;
    control
        .ok(
            &mut c,
            "fs.write",
            json!({"root":"local","changes":[{"op":"mkdir","path":"/first"}]}),
        )
        .await;
    let first_byte = timeout(WAIT, slow.io.read_u8()).await.unwrap().unwrap();
    assert_eq!(first_byte, b'{');
    for i in 4..8 {
        control
            .ok(
                &mut c,
                "fs.write",
                json!({"root":"local","changes":[{"op":"mkdir","path":format!("/{i}")}]}),
            )
            .await;
    }
    timeout(WAIT, async {
        while host.cursor().unwrap() < start + 8 {
            sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap();
    let mut first = vec![first_byte];
    slow.io.read_until(b'\n', &mut first).await.unwrap();
    c.server_call(
        "events.notify",
        &serde_json::from_slice(&first).unwrap(),
        false,
    );
    let message = slow.read().await;
    c.server_call("events.resyncRequired", &message, false);
    assert_eq!(message["params"]["reason"], "bufferOverflow");
    assert_eq!(message["params"]["subscriptionId"], sub["subscriptionId"]);
    slow.close().await;
    control.close().await;
    server.shutdown().await;
    host.shutdown().await.unwrap();
}

#[tokio::test]
async fn platform_byte_transport_and_no_follow_paths() {
    let temp = tempfile::tempdir().unwrap();
    let host = host(&temp, None);
    let mut c = Contract::new();
    #[cfg(windows)]
    let (endpoint, mut client, remote) = {
        use tokio::net::windows::named_pipe::{ClientOptions, PipeMode, ServerOptions};
        let endpoint = format!(r"\\.\pipe\ipab-rpc-test-{}", uuid::Uuid::new_v4());
        let remote = ServerOptions::new()
            .pipe_mode(PipeMode::Byte)
            .reject_remote_clients(true)
            .create(&endpoint)
            .unwrap();
        let client = ClientOptions::new().open(&endpoint).unwrap();
        remote.connect().await.unwrap();
        (endpoint, client, remote)
    };
    #[cfg(unix)]
    let (endpoint, mut client, remote) = {
        use std::os::unix::fs::PermissionsExt;
        use tokio::net::{UnixListener, UnixStream};
        let path = temp.path().join("data.sock");
        let listener = UnixListener::bind(&path).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        let client = UnixStream::connect(&path).await.unwrap();
        (
            path.to_str().unwrap().to_owned(),
            client,
            listener.accept().await.unwrap().0,
        )
    };
    let server = RpcServer::new(host.clone(), RpcConfig::new(endpoint.clone())).unwrap();
    let mut peer = Peer::connect(&server);
    let open = peer
        .ok(
            &mut c,
            "fs.openStream",
            json!({"spec":{"direction":"upload"}}),
        )
        .await;
    assert_eq!(open["dataEndpoint"], endpoint);
    let engine = server.clone();
    let worker = tokio::spawn(async move {
        engine.serve_data(remote).await.unwrap();
    });
    handshake(&mut client, &open["ticket"]).await;
    upload(&mut client, b"named byte transport").await;
    worker.await.unwrap();
    let finished = peer
        .ok(
            &mut c,
            "fs.finishStream",
            json!({"streamId":open["streamId"]}),
        )
        .await;
    let target = json!({"kind":"cid","cid":finished["cid"]});
    let dir = temp.path().join("actual");
    let link = temp.path().join("link");
    std::fs::create_dir(&dir).unwrap();
    std::fs::write(dir.join("input"), b"old").unwrap();
    #[cfg(unix)]
    std::os::unix::fs::symlink(&dir, &link).unwrap();
    #[cfg(windows)]
    {
        let status = std::process::Command::new("powershell.exe")
                .args(["-NoProfile", "-NonInteractive", "-Command", "$ErrorActionPreference='Stop'; New-Item -ItemType Junction -Path $env:IPAB_TEST_LINK -Target $env:IPAB_TEST_TARGET | Out-Null"])
                .env("IPAB_TEST_LINK", &link).env("IPAB_TEST_TARGET", &dir).status().unwrap();
        assert!(status.success());
    }
    c.error(
        "fs.importPath",
        &peer
            .call("fs.importPath", json!({"localPath":link.join("input")}))
            .await,
        "fs.invalidPath",
    );
    c.error(
        "fs.exportPath",
        &peer
            .call(
                "fs.exportPath",
                json!({"target":target,"localPath":link.join("input"),"overwrite":true}),
            )
            .await,
        "fs.invalidPath",
    );
    c.error(
        "fs.exportPath",
        &peer
            .call(
                "fs.exportPath",
                json!({"target":target,"localPath":dir.join("input")}),
            )
            .await,
        "fs.targetExists",
    );
    assert_eq!(std::fs::read(dir.join("input")).unwrap(), b"old");
    peer.ok(
        &mut c,
        "fs.exportPath",
        json!({"target":target,"localPath":dir.join("input"),"overwrite":true}),
    )
    .await;
    assert_eq!(
        std::fs::read(dir.join("input")).unwrap(),
        b"named byte transport"
    );
    peer.close().await;
    server.shutdown().await;
    host.shutdown().await.unwrap();
}
async fn finish_contract_fixture(
    (host, server, mut c, mut peer, mut watcher): (Host, RpcServer, Contract, Peer, Peer),
    (boot, bundle, tid, target, file): (&Path, &Value, &Value, Value, Value),
) {
    let up = peer
        .ok(
            &mut c,
            "fs.openStream",
            json!({"spec":{"direction":"upload","declaredSizeBytes":7}}),
        )
        .await;
    assert!(up.get("car").is_none());
    assert_eq!(up["maxTotalBytes"], 8_589_934_592_u64);
    c.error(
        "fs.openStream",
        &peer
            .call(
                "fs.openStream",
                json!({"spec":{"direction":"upload","declaredSizeBytes":8_589_934_593_u64}}),
            )
            .await,
        "common.limitExceeded",
    );
    let stream_id = json!({"streamId":up["streamId"]});
    c.error(
        "fs.finishStream",
        &watcher.call("fs.finishStream", stream_id.clone()).await,
        "fs.streamNotFound",
    );
    c.error(
        "fs.finishStream",
        &peer.call("fs.finishStream", stream_id.clone()).await,
        "fs.streamIncomplete",
    );
    upload(&mut data(&server, &up["ticket"]).await, b"fixture").await;
    let receipt = peer.ok(&mut c, "fs.finishStream", stream_id).await;
    assert_eq!(receipt["sizeBytes"], 7);
    let dl = peer.ok(&mut c, "fs.openStream", json!({"spec":{"direction":"download","target":file,"range":{"start":1,"endInclusive":4}}})).await;
    assert_eq!(dl["totalSizeBytes"], 4);
    assert_eq!(dl["maxTotalBytes"], 8_589_934_592_u64);
    assert_eq!(
        download(&mut data(&server, &dl["ticket"]).await).await,
        b"ixtu"
    );
    peer.ok(
        &mut c,
        "fs.finishStream",
        json!({"streamId":dl["streamId"]}),
    )
    .await;
    let dl = peer
        .ok(
            &mut c,
            "fs.openStream",
            json!({"spec":{"direction":"download","car":true,"target":target}}),
        )
        .await;
    assert!(dl.get("totalSizeBytes").is_none());
    assert_eq!(dl["maxTotalBytes"], 8_589_934_592_u64);
    let archive = download(&mut data(&server, &dl["ticket"]).await).await;
    peer.ok(
        &mut c,
        "fs.finishStream",
        json!({"streamId":dl["streamId"]}),
    )
    .await;
    let up = peer
        .ok(
            &mut c,
            "fs.openStream",
            json!({"spec":{"direction":"upload","car":true}}),
        )
        .await;
    upload(&mut data(&server, &up["ticket"]).await, &archive).await;
    assert_eq!(
        peer.ok(
            &mut c,
            "fs.finishStream",
            json!({"streamId":up["streamId"]})
        )
        .await["cid"],
        *bundle
    );
    let up = peer
        .ok(
            &mut c,
            "fs.openStream",
            json!({"spec":{"direction":"upload"}}),
        )
        .await;
    peer.ok(&mut c, "fs.abortStream", json!({"streamId":up["streamId"]}))
        .await;

    peer.ok(
        &mut c,
        "app.install",
        json!({"appId":"fixture","appCid":bundle}),
    )
    .await;
    peer.ok(&mut c, "app.list", json!({})).await;
    let full = peer.ok(&mut c, "registry.set", json!({"artifactTid":tid,"appIds":["fixture","fixture"],"title":"T","description":"D","defaultAppId":"fixture"})).await;
    assert_eq!(full["binding"]["appIds"], json!(["fixture"]));
    assert_eq!(
        peer.ok(
            &mut c,
            "registry.resolve",
            json!({"query":{"kind":"target","target":target}})
        )
        .await["appId"],
        "fixture"
    );
    let thin = peer
        .ok(
            &mut c,
            "registry.set",
            json!({"artifactTid":tid,"appIds":["fixture"],"expectedRev":full["binding"]["rev"]}),
        )
        .await;
    for key in ["title", "description", "defaultAppId"] {
        assert!(thin["binding"].get(key).is_none());
    }
    c.error("registry.set", &peer.call("registry.set", json!({"artifactTid":tid,"appIds":["fixture"],"expectedRev":full["binding"]["rev"]})).await, "common.conflict");
    assert_eq!(
        peer.ok(&mut c, "registry.get", json!({"artifactTid":tid}))
            .await["binding"],
        thin["binding"]
    );
    peer.ok(&mut c, "registry.list", json!({})).await;
    peer.ok(
        &mut c,
        "registry.delete",
        json!({"artifactTid":tid,"expectedRev":thin["binding"]["rev"]}),
    )
    .await;
    peer.ok(&mut c, "service.set", json!({"serviceId":"svc","appId":"fixture","title":"T","description":"D","appArgs":["--a"]})).await;
    let thin = peer
        .ok(
            &mut c,
            "service.set",
            json!({"serviceId":"svc","appId":"fixture"}),
        )
        .await;
    assert_eq!(thin["service"]["appArgs"], json!([]));
    assert_eq!(thin["service"]["enabled"], false);
    assert!(thin["service"].get("title").is_none());
    peer.ok(&mut c, "service.list", json!({})).await;
    peer.ok(&mut c, "service.get", json!({"serviceId":"svc"}))
        .await;

    let start =
        json!({"launch":{"kind":"app","appId":"fixture","target":target},"idleTimeoutMs":0});
    peer.send("instance.start", start.clone()).await;
    let initiation = next_boot(boot).await;
    let mut app = Peer::connect(&server);
    let ticket = json!({"ticket":initiation["ticket"]});
    let hello = app.ok(&mut c, "instance.hello", ticket.clone()).await;
    let end = peer.read().await;
    assert_eq!(end["id"], peer.id);
    c.success("instance.start", &start, &end["result"]);
    let id = &hello["instance"]["instanceId"];
    assert_eq!(end["result"]["instance"]["instanceId"], *id);
    c.error(
        "instance.hello",
        &peer.call("instance.hello", ticket).await,
        "auth.forbidden",
    );
    peer.ok(&mut c, "instance.list", json!({})).await;
    let plain = peer
        .ok(&mut c, "instance.get", json!({"instanceId":id}))
        .await;
    assert_eq!(plain["kind"], "snapshot");
    let logged = peer
        .ok(
            &mut c,
            "instance.get",
            json!({"instanceId":id,"includeLogs":true}),
        )
        .await;
    assert_eq!(logged["kind"], "withLogs");
    assert!(serde_json::to_vec(&logged["logs"]).unwrap().len() <= 65536);
    assert!(logged["logs"]
        .as_array()
        .unwrap()
        .iter()
        .all(|line| line["text"].as_str().unwrap().len() <= 2048));

    let sub = watcher
        .ok(
            &mut c,
            "events.subscribe",
            json!({"subscription":{"kind":"application","instanceId":id}}),
        )
        .await;
    app.ok(
        &mut c,
        "events.publish",
        json!({"name":"ping","payload":null}),
    )
    .await;
    let broadcast = watcher.read().await;
    c.server_call("events.notify", &broadcast, false);
    assert_eq!(broadcast["params"]["event"]["instanceId"], *id);
    assert_eq!(
        broadcast["params"]["event"]["subscriptionId"],
        sub["subscriptionId"]
    );
    assert_eq!(
        broadcast["params"]["event"].get("payload"),
        Some(&Value::Null)
    );
    c.error(
        "events.publish",
        &peer
            .call("events.publish", json!({"name":"forbidden"}))
            .await,
        "auth.forbidden",
    );
    peer.ok(
        &mut c,
        "instance.notify",
        json!({"instanceId":id,"method":"changed"}),
    )
    .await;
    c.server_call("instance.message", &app.read().await, false);
    let req1 = json!({"instanceId":id,"method":"rpc.discover","params":null});
    let req2 = json!({"instanceId":id,"method":"test.fail"});
    peer.send("instance.request", req1.clone()).await;
    watcher.id = peer.id - 1; // Identical caller IDs on independent connections.
    watcher.send("instance.request", req2.clone()).await;
    let first = app.read().await;
    let second = app.read().await;
    let (discover, fail) = if first["params"]["method"] == "rpc.discover" {
        (first, second)
    } else {
        (second, first)
    };
    c.server_call("instance.message", &discover, true);
    c.server_call("instance.message", &fail, true);
    assert_eq!(discover["params"].get("params"), Some(&Value::Null));
    assert_ne!(discover["id"], fail["id"]);
    peer.write(&json!({"jsonrpc":"2.0","id":discover["id"],"result":"wrong source"}))
        .await;
    app.write(&json!({"jsonrpc":"2.0","id":fail["id"],"error":{"code":23,"message":"app fault","data":null}})).await;
    app.write(&json!({"jsonrpc":"2.0","id":discover["id"],"result":null}))
        .await;
    let error = watcher.read().await;
    let good = peer.read().await;
    assert_eq!(error["id"], good["id"]);
    assert_eq!(good["result"], json!({"ok":true,"result":null}));
    assert_eq!(
        error["result"],
        json!({"ok":false,"error":{"code":23,"message":"app fault","data":null}})
    );
    c.success("instance.request", &req1, &good["result"]);
    c.success("instance.request", &req2, &error["result"]);

    verify_pending_isolation(&server, boot, &mut c, &mut peer, &mut app, id).await;

    peer.ok(
        &mut c,
        "instance.stop",
        json!({"instanceId":id,"mode":{"kind":"force"}}),
    )
    .await;
    app.close().await;
    peer.ok(&mut c, "service.enable", json!({"serviceId":"svc"}))
        .await;
    peer.ok(
        &mut c,
        "service.disable",
        json!({"serviceId":"svc","mode":{"kind":"force"}}),
    )
    .await;
    peer.ok(&mut c, "service.delete", json!({"serviceId":"svc"}))
        .await;
    peer.ok(&mut c, "app.uninstall", json!({"appId":"fixture"}))
        .await;
    let expected = Method::ALL
        .iter()
        .filter(|m| m.direction() == Direction::Call)
        .map(|m| m.name().to_owned())
        .collect::<HashSet<_>>();
    assert!(
        expected
            .difference(&c.successes)
            .collect::<Vec<_>>()
            .is_empty(),
        "{:?}",
        expected.difference(&c.successes).collect::<Vec<_>>()
    );
    watcher.close().await;
    peer.close().await;
    server.shutdown().await;
    host.shutdown().await.unwrap();
}

async fn verify_pending_isolation(
    server: &RpcServer,
    boot: &Path,
    c: &mut Contract,
    peer: &mut Peer,
    app: &mut Peer,
    instance: &Value,
) {
    let start =
        json!({"launch":{"kind":"app","appId":"fixture"},"reuse":"never","idleTimeoutMs":0});
    peer.send("instance.start", start.clone()).await;
    let second = next_boot(boot).await;
    let ticket = json!({"ticket":second["ticket"]});
    let mut bad = Peer::connect(server);
    bad.write(&json!({"jsonrpc":"2.0","method":"instance.hello","params":ticket}))
        .await;
    c.error(
        "instance.hello",
        &bad.call("instance.hello", ticket.clone()).await,
        "auth.forbidden",
    );
    bad.close().await;
    let mut app2 = Peer::connect(server);
    let hello = app2.ok(c, "instance.hello", ticket).await;
    c.success("instance.start", &start, &peer.read().await["result"]);
    let second = &hello["instance"]["instanceId"];
    assert_ne!(second, instance);

    let mut other = Peer::connect(server);
    peer.send(
        "instance.request",
        json!({"instanceId":instance,"method":"test.timeout","timeoutMs":10000}),
    )
    .await;
    let first = app.read().await;
    other
        .send(
            "instance.request",
            json!({"instanceId":second,"method":"test.pending","timeoutMs":300000}),
        )
        .await;
    let pending = app2.read().await;
    let mut independent = Peer::connect(server);
    independent
        .ok(
            c,
            "fs.write",
            json!({"root":"local","changes":[{"op":"mkdir","path":"/independent"}]}),
        )
        .await;
    independent
        .ok(
            c,
            "service.set",
            json!({"serviceId":"independent","appId":"fixture"}),
        )
        .await;
    independent
        .ok(c, "service.delete", json!({"serviceId":"independent"}))
        .await;
    independent.close().await;
    // An unrelated write and configuration lock have both completed while relays wait.
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(10)).await;
    tokio::time::resume();
    c.error(
        "instance.request",
        &peer.read().await,
        "instance.relayTimeout",
    );
    app.write(&json!({"jsonrpc":"2.0","id":first["id"],"result":"late"}))
        .await;
    app2.write(&json!({"jsonrpc":"2.0","id":pending["id"],"result":"still pending"}))
        .await;
    assert_eq!(other.read().await["result"]["result"], "still pending");

    let mut gone = Peer::connect(server);
    gone.send(
        "instance.request",
        json!({"instanceId":instance,"method":"test.gone"}),
    )
    .await;
    let dead = app.read().await;
    peer.send(
        "instance.request",
        json!({"instanceId":instance,"method":"test.live"}),
    )
    .await;
    let live = app.read().await;
    gone.close().await;
    app.write(&json!({"jsonrpc":"2.0","id":dead["id"],"result":"orphan"}))
        .await;
    app2.write(&json!({"jsonrpc":"2.0","id":live["id"],"result":"wrong target"}))
        .await;
    app.write(&json!({"jsonrpc":"2.0","id":live["id"],"result":"correct target"}))
        .await;
    assert_eq!(peer.read().await["result"]["result"], "correct target");

    verify_relay_budgets(c, peer, app, instance).await;

    let event = json!({"kind":"application","subscriptionId":"0".repeat(36),"instanceId":instance,"name":"edge","payload":""});
    let body = 65_536 - serde_json::to_vec(&event).unwrap().len();
    app.ok(
        c,
        "events.publish",
        json!({"name":"edge","payload":"a".repeat(body)}),
    )
    .await;
    c.error(
        "events.publish",
        &app.call(
            "events.publish",
            json!({"name":"edge","payload":"a".repeat(body+1)}),
        )
        .await,
        "common.limitExceeded",
    );
    let mut limited = false;
    for _ in 0..256 {
        let response = app.call("events.publish", json!({"name":"burst"})).await;
        if response.get("error").is_some() {
            c.error("events.publish", &response, "events.rateLimited");
            limited = true;
            break;
        }
    }
    assert!(limited, "one instance must exhaust its own rate limit");
    app2.ok(c, "events.publish", json!({"name":"independent"}))
        .await;
    c.error(
        "events.publish",
        &app2
            .call(
                "events.publish",
                json!({"name":"big","payload":"a".repeat(65_536)}),
            )
            .await,
        "common.limitExceeded",
    );
    peer.send(
        "instance.request",
        json!({"instanceId":second,"method":"test.onExit"}),
    )
    .await;
    app2.read().await;
    app2.close().await;
    c.error(
        "instance.request",
        &peer.read().await,
        "instance.relayTimeout",
    );
    other.close().await;
}

async fn verify_relay_budgets(c: &mut Contract, peer: &mut Peer, app: &mut Peer, instance: &Value) {
    let shape = json!({"jsonrpc":"2.0","method":"instance.message","params":{"method":"test.large","params":{"path":""}}});
    let text_len = MAX_RELAY_FRAME - codec::encode(&shape, MAX_FRAME).unwrap().len();
    peer.ok(
        c,
        "instance.notify",
        json!({"instanceId":instance,"method":"test.large","params":{"path":"x".repeat(text_len)}}),
    )
    .await;
    let sent = app.read().await;
    assert_eq!(
        codec::encode(&sent, MAX_FRAME).unwrap().len(),
        MAX_RELAY_FRAME
    );
    c.error("instance.notify", &peer.call("instance.notify", json!({
        "instanceId":instance,"method":"test.large","params":{"path":"x".repeat(text_len+1)},
    })).await, "common.limitExceeded");

    for excess in [0, 1] {
        peer.send(
            "instance.request",
            json!({"instanceId":instance,"method":"test.large"}),
        )
        .await;
        let sent = app.read().await;
        let shape = json!({"jsonrpc":"2.0","id":peer.id,"result":{"ok":true,"result":""}});
        let size = MAX_RELAY_FRAME - codec::encode(&shape, MAX_FRAME).unwrap().len() + excess;
        let reply = json!({"jsonrpc":"2.0","id":sent["id"],"result":"x".repeat(size)});
        assert!(codec::encode(&reply, MAX_FRAME).unwrap().len() < MAX_RELAY_FRAME);
        app.write(&reply).await;
        let response = peer.read().await;
        if excess == 0 {
            assert_eq!(
                codec::encode(&response, MAX_FRAME).unwrap().len(),
                MAX_RELAY_FRAME
            );
        } else {
            c.error("instance.request", &response, "common.limitExceeded");
        }
    }
}

#[tokio::test]
async fn pagination_accounts_for_actual_id_and_continues_without_loss() {
    use ipab_host::ServicePut;
    let temp = tempfile::tempdir().unwrap();
    let host = host(&temp, None);
    let server = RpcServer::new(host.clone(), RpcConfig::new("test-data".into())).unwrap();
    let mut peer = Peer::connect(&server);
    let dir = temp.path().join("app");
    std::fs::create_dir(&dir).unwrap();
    std::fs::write(
        dir.join(".bundle.yaml"),
        b"entry: entry.txt\ntype: type.yaml\n",
    )
    .unwrap();
    std::fs::write(dir.join("entry.txt"), b"fixture").unwrap();
    std::fs::write(dir.join("type.yaml"), b"contentType: text/plain").unwrap();
    let mut c = Contract::new();
    let bundle = peer
        .ok(&mut c, "fs.importPath", json!({"localPath":dir}))
        .await;
    peer.ok(
        &mut c,
        "app.install",
        json!({"appId":"app","appCid":bundle["cid"]}),
    )
    .await;
    const ROWS: usize = 83;
    for i in 0..ROWS {
        host.service_set(ServicePut {
            service_id: format!("svc-{i:03}"),
            title: Some("x\"".repeat(16_000)),
            description: None,
            app_id: "app".into(),
            app_args: vec![],
            enabled: false,
            expected_rev: None,
        })
        .unwrap();
    }
    let id = "\u{263a}".repeat(42); // 126 bytes plus JSON quotes.
    let mut cursor = None;
    let mut next_index = 0;
    loop {
        let mut params = json!({"limit":500});
        if let Some(token) = cursor.take() {
            params["pageCursor"] = token;
        }
        peer.write(&json!({"jsonrpc":"2.0","id":id,"method":"service.list","params":params}))
            .await;
        let mut bytes = Vec::new();
        timeout(WAIT, peer.io.read_until(b'\n', &mut bytes))
            .await
            .unwrap()
            .unwrap();
        let frame: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(frame["id"], id);
        assert!(bytes.len() <= MAX_RELAY_FRAME);
        let result = &frame["result"];
        c.success("service.list", &params, result);
        for entry in result["services"].as_array().unwrap() {
            assert_eq!(entry["serviceId"], format!("svc-{next_index:03}"));
            next_index += 1;
        }
        cursor = result.get("nextPageCursor").cloned();
        if cursor.is_none() {
            break;
        }
        assert!(
            MAX_RELAY_FRAME - bytes.len() < 49_152,
            "page was truncated earlier than needed"
        );
    }
    assert_eq!(next_index, ROWS);
    c.error(
        "service.list",
        &peer
            .call("service.list", json!({"pageCursor":"invalid"}))
            .await,
        "common.invalidPageCursor",
    );
    peer.close().await;
    server.shutdown().await;
    host.shutdown().await.unwrap();
}

#[tokio::test]
async fn closed_parameter_branches_are_rejected_on_wire() {
    let temp = tempfile::tempdir().unwrap();
    let host = host(&temp, None);
    let server = RpcServer::new(host.clone(), RpcConfig::new("test-data".into())).unwrap();
    let mut peer = Peer::connect(&server);
    let c = Contract::new();
    let root = json!({"kind":"root","root":"local","path":"/"});
    for (method, params) in [
        ("fs.stat", json!({"target":{"kind":"root","root":"local"}})),
        (
            "fs.stat",
            json!({"target":{"kind":"root","root":"local","path":"/","cid":PORTABLE_RAW}}),
        ),
        (
            "fs.stat",
            json!({"target":{"kind":"bogus","root":"local","path":"/"}}),
        ),
        (
            "fs.openStream",
            json!({"spec":{"direction":"upload","range":{"start":0}}}),
        ),
        (
            "fs.openStream",
            json!({"spec":{"direction":"download","target":root,"range":{"start":null}}}),
        ),
        (
            "fs.openStream",
            json!({"spec":{"direction":"download","car":true}}),
        ),
        (
            "fs.openStream",
            json!({"spec":{"direction":"upload","declaredSizeBytes":-1}}),
        ),
        (
            "instance.start",
            json!({"launch":{"kind":"target","target":root,"appId":"x"}}),
        ),
        (
            "instance.start",
            json!({"launch":{"kind":"app","appId":"x","target":null}}),
        ),
        (
            "instance.stop",
            json!({"instanceId":"id","mode":{"kind":"force","timeoutMs":1}}),
        ),
        (
            "instance.stop",
            json!({"instanceId":"id","mode":{"kind":"graceful","timeoutMs":0}}),
        ),
        (
            "instance.stop",
            json!({"instanceId":"id","mode":{"kind":"graceful","timeoutMs":300001}}),
        ),
        (
            "events.subscribe",
            json!({"subscription":{"kind":"authority","topics":[{"topic":"app","roots":["local"]}]}}),
        ),
        (
            "events.subscribe",
            json!({"subscription":{"kind":"authority","topics":[{"topic":"instance","instanceId":null}]}}),
        ),
        (
            "events.subscribe",
            json!({"subscription":{"kind":"application","after":0}}),
        ),
        (
            "events.subscribe",
            json!({"subscription":{"kind":"authority","after":9007199254740992_u64}}),
        ),
        (
            "fs.write",
            json!({"root":"local","changes":[{"op":"set","path":"/x"}]}),
        ),
        (
            "fs.write",
            json!({"root":"local","changes":[{"op":"copy","path":"/x","from":"/y","to":"/z"}]}),
        ),
        (
            "fs.write",
            json!({"root":"local","changes":[{"op":"set","path":"/x","cid":PORTABLE_RAW,"condition":{"kind":"overwrite","cid":PORTABLE_RAW}}]}),
        ),
        (
            "service.set",
            json!({"serviceId":"x","appId":"x","expectedRev":null}),
        ),
        ("fs.list", json!({"target":root,"limit":0})),
        ("fs.list", json!({"target":root,"limit":501})),
    ] {
        assert!(
            !c.validator(&c.params(method)).is_valid(&params),
            "{method}: {params}"
        );
        assert_eq!(
            peer.call(method, params).await["error"]["code"],
            -32602,
            "{method}"
        );
    }

    peer.close().await;
    server.shutdown().await;
    host.shutdown().await.unwrap();
}

#[tokio::test]
async fn raw_stream_handles_fragmentation_and_max_frame() {
    let temp = tempfile::tempdir().unwrap();
    let host = host(&temp, None);
    let server = RpcServer::new(host.clone(), RpcConfig::new("test-data".into())).unwrap();
    let mut peer = Peer::connect(&server);
    let mut c = Contract::new();
    for bytes in [Vec::new(), vec![0xa5; crate::MAX_STREAM_FRAME]] {
        let open = peer
            .ok(
                &mut c,
                "fs.openStream",
                json!({"spec":{"direction":"upload","declaredSizeBytes":bytes.len()}}),
            )
            .await;
        for (magic, version) in [(*b"IPAB", 2), (*b"BAD!", 1)] {
            let (mut client, transport) = tokio::io::duplex(64);
            let worker = server.clone();
            let task = tokio::spawn(async move { worker.serve_data(transport).await.unwrap() });
            let mut header = magic.to_vec();
            header.push(version);
            header.extend(
                URL_SAFE_NO_PAD
                    .decode(open["ticket"].as_str().unwrap())
                    .unwrap(),
            );
            client.write_all(&header).await.unwrap();
            assert_eq!(
                timeout(WAIT, client.read(&mut [0; 1]))
                    .await
                    .unwrap()
                    .unwrap(),
                0
            );
            task.await.unwrap();
        }
        let (mut client, transport) = tokio::io::duplex(8);
        let worker = server.clone();
        let task = tokio::spawn(async move { worker.serve_data(transport).await.unwrap() });
        let mut header = b"IPAB\x01".to_vec();
        header.extend(
            URL_SAFE_NO_PAD
                .decode(open["ticket"].as_str().unwrap())
                .unwrap(),
        );
        for byte in header {
            client.write_u8(byte).await.unwrap();
        }
        assert_eq!(client.read_u8().await.unwrap(), 0);
        upload(&mut client, &bytes).await;
        task.await.unwrap();
        let receipt = peer
            .ok(
                &mut c,
                "fs.finishStream",
                json!({"streamId":open["streamId"]}),
            )
            .await;
        assert_eq!(receipt["sizeBytes"], bytes.len());
        let open = peer.ok(&mut c, "fs.openStream", json!({"spec":{"direction":"download","target":{"kind":"cid","cid":receipt["cid"]}}})).await;
        assert_eq!(open["totalSizeBytes"], bytes.len());
        let (mut transport, endpoint) = tokio::io::duplex(64);
        let worker = server.clone();
        let task = tokio::spawn(async move { worker.serve_data(endpoint).await.unwrap() });
        handshake(&mut transport, &open["ticket"]).await;
        if !bytes.is_empty() {
            c.error(
                "fs.finishStream",
                &peer
                    .call("fs.finishStream", json!({"streamId":open["streamId"]}))
                    .await,
                "fs.streamIncomplete",
            );
        }
        assert_eq!(download(&mut transport).await, bytes);
        task.await.unwrap();
        peer.ok(
            &mut c,
            "fs.finishStream",
            json!({"streamId":open["streamId"]}),
        )
        .await;
    }
    peer.close().await;
    server.shutdown().await;
    host.shutdown().await.unwrap();
}
