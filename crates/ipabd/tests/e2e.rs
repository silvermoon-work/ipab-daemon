mod support;

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use serde_json::{json, Value};
use std::{fs, io, path::Path, process::Stdio, time::Duration};
use support::*;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    time::{sleep, timeout},
};

async fn upload(client: &mut Peer, car: bool) -> Value {
    client
        .ok(
            "fs.openStream",
            json!({"spec":{"direction":"upload","car":car}}),
        )
        .await
}

async fn handshake(receipt: &Value) -> Stream {
    let mut stream = connect(receipt["dataEndpoint"].as_str().unwrap()).await;
    let mut bytes = b"IPAB\x01".to_vec();
    bytes.extend(
        URL_SAFE_NO_PAD
            .decode(receipt["ticket"].as_str().unwrap())
            .expect("valid ticket encoding"),
    );
    assert_eq!(bytes.len(), 37);
    timeout(IO, stream.write_all(&bytes))
        .await
        .unwrap()
        .unwrap();
    stream
}

async fn accepted(stream: &mut Stream) {
    assert!(
        matches!(timeout(IO, stream.read_u8()).await, Ok(Ok(0))),
        "data handshake/ack failed"
    );
}

async fn closed(stream: &mut Stream) {
    let result = timeout(IO, stream.read_u8())
        .await
        .expect("data connection remained open");
    assert!(matches!(result, Err(ref e) if matches!(e.kind(),
        io::ErrorKind::UnexpectedEof | io::ErrorKind::BrokenPipe | io::ErrorKind::ConnectionReset)));
}

async fn finish(client: &mut Peer, receipt: &Value) -> Value {
    client
        .ok("fs.finishStream", json!({"streamId":receipt["streamId"]}))
        .await
}

async fn download(client: &mut Peer, spec: Value) -> Vec<u8> {
    let receipt = client.ok("fs.openStream", json!({"spec": spec})).await;
    let mut data = handshake(&receipt).await;
    accepted(&mut data).await;
    let bytes = timeout(IO, async {
        let mut bytes = Vec::new();
        loop {
            let len = data.read_u32().await.unwrap() as usize;
            if len == 0 {
                break;
            }
            assert!(len <= 1024 * 1024);
            let offset = bytes.len();
            bytes.resize(offset + len, 0);
            data.read_exact(&mut bytes[offset..]).await.unwrap();
        }
        data.write_all(&[0]).await.unwrap();
        bytes
    })
    .await
    .unwrap();
    closed(&mut data).await;
    assert_eq!(
        finish(client, &receipt).await,
        json!({"direction":"download","completed":true})
    );
    bytes
}

fn tree(path: &Path) -> Vec<u32> {
    let p = marker(path).pop().unwrap();
    vec![
        p["pid"].as_u64().unwrap() as u32,
        p["child"].as_u64().unwrap() as u32,
    ]
}

#[tokio::test]
async fn ac01_endpoints_lock_and_graceful_shutdown() {
    let case = Case::new();
    let mut daemon = case.spawn();
    let mut ctrl = case.ready(&mut daemon).await;
    let names = case.names();
    assert_ne!(names.control, names.data);
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let run = case.state.join("run");
        assert_eq!(names.control, run.join("ipabd.sock").to_str().unwrap());
        assert_eq!(names.data, run.join("ipabd-data.sock").to_str().unwrap());
        let dir = fs::metadata(run).unwrap();
        assert_eq!(dir.mode() & 0o777, 0o700);
        for name in [&names.control, &names.data] {
            let node = fs::metadata(name).unwrap();
            assert_eq!(node.mode() & 0o777, 0o600);
            assert_eq!(node.uid(), dir.uid());
        }
    }
    #[cfg(windows)]
    {
        assert_eq!(names.control.len(), r"\\.\pipe\ipabd-".len() + 64);
        assert_eq!(
            names.data,
            names.control.replacen("ipabd-", "ipabd-data-", 1)
        );
    }
    let receipt = upload(&mut ctrl, false).await;
    assert_eq!(receipt["dataEndpoint"], names.data);
    let mut data = handshake(&receipt).await;
    accepted(&mut data).await;
    ctrl.ok("fs.abortStream", json!({"streamId":receipt["streamId"]}))
        .await;
    closed(&mut data).await;

    let mut wrong = connect(&names.data).await;
    wrong
        .write_all(b"{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"system.info\"}\n")
        .await
        .unwrap();
    closed(&mut wrong).await;

    let mut duplicate = case.spawn();
    assert!(!duplicate.wait().await.success());
    ctrl.ok("system.info", json!({})).await;
    let cid = fixture(&case, &mut ctrl).await;
    install(&mut ctrl, "fixture", &cid).await;
    let witness = case.path("live");
    ctrl.ok(
        "instance.start",
        launch("fixture", json!([witness, "tree"])),
    )
    .await;
    let pids = tree(&witness);
    #[cfg(unix)]
    let _cleanup = Witness::new(&pids);
    assert!(pids.iter().copied().all(is_live));
    daemon.stop().await;
    assert!(pids.iter().copied().all(|pid| !is_live(pid)));
    assert!(open(&names.control).await.is_err() && open(&names.data).await.is_err());
    #[cfg(unix)]
    assert!(!Path::new(&names.control).exists() && !Path::new(&names.data).exists());

    let mut restarted = case.spawn();
    let mut client = case.ready(&mut restarted).await;
    assert_eq!(
        client.ok("app.list", json!({})).await["apps"][0]["appCid"],
        cid
    );
    restarted.stop().await;
}

#[tokio::test]
async fn ac01_refuses_alias_and_rolls_back_partial_bind() {
    let case = Case::new();
    let mut daemon = case.spawn();
    case.ready(&mut daemon).await;
    daemon.stop().await;
    let names = case.names();
    #[cfg(unix)]
    let occupied = tokio::net::UnixListener::bind(&names.data).unwrap();
    #[cfg(windows)]
    let occupied = tokio::net::windows::named_pipe::ServerOptions::new()
        .first_pipe_instance(true)
        .create(&names.data)
        .unwrap();
    let mut duplicate = case.spawn();
    assert!(!duplicate.wait().await.success());
    assert!(open(&names.control).await.is_err());
    #[cfg(unix)]
    assert!(!Path::new(&names.control).exists());
    drop(occupied);

    let aliased = Case::new();
    link_dir(&case.state, &aliased.state).unwrap();
    assert!(!aliased.spawn().wait().await.success());
    fs::remove_dir(&aliased.state)
        .or_else(|_| fs::remove_file(&aliased.state))
        .unwrap();
    #[cfg(unix)]
    {
        let mut aliased = aliased;
        aliased.state = aliased.path(&"x".repeat(95));
        assert!(!aliased.spawn().wait().await.success());
    }
}

#[tokio::test]
async fn ac02_corrupt_or_missing_supervision_fails_closed() {
    let case = Case::new();
    let mut daemon = case.spawn();
    case.ready(&mut daemon).await;
    daemon.stop().await;
    let names = case.names();
    let record = case.state.join("supervision").join("epoch.json");
    let bytes = fs::read(&record).unwrap();
    fs::write(&record, b"no valid epoch").unwrap();
    assert!(!case.spawn().wait().await.success());
    assert!(open(&names.control).await.is_err() && open(&names.data).await.is_err());
    fs::remove_file(&record).unwrap();
    assert!(!case.spawn().wait().await.success());
    let mut options = fs::OpenOptions::new();
    options.create_new(true).write(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    std::io::Write::write_all(&mut options.open(record).unwrap(), &bytes).unwrap();
    let mut recovered = case.spawn();
    case.ready(&mut recovered).await;
    recovered.stop().await;
}

#[tokio::test]
async fn ac03_path_roundtrip_root_isolation_and_protection() {
    let case = Case::new();
    let mut daemon = case.spawn();
    let mut client = case.ready(&mut daemon).await;
    let file = case.path("source #%.bin");
    let folder = case.path("source-dir");
    fs::create_dir_all(folder.join("child")).unwrap();
    fs::write(&file, [0, 0xff, 0x10]).unwrap();
    fs::write(folder.join("child").join("f"), b"nested").unwrap();
    let file_cid = import(&mut client, &file).await;
    let dir_cid = import(&mut client, &folder).await;
    for (root, cid) in [("shared", &file_cid), ("local", &dir_cid)] {
        client
            .ok(
                "fs.write",
                json!({"root":root,"changes":[{"op":"set","path":"/item","cid":cid}]}),
            )
            .await;
    }
    client
        .error(
            "fs.write",
            json!({"root":"applications","changes":[{"op":"set","path":"/item","cid":file_cid}]}),
            -32001,
        )
        .await;
    daemon.stop().await;
    let mut restarted = case.spawn();
    let mut client = case.ready(&mut restarted).await;
    let out_file = case.path("file-out");
    let out_dir = case.path("dir-out");
    for (root, out) in [("shared", &out_file), ("local", &out_dir)] {
        client
            .ok(
                "fs.exportPath",
                json!({"target":root_target(root,"/item"),"localPath":out}),
            )
            .await;
    }
    assert_eq!(fs::read(&out_file).unwrap(), [0, 0xff, 0x10]);
    assert_eq!(
        fs::read(out_dir.join("child").join("f")).unwrap(),
        b"nested"
    );
    client
        .error(
            "fs.exportPath",
            json!({"target":cid_target(&file_cid), "localPath":out_file}),
            -32021,
        )
        .await;
    client
        .error(
            "fs.exportPath",
            json!({"target":cid_target(&dir_cid), "localPath":out_dir,"overwrite":true}),
            -32021,
        )
        .await;
    let alias = case.path("alias");
    link_dir(&folder, &alias).unwrap();
    client
        .error("fs.importPath", json!({"localPath":alias}), -32013)
        .await;
    let through = alias.join("child").join("f");
    client
        .error(
            "fs.exportPath",
            json!({"target":cid_target(&file_cid), "localPath":through,"overwrite":true}),
            -32013,
        )
        .await;
    assert_eq!(fs::read(folder.join("child").join("f")).unwrap(), b"nested");
    assert_eq!(
        fs::read(out_dir.join("child").join("f")).unwrap(),
        b"nested"
    );
    assert_eq!(fs::read(&out_file).unwrap(), [0, 0xff, 0x10]);
    fs::remove_dir(&alias)
        .or_else(|_| fs::remove_file(&alias))
        .unwrap();
    restarted.stop().await;
}

#[tokio::test]
async fn ac04_stream_upload_download_range_car_and_cancellation() {
    let case = Case::new();
    let mut daemon = case.spawn();
    let mut client = case.ready(&mut daemon).await;
    let input: Vec<u8> = (0..6 * 1024 * 1024).map(|i| (i * 31 % 251) as u8).collect();
    let receipt = client
        .ok(
            "fs.openStream",
            json!({"spec":{"direction":"upload","declaredSizeBytes":input.len()}}),
        )
        .await;
    let mut data = handshake(&receipt).await;
    accepted(&mut data).await;
    for (i, chunk) in input.chunks(512 * 1024).enumerate() {
        timeout(IO, async {
            data.write_u32(chunk.len() as u32).await.unwrap();
            data.write_all(chunk).await.unwrap();
        })
        .await
        .unwrap();
        if i == 4 {
            client.ok("system.info", json!({})).await;
        }
    }
    data.write_u32(0).await.unwrap();
    accepted(&mut data).await;
    drop(data);
    let uploaded = finish(&mut client, &receipt).await;
    assert_eq!(uploaded["sizeBytes"], input.len());
    let mut duplicate = handshake(&receipt).await;
    closed(&mut duplicate).await;
    let target = cid_target(&uploaded["cid"]);
    let all = download(&mut client, json!({"direction":"download","target":target})).await;
    assert!(all == input, "download bytes differed");
    for (start, end) in [(0, 0), (65_000, 81_112), (input.len() - 1, input.len() - 1)] {
        let bytes = download(
            &mut client,
            json!({"direction":"download","target":target,
            "range":{"start":start,"endInclusive":end}}),
        )
        .await;
        assert!(bytes == input[start..=end], "range bytes differed");
    }
    for (car, start, end, code) in [
        (false, 10, 9, -32014),
        (false, input.len(), input.len(), -32014),
        (true, 0, 0, -32602),
    ] {
        client
            .error(
                "fs.openStream",
                json!({"spec":{"direction":"download","target":target,
            "car":car,"range":{"start":start,"endInclusive":end}}}),
                code,
            )
            .await;
    }
    let car = download(
        &mut client,
        json!({"direction":"download","target":target,"car":true}),
    )
    .await;
    let carfile = case.path("content.car");
    fs::write(&carfile, car).unwrap();
    let roundtrip = client
        .ok("fs.importPath", json!({"localPath":carfile,"car":true}))
        .await;
    assert_eq!(roundtrip["cid"], uploaded["cid"]);

    let eof = upload(&mut client, false).await;
    let mut data = handshake(&eof).await;
    accepted(&mut data).await;
    drop(data);
    client
        .error(
            "fs.finishStream",
            json!({"streamId":eof["streamId"]}),
            -32024,
        )
        .await;
    let aborted = upload(&mut client, false).await;
    let mut data = handshake(&aborted).await;
    accepted(&mut data).await;
    client
        .ok("fs.abortStream", json!({"streamId":aborted["streamId"]}))
        .await;
    closed(&mut data).await;
    client
        .error(
            "fs.finishStream",
            json!({"streamId":aborted["streamId"]}),
            -32023,
        )
        .await;

    let mut transient = Peer::at(&case.names().control).await;
    let receipt = upload(&mut transient, false).await;
    let mut data = handshake(&receipt).await;
    accepted(&mut data).await;
    drop(transient);
    closed(&mut data).await;
    let mut data = handshake(&receipt).await;
    closed(&mut data).await;
    daemon.stop().await;
}

#[tokio::test]
async fn ac06_registry_resolution_and_revision() {
    let case = Case::new();
    let mut daemon = case.spawn();
    let mut client = case.ready(&mut daemon).await;
    let cid = fixture(&case, &mut client).await;
    let a = install(&mut client, "a", &cid).await;
    install(&mut client, "b", &cid).await;
    let target = cid_target(&cid);
    let stat = client.ok("fs.stat", json!({"target":target})).await;
    let tid = &stat["details"]["bundle"]["tid"];
    assert!(tid.is_string());
    let query = json!({"query":{"kind":"tid","artifactTid":tid}});
    client
        .error("registry.resolve", query.clone(), -32040)
        .await;
    let bound = client
        .ok(
            "registry.set",
            json!({"artifactTid":tid,"appIds":["a","b"],"defaultAppId":"a"}),
        )
        .await;
    for q in [
        query.clone(),
        json!({"query":{"kind":"target","target":target}}),
    ] {
        let resolved = client.ok("registry.resolve", q).await;
        assert_eq!(resolved["appId"], "a");
        assert_eq!(resolved["appCid"], cid);
        assert_eq!(resolved["installGeneration"], a["installGeneration"]);
    }
    let started = client
        .ok(
            "instance.start",
            json!({"launch":{"kind":"target","target":target}}),
        )
        .await;
    assert_eq!(started["instance"]["appId"], "a");
    assert_eq!(started["instance"]["appCid"], cid);
    assert_eq!(
        started["instance"]["installGeneration"],
        a["installGeneration"]
    );
    let rev = &bound["binding"]["rev"];
    client
        .ok(
            "registry.set",
            json!({"artifactTid":tid,"appIds":["a","b"],"expectedRev":rev}),
        )
        .await;
    client
        .error(
            "registry.set",
            json!({"artifactTid":tid,"appIds":["b"],"defaultAppId":"b","expectedRev":rev}),
            -32003,
        )
        .await;
    client.error("registry.resolve", query, -32040).await;
    assert_eq!(
        client.ok("registry.get", json!({"artifactTid":tid})).await["binding"]["appIds"],
        json!(["a", "b"])
    );
    daemon.stop().await;
}

#[tokio::test]
async fn ac07_service_failed_reset_and_disabled_restart() {
    let case = Case::new();
    let mut daemon = case.spawn();
    let mut client = case.ready(&mut daemon).await;
    let cid = fixture(&case, &mut client).await;
    install(&mut client, "fixture", &cid).await;
    let launches = case.path("launches");
    let healthy = case.path("healthy");
    let service = json!({"serviceId":"svc"});
    let original = case.path("original-launch");
    client
        .ok(
            "service.set",
            json!({"serviceId":"svc","appId":"fixture","enabled":true,
                "title":"original","description":"remove this","appArgs":[original]}),
        )
        .await;
    let running = service_state(&mut client, "svc", "running").await;
    let old_pid = marker(&original)[0]["pid"].as_u64().unwrap() as u32;
    assert!(is_live(old_pid));
    client
        .ok(
            "service.set",
            json!({"serviceId":"svc","appId":"fixture","expectedRev":running["rev"],
                "appArgs":[launches,"crash",healthy]}),
        )
        .await;
    let replaced = service_state(&mut client, "svc", "stopped").await;
    assert_eq!(replaced["enabled"], false);
    assert!(replaced["title"].is_null() && replaced["description"].is_null());
    assert_eq!(replaced["appArgs"], json!([launches, "crash", healthy]));
    assert!(!is_live(old_pid));
    assert!(!launches.exists());
    fs::write(&healthy, b"").unwrap();
    let mut other = Peer::at(&case.names().control).await;
    const ACTIVE_CYCLES: usize = 3;
    for round in 1..=ACTIVE_CYCLES {
        tokio::join!(
            client.ok("service.enable", service.clone()),
            other.ok("service.enable", service.clone())
        );
        service_state(&mut client, "svc", "running").await;
        let attempts = marker(&launches);
        assert_eq!(attempts.len(), round);
        let pid = attempts[round - 1]["pid"].as_u64().unwrap() as u32;
        client
            .ok(
                "service.disable",
                json!({"serviceId":"svc","mode":{"kind":"force"}}),
            )
            .await;
        let stopped = service_state(&mut client, "svc", "stopped").await;
        assert_eq!(stopped["consecutiveFailures"], 0);
        assert!(stopped["runtime"].get("activeInstanceId").is_none());
        assert!(!is_live(pid));
    }
    daemon.stop().await;

    let mut daemon = case.spawn();
    let mut client = case.ready(&mut daemon).await;
    assert_eq!(
        service_state(&mut client, "svc", "stopped").await["enabled"],
        false
    );
    assert_eq!(marker(&launches).len(), ACTIVE_CYCLES);
    fs::remove_file(&healthy).unwrap();
    client.ok("service.enable", service.clone()).await;
    let failed = service_state(&mut client, "svc", "failed").await;
    assert_eq!(failed["consecutiveFailures"], 5);
    assert_eq!(failed["enabled"], true);
    assert!(failed["runtime"].get("activeInstanceId").is_none());
    let attempts = marker(&launches);
    let crashes = &attempts[ACTIVE_CYCLES..];
    assert_eq!(crashes.len(), 5);
    for (pair, minimum_ms) in crashes.windows(2).zip([1_000, 2_000, 4_000, 8_000]) {
        let at = |attempt: &Value| attempt["monotonicMs"].as_i64().unwrap();
        let elapsed_ms = at(&pair[1]) - at(&pair[0]);
        assert!(
            elapsed_ms >= minimum_ms - 50,
            "retry launched after {elapsed_ms} ms, expected at least {minimum_ms} ms (50 ms tolerance)"
        );
    }
    fs::write(&healthy, b"").unwrap();
    client.error("service.enable", service, -32061).await;
    client
        .ok(
            "service.enable",
            json!({"serviceId":"svc","resetFailure":true}),
        )
        .await;
    assert_eq!(
        service_state(&mut client, "svc", "running").await["consecutiveFailures"],
        0
    );
    assert_eq!(marker(&launches).len(), ACTIVE_CYCLES + 6);
    daemon.stop().await;
}

#[tokio::test]
async fn ac08_instance_handshake_relay_logs_and_disconnect() {
    let case = Case::new();
    let mut daemon = case.spawn_with_stdio(Stdio::piped(), Stdio::piped());
    let mut stderr = daemon.0.stderr.take().unwrap();
    let mut stdout = daemon.0.stdout.take().unwrap();
    let diagnostics = tokio::spawn(async move {
        let mut err = Vec::new();
        let mut out = Vec::new();
        let (a, b) = tokio::join!(stderr.read_to_end(&mut err), stdout.read_to_end(&mut out));
        a.unwrap();
        b.unwrap();
        [err, out]
    });
    let mut client = case.ready(&mut daemon).await;
    let cid = fixture(&case, &mut client).await;
    install(&mut client, "fixture", &cid).await;
    let witness = case.path("started");
    let flag = case.path("hello");
    let id = client
        .send(
            "instance.start",
            launch("fixture", json!([witness, "delay", flag])),
        )
        .await;
    until("bootstrap read", || !marker(&witness).is_empty()).await;
    client.pending(|frame| frame["id"] == id).await;
    fs::write(&flag, b"").unwrap();
    let instance = client.response(id).await["result"]["instance"]["instanceId"].clone();
    assert!(instance.is_string());
    let mut caller = Peer::at(&case.names().control).await;
    let call = |method, params| json!({"instanceId":instance,"method":method,"params":params});
    let value = caller
        .ok("instance.request", call("echo", json!({"a":1})))
        .await;
    assert_eq!(value, json!({"ok":true,"result":{"a":1}}));
    let denied = caller
        .ok("instance.request", call("reject", Value::Null))
        .await;
    assert_eq!(denied["ok"], false);
    assert_eq!(denied["error"]["code"], 123);
    assert_eq!(
        caller
            .ok("instance.notify", call("record", json!(42)))
            .await["accepted"],
        true
    );
    until("notification witness", || {
        fs::read_to_string(&flag).is_ok_and(|v| v == "42")
    })
    .await;
    for stream in ["stdout", "stderr"] {
        caller
            .ok("instance.request", call("logs", json!(stream)))
            .await;
        let tail = format!("{stream}-tail");
        timeout(IO, async {
            loop {
                let v = caller
                    .ok(
                        "instance.get",
                        json!({"instanceId":instance,"includeLogs":true}),
                    )
                    .await;
                let logs = v["logs"].as_array().unwrap();
                assert!(logs.len() <= 200);
                assert!(serde_json::to_vec(logs).unwrap().len() <= 64 * 1024);
                assert!(logs
                    .iter()
                    .all(|entry| entry["text"].as_str().unwrap().len() <= 2048));
                if logs
                    .iter()
                    .any(|v| v["stream"] == stream && v["text"] == tail)
                {
                    break;
                }
                sleep(Duration::from_millis(15)).await;
            }
        })
        .await
        .unwrap();
    }
    caller
        .ok(
            "instance.stop",
            json!({"instanceId":instance,"mode":{"kind":"force"}}),
        )
        .await;
    let pid = marker(&witness)[0]["pid"].as_u64().unwrap() as u32;
    until("stopped process", || !is_live(pid)).await;
    let request = caller
        .send("instance.request", call("echo", Value::Null))
        .await;
    assert!(matches!(
        caller.response(request).await["error"]["code"].as_i64(),
        Some(-32050 | -32052)
    ));

    let witness = case.path("disconnect");
    let probe = tokio::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
        .await
        .unwrap();
    let port = probe.local_addr().unwrap().port().to_string();
    let next = client
        .ok(
            "instance.start",
            launch("fixture", json!([witness, "disconnect-probe", port])),
        )
        .await["instance"]["instanceId"]
        .clone();
    let ticket = timeout(IO, async {
        let (stream, _) = probe.accept().await.unwrap();
        let mut bytes = String::new();
        stream.take(44).read_to_string(&mut bytes).await.unwrap();
        bytes
    })
    .await
    .expect("fixture did not complete its in-memory handoff");
    assert_eq!(ticket.len(), 43, "invalid in-memory handoff length");
    drop(probe);
    let redacted = |bytes: &[u8]| {
        assert!(
            !bytes
                .windows(ticket.len())
                .any(|part| part == ticket.as_bytes()),
            "bootstrap ticket leaked"
        );
    };
    for entry in fs::read_dir(case.state.join("supervision")).unwrap() {
        let entry = entry.unwrap();
        if entry.file_type().unwrap().is_file() {
            match fs::read(entry.path()) {
                Ok(bytes) => redacted(&bytes),
                Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                Err(e) => panic!("read supervision for redaction check: {e}"),
            }
        }
    }
    caller
        .ok(
            "instance.notify",
            json!({"instanceId":next,"method":"disconnect"}),
        )
        .await;
    let pid = marker(&witness)[0]["pid"].as_u64().unwrap() as u32;
    until("disconnected process", || !is_live(pid)).await;
    let mut reconnect = Peer::at(&case.names().control).await;
    let attempt = reconnect
        .send("instance.hello", json!({"ticket":ticket}))
        .await;
    assert!(
        reconnect.response(attempt).await["error"]["code"].as_i64() == Some(-32001),
        "consumed bootstrap identity was not rejected after disconnect"
    );
    reconnect
        .error("events.publish", json!({"name":"probe"}), -32001)
        .await;
    let request = caller
        .send(
            "instance.request",
            json!({"instanceId":next,"method":"echo"}),
        )
        .await;
    assert!(matches!(
        caller.response(request).await["error"]["code"].as_i64(),
        Some(-32050 | -32052)
    ));
    for mode in ["invalid", "late", "missing"] {
        let path = case.path(mode);
        client
            .error(
                "instance.start",
                launch("fixture", json!([path, mode])),
                -32053,
            )
            .await;
        if mode != "missing" {
            assert_eq!(
                fs::read_to_string(path.with_extension("hello")).unwrap(),
                "-32001"
            );
        }
        let pid = marker(&path)[0]["pid"].as_u64().unwrap() as u32;
        until("failed handshake process", || !is_live(pid)).await;
    }
    daemon.stop().await;
    for bytes in timeout(IO, diagnostics).await.unwrap().unwrap() {
        redacted(&bytes);
    }
}

#[tokio::test]
async fn ac09_event_replay_application_broadcast_and_resync() {
    let case = Case::new();
    let mut daemon = case.spawn();
    let mut client = case.ready(&mut daemon).await;
    let mut observer = Peer::at(&case.names().control).await;
    let authority = |after: Option<Value>| {
        let mut sub = json!({"kind":"authority","topics":[{"topic":"app"}]});
        if let Some(after) = after {
            sub["after"] = after;
        }
        json!({"subscription":sub})
    };
    let sub = observer.ok("events.subscribe", authority(None)).await;
    let cid = fixture(&case, &mut client).await;
    install(&mut client, "fixture", &cid).await;
    let a = observer
        .receive(|f| f["method"] == "events.notify" && f["params"]["event"]["appId"] == "fixture")
        .await;
    let cursor = &a["params"]["event"]["cursor"];
    assert!(cursor.as_u64().unwrap() > sub["cursor"].as_u64().unwrap());
    install(&mut client, "another", &cid).await;
    let live = observer
        .receive(|f| f["method"] == "events.notify" && f["params"]["event"]["appId"] == "another")
        .await;
    let mut replay = Peer::at(&case.names().control).await;
    replay
        .ok("events.subscribe", authority(Some(cursor.clone())))
        .await;
    let b = replay.receive(|f| f["method"] == "events.notify").await;
    assert_eq!(
        b["params"]["event"]["cursor"],
        live["params"]["event"]["cursor"]
    );
    assert_eq!(b["params"]["event"]["appId"], "another");
    let id = client
        .ok("instance.start", launch("fixture", json!([])))
        .await["instance"]["instanceId"]
        .clone();
    observer
        .ok(
            "events.subscribe",
            json!({"subscription":{"kind":"application","instanceId":id}}),
        )
        .await;
    let other = client
        .ok("instance.start", launch("fixture", json!([])))
        .await["instance"]["instanceId"]
        .clone();
    let mut filtered = Peer::at(&case.names().control).await;
    filtered
        .ok(
            "events.subscribe",
            json!({"subscription":{"kind":"application","instanceId":other}}),
        )
        .await;
    client
        .error("events.publish", json!({"name":"probe"}), -32001)
        .await;
    client
        .ok(
            "instance.request",
            json!({"instanceId":id,"method":"publish","params":{"name":"probe","payload":42}}),
        )
        .await;
    let event = observer
        .receive(|f| {
            f["method"] == "events.notify" && f["params"]["event"]["kind"] == "application"
        })
        .await;
    let event = &event["params"]["event"];
    assert_eq!(event["name"], "probe");
    assert_eq!(event["payload"], 42);
    assert_eq!(event["instanceId"], id);
    assert!(event.get("cursor").is_none());
    filtered.pending(|f| f["method"] == "events.notify").await;
    replay.pending(|f| f["method"] == "events.notify").await;
    install(&mut client, "watermark", &cid).await;
    let watermark = observer
        .receive(|f| f["method"] == "events.notify" && f["params"]["event"]["appId"] == "watermark")
        .await;
    let mut after_broadcast = Peer::at(&case.names().control).await;
    let subscription = after_broadcast
        .ok("events.subscribe", authority(Some(cursor.clone())))
        .await;
    for expected in [&live["params"]["event"], &watermark["params"]["event"]] {
        let next = after_broadcast
            .receive(|f| f["method"] == "events.notify")
            .await;
        let event = &next["params"]["event"];
        assert_eq!(event["subscriptionId"], subscription["subscriptionId"]);
        for field in ["kind", "topic", "appId", "cursor"] {
            assert_eq!(event[field], expected[field], "{field}");
        }
    }
    client
        .ok("app.uninstall", json!({"appId":"watermark"}))
        .await;
    let next = after_broadcast
        .receive(|f| f["method"] == "events.notify")
        .await;
    let event = &next["params"]["event"];
    assert_eq!(event["subscriptionId"], subscription["subscriptionId"]);
    assert_eq!(event["kind"], "authority");
    assert_eq!(event["topic"], "app");
    assert_eq!(event["appId"], "watermark");
    assert!(
        event["cursor"].as_u64().unwrap()
            > watermark["params"]["event"]["cursor"].as_u64().unwrap()
    );
    daemon.stop().await;
    let mut daemon = case.spawn();
    let mut client = case.ready(&mut daemon).await;
    client
        .error("events.subscribe", authority(Some(cursor.clone())), -32070)
        .await;
    let snapshot = client.ok("app.list", json!({})).await;
    client
        .ok(
            "events.subscribe",
            authority(Some(snapshot["cursor"].clone())),
        )
        .await;
    client.ok("app.uninstall", json!({"appId":"another"})).await;
    client
        .receive(|f| f["method"] == "events.notify" && f["params"]["event"]["appId"] == "another")
        .await;
    daemon.stop().await;
}

#[cfg(feature = "test-checkpoints")]
mod faults {
    use super::*;
    use rusqlite::{params, Connection, OpenFlags};

    const PHASES: [&str; 4] = [
        "before-process-recovery",
        "before-recovery-delete",
        "after-recovery-delete",
        "before-recovery-clean",
    ];

    fn db(case: &Case, name: &str) -> Connection {
        Connection::open_with_flags(case.state.join(name), OpenFlags::SQLITE_OPEN_READ_ONLY)
            .unwrap()
    }

    fn persisted(case: &Case, app: &Value, tid: &Value) -> (bool, bool, bool, bool) {
        let host = db(case, "host/host.sqlite3");
        let store = db(case, "content/store.sqlite3");
        let root: String = host
            .query_row(
                "SELECT id FROM root_map WHERE kind = 'business' AND role = 2",
                [],
                |row| row.get(0),
            )
            .unwrap();
        let root = uuid::Uuid::parse_str(&root).unwrap();
        let app_present = store
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM roots r JOIN links dir ON dir.parent=r.head_cid
               JOIN links app ON app.parent=dir.child
               WHERE r.root_id=?1 AND dir.name='apps' AND app.name='d' AND app.child=?2)",
                params![root.as_bytes().as_slice(), app.as_str().unwrap()],
                |row| row.get(0),
            )
            .unwrap();
        let exists = |sql, key: &str| {
            host.query_row(sql, [key], |row| row.get::<_, bool>(0))
                .unwrap()
        };
        (
            app_present,
            exists(
                "SELECT EXISTS(SELECT 1 FROM uninstalling WHERE app_id=?1)",
                "d",
            ),
            exists(
                "SELECT EXISTS(SELECT 1 FROM registry WHERE tid=?1)",
                tid.as_str().unwrap(),
            ),
            exists("SELECT EXISTS(SELECT 1 FROM services WHERE id=?1)", "old"),
        )
    }

    async fn unavailable(case: &Case) {
        let names = case.names();
        for _ in 0..3 {
            assert!(
                open(&names.control).await.is_err(),
                "control listener opened during recovery"
            );
            assert!(
                open(&names.data).await.is_err(),
                "data listener opened during recovery"
            );
            sleep(Duration::from_millis(15)).await;
        }
    }

    #[tokio::test]
    async fn ac02_hard_crash_ordered_recovery_and_service_autostart() {
        let case = Case::new();
        let mut daemon = case.spawn();
        let mut admin = case.ready(&mut daemon).await;
        let cid = fixture(&case, &mut admin).await;
        for app in ["a", "b", "d"] {
            install(&mut admin, app, &cid).await;
        }
        let info = admin
            .ok("fs.stat", json!({"target":cid_target(&cid)}))
            .await;
        let tid = info["details"]["bundle"]["tid"].clone();
        admin
            .ok(
                "registry.set",
                json!({"artifactTid":tid,"appIds":["d"],"defaultAppId":"d"}),
            )
            .await;
        let old_tree = case.path("a-tree");
        let old_instance = admin
            .ok("instance.start", launch("a", json!([old_tree, "tree"])))
            .await;
        #[cfg(windows)]
        let _ = old_instance;
        let pids = tree(&old_tree);
        #[cfg(unix)]
        let _cleanup = Witness::new(&pids);
        for (id, app, enabled) in [
            ("b1", "b", true),
            ("b2", "b", true),
            ("c", "b", false),
            ("old", "d", false),
        ] {
            admin
                .ok(
                    "service.set",
                    json!({"serviceId":id,"appId":app,"enabled":enabled,
                "appArgs":[case.path(id)]}),
                )
                .await;
            service_state(&mut admin, id, if enabled { "running" } else { "stopped" }).await;
        }
        assert!(pids.iter().copied().all(is_live));
        #[cfg(windows)]
        let old_job = JobWitness::open(&case.state, &case.names().control);
        #[cfg(windows)]
        assert!(
            old_job.active() >= 5,
            "outer job must contain the active trees"
        );
        for id in ["b1", "b2"] {
            let pid = marker(&case.path(id))[0]["pid"].as_u64().unwrap() as u32;
            assert!(is_live(pid));
        }
        case.pause("before-uninstall-converge");
        let mut removing = Peer::at(&case.names().control).await;
        removing.send("app.uninstall", json!({"appId":"d"})).await;
        case.reached("before-uninstall-converge").await;
        assert_eq!(persisted(&case, &cid, &tid), (true, true, true, true));
        daemon.kill().await;
        drop((removing, admin));
        case.resume("before-uninstall-converge");
        #[cfg(unix)]
        assert!(pids.iter().copied().all(is_live));

        for phase in PHASES {
            case.pause(phase);
        }
        #[cfg(unix)]
        {
            let supervision = case.state.join("supervision");
            let epoch = supervision.join("epoch.json");
            let before = fs::read(&epoch).unwrap();
            let record = supervision.join(format!(
                "{}.json",
                old_instance["instance"]["instanceId"].as_str().unwrap()
            ));
            let held = case.path("held-registration");
            fs::rename(&record, &held).unwrap();
            case.resume(PHASES[0]);
            let mut denied = case.spawn();
            unavailable(&case).await;
            assert!(!denied.wait().await.success());
            assert!(!case.gates.join(format!("{}.reached", PHASES[1])).exists());
            unavailable(&case).await;
            assert_eq!(fs::read(epoch).unwrap(), before);
            assert!(pids.iter().copied().all(is_live));
            assert_eq!(persisted(&case, &cid, &tid), (true, true, true, true));
            for id in ["b1", "b2"] {
                assert_eq!(marker(&case.path(id)).len(), 1);
            }
            assert!(marker(&case.path("c")).is_empty());
            fs::rename(held, record).unwrap();
            case.pause(PHASES[0]);
        }
        let mut daemon = case.spawn();
        for (index, phase) in PHASES[..3].iter().enumerate() {
            case.reached(phase).await;
            unavailable(&case).await;
            assert_eq!(persisted(&case, &cid, &tid), (index < 2, true, true, true));
            if index > 0 {
                assert!(pids.iter().copied().all(|pid| !is_live(pid)));
                #[cfg(windows)]
                assert_eq!(old_job.active(), 0);
            }
            assert_eq!(marker(&case.path("b1")).len(), 1);
            assert_eq!(marker(&case.path("b2")).len(), 1);
            assert!(marker(&case.path("c")).is_empty());
            if index < 2 {
                case.resume(phase);
            }
        }
        daemon.kill().await;
        assert_eq!(persisted(&case, &cid, &tid), (false, true, true, true));
        case.resume(PHASES[2]);
        let mut daemon = case.spawn();
        case.reached(PHASES[3]).await;
        unavailable(&case).await;
        assert_eq!(persisted(&case, &cid, &tid), (false, true, true, true));
        assert_eq!(marker(&case.path("b1")).len(), 1);
        assert_eq!(marker(&case.path("b2")).len(), 1);
        assert!(marker(&case.path("c")).is_empty());
        case.resume(PHASES[3]);
        let mut client = case.ready(&mut daemon).await;
        for (round, id) in [(2, "b1"), (2, "b2")] {
            service_state(&mut client, id, "running").await;
            assert_eq!(marker(&case.path(id)).len(), round);
        }
        assert_eq!(
            service_state(&mut client, "c", "stopped").await["enabled"],
            false
        );
        assert!(marker(&case.path("c")).is_empty());
        assert_eq!(persisted(&case, &cid, &tid), (false, false, false, false));
        client
            .error("instance.start", launch("d", json!([])), -32030)
            .await;
        daemon.stop().await;

        let mut daemon = case.spawn();
        let mut client = case.ready(&mut daemon).await;
        for id in ["b1", "b2"] {
            service_state(&mut client, id, "running").await;
            assert_eq!(marker(&case.path(id)).len(), 3);
        }
        assert_eq!(persisted(&case, &cid, &tid), (false, false, false, false));
        assert!(marker(&case.path("c")).is_empty());
        daemon.stop().await;
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn ac02_unverifiable_group_retains_evidence_for_retry() {
        let case = Case::new();
        let mut daemon = case.spawn();
        let mut client = case.ready(&mut daemon).await;
        let cid = fixture(&case, &mut client).await;
        install(&mut client, "fixture", &cid).await;
        let marker = case.path("orphan");
        let flag = case.path("exit-leader");
        let result = client
            .ok(
                "instance.start",
                launch("fixture", json!([marker, "orphan", flag])),
            )
            .await;
        let pids = tree(&marker);
        let witness = Witness::new(&pids);
        let record = case.state.join("supervision").join(format!(
            "{}.json",
            result["instance"]["instanceId"].as_str().unwrap()
        ));
        let before = fs::read(&record).unwrap();
        daemon.kill().await;
        fs::write(flag, b"").unwrap();
        until("old group leader exited", || !is_live(pids[0])).await;
        assert!(is_live(pids[1]));
        let mut retry = case.spawn();
        unavailable(&case).await;
        assert!(!retry.wait().await.success());
        assert_eq!(fs::read(record).unwrap(), before);
        assert!(is_live(pids[1]), "unverified child was killed by PGID");
        witness.kill(pids[1]);
        until("old child exited", || !is_live(pids[1])).await;
        let mut daemon = case.spawn();
        case.ready(&mut daemon).await;
        daemon.stop().await;
    }

    #[tokio::test]
    async fn ac05_uninstall_waits_for_trees_and_revokes_inflight_write() {
        let case = Case::new();
        let mut daemon = case.spawn();
        let mut admin = case.ready(&mut daemon).await;
        let mut caller = Peer::at(&case.names().control).await;
        let mut remover = Peer::at(&case.names().control).await;
        let cid = fixture(&case, &mut admin).await;
        admin
            .error("instance.start", launch("fixture", json!([])), -32030)
            .await;
        assert_eq!(
            install(&mut admin, "fixture", &cid).await["installGeneration"],
            1
        );
        admin
            .error(
                "app.install",
                json!({"appId":"fixture","appCid":cid}),
                -32033,
            )
            .await;
        let tid = admin
            .ok("fs.stat", json!({"target":cid_target(&cid)}))
            .await["details"]["bundle"]["tid"]
            .clone();
        admin
            .ok(
                "registry.set",
                json!({"artifactTid":tid,"appIds":["fixture"],"defaultAppId":"fixture"}),
            )
            .await;
        let service = case.path("service");
        let ondemand = case.path("ondemand");
        admin
            .ok(
                "service.set",
                json!({"serviceId":"old","appId":"fixture","enabled":true,
            "appArgs":[service,"tree"]}),
            )
            .await;
        service_state(&mut admin, "old", "running").await;
        let start = admin
            .ok(
                "instance.start",
                launch("fixture", json!([ondemand, "tree"])),
            )
            .await;
        let instance = &start["instance"]["instanceId"];
        let pids: Vec<_> = tree(&service).into_iter().chain(tree(&ondemand)).collect();
        #[cfg(unix)]
        let _cleanup = Witness::new(&pids);
        assert!(pids.iter().copied().all(is_live));

        case.pause("before-write");
        let write = caller
            .send(
                "instance.request",
                json!({"instanceId":instance,"method":"write",
            "params":{"root":"shared","changes":[{"op":"set","path":"/old-write","cid":cid}]}}),
            )
            .await;
        case.reached("before-write").await;
        case.pause("before-instance-kill");
        let remove = remover
            .send("app.uninstall", json!({"appId":"fixture"}))
            .await;
        case.reached("before-instance-kill").await;
        remover.pending(|f| f["id"] == remove).await;
        assert!(pids.iter().copied().all(is_live));
        admin
            .error("instance.start", launch("fixture", json!([])), -32031)
            .await;
        admin
            .error(
                "app.install",
                json!({"appId":"fixture","appCid":cid}),
                -32031,
            )
            .await;
        case.resume("before-write");
        let reply = caller.response(write).await;
        assert!(
            reply["error"]["code"].is_number()
                || matches!(reply["result"]["result"].as_i64(), Some(-32001 | -32031)),
            "revoked write was not rejected"
        );
        case.resume("before-instance-kill");
        let uninstalled = remover.response(remove).await;
        assert_eq!(uninstalled["result"]["uninstalledGeneration"], 1);
        assert!(pids.iter().copied().all(|pid| !is_live(pid)));
        assert_eq!(
            admin.ok("instance.list", json!({"appId":"fixture"})).await["instances"],
            json!([])
        );
        admin
            .error(
                "fs.stat",
                json!({"target":root_target("shared","/old-write")}),
                -32010,
            )
            .await;
        admin
            .error(
                "registry.resolve",
                json!({"query":{"kind":"tid","artifactTid":tid}}),
                -32040,
            )
            .await;
        admin
            .error("service.get", json!({"serviceId":"old"}), -32060)
            .await;
        assert_eq!(
            install(&mut admin, "fixture", &cid).await["installGeneration"],
            2
        );
        admin
            .error("service.get", json!({"serviceId":"old"}), -32060)
            .await;
        admin
            .error(
                "registry.resolve",
                json!({"query":{"kind":"tid","artifactTid":tid}}),
                -32040,
            )
            .await;
        daemon.stop().await;
    }
}
