#![forbid(unsafe_code)]

#[cfg(feature = "test-checkpoints")]
mod checkpoints;
mod runtime;

use ipab_host::{Host, HostConfig, ProcessRecovery};
use ipab_os_service::{LockedRuntime, Signals};
use ipab_rpc::{RpcConfig, RpcServer};
use std::{error::Error, ffi::OsString, future::ready, io, path::PathBuf, time::Duration};
use tokio::{task::JoinSet, time};

type Result<T> = std::result::Result<T, Box<dyn Error + Send + Sync>>;

fn options(args: &[OsString]) -> Result<(PathBuf, Option<PathBuf>)> {
    match args {
        [flag, state] if flag == "--state-dir" => Ok((state.into(), None)),
        [flag, state, node_flag, node] if flag == "--state-dir" && node_flag == "--node" => {
            Ok((state.into(), Some(node.into())))
        }
        _ => Err(io::Error::other(
            "usage: ipabd --state-dir <absolute path> [--node <absolute executable path>]",
        )
        .into()),
    }
}

fn main() -> std::process::ExitCode {
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    #[cfg(unix)]
    ipab_os_service::restrict_creation_mask();
    let result = (|| -> Result<()> {
        #[cfg(unix)]
        if args.first().is_some_and(|arg| arg == "--registered-exec") {
            return Err(runtime::registered_exec(&args[1..]).into());
        }
        if args.as_slice() == ["--help"] {
            println!(
                "usage: ipabd --state-dir <absolute path> [--node <absolute executable path>]"
            );
            return Ok(());
        }
        let (state, node) = options(&args)?;
        tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()?
            .block_on(run(state, node))
    })();
    match result {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("ipabd: {e}");
            std::process::ExitCode::FAILURE
        }
    }
}

async fn run(dir: PathBuf, node: Option<PathBuf>) -> Result<()> {
    let mut signals = Signals::register()?;
    let mut startup = tokio::task::spawn_blocking(move || -> Result<_> {
        let runtime = LockedRuntime::acquire(&dir)
            .map_err(|e| io::Error::other(format!("acquire runtime: {e}")))?;
        #[cfg(feature = "test-checkpoints")]
        let checks = checkpoints::from_env()?;
        #[cfg(feature = "test-checkpoints")]
        if let Some(check) = &checks.0 {
            check("before-process-recovery")?;
        }
        let runtime = runtime
            .converge()
            .map_err(|e| io::Error::other(format!("process recovery: {e}")))?;
        let config = HostConfig::new(runtime.state_dir().to_owned());
        #[cfg(feature = "test-checkpoints")]
        let config = HostConfig {
            checkpoints: checks,
            ..config
        };
        let host = Host::recover(config, ProcessRecovery::ConfirmedConverged)
            .map_err(|e| io::Error::other(format!("host recovery: {e}")))?;
        Ok((runtime, host))
    });
    let (runtime, recovered) = tokio::select! {
        biased;
        _ = signals.wait() => {
            let (runtime, _) = startup.await??;
            runtime.verify_shutdown()?;
            return Ok(());
        }
        result = &mut startup => result??,
    };
    let policy = tokio::select! {
        biased;
        _ = signals.wait() => {
            runtime.verify_shutdown()?;
            return Ok(());
        }
        policy = runtime::policy(&runtime, node) => policy?,
    };
    let pair = tokio::select! {
        biased;
        _ = signals.wait() => {
            runtime.verify_shutdown()?;
            return Ok(());
        }
        pair = runtime.bind_pair() => pair.map_err(|e| io::Error::other(format!("bind endpoints: {e}")))?,
    };
    tokio::select! {
        biased;
        _ = signals.wait() => {
            drop(pair);
            runtime.verify_shutdown()?;
            return Ok(());
        }
        _ = ready(()) => {}
    }
    let host = recovered.activate(runtime.names().control.clone(), policy)?;
    let mut config = RpcConfig::new(runtime.names().data.clone());
    config.server_version = env!("CARGO_PKG_VERSION").into();
    let rpc = match RpcServer::new(host.clone(), config) {
        Ok(rpc) => rpc,
        Err(e) => {
            drop(pair);
            host.shutdown().await?;
            runtime.verify_shutdown()?;
            return Err(e.into());
        }
    };
    let (mut control, mut data) = (pair.control, pair.data);
    let mut controls = JoinSet::new();
    let mut transfers = JoinSet::new();
    let mut maintenance = time::interval(Duration::from_secs(30));
    maintenance.set_missed_tick_behavior(time::MissedTickBehavior::Skip);
    maintenance.tick().await;
    let failure = loop {
        tokio::select! {
            _ = signals.wait() => break None,
            _ = maintenance.tick() => {
                if let Err(e) = runtime.prune() {
                    break Some(e.into());
                }
            }
            result = controls.join_next(), if !controls.is_empty() => {
                if let Some(Err(e)) = result { break Some(e.into()); }
            }
            result = transfers.join_next(), if !transfers.is_empty() => {
                if let Some(Err(e)) = result { break Some(e.into()); }
            }
            stream = control.accept(), if controls.len() < 256 => {
                let stream = match stream { Ok(stream) => stream, Err(e) => break Some(e.into()) };
                let rpc = rpc.clone();
                controls.spawn(async move {
                    if let Err(e) = rpc.serve_control(stream).await {
                        eprintln!("ipabd: control connection closed ({:?})", e.kind());
                    }
                });
            }
            stream = data.accept(), if transfers.len() < 32 => {
                let stream = match stream { Ok(stream) => stream, Err(e) => break Some(e.into()) };
                let rpc = rpc.clone();
                transfers.spawn(async move {
                    if let Err(e) = rpc.serve_data(stream).await {
                        eprintln!("ipabd: data connection closed ({:?})", e.kind());
                    }
                });
            }
        }
    };
    let closed = (control.close(), data.close());
    let drained = time::timeout(Duration::from_secs(45), async {
        let (_, shutdown, control, data) = tokio::join!(
            rpc.shutdown(),
            host.shutdown(),
            join(&mut controls),
            join(&mut transfers)
        );
        shutdown?;
        control?;
        data?;
        Ok::<_, Box<dyn Error + Send + Sync>>(())
    })
    .await;
    let drained = match drained {
        Ok(result) => result,
        Err(_) => {
            // Do not release the lock while uncancellable blocking requests are still running.
            eprintln!("ipabd: shutdown deadline exceeded; supervision evidence retained");
            std::process::exit(1);
        }
    };
    drop((rpc, host));
    let verified = runtime.verify_shutdown();
    drained?;
    verified?;
    closed.0?;
    closed.1?;
    failure.map_or(Ok(()), Err)
}

async fn join(tasks: &mut JoinSet<()>) -> Result<()> {
    let mut failure = None;
    while let Some(result) = tasks.join_next().await {
        if let Err(e) = result {
            failure = Some(e);
        }
    }
    failure.map_or(Ok(()), |e| Err(e.into()))
}
