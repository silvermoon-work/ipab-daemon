use super::*;
use crate::{
    events::AuthorityMessage,
    instances::tests::{bootstrap_ticket, fixture_host_with_runtime, fixture_runtime, until},
    tests::make_bundle,
    EventTopic, HostConfig, ProcessRecovery, RuntimePolicy,
};
use ipab_core_instance::LaunchError;
use ipab_core_types::InstanceId;
use std::{
    fs,
    path::Path,
    sync::{atomic::AtomicUsize, mpsc as blocking_channel},
};
use tokio::{sync::mpsc, time};

const WAIT: Duration = Duration::from_secs(12);

fn put(id: &str, app: &str, enabled: bool, args: &[&str]) -> ServicePut {
    ServicePut {
        service_id: id.into(),
        title: None,
        description: None,
        app_id: app.into(),
        app_args: args.iter().map(|arg| (*arg).into()).collect(),
        enabled,
        expected_rev: None,
    }
}

fn activate(path: &Path, runtime: Arc<RuntimePolicy>, restart: RestartPolicy) -> Host {
    let mut config = HostConfig::new(path.to_owned());
    config.restart = restart;
    Host::recover(config, ProcessRecovery::ConfirmedConverged)
        .unwrap()
        .activate("service-test".into(), runtime)
        .unwrap()
}

async fn next<T>(receiver: &mut mpsc::UnboundedReceiver<T>) -> T {
    time::timeout(WAIT, receiver.recv()).await.unwrap().unwrap()
}

async fn ready(host: &Host, rendezvous: &Path, id: InstanceId) {
    let ticket = bootstrap_ticket(rendezvous).await;
    until(|| {
        let conn = host.open_connection().unwrap();
        match host.instance_hello(conn, &ticket) {
            Ok(hello) => Some(hello),
            Err(Error::Forbidden) => {
                host.close_connection(conn);
                None
            }
            Err(error) => panic!("unexpected hello result: {error:?}"),
        }
    })
    .await;
    assert_eq!(
        host.service_get("unit").unwrap().value.runtime,
        ServiceRuntime::Running(id.to_string())
    );
    fs::remove_file(rendezvous).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn service_projection_online_args_natural_exit_active_stop_and_boot_enablement() {
    let (launch, mut launched) = mpsc::unbounded_channel();
    let (state, host, rendezvous, _) = fixture_host_with_runtime(move |ctx| {
        launch
            .send((ctx.instance_id, ctx.app_args.clone()))
            .unwrap();
        Ok(())
    })
    .await;
    host.service_set(put("disabled", "fixture", false, &["disabled"]))
        .unwrap();
    let initial = host
        .service_set(put("unit", "fixture", true, &["exit-after-hello"]))
        .unwrap()
        .value;
    let (first, args) = next(&mut launched).await;
    assert_eq!(args, initial.app_args);
    let record = host.gate().unwrap().instances.get(first).unwrap();
    let page = || host.service_list(Some(1), None).unwrap().value;
    let first_page = page();
    assert_eq!(first_page.entries[0].service_id, "disabled");
    let starting = first_page.next_page_cursor.unwrap();
    assert_eq!(
        host.service_list(Some(1), Some(&starting))
            .unwrap()
            .value
            .entries[0]
            .runtime,
        ServiceRuntime::Starting(first.to_string())
    );
    ready(&host, &rendezvous, first).await;
    assert_eq!(host.service_get("unit").unwrap().value.rev, initial.rev);
    assert_eq!(
        host.service_list(Some(1), Some(&starting)).unwrap_err(),
        Error::InvalidPageCursor
    );

    let mut updated = put("unit", "fixture", true, &["received-next-launch"]);
    updated.expected_rev = Some(initial.rev);
    let updated = host.service_set(updated).unwrap().value;
    assert_eq!(updated.runtime, ServiceRuntime::Running(first.to_string()));
    assert!(launched.try_recv().is_err());
    let running = page().next_page_cursor.unwrap();
    fs::write(rendezvous.with_extension("exit"), b"").unwrap();
    let terminal = time::timeout(WAIT, record.wait_terminal()).await.unwrap();
    assert_eq!(terminal.reason, ExitReason::Code(0));
    assert!(!terminal.active_stop);
    let (second, args) = next(&mut launched).await;
    assert_ne!(second, first);
    assert_eq!(args, updated.app_args);
    ready(&host, &rendezvous, second).await;
    let natural = host.service_get("unit").unwrap().value;
    assert_eq!(natural.rev, updated.rev);
    assert_eq!(natural.consecutive_failures, 0);
    assert_eq!(natural.last_exit_reason.as_deref(), Some("exit code 0"));
    assert_eq!(
        host.service_list(Some(1), Some(&running)).unwrap_err(),
        Error::InvalidPageCursor
    );

    let record = host.gate().unwrap().instances.get(second).unwrap();
    host.instance_stop(second, StopMode::Force).await.unwrap();
    let terminal = time::timeout(WAIT, record.wait_terminal()).await.unwrap();
    assert!(terminal.active_stop);
    let (third, args) = next(&mut launched).await;
    assert_ne!(third, second);
    assert_eq!(args, updated.app_args);
    ready(&host, &rendezvous, third).await;
    let stopped = host.service_get("unit").unwrap().value;
    assert!(stopped.enabled);
    assert_eq!(stopped.rev, updated.rev);
    assert_eq!(stopped.consecutive_failures, 0);
    host.shutdown().await.unwrap();
    drop(host);

    let (launch, mut launched) = mpsc::unbounded_channel();
    let host = Host::recover(
        HostConfig::new(state.0.clone()),
        ProcessRecovery::ConfirmedConverged,
    )
    .unwrap()
    .activate(
        "test-only-endpoint".into(),
        fixture_runtime(&rendezvous, Arc::new(AtomicUsize::new(0)), move |ctx| {
            launch
                .send((ctx.instance_id, ctx.app_args.clone()))
                .unwrap();
            Ok(())
        }),
    )
    .unwrap();
    let (restored, args) = next(&mut launched).await;
    assert_ne!(third, restored);
    assert_eq!(args, updated.app_args);
    ready(&host, &rendezvous, restored).await;
    assert_eq!(
        host.service_get("disabled").unwrap().value.runtime,
        ServiceRuntime::Stopped
    );
    host.shutdown().await.unwrap();
    assert!(launched.try_recv().is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn service_delete_intent_invalidates_instance_and_rejects_recreation_until_exit() {
    let (launch, mut launched) = mpsc::unbounded_channel();
    let (release, hold) = blocking_channel::channel();
    let hold = std::sync::Mutex::new(hold);
    let (_state, host, _, _) = fixture_host_with_runtime(move |ctx| {
        launch.send(ctx.instance_id).unwrap();
        hold.lock().unwrap().recv_timeout(WAIT).unwrap();
        Ok(())
    })
    .await;
    let conn = host.open_connection().unwrap();
    let mut only_instance = host
        .subscribe_authority(
            conn,
            None,
            Some(vec![EventTopic::Instance { instance_id: None }]),
        )
        .unwrap()
        .value;
    let input = put("unit", "fixture", true, &[]);
    let original = host.service_set(input.clone()).unwrap().value;
    let id = next(&mut launched).await;
    let AuthorityMessage::Event {
        cursor: registered,
        event,
    } = time::timeout(WAIT, only_instance.recv())
        .await
        .unwrap()
        .unwrap()
    else {
        panic!("expected instance registration event");
    };
    assert!(matches!(&*event, Event::Instance { instance_id } if *instance_id == id));
    assert_eq!(
        host.instance_get(id, false).unwrap().value.state,
        InstanceState::Starting
    );
    let first = host.begin_service_delete("unit".into()).unwrap();
    let mut second = host.begin_service_delete("unit".into()).unwrap();
    assert!(first.same_channel(&second));
    assert!(first.borrow().is_none());
    let view = host.service_get("unit").unwrap().value;
    assert!(!view.enabled);
    assert!(view.rev > original.rev);
    assert_eq!(view.runtime, ServiceRuntime::Stopping(id.to_string()));
    assert_eq!(host.service_set(input.clone()), Err(Error::ServiceState));
    assert_eq!(host.service_enable("unit", false), Err(Error::ServiceState));
    assert_eq!(
        host.service_disable("unit", StopMode::Force),
        Err(Error::ServiceState)
    );
    let AuthorityMessage::Event { cursor, event } = time::timeout(WAIT, only_instance.recv())
        .await
        .unwrap()
        .unwrap()
    else {
        panic!("expected instance revoke event");
    };
    assert!(cursor > registered);
    assert!(matches!(&*event, Event::Instance { instance_id } if *instance_id == id));
    assert_eq!(
        host.instance_get(id, false).unwrap().value.state,
        InstanceState::Stopping
    );
    assert!(first.borrow().is_none());
    release.send(()).unwrap();
    assert_eq!(
        *time::timeout(WAIT, second.wait_for(Option::is_some))
            .await
            .unwrap()
            .unwrap(),
        Some(Ok(()))
    );
    assert_eq!(host.service_get("unit"), Err(Error::ServiceNotFound));
    assert!(launched.try_recv().is_err());
    let mut recreate = input;
    recreate.enabled = false;
    assert!(host.service_set(recreate).unwrap().value.rev > view.rev);
    host.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn service_restarts_only_after_backoff() {
    let state = tempfile::tempdir_in(".").unwrap();
    let (launch, mut launched) = mpsc::unbounded_channel();
    let delay = Duration::from_millis(200);
    let host = activate(
        state.path(),
        Arc::new(move |ctx| {
            launch.send((ctx.instance_id, Instant::now())).unwrap();
            Err(LaunchError::Rejected("retry fixture".into()))
        }),
        RestartPolicy {
            max_failures: 2,
            initial_delay: delay,
        },
    );
    let cid = make_bundle(&host).await;
    host.install_app("app".into(), cid).await.unwrap();
    host.service_set(put("unit", "app", true, &[])).unwrap();
    let (first, failed_at) = next(&mut launched).await;
    let (second, retried_at) = next(&mut launched).await;
    assert_ne!(first, second);
    assert!(retried_at.duration_since(failed_at) >= delay);
    let twice = until(|| {
        let view = host.service_get("unit").unwrap().value;
        (view.consecutive_failures == 2).then_some(view)
    })
    .await;
    assert!(twice.enabled);
    assert_eq!(twice.runtime, ServiceRuntime::Failed);
    host.service_disable("unit", StopMode::Force).unwrap();
    host.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn service_stale_backoff_callbacks_cannot_survive_update_disable_delete_or_uninstall() {
    let state = tempfile::tempdir_in(".").unwrap();
    let (launch, mut launched) = mpsc::unbounded_channel();
    let (held, hold) = blocking_channel::channel();
    let hold = std::sync::Mutex::new(hold);
    let host = activate(
        state.path(),
        Arc::new(move |ctx| {
            launch.send(ctx.app_args[0].clone()).unwrap();
            if ctx.app_args[0] == "hold-uninstall" {
                hold.lock().unwrap().recv_timeout(WAIT).unwrap();
            }
            Err(LaunchError::Rejected("stale timer fixture".into()))
        }),
        RestartPolicy {
            initial_delay: Duration::from_millis(50),
            ..RestartPolicy::default()
        },
    );
    let (queued, mut callbacks) = mpsc::unbounded_channel();
    host.gate().unwrap().services.retry_checkpoint = Some(Arc::new(move |id, epoch| {
        let (resume, blocked) = blocking_channel::channel();
        let (complete, completed) = oneshot::channel();
        queued
            .send((id.to_owned(), epoch, resume, completed))
            .unwrap();
        blocked.recv_timeout(WAIT).unwrap();
        Box::new(move || complete.send(()).unwrap())
    }));
    let cid = make_bundle(&host).await;
    host.install_app("app".into(), cid).await.unwrap();
    let timer = |id: &str| {
        let gate = host.gate().unwrap();
        let slot = gate.services.slots.get(id)?;
        slot.deadline?;
        Some(slot.timer.as_ref()?.0)
    };
    for id in ["updated", "disabled", "deleted", "uninstalled"] {
        let initial = host.service_set(put(id, "app", true, &[id])).unwrap().value;
        assert_eq!(next(&mut launched).await, id);
        // The actual retry has passed cancellation and entered the blocking
        // pool, but has not yet been admitted through AppGate.
        let (key, epoch, resume, completed) = next(&mut callbacks).await;
        assert_eq!(key, id);
        assert_eq!(timer(id), Some(epoch));
        let mut uninstall = None;
        match id {
            "updated" => {
                host.gate()
                    .unwrap()
                    .services
                    .slots
                    .get_mut(id)
                    .unwrap()
                    .deadline = Some(Instant::now() + WAIT);
                let mut updated = put(id, "app", true, &["new-arguments"]);
                updated.expected_rev = Some(initial.rev);
                host.service_set(updated).unwrap();
                assert_ne!(timer(id), Some(epoch));
            }
            "disabled" => {
                host.service_disable(id, StopMode::Force).unwrap();
                assert_eq!(timer(id), None);
            }
            "deleted" => {
                host.service_delete(id.into()).await.unwrap();
                assert_eq!(timer(id), None);
            }
            "uninstalled" => {
                host.service_set(put("held", "app", true, &["hold-uninstall"]))
                    .unwrap();
                assert_eq!(next(&mut launched).await, "hold-uninstall");
                uninstall = Some(host.begin_uninstall("app".into()).unwrap());
                assert!(uninstall.as_ref().unwrap().borrow().is_none());
                assert_eq!(host.service_enable(id, false), Err(Error::Uninstalling));
                assert_eq!(timer(id), None);
            }
            _ => unreachable!(),
        }
        resume.send(()).unwrap();
        time::timeout(WAIT, completed).await.unwrap().unwrap();
        assert!(host
            .gate()
            .unwrap()
            .services
            .slots
            .get(id)
            .is_none_or(|s| s.active.is_none()));
        assert!(launched.try_recv().is_err());
        if id == "updated" {
            let view = host.service_get(id).unwrap().value;
            assert_eq!(view.consecutive_failures, 1);
            assert_eq!(view.app_args, ["new-arguments"]);
            assert!(timer(id).is_some_and(|current| current != epoch));
            host.service_disable(id, StopMode::Force).unwrap();
        }
        if let Some(mut uninstall) = uninstall {
            held.send(()).unwrap();
            assert!(time::timeout(WAIT, uninstall.wait_for(Option::is_some))
                .await
                .unwrap()
                .unwrap()
                .as_ref()
                .unwrap()
                .is_ok());
            assert_eq!(host.service_get(id), Err(Error::ServiceNotFound));
        }
    }
    host.shutdown().await.unwrap();
}

#[tokio::test]
async fn service_config_exact_budget_survives_toggle_revision_growth_and_recovery() {
    let state = tempfile::tempdir_in(".").unwrap();
    let start = || {
        activate(
            state.path(),
            Arc::new(|_| Err(LaunchError::Rejected("budget fixture".into()))),
            RestartPolicy::default(),
        )
    };
    let host = start();
    let cid = make_bundle(&host).await;
    host.install_app("app".into(), cid).await.unwrap();
    host.service_set(put("unit", "app", false, &[])).unwrap();
    host.db()
        .unwrap()
        .execute("UPDATE config_rev SET rev=7", [])
        .unwrap();
    let stored = || {
        host.db()
            .unwrap()
            .query_row("SELECT record FROM services WHERE id='unit'", [], |row| {
                row.get::<_, String>(0)
            })
            .unwrap()
    };
    let public_bytes = |input: &ServicePut| {
        serde_json::to_vec(&serde_json::json!({
            "serviceId": input.service_id,
            "title": input.title.as_deref().unwrap(),
            "description": input.description.as_deref().unwrap(),
            "appId": input.app_id,
            "appArgs": input.app_args,
            "enabled": input.enabled,
        }))
        .unwrap()
        .len()
    };
    let mut exact = host.service_get("unit").unwrap().value;
    for (enabled, rev) in [(false, 8), (true, 9)] {
        let mut input = put("unit", "app", enabled, &["quoted \" + unicode 界"]);
        input.expected_rev = Some(exact.rev);
        input.title = Some(String::new());
        input.description = Some("boundary config".into());
        input.title = Some("a".repeat(49_152 - public_bytes(&input)));
        assert_eq!(public_bytes(&input), 49_152);
        let mut too_big = input.clone();
        too_big.title.as_mut().unwrap().push('b');
        assert_eq!(public_bytes(&too_big), 49_153);
        let before = stored();
        let epoch = host.gate().unwrap().services.next_epoch;
        assert_eq!(host.service_set(too_big), Err(Error::Limit));
        assert_eq!(stored(), before);
        assert_eq!(host.service_get("unit").unwrap().value, exact);
        assert_eq!(host.gate().unwrap().services.next_epoch, epoch);
        exact = host.service_set(input).unwrap().value;
        assert_eq!(exact.rev, rev);
        assert_eq!(exact.enabled, enabled);
    }
    assert!(host.gate().unwrap().services.slots["unit"].timer.is_some());
    let disabled = host.service_disable("unit", StopMode::Force).unwrap().value;
    assert_eq!(disabled.rev, 10);
    assert!(!disabled.enabled);
    {
        let mut gate = host.gate().unwrap();
        assert!(gate.services.slots["unit"].active.is_none());
        assert!(gate.services.slots["unit"].timer.is_none());
        let oversized = format!("{}界", "\"".repeat(1023));
        host.finish_service_run(
            &mut gate,
            "unit",
            None,
            RunOutcome {
                active_stop: true,
                success: false,
                reason: &oversized,
            },
        )
        .unwrap();
    }
    let bounded = host.service_get("unit").unwrap().value;
    assert_eq!(bounded.title, exact.title);
    assert_eq!(bounded.app_args, exact.app_args);
    assert_eq!(bounded.rev, disabled.rev);
    assert_eq!(
        encoded_size(bounded.last_exit_reason.as_ref().unwrap()).unwrap(),
        2 * 1024
    );
    assert!(encoded_size(&bounded).unwrap() <= 64 * 1024);
    let mut max_envelope = bounded.clone();
    max_envelope.rev = crate::MAX_INTEGER;
    max_envelope.install_generation = crate::MAX_INTEGER;
    max_envelope.consecutive_failures = u32::MAX;
    max_envelope.runtime = ServiceRuntime::Stopping(uuid::Uuid::nil().to_string());
    assert!(encoded_size(&max_envelope).unwrap() <= 64 * 1024);
    host.shutdown().await.unwrap();
    drop(host);
    let host = start();
    assert_eq!(host.service_get("unit").unwrap().value, bounded);
    host.shutdown().await.unwrap();
}
