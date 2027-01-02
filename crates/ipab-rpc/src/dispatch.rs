use crate::{
    codec::{self, Reply, RequestId},
    error::{Domain, Fault, Result},
    local_path,
    transfer::{kind_name, uploaded},
    wire::{self, Method},
    Server, MAX_APP_EVENT_BYTES, MAX_CONCURRENT_STREAMS, MAX_FRAME, MAX_RELAY_FRAME, MAX_SAFE,
    MAX_STREAM_FRAME,
};
use ipab_core_store::GcOptions;
use ipab_core_types::{DirEntry, Manifest, NodeDetails};
use ipab_host::{
    AuthorityReceiver, Connection, Error as HostError, InstanceKind, PageBudget, RegistryPut,
    Reuse, ServicePut, StartOptions, WritableRoot,
};
use serde::Serialize;
use serde_json::{json, Value};
use std::num::NonZeroUsize;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

pub(crate) struct Output {
    pub(crate) result: Value,
    pub(crate) authority: Option<AuthorityReceiver>,
}

impl From<Value> for Output {
    fn from(result: Value) -> Self {
        Self {
            result,
            authority: None,
        }
    }
}

impl Server {
    pub(crate) async fn dispatch(
        &self,
        connection: Connection,
        cancel: &CancellationToken,
        id: &RequestId,
        method: Method,
        p: Value,
    ) -> Result<Output> {
        use wire::{cid, flag, target, text};
        use Method::*;
        let host = self.host.clone();
        let limit = p["limit"].as_u64().map(|n| n as usize);
        let page_cursor = p["pageCursor"].as_str();
        let app_id = p["appId"].as_str();
        let service_id = || text(&p["serviceId"]);
        let instance_id = || wire::id(&p["instanceId"]);
        let expected_rev = p["expectedRev"].as_u64();
        let title = || p["title"].as_str().map(str::to_owned);
        let description = || p["description"].as_str().map(str::to_owned);
        let app_args = || strings(&p["appArgs"]);
        let value = match method {
            Info => {
                let under_pressure = self
                    .blocking(move || Ok(host.storage_under_pressure()?))
                    .await?;
                json!({
                    "serverVersion":self.config.server_version, "apiVersion":"1.0.0",
                    "cursor":self.host.cursor()?, "store":{"available":true,"underPressure":under_pressure},
                    "limits": {
                        "maxFrameBytes": MAX_FRAME, "maxRelayFrameBytes": MAX_RELAY_FRAME,
                        "maxStreamBytes":self.config.max_stream_bytes, "maxStreamFrameBytes": MAX_STREAM_FRAME,
                        "maxConcurrentStreams": MAX_CONCURRENT_STREAMS, "maxAppEventBytes": MAX_APP_EVENT_BYTES
                    }
                })
            }
            Gc => {
                let value = p["maxBlocks"].as_u64();
                self.blocking(move || {
                    let max = value.unwrap_or(MAX_SAFE);
                    if max == 0 {
                        return Ok(json!({"deletedBlocks":0,"reclaimedBytes":0,"completed":false}));
                    }
                    let limit = NonZeroUsize::new(usize::try_from(max).unwrap_or(usize::MAX)).expect("positive budget");
                    let report = host.gc(GcOptions { max_candidates: limit, max_deletions: limit })?;
                    Ok(json!({"deletedBlocks":report.deleted,"reclaimedBytes":report.reclaimed_bytes,"completed":report.cycle_complete}))
                }).await?
            }
            Stat => {
                let target = target(&p["target"])?;
                let node = self.blocking(move || Ok(host.stat(&target)?)).await?;
                json!({
                    "cursor":node.cursor, "originCid":node.value.origin_cid.as_str(),
                    "cid":node.value.cid.as_str(), "details":details(&node.value.details),
                })
            }
            List => {
                let target = target(&p["target"])?;
                let token = page_cursor.map(str::to_owned);
                let id = id.clone();
                let snap = self.blocking(move || Ok(host.list_directory_with_budget(&target, limit, token.as_deref(), |cursor, origin| {
                    budget(&id, json!({"cursor":cursor,"originCid":origin.as_str(),"entries":[]}))
                })?)).await?;
                let mut result =
                    json!({"cursor":snap.cursor,"originCid":snap.value.origin_cid.as_str()});
                add_page(
                    &mut result,
                    "entries",
                    snap.value.entries.iter().map(entry).collect::<Vec<_>>(),
                    snap.value.next_page_cursor,
                );
                result
            }
            Write => {
                let root = match text(&p["root"]) {
                    "local" => WritableRoot::Local,
                    "shared" => WritableRoot::Shared,
                    _ => unreachable!("validated writable root"),
                };
                let expected = p.get("expectedHeadCid").map(cid).transpose()?;
                let written = host
                    .write_with_cursor(connection, root, expected, wire::changes(&p["changes"])?)
                    .await?;
                let outcome = written.value;
                json!({
                    "cursor":written.cursor, "changed":outcome.changed(),
                    "previousHeadCid":outcome.previous_head_cid().as_str(),"headCid":outcome.head_cid().as_str()
                })
            }
            Import => {
                let path = text(&p["localPath"]).to_owned();
                let car = flag(&p["car"]);
                let config = self.config.clone();
                let cancel = cancel.clone();
                self.blocking(move || {
                    let receipt = local_path::import(&host, &path, car, &config, &cancel)?;
                    uploaded(&host, receipt)
                })
                .await?
            }
            Export => {
                let path = text(&p["localPath"]).to_owned();
                let target = target(&p["target"])?;
                let (car, overwrite) = (flag(&p["car"]), flag(&p["overwrite"]));
                let cancel = cancel.clone();
                self.blocking(move || {
                    local_path::export(&host, &target, &path, car, overwrite, &cancel)
                })
                .await?
            }
            Open => {
                self.open_stream(connection, cancel, wire::stream(&p["spec"])?)
                    .await?
            }
            Finish => self.finish_stream(connection, stream_id(&p)?).await?,
            Abort => self.transfers.abort(connection, stream_id(&p)?)?,
            AppList => {
                let page_cursor = page_cursor.map(str::to_owned);
                let id = id.clone();
                let snap = self
                    .blocking(move || {
                        Ok(
                            host.app_list_with_budget(limit, page_cursor.as_deref(), |cursor| {
                                budget(&id, json!({"cursor":cursor,"apps":[]}))
                            })?,
                        )
                    })
                    .await?;
                let mut result = json!({"cursor":snap.cursor});
                add_page(
                    &mut result,
                    "apps",
                    snap.value.entries,
                    snap.value.next_page_cursor,
                );
                result
            }
            Install => {
                let snap = host
                    .install_app(text(&p["appId"]).into(), cid(&p["appCid"])?)
                    .await?;
                let mut result = json!(snap.value);
                result["cursor"] = snap.cursor.into();
                result
            }
            Uninstall => {
                let snap = host.uninstall_app(text(&p["appId"]).into()).await?;
                json!({
                    "cursor":snap.cursor,"appId":snap.value.app_id,
                    "uninstalledGeneration":snap.value.uninstalled_generation,"killedInstances":snap.value.killed_instances
                })
            }
            RegistryList | ServiceList => {
                let page = page_cursor.map(str::to_owned);
                let id = id.clone();
                self.blocking(move || {
                    Ok(if method == RegistryList {
                        let snap =
                            host.registry_list_with_budget(limit, page.as_deref(), |cursor| {
                                budget(&id, json!({"cursor":cursor,"bindings":[]}))
                            })?;
                        let mut value = json!({"cursor":snap.cursor});
                        add_page(
                            &mut value,
                            "bindings",
                            snap.value.entries,
                            snap.value.next_page_cursor,
                        );
                        value
                    } else {
                        let snap =
                            host.service_list_with_budget(limit, page.as_deref(), |cursor| {
                                budget(&id, json!({"cursor":cursor,"services":[]}))
                            })?;
                        let mut value = json!({"cursor":snap.cursor});
                        add_page(
                            &mut value,
                            "services",
                            snap.value.entries,
                            snap.value.next_page_cursor,
                        );
                        value
                    })
                })
                .await?
            }
            RegistryGet | RegistryDelete => {
                let tid = cid(&p["artifactTid"])?;
                self.blocking(move || {
                    Ok(if method == RegistryGet {
                        let snap = host.registry_get(&tid)?;
                        json!({"cursor":snap.cursor,"binding":snap.value})
                    } else {
                        json!({"cursor":host.registry_delete(tid, expected_rev)?})
                    })
                })
                .await?
            }
            Resolve => {
                let query = wire::query(&p["query"])?;
                let preferred = p["preferredAppId"].as_str().map(str::to_owned);
                let snap = self
                    .blocking(move || {
                        host.registry_resolve(&query, preferred.as_deref())
                            .map_err(config_app_fault)
                    })
                    .await?;
                let app = snap.value.app;
                json!({
                    "cursor":snap.cursor, "artifactTid":snap.value.artifact_tid.as_str(),
                    "appId":app.app_id,"appCid":app.app_cid.as_str(),"installGeneration":app.generation
                })
            }
            RegistrySet => {
                let input = RegistryPut {
                    artifact_tid: cid(&p["artifactTid"])?,
                    title: title(),
                    description: description(),
                    app_ids: strings(&p["appIds"]),
                    default_app_id: p["defaultAppId"].as_str().map(str::to_owned),
                    expected_rev,
                };
                let snap = self
                    .blocking(move || host.registry_set(input).map_err(config_app_fault))
                    .await?;
                json!({"cursor":snap.cursor,"binding":snap.value})
            }
            ServiceGet | Enable | Disable => {
                let service_id = service_id().to_owned();
                let snap = self
                    .blocking(move || {
                        Ok(match method {
                            ServiceGet => host.service_get(&service_id)?,
                            Enable => host.service_enable(&service_id, flag(&p["resetFailure"]))?,
                            _ => host.service_disable(&service_id, wire::stop(&p["mode"]))?,
                        })
                    })
                    .await?;
                json!({"cursor":snap.cursor,"service":snap.value})
            }
            ServiceSet => {
                let input = ServicePut {
                    service_id: service_id().to_owned(),
                    title: title(),
                    description: description(),
                    app_id: text(&p["appId"]).into(),
                    app_args: app_args(),
                    enabled: flag(&p["enabled"]),
                    expected_rev,
                };
                let snap = self
                    .blocking(move || host.service_set(input).map_err(config_app_fault))
                    .await?;
                json!({"cursor":snap.cursor,"service":snap.value})
            }
            ServiceDelete => json!({"cursor":host.service_delete(service_id().to_owned()).await?}),
            Start => {
                let options = StartOptions {
                    app_args: app_args(),
                    reuse: if p["reuse"] == "never" {
                        Reuse::Never
                    } else {
                        Reuse::Prefer
                    },
                    idle_timeout_ms: p["idleTimeoutMs"].as_u64(),
                };
                let started = host
                    .instance_start(wire::launch(&p["launch"])?, options)
                    .await
                    .map_err(|error| match error {
                        HostError::Stopped => HostError::Startup {
                            kind: "launchRejected",
                            logs: vec![],
                        }
                        .into(),
                        other => Fault::from(other),
                    })?;
                json!({"instance":started.instance,"reused":started.reused,"cursor":started.cursor})
            }
            Stop => {
                let snap = host
                    .instance_stop(instance_id()?, wire::stop(&p["mode"]))
                    .await
                    .map_err(|err| {
                        if matches!(err, ipab_host::Error::Stopped) {
                            ipab_host::Error::InstanceNotFound
                        } else {
                            err
                        }
                    })?;
                json!({"instanceId":snap.value.to_string(),"accepted":true,"cursor":snap.cursor})
            }
            InstanceList => {
                let kind = p["kind"].as_str().map(|s| {
                    if s == "service" {
                        InstanceKind::Service
                    } else {
                        InstanceKind::OnDemand
                    }
                });
                let snap =
                    host.instance_list_with_budget(kind, app_id, limit, page_cursor, |cursor| {
                        budget(id, json!({"cursor":cursor,"instances":[]}))
                    })?;
                let mut result = json!({"cursor":snap.cursor});
                add_page(
                    &mut result,
                    "instances",
                    snap.value.entries,
                    snap.value.next_page_cursor,
                );
                result
            }
            InstanceGet => {
                let include = flag(&p["includeLogs"]);
                let mut snap = host.instance_get(instance_id()?, include)?;
                let logs = snap.value.logs.take();
                let mut result = json!({"kind":if include {"withLogs"} else {"snapshot"},"cursor":snap.cursor,"instance":snap.value});
                if include {
                    result["logs"] = json!(logs.unwrap_or_default());
                }
                result
            }
            Request => json!(host
                .instance_request(
                    connection,
                    instance_id()?,
                    text(&p["method"]).into(),
                    p.get("params").cloned(),
                    id.into(),
                    p["timeoutMs"].as_u64(),
                )
                .await
                .map_err(relay_fault)?),
            Notify => {
                host.instance_notify(
                    connection,
                    instance_id()?,
                    text(&p["method"]).into(),
                    p.get("params").cloned(),
                )
                .map_err(relay_fault)?;
                json!({"accepted":true})
            }
            Subscribe => {
                let subscription = &p["subscription"];
                if subscription["kind"] == "authority" {
                    let topics = subscription
                        .get("topics")
                        .map(|topics| {
                            serde_json::from_value(topics.clone()).map_err(|_| Fault::PARAMS)
                        })
                        .transpose()?;
                    let snap = host.subscribe_authority(
                        connection,
                        subscription["after"].as_u64(),
                        topics,
                    )?;
                    return Ok(Output {
                        result: json!({"cursor":snap.cursor,"subscriptionId":snap.value.subscription_id.to_string()}),
                        authority: Some(snap.value),
                    });
                }
                let instance = subscription.get("instanceId").map(wire::id).transpose()?;
                let snap = host.subscribe_application(connection, instance)?;
                json!({"cursor":snap.cursor,"subscriptionId":snap.value})
            }
            Unsubscribe => {
                host.unsubscribe(connection, text(&p["subscriptionId"]))?;
                json!({})
            }
            Publish => {
                host.publish_application(
                    connection,
                    text(&p["name"]).into(),
                    p.get("payload").cloned(),
                )
                .map_err(|error| match error {
                    HostError::Uninstalling => Domain::Forbidden.into(),
                    other => Fault::from(other),
                })?;
                json!({"accepted":true})
            }
            Hello | Message | Event | Resync => unreachable!("not a dispatched call"),
        };
        Ok(value.into())
    }
}

fn relay_fault(error: HostError) -> Fault {
    match error {
        HostError::Uninstalling => Domain::Stopped.into(),
        other => other.into(),
    }
}

fn config_app_fault(error: HostError) -> Fault {
    match error {
        HostError::Uninstalling => Domain::AppNotInstalled.into(),
        other => other.into(),
    }
}

fn stream_id(p: &Value) -> Result<Uuid> {
    Uuid::parse_str(wire::text(&p["streamId"])).map_err(|_| Domain::StreamNotFound.into())
}

fn strings(value: &Value) -> Vec<String> {
    value
        .as_array()
        .into_iter()
        .flatten()
        .map(|item| wire::text(item).to_owned())
        .collect()
}

fn add_page(result: &mut Value, key: &str, entries: impl Serialize, next: Option<String>) {
    result[key] = json!(entries);
    if let Some(next) = next {
        result["nextPageCursor"] = next.into();
    }
}

fn budget(id: &RequestId, empty: Value) -> ipab_host::Result<PageBudget> {
    let bytes =
        codec::encode(&Reply::new(id, &empty), MAX_RELAY_FRAME).map_err(|error| match error {
            codec::EncodeError::Limit => ipab_host::Error::Limit,
            codec::EncodeError::Json(_) => ipab_host::Error::Io,
        })?;
    PageBudget::framed(MAX_RELAY_FRAME, bytes.len())
}

fn entry(entry: &DirEntry) -> Value {
    let mut value =
        json!({"name":entry.name,"cid":entry.cid.as_str(),"kind":kind_name(entry.kind)});
    if let Some(size) = entry.size_bytes {
        value["sizeBytes"] = size.into();
    }
    value
}

fn details(details: &NodeDetails) -> Value {
    match details {
        NodeDetails::File { size_bytes } => json!({"kind":"file","sizeBytes":size_bytes}),
        NodeDetails::Directory => json!({"kind":"directory"}),
        NodeDetails::Bundle(bundle) => {
            let Manifest {
                entry,
                r#type,
                title,
                description,
                preview,
            } = &bundle.manifest;
            let mut manifest = json!({"entry":entry.as_str(),"type":r#type.as_str()});
            if let Some(title) = title {
                manifest["title"] = title.as_str().into();
            }
            if let Some(description) = description {
                manifest["description"] = description.as_str().into();
            }
            if let Some(preview) = preview {
                manifest["preview"] = preview.as_str().into();
            }
            json!({"kind":"bundle","bundle":{"tid":bundle.tid.as_str(),"manifest":manifest}})
        }
    }
}
