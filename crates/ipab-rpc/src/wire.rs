use crate::error::{Domain, Fault, Result};
use ipab_core_types::{ByteRange, Change, Cid, ContentPath, InstanceId, WriteCondition};
use ipab_host::{HostTarget, LaunchTarget, RegistryQuery, RootName, StopMode};
use serde_json::Value;
use std::{collections::HashMap, sync::LazyLock};

pub(crate) const OPENRPC: &str = include_str!("../../../docs/l1/openrpc.json");

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Direction {
    Call,
    Instance,
    Peer,
}

macro_rules! methods {
    ($($variant:ident = $name:literal, $direction:ident;)*) => {
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        pub(crate) enum Method { $($variant,)* }
        impl Method {
            pub(crate) const ALL: &'static [Self] = &[$(Self::$variant,)*];
            pub(crate) fn name(self) -> &'static str {
                match self { $(Self::$variant => $name,)* }
            }
            pub(crate) fn direction(self) -> Direction {
                match self { $(Self::$variant => Direction::$direction,)* }
            }
        }
    }
}

methods! {
    Info = "system.info", Call;
    Gc = "system.gc", Call;
    Stat = "fs.stat", Call;
    List = "fs.list", Call;
    Write = "fs.write", Call;
    Import = "fs.importPath", Call;
    Export = "fs.exportPath", Call;
    Open = "fs.openStream", Call;
    Finish = "fs.finishStream", Call;
    Abort = "fs.abortStream", Call;
    AppList = "app.list", Call;
    Install = "app.install", Call;
    Uninstall = "app.uninstall", Call;
    RegistryList = "registry.list", Call;
    RegistryGet = "registry.get", Call;
    Resolve = "registry.resolve", Call;
    RegistrySet = "registry.set", Call;
    RegistryDelete = "registry.delete", Call;
    ServiceList = "service.list", Call;
    ServiceGet = "service.get", Call;
    ServiceSet = "service.set", Call;
    ServiceDelete = "service.delete", Call;
    Enable = "service.enable", Call;
    Disable = "service.disable", Call;
    Start = "instance.start", Call;
    Stop = "instance.stop", Call;
    InstanceList = "instance.list", Call;
    InstanceGet = "instance.get", Call;
    Hello = "instance.hello", Call;
    Request = "instance.request", Call;
    Notify = "instance.notify", Call;
    Subscribe = "events.subscribe", Call;
    Unsubscribe = "events.unsubscribe", Call;
    Publish = "events.publish", Call;
    Message = "instance.message", Instance;
    Event = "events.notify", Peer;
    Resync = "events.resyncRequired", Peer;
}

static CONTRACT: LazyLock<Value> =
    LazyLock::new(|| serde_json::from_str(OPENRPC).expect("OpenRPC document"));
static METHODS: LazyLock<HashMap<&str, (Method, &Value)>> = LazyLock::new(|| {
    let specs = CONTRACT["methods"].as_array().expect("OpenRPC methods");
    Method::ALL
        .iter()
        .map(|&method| {
            let schema = specs
                .iter()
                .find(|spec| spec["name"] == method.name())
                .expect("method schema");
            (method.name(), (method, schema))
        })
        .collect()
});

impl Method {
    pub(crate) fn call(name: &str) -> Result<Self> {
        METHODS
            .get(name)
            .map(|&(method, _)| method)
            .filter(|method| method.direction() == Direction::Call)
            .ok_or(Fault::METHOD)
    }

    pub(crate) fn params(self, params: Option<Value>) -> Result<Value> {
        let params = params.ok_or(Fault::PARAMS)?;
        if self.overlong_path(&params) {
            return Err(Fault::REQUEST);
        }

        let object = params.as_object().ok_or(Fault::PARAMS)?;
        let spec = METHODS[self.name()].1["params"]
            .as_array()
            .expect("named params");
        let forbidden_root = self == Self::Write && params["root"] == "applications";
        let too_many_apps = self == Self::RegistrySet
            && params["appIds"]
                .as_array()
                .is_some_and(|ids| ids.len() > 64);
        if object
            .keys()
            .any(|key| !spec.iter().any(|p| p["name"] == *key))
        {
            return Err(Fault::PARAMS);
        }
        for param in spec {
            let name = param["name"].as_str().expect("parameter name");
            match object.get(name) {
                None if param["required"] == true => return Err(Fault::PARAMS),
                Some(value)
                    if !((name == "root" && forbidden_root)
                        || (name == "appIds" && too_many_apps)
                        || matches_schema(value, &param["schema"])) =>
                {
                    return Err(Fault::PARAMS)
                }
                _ => {}
            }
        }
        if forbidden_root {
            return Err(Domain::Forbidden.into());
        }
        if too_many_apps {
            return Err(Domain::Limit.into());
        }
        Ok(params)
    }

    pub(crate) fn result_valid(self, value: &Value) -> bool {
        matches_schema(value, &METHODS[self.name()].1["result"]["schema"])
    }

    pub(crate) fn declares_error(self, code: &str) -> bool {
        METHODS[self.name()].1["errors"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|error| error["$ref"].as_str()?.strip_prefix('#'))
            .filter_map(|pointer| CONTRACT.pointer(pointer))
            .any(|error| error["data"]["code"] == code)
    }

    fn overlong_path(self, params: &Value) -> bool {
        let path = |value: &Value| value.as_str().is_some_and(|s| s.len() > 4096);
        match self {
            Self::Import => path(&params["localPath"]),
            Self::Export => path(&params["localPath"]) || path(&params["target"]["path"]),
            Self::Stat | Self::List => path(&params["target"]["path"]),
            Self::Open => path(&params["spec"]["target"]["path"]),
            Self::Resolve => path(&params["query"]["target"]["path"]),
            Self::Start => path(&params["launch"]["target"]["path"]),
            Self::Write => params["changes"].as_array().is_some_and(|changes| {
                changes
                    .iter()
                    .any(|change| ["path", "from", "to"].iter().any(|key| path(&change[*key])))
            }),
            _ => false,
        }
    }
}

// This is deliberately limited to the vocabulary of the frozen protocol, not
// a general JSON Schema evaluator. Unsupported assertions fail closed.
fn matches_schema(value: &Value, schema: &Value) -> bool {
    schema
        .as_object()
        .expect("schema object")
        .iter()
        .all(|(key, rule)| match key.as_str() {
            "$ref" => rule
                .as_str()
                .and_then(|reference| reference.strip_prefix('#'))
                .and_then(|pointer| CONTRACT.pointer(pointer))
                .is_some_and(|schema| matches_schema(value, schema)),
            "type" => match rule.as_str() {
                Some("object") => value.is_object(),
                Some("array") => value.is_array(),
                Some("string") => value.is_string(),
                Some("boolean") => value.is_boolean(),
                Some("integer") => value.is_i64() || value.is_u64(),
                Some("null") => value.is_null(),
                _ => false,
            },
            "const" => value == rule,
            "enum" => rule.as_array().expect("enum").contains(value),
            "oneOf" => {
                rule.as_array()
                    .expect("oneOf")
                    .iter()
                    .filter(|branch| matches_schema(value, branch))
                    .count()
                    == 1
            }
            "required" => rule
                .as_array()
                .expect("required")
                .iter()
                .all(|name| value.get(name.as_str().expect("property")).is_some()),
            "properties" => rule
                .as_object()
                .expect("properties")
                .iter()
                .all(|(name, property)| {
                    value
                        .get(name)
                        .is_none_or(|field| matches_schema(field, property))
                }),
            "additionalProperties" => {
                rule == true
                    || value.as_object().is_some_and(|obj| {
                        obj.keys().all(|k| schema["properties"].get(k).is_some())
                    })
            }
            "items" => value
                .as_array()
                .is_some_and(|items| items.iter().all(|item| matches_schema(item, rule))),
            "minItems" => value
                .as_array()
                .is_some_and(|items| items.len() as u64 >= rule.as_u64().unwrap()),
            "maxItems" => value
                .as_array()
                .is_some_and(|items| items.len() as u64 <= rule.as_u64().unwrap()),
            "minimum" => value
                .as_u64()
                .is_some_and(|num| num >= rule.as_u64().unwrap()),
            "maximum" => value
                .as_u64()
                .is_some_and(|num| num <= rule.as_u64().unwrap()),
            "minLength" => value
                .as_str()
                .is_some_and(|s| s.chars().count() as u64 >= rule.as_u64().unwrap()),
            "maxLength" => value
                .as_str()
                .is_some_and(|s| s.chars().count() as u64 <= rule.as_u64().unwrap()),
            "pattern" => value.as_str().is_some_and(|s| match rule.as_str() {
                Some("^/") => s.starts_with('/'),
                Some("^[a-z0-9][a-z0-9._-]{0,63}$") => {
                    let alnum = |b: u8| b.is_ascii_lowercase() || b.is_ascii_digit();
                    let mut bytes = s.bytes();
                    s.len() <= 64
                        && bytes.next().is_some_and(alnum)
                        && bytes.all(|b| alnum(b) || b"._-".contains(&b))
                }
                _ => false,
            }),
            "description" | "default" => true,
            _ => false,
        })
}

pub(crate) fn text(value: &Value) -> &str {
    value.as_str().expect("validated string")
}

pub(crate) fn flag(value: &Value) -> bool {
    value.as_bool().unwrap_or(false)
}

pub(crate) fn cid(value: &Value) -> Result<Cid> {
    Cid::parse(text(value)).map_err(|_| Fault::PARAMS)
}

pub(crate) fn id(value: &Value) -> Result<InstanceId> {
    InstanceId::parse(text(value)).map_err(|_| Fault::PARAMS)
}

fn path(value: &Value) -> Result<ContentPath> {
    ContentPath::parse(text(value)).map_err(|_| Domain::InvalidPath.into())
}

pub(crate) fn target(value: &Value) -> Result<HostTarget> {
    parse_target(value, Domain::InvalidPath.into())
}

fn parse_target(value: &Value, invalid_path: Fault) -> Result<HostTarget> {
    let path = |value| ContentPath::parse(text(value)).map_err(|_| invalid_path.clone());
    match text(&value["kind"]) {
        "root" => Ok(HostTarget::Root {
            root: match text(&value["root"]) {
                "shared" => RootName::Shared,
                "local" => RootName::Local,
                "applications" => RootName::Applications,
                _ => unreachable!("validated root"),
            },
            path: path(&value["path"])?,
        }),
        "cid" => Ok(HostTarget::Cid {
            cid: cid(&value["cid"])?,
            path: value
                .get("path")
                .map(path)
                .transpose()?
                .unwrap_or_else(ContentPath::root),
        }),
        _ => unreachable!("validated target"),
    }
}

pub(crate) fn changes(values: &Value) -> Result<Vec<Change>> {
    values
        .as_array()
        .expect("validated changes")
        .iter()
        .map(|change| {
            let condition = || -> Result<WriteCondition> {
                Ok(match change["condition"]["kind"].as_str() {
                    Some("mustMatch") => {
                        WriteCondition::MustMatch(cid(&change["condition"]["cid"])?)
                    }
                    Some("mustNotExist") => WriteCondition::MustNotExist,
                    _ => WriteCondition::Overwrite,
                })
            };
            Ok(match text(&change["op"]) {
                "set" => Change::Set {
                    path: path(&change["path"])?,
                    cid: cid(&change["cid"])?,
                    condition: condition()?,
                },
                "mkdir" => Change::Mkdir {
                    path: path(&change["path"])?,
                },
                "copy" => Change::Copy {
                    from: path(&change["from"])?,
                    to: path(&change["to"])?,
                    condition: condition()?,
                },
                "move" => Change::Move {
                    from: path(&change["from"])?,
                    to: path(&change["to"])?,
                    condition: condition()?,
                },
                "delete" => Change::Delete {
                    path: path(&change["path"])?,
                    ignore_missing: flag(&change["ignoreMissing"]),
                },
                _ => unreachable!("validated change"),
            })
        })
        .collect()
}

pub(crate) enum StreamSpec {
    Upload {
        car: bool,
        declared: Option<u64>,
    },
    File {
        target: HostTarget,
        range: Option<ByteRange>,
    },
    Car {
        target: HostTarget,
    },
}

pub(crate) fn stream(value: &Value) -> Result<StreamSpec> {
    Ok(match text(&value["direction"]) {
        "upload" => StreamSpec::Upload {
            car: flag(&value["car"]),
            declared: value["declaredSizeBytes"].as_u64(),
        },
        "download" if flag(&value["car"]) => StreamSpec::Car {
            target: parse_target(&value["target"], Fault::PARAMS)?,
        },
        "download" => StreamSpec::File {
            target: parse_target(&value["target"], Fault::PARAMS)?,
            range: value
                .get("range")
                .map(|range| {
                    let start = range["start"].as_u64().unwrap();
                    match range["endInclusive"].as_u64() {
                        Some(end) => {
                            ByteRange::inclusive(start, end).map_err(|_| Domain::InvalidRange)
                        }
                        None => Ok(ByteRange::from_start(start)),
                    }
                })
                .transpose()?,
        },
        _ => unreachable!("validated stream"),
    })
}

pub(crate) fn launch(value: &Value) -> Result<LaunchTarget> {
    Ok(if value["kind"] == "app" {
        LaunchTarget::App {
            app_id: text(&value["appId"]).into(),
            target: value
                .get("target")
                .map(|target| parse_target(target, Fault::PARAMS))
                .transpose()?,
        }
    } else {
        LaunchTarget::Target(parse_target(&value["target"], Fault::PARAMS)?)
    })
}

pub(crate) fn query(value: &Value) -> Result<RegistryQuery> {
    Ok(if value["kind"] == "tid" {
        RegistryQuery::Tid(cid(&value["artifactTid"])?)
    } else {
        RegistryQuery::Target(parse_target(&value["target"], Fault::PARAMS)?)
    })
}

pub(crate) fn stop(value: &Value) -> StopMode {
    if value["kind"] == "force" {
        StopMode::Force
    } else {
        StopMode::Graceful {
            timeout_ms: value["timeoutMs"].as_u64().unwrap_or(5000),
        }
    }
}
