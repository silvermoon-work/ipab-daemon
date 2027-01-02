use crate::{error::Fault, MAX_FRAME, MAX_SAFE};
use ipab_host::{ApplicationError, ApplicationReply};
use serde::{de, Deserialize, Serialize};
use serde_json::{value::RawValue, Value};
use std::{collections::HashMap, fmt, io};
use tokio::io::{AsyncBufRead, AsyncBufReadExt};

pub(crate) enum Frame {
    Line(Vec<u8>),
    Oversized,
    Eof,
    Incomplete,
}

pub(crate) async fn read(input: &mut (impl AsyncBufRead + Unpin)) -> io::Result<Frame> {
    let mut line = Vec::new();
    loop {
        let chunk = input.fill_buf().await?;
        if chunk.is_empty() {
            return Ok(if line.is_empty() {
                Frame::Eof
            } else {
                Frame::Incomplete
            });
        }
        let lf = chunk.iter().position(|&byte| byte == b'\n');
        let count = lf.map_or(chunk.len(), |i| i + 1);
        let len = line.len() + count;
        if len > MAX_FRAME || (len == MAX_FRAME && lf.is_none()) {
            return Ok(Frame::Oversized);
        }
        line.extend_from_slice(&chunk[..count]);
        input.consume(count);
        if lf.is_some() {
            return Ok(Frame::Line(line));
        }
    }
}

#[derive(Clone, Debug, Serialize)]
#[serde(untagged)]
pub(crate) enum RequestId {
    String(String),
    Integer(i64),
}

impl RequestId {
    fn parse(raw: &RawValue) -> Option<Self> {
        let token = raw.get();
        if token.len() > 128 {
            return None;
        }
        if token.starts_with('"') {
            serde_json::from_str::<String>(token).ok().map(Self::String)
        } else {
            let id = token.parse::<i64>().ok()?;
            (id.unsigned_abs() <= MAX_SAFE).then_some(Self::Integer(id))
        }
    }
}

impl From<&RequestId> for Value {
    fn from(id: &RequestId) -> Self {
        match id {
            RequestId::Integer(id) => (*id).into(),
            RequestId::String(id) => id.as_str().into(),
        }
    }
}

pub(crate) enum Packet {
    Call {
        id: RequestId,
        method: String,
        params: Option<Value>,
    },
    Reply(u64, ApplicationReply),
    Ignore,
    Reject(Option<RequestId>, Fault),
}

struct Envelope<'a> {
    fields: HashMap<&'a str, &'a RawValue>,
    duplicate: bool,
}

impl<'de> Deserialize<'de> for Envelope<'de> {
    fn deserialize<D: de::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct Object;
        impl<'de> de::Visitor<'de> for Object {
            type Value = Envelope<'de>;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a JSON-RPC object")
            }
            fn visit_map<M: de::MapAccess<'de>>(self, mut map: M) -> Result<Self::Value, M::Error> {
                let mut fields = HashMap::new();
                let mut duplicate = false;
                while let Some((key, value)) = map.next_entry::<String, &RawValue>()? {
                    let key = match key.as_str() {
                        "jsonrpc" => "jsonrpc",
                        "id" => "id",
                        "method" => "method",
                        "params" => "params",
                        "result" => "result",
                        "error" => "error",
                        _ => continue,
                    };
                    duplicate |= fields.insert(key, value).is_some();
                }
                Ok(Envelope { fields, duplicate })
            }
        }
        d.deserialize_map(Object)
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AppError {
    code: i64,
    message: String,
    #[serde(default, deserialize_with = "present_value")]
    data: Option<Value>,
}

fn present_value<'de, D: de::Deserializer<'de>>(d: D) -> Result<Option<Value>, D::Error> {
    Value::deserialize(d).map(Some)
}

pub(crate) fn decode(line: &[u8]) -> Packet {
    if std::str::from_utf8(line).is_err() {
        return Packet::Reject(None, Fault::PARSE);
    }
    let raw: &RawValue = match serde_json::from_slice(line) {
        Ok(raw) => raw,
        Err(_) => return Packet::Reject(None, Fault::PARSE),
    };
    let Ok(envelope) = serde_json::from_str::<Envelope<'_>>(raw.get()) else {
        return Packet::Reject(None, Fault::REQUEST);
    };
    let get = |key| envelope.fields.get(key).copied();
    let parse = |key| get(key).and_then(|v| serde_json::from_str::<Value>(v.get()).ok());
    let id = get("id").and_then(RequestId::parse);
    let reply = get("result").is_some() || get("error").is_some();
    let valid_version = parse("jsonrpc").as_ref().and_then(Value::as_str) == Some("2.0");
    if get("method").is_none() && reply {
        if envelope.duplicate || !valid_version || get("params").is_some() {
            return Packet::Ignore;
        }
        let Some(RequestId::Integer(id)) = id else {
            return Packet::Ignore;
        };
        let Ok(id) = u64::try_from(id) else {
            return Packet::Ignore;
        };
        return match (get("result"), get("error")) {
            (Some(result), None) => serde_json::from_str(result.get())
                .ok()
                .map_or(Packet::Ignore, |result| {
                    Packet::Reply(id, ApplicationReply::Success(result))
                }),
            (None, Some(error)) => {
                serde_json::from_str::<AppError>(error.get())
                    .ok()
                    .map_or(Packet::Ignore, |error| {
                        Packet::Reply(
                            id,
                            ApplicationReply::Error(ApplicationError {
                                code: error.code,
                                message: error.message,
                                data: error.data,
                            }),
                        )
                    })
            }
            _ => Packet::Ignore,
        };
    }
    if envelope.duplicate || !valid_version || reply || (get("id").is_some() && id.is_none()) {
        return Packet::Reject(None, Fault::REQUEST);
    }
    let Some(Value::String(method)) = parse("method") else {
        return Packet::Reject(None, Fault::REQUEST);
    };
    let params = parse("params");
    if params.is_none() && get("params").is_some() {
        return Packet::Reject(id, Fault::PARSE);
    }
    if let Some(id) = id {
        Packet::Call { id, method, params }
    } else if matches!(params, None | Some(Value::Object(_) | Value::Array(_))) {
        Packet::Ignore
    } else {
        Packet::Reject(None, Fault::REQUEST)
    }
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum EncodeError {
    #[error("frame exceeds byte limit")]
    Limit,
    #[error("cannot encode frame")]
    Json(#[source] serde_json::Error),
}

#[derive(Serialize)]
pub(crate) struct Reply<'a, T: Serialize> {
    jsonrpc: &'static str,
    id: &'a RequestId,
    result: &'a T,
}

impl<'a, T: Serialize> Reply<'a, T> {
    pub(crate) fn new(id: &'a RequestId, result: &'a T) -> Self {
        Self {
            jsonrpc: "2.0",
            id,
            result,
        }
    }
}

pub(crate) fn encode(value: &impl Serialize, limit: usize) -> Result<Vec<u8>, EncodeError> {
    struct Bounded {
        bytes: Vec<u8>,
        remaining: usize,
        overflow: bool,
    }
    impl io::Write for Bounded {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            if bytes.len() > self.remaining {
                self.overflow = true;
                return Err(io::Error::other("frame limit"));
            }
            self.bytes.extend_from_slice(bytes);
            self.remaining -= bytes.len();
            Ok(bytes.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
    let mut out = Bounded {
        bytes: Vec::new(),
        remaining: limit - 1,
        overflow: false,
    };
    if let Err(error) = serde_json::to_writer(&mut out, value) {
        return Err(if out.overflow {
            EncodeError::Limit
        } else {
            EncodeError::Json(error)
        });
    }
    out.bytes.push(b'\n');
    Ok(out.bytes)
}
