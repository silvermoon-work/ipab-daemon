use ipab_host::Error as HostError;
use serde::Serialize;
use serde_json::{json, Value};

#[derive(Clone, Debug, Serialize)]
pub(crate) struct Fault {
    code: i32,
    message: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    data: Option<Details>,
}

#[derive(Clone, Debug, Serialize)]
struct Details {
    code: &'static str,
    retryable: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    details: Option<Value>,
}

macro_rules! domains {
    ($($variant:ident = $code:literal, $name:literal, $retry:literal, $message:literal;)*) => {
        #[derive(Clone, Copy, Debug)]
        pub(crate) enum Domain { $($variant,)* }

        impl From<Domain> for Fault {
            fn from(domain: Domain) -> Self {
                let (code, name, retryable, message) = match domain {
                    $(Domain::$variant => ($code, $name, $retry, $message),)*
                };
                Self { code, message, data: Some(Details { code: name, retryable, details: None }) }
            }
        }

        #[cfg(test)]
        pub(crate) const DOMAINS: &[Domain] = &[$(Domain::$variant,)*];
    }
}

domains! {
    Forbidden = -32001, "auth.forbidden", false, "Forbidden";
    NotFound = -32002, "common.notFound", false, "Record not found";
    Conflict = -32003, "common.conflict", false, "Conflict";
    InvalidPage = -32004, "common.invalidPageCursor", false, "Invalid page cursor";
    Limit = -32005, "common.limitExceeded", false, "Limit exceeded";
    ContentNotFound = -32010, "fs.notFound", false, "Content not found";
    PathConflict = -32012, "fs.pathConflict", false, "Path conflict";
    InvalidPath = -32013, "fs.invalidPath", false, "Invalid path";
    InvalidRange = -32014, "fs.invalidRange", false, "Invalid range";
    InvalidGraph = -32015, "fs.invalidGraph", false, "Invalid content graph";
    StorageFull = -32016, "fs.storageFull", false, "Storage full";
    TargetExists = -32021, "fs.targetExists", false, "Target exists";
    StreamNotFound = -32023, "fs.streamNotFound", false, "Stream not found";
    StreamIncomplete = -32024, "fs.streamIncomplete", false, "Stream incomplete";
    AppNotInstalled = -32030, "app.notInstalled", false, "App not installed";
    Uninstalling = -32031, "app.uninstalling", true, "App is uninstalling";
    GenerationExhausted = -32032, "app.generationExhausted", false, "App generation exhausted";
    AlreadyInstalled = -32033, "app.alreadyInstalled", false, "App already installed";
    Unmapped = -32040, "registry.unmapped", false, "No default app mapped";
    InstanceNotFound = -32050, "instance.notFound", false, "Instance not found";
    NotReady = -32051, "instance.notReady", true, "Instance not ready";
    Stopped = -32052, "instance.stopped", false, "Instance stopped";
    Startup = -32053, "instance.startupFailed", false, "Instance startup failed";
    RelayTimeout = -32054, "instance.relayTimeout", true, "Relay timed out";
    Backpressure = -32055, "instance.backpressure", true, "Instance backpressure";
    ServiceNotFound = -32060, "service.notFound", false, "Service not found";
    ServiceFailed = -32061, "service.failed", false, "Service has failed";
    ServiceState = -32062, "service.invalidState", false, "Invalid service state";
    Resync = -32070, "events.resyncRequired", false, "Resynchronization required";
    RateLimited = -32071, "events.rateLimited", true, "Event rate limit exceeded";
    Io = -32603, "internal.io", true, "Internal error";
}

impl Fault {
    pub(crate) const PARSE: Self = Self::standard(-32700, "Parse error");
    pub(crate) const REQUEST: Self = Self::standard(-32600, "Invalid Request");
    pub(crate) const METHOD: Self = Self::standard(-32601, "Method not found");
    pub(crate) const PARAMS: Self = Self::standard(-32602, "Invalid params");
    pub(crate) const OVERLOADED: Self = Self::standard(-32603, "Control connection busy");

    pub(crate) fn domain_code(&self) -> Option<&'static str> {
        self.data.as_ref().map(|data| data.code)
    }

    const fn standard(code: i32, message: &'static str) -> Self {
        Self {
            code,
            message,
            data: None,
        }
    }

    fn with_details(domain: Domain, details: Value) -> Self {
        let mut fault = Self::from(domain);
        fault.data.as_mut().expect("domain fault").details = Some(details);
        fault
    }
}

impl From<HostError> for Fault {
    fn from(error: HostError) -> Self {
        use HostError as H;
        match error {
            H::Io | H::RecoveryRequired => Domain::Io,
            H::Invalid("path") => Domain::InvalidPath,
            H::Invalid(_) => return Self::PARAMS,
            H::Forbidden => Domain::Forbidden,
            H::NotFound => Domain::NotFound,
            H::HeadMismatch | H::ConditionFailed => {
                return Self::with_details(Domain::Conflict, json!({"kind":error.kind()}))
            }
            H::RevisionMismatch { expected, actual } => {
                return Self::with_details(
                    Domain::Conflict,
                    json!({"kind":"revisionMismatch","expectedRev":expected,"actualRev":actual}),
                )
            }
            H::InvalidPageCursor => Domain::InvalidPage,
            H::Limit => Domain::Limit,
            H::ContentNotFound => Domain::ContentNotFound,
            H::PathConflict => Domain::PathConflict,
            H::InvalidGraph => Domain::InvalidGraph,
            H::InvalidRange => Domain::InvalidRange,
            H::StorageFull => Domain::StorageFull,
            H::NotInstalled => Domain::AppNotInstalled,
            H::Uninstalling => Domain::Uninstalling,
            H::GenerationExhausted => Domain::GenerationExhausted,
            H::AlreadyInstalled => Domain::AlreadyInstalled,
            H::Unmapped => Domain::Unmapped,
            H::InstanceNotFound => Domain::InstanceNotFound,
            H::NotReady => Domain::NotReady,
            H::Stopped => Domain::Stopped,
            H::Capacity => {
                return Self::with_details(Domain::Startup, json!({"kind":"instanceLimitExceeded"}))
            }
            H::Startup { kind, logs } => {
                return Self::with_details(Domain::Startup, json!({"kind":kind,"logs":logs}))
            }
            H::RelayTimeout => Domain::RelayTimeout,
            H::Backpressure => Domain::Backpressure,
            H::ServiceNotFound => Domain::ServiceNotFound,
            H::ServiceFailed => Domain::ServiceFailed,
            H::ServiceState => Domain::ServiceState,
            H::Resync => Domain::Resync,
            H::RateLimited => Domain::RateLimited,
        }
        .into()
    }
}

impl From<ipab_core_store::StoreError> for Fault {
    fn from(error: ipab_core_store::StoreError) -> Self {
        HostError::from(error).into()
    }
}

pub(crate) type Result<T> = std::result::Result<T, Fault>;
