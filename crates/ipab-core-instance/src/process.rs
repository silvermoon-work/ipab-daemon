use crate::{CommandSpec, StdioConfig};
use std::{collections::BTreeMap, io, path::Path};
use tokio::io::AsyncRead;

#[cfg(unix)]
#[path = "process/unix.rs"]
mod platform;
#[cfg(windows)]
#[path = "process/windows.rs"]
mod platform;

pub(crate) use platform::{flush_input, revoke_input, Input, ManagedTree};

pub(crate) type Output = Box<dyn AsyncRead + Unpin + Send>;

pub(crate) struct Pipes {
    pub stdin: Option<Input>,
    pub stdout: Option<Output>,
    pub stderr: Option<Output>,
}

pub(crate) fn spawn(
    spec: CommandSpec,
    cwd: &Path,
    stdio: StdioConfig,
) -> io::Result<(ManagedTree, Pipes)> {
    if !spec.program.is_absolute() || spec.args.iter().any(|arg| arg.contains('\0')) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid executable path or argument",
        ));
    }
    let mut env = BTreeMap::new();
    #[cfg(unix)]
    env.insert("LANG".into(), "C".into());
    #[cfg(windows)]
    for key in ["SYSTEMROOT", "COMSPEC"] {
        if let Some(value) = std::env::var_os(key) {
            env.insert(key.into(), value);
        }
    }
    for (key, value) in spec.extra_env {
        #[cfg(windows)]
        let key = key.to_uppercase();
        if key.is_empty()
            || key.contains(['=', '\0'])
            || value.contains('\0')
            || key.eq_ignore_ascii_case("IPAB_KERNEL_ENDPOINT")
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid or reserved environment variable",
            ));
        }
        env.insert(key.into(), value.into());
    }
    platform::spawn(&spec.program, &spec.args, env, cwd, stdio)
}
