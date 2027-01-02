use ipab_core_instance::{CommandSpec, LaunchContext, LaunchError};
use ipab_host::RuntimePolicy;
use ipab_os_service::RecoveredRuntime;
use std::{
    env,
    ffi::OsStr,
    fs::File,
    io::{self, Read},
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use tokio::{process::Command, time::timeout};

const NODE: &str = if cfg!(windows) { "node.exe" } else { "node" };

pub(crate) async fn policy(
    _runtime: &RecoveredRuntime,
    node: Option<PathBuf>,
) -> io::Result<Arc<RuntimePolicy>> {
    let node = match resolve_node(node).await {
        Ok(path) => Ok(path),
        Err(e) => {
            eprintln!("ipabd: Node runtime unavailable: {e}");
            Err(e.to_string())
        }
    };
    #[cfg(unix)]
    let (launcher, registration, epoch) = {
        let (registration, epoch) = _runtime.registration();
        (
            env::current_exe()?,
            path_text(registration)?,
            epoch.to_string(),
        )
    };
    Ok(Arc::new(move |context| {
        let node = node
            .as_ref()
            .map_err(|e| LaunchError::Rejected(e.clone()))?;
        let args = entry_args(context).map_err(|e| LaunchError::Rejected(e.to_string()))?;
        #[cfg(unix)]
        let args = {
            let program = path_text(node).map_err(|e| LaunchError::Rejected(e.to_string()))?;
            [
                "--registered-exec".into(),
                registration.clone(),
                epoch.clone(),
                context.instance_id.0.to_string(),
                program,
            ]
            .into_iter()
            .chain(args)
            .collect()
        };
        #[cfg(unix)]
        let program = launcher.clone();
        #[cfg(windows)]
        let program = node.clone();
        Ok(CommandSpec {
            program,
            args,
            extra_env: Default::default(),
        })
    }))
}

fn path_text(path: &Path) -> io::Result<String> {
    path.to_str()
        .map(str::to_owned)
        .ok_or_else(|| io::Error::other("runtime path is not UTF-8"))
}

fn entry_args(context: &LaunchContext) -> io::Result<Vec<String>> {
    let entry = &context.entry_path;
    if !entry.is_absolute() || !entry.starts_with(&context.workspace_dir) {
        return Err(io::Error::other("invalid materialized entry location"));
    }
    let mut prefix = [0; 128];
    let read = File::open(entry)?.read(&mut prefix)?;
    let bytes = &prefix[..read];
    if let Some(shebang) = bytes.strip_prefix(b"#!") {
        let line = shebang
            .split(|b| *b == b'\n')
            .next()
            .expect("one split field");
        let line = line.strip_suffix(b"\r").unwrap_or(line);
        if !matches!(
            line,
            b"/usr/bin/env node" | b"/usr/bin/node" | b"/usr/local/bin/node"
        ) {
            return Err(io::Error::other("unsupported entry interpreter"));
        }
    } else if entry.extension() != Some(OsStr::new("mjs")) {
        return Err(io::Error::other(
            "entry needs .mjs or an approved Node shebang",
        ));
    }
    let argument = path_text(entry)?;
    #[cfg(windows)]
    let argument = {
        // Node 22 cannot resolve verbatim paths in its main-module loader.
        let dos = argument.strip_prefix(r"\\?\").unwrap_or(&argument);
        if Path::new(dos).canonicalize()? != *entry {
            return Err(io::Error::other(
                "Node entry path changes under DOS normalization",
            ));
        }
        dos.to_owned()
    };
    let mut args = vec![argument];
    args.extend(context.app_args.iter().cloned());
    Ok(args)
}

async fn resolve_node(explicit: Option<PathBuf>) -> io::Result<PathBuf> {
    let node = if let Some(path) = explicit {
        native_executable(&path)?
    } else {
        let path = env::var_os("PATH").ok_or_else(|| io::Error::other("PATH is unavailable"))?;
        let cwd = env::current_dir()?.canonicalize()?;
        env::split_paths(&path)
            .filter(|dir| dir.is_absolute())
            .filter(|dir| dir.canonicalize().is_ok_and(|dir| dir != cwd))
            .filter(|dir| trusted_path_dir(dir))
            .find_map(|dir| native_executable(&dir.join(NODE)).ok())
            .ok_or_else(|| {
                io::Error::other("Node 22+ executable not found in absolute PATH entries")
            })?
    };
    let output = timeout(
        Duration::from_secs(3),
        Command::new(&node)
            .arg("--version")
            .env_remove("NODE_OPTIONS")
            .kill_on_drop(true)
            .output(),
    )
    .await??;
    let version = std::str::from_utf8(&output.stdout).map_err(io::Error::other)?;
    let major = version
        .trim()
        .strip_prefix('v')
        .and_then(|v| v.split_once('.'))
        .and_then(|(major, _)| major.parse::<u32>().ok());
    if !output.status.success() || major.is_none_or(|major| major < 22) {
        return Err(io::Error::other(
            "runtime must be Node.js version 22 or newer",
        ));
    }
    Ok(node)
}

fn trusted_path_dir(dir: &Path) -> bool {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        dir.metadata()
            .is_ok_and(|m| m.is_dir() && m.mode() & 0o022 == 0)
    }
    #[cfg(windows)]
    {
        dir.is_dir()
    }
}

fn native_executable(path: &Path) -> io::Result<PathBuf> {
    if !path.is_absolute() {
        return Err(io::Error::other("Node executable path must be absolute"));
    }
    let path = path.canonicalize()?;
    let meta = path.metadata()?;
    if !meta.is_file() {
        return Err(io::Error::other("Node must be a native executable"));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if meta.mode() & 0o022 != 0 || meta.mode() & 0o111 == 0 {
            return Err(io::Error::other("Node executable permissions are unsafe"));
        }
    }
    let mut magic = [0; 4];
    File::open(&path)?.read_exact(&mut magic)?;
    let native = if cfg!(windows) {
        &magic[..2] == b"MZ"
    } else if cfg!(target_os = "macos") {
        matches!(
            u32::from_be_bytes(magic),
            0xcffaedfe | 0xfeedfacf | 0xcafebabe | 0xcafebabf
        )
    } else {
        magic == *b"\x7fELF"
    };
    if !native {
        return Err(io::Error::other("Node script wrappers are not supported"));
    }
    Ok(path)
}

#[cfg(unix)]
pub(crate) fn registered_exec(args: &[std::ffi::OsString]) -> io::Error {
    let Some((fixed, args)) = args.split_at_checked(4) else {
        return io::Error::other("invalid registered launcher arguments");
    };
    let parse = |arg: &OsStr| arg.to_str().and_then(|s| uuid::Uuid::parse_str(s).ok());
    let (Some(epoch), Some(instance)) = (parse(&fixed[1]), parse(&fixed[2])) else {
        return io::Error::other("invalid registered launcher identity");
    };
    ipab_os_service::exec_registered(
        Path::new(&fixed[0]),
        epoch,
        instance,
        Path::new(&fixed[3]),
        args,
    )
}
