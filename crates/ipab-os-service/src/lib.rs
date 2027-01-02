#![deny(unsafe_code)]

use serde::{de::DeserializeOwned, Serialize};
use std::{
    fs::{self, File, OpenOptions},
    io::{self, Write},
    path::{Path, PathBuf},
};
use uuid::Uuid;

#[cfg(unix)]
mod unix;
#[cfg(windows)]
mod windows;
#[cfg(unix)]
use unix as platform;
#[cfg(windows)]
use windows as platform;

pub use platform::{Listener, LocalStream, Signals};
#[cfg(unix)]
pub use unix::{exec_registered, restrict_creation_mask};

#[derive(Clone, Debug)]
pub struct EndpointNames {
    pub control: String,
    pub data: String,
}

impl EndpointNames {
    /// Derive endpoint names without acquiring the daemon lock.
    pub fn for_state_dir(dir: &Path) -> io::Result<Self> {
        platform::names(dir)
    }
}

pub struct LockedRuntime {
    dir: PathBuf,
    names: EndpointNames,
    fresh: bool,
    _lock: File,
    _directory: File,
}

pub struct RecoveredRuntime {
    supervision: platform::Supervision,
    locked: LockedRuntime,
}

pub struct EndpointPair {
    pub control: Listener,
    pub data: Listener,
}

impl LockedRuntime {
    pub fn acquire(dir: &Path) -> io::Result<Self> {
        if !dir.is_absolute() {
            return Err(io::Error::other("state directory must be absolute"));
        }
        let dir = platform::private_dir(dir)?;
        let directory = platform::directory_handle(&dir)?;
        let lock = platform::lock(&dir.join("daemon.lock"), true, true)?;
        let fresh = fs::read_dir(&dir)?.try_fold(true, |fresh, entry| {
            Ok::<_, io::Error>((entry?.file_name() == "daemon.lock") && fresh)
        })?;
        let names = EndpointNames::for_state_dir(&dir)?;
        Ok(Self {
            dir,
            names,
            fresh,
            _lock: lock,
            _directory: directory,
        })
    }

    pub fn converge(self) -> io::Result<RecoveredRuntime> {
        let supervision =
            platform::Supervision::recover(&self.dir.join("supervision"), &self.names, self.fresh)?;
        Ok(RecoveredRuntime {
            supervision,
            locked: self,
        })
    }
}

impl RecoveredRuntime {
    pub fn state_dir(&self) -> &Path {
        &self.locked.dir
    }

    pub fn names(&self) -> &EndpointNames {
        &self.locked.names
    }

    pub async fn bind_pair(&self) -> io::Result<EndpointPair> {
        #[cfg(unix)]
        platform::private_dir(&self.locked.dir.join("run"))?;
        let control = Listener::bind(&self.names().control).await?;
        let data = Listener::bind(&self.names().data).await?;
        Ok(EndpointPair { control, data })
    }

    #[cfg(unix)]
    pub fn registration(&self) -> (&Path, Uuid) {
        self.supervision.registration()
    }

    pub fn verify_shutdown(&self) -> io::Result<()> {
        self.supervision.verify_shutdown()
    }

    pub fn prune(&self) -> io::Result<()> {
        self.supervision.prune()
    }
}

fn read_record<T: DeserializeOwned>(path: &Path) -> io::Result<T> {
    platform::check_file(path)?;
    serde_json::from_reader(File::open(path)?).map_err(io::Error::other)
}

fn write_record(path: &Path, value: &impl Serialize) -> io::Result<()> {
    let dir = path.parent().expect("record has a parent");
    let tmp = dir.join(format!(".{}.tmp", Uuid::new_v4()));
    let result = (|| {
        let mut options = OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let mut file = options.open(&tmp)?;
        serde_json::to_writer(&mut file, value).map_err(io::Error::other)?;
        file.flush()?;
        file.sync_all()?;
        drop(file);
        platform::replace_record(&tmp, path)
    })();
    if result.is_err() {
        if let Err(error) = fs::remove_file(&tmp) {
            if error.kind() != io::ErrorKind::NotFound {
                eprintln!("ipabd: remove incomplete supervision record: {error}");
            }
        }
    }
    result
}
