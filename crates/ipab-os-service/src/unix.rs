#![allow(unsafe_code)]

use crate::{read_record, write_record, EndpointNames};
use ipab_core_instance::unix_process as processes;
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeSet,
    ffi::{OsStr, OsString},
    fs::{self, DirBuilder, File, OpenOptions},
    io,
    os::unix::{
        fs::{DirBuilderExt, FileTypeExt, MetadataExt, OpenOptionsExt, PermissionsExt},
        io::AsRawFd,
        process::CommandExt,
    },
    path::{Path, PathBuf},
    process::Command,
    thread,
    time::{Duration, Instant},
};
use tokio::{net::UnixListener, signal::unix, time::timeout};
use uuid::Uuid;

use processes::group_has_live_members;
pub use tokio::net::UnixStream as LocalStream;

fn uid() -> u32 {
    // SAFETY: this call takes no pointers.
    unsafe { libc::geteuid() }
}

/// Set the daemon's process-wide creation mask before starting worker threads.
pub fn restrict_creation_mask() {
    // SAFETY: this call takes no pointers; the binary calls it before starting Tokio.
    unsafe { libc::umask(0o077) };
}

fn identity(meta: &fs::Metadata) -> (u64, u64) {
    (meta.dev(), meta.ino())
}

pub(crate) fn private_dir(path: &Path) -> io::Result<PathBuf> {
    let parent = path
        .parent()
        .ok_or_else(|| io::Error::other("missing parent directory"))?;
    let canonical_parent = parent.canonicalize()?;
    if canonical_parent != parent {
        return Err(io::Error::other("state path must not traverse links"));
    }
    for ancestor in parent.ancestors() {
        let meta = fs::symlink_metadata(ancestor)?;
        let trusted_owner = meta.uid() == 0 || meta.uid() == uid();
        if !meta.is_dir()
            || !trusted_owner
            || (meta.mode() & 0o022 != 0 && meta.mode() & 0o1000 == 0)
        {
            return Err(io::Error::other("state path has an unsafe ancestor"));
        }
    }
    match DirBuilder::new().mode(0o700).create(path) {
        Ok(()) => File::open(parent)?.sync_all()?,
        Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {}
        Err(e) => return Err(e),
    }
    let meta = fs::symlink_metadata(path)?;
    let handle = directory_handle(path)?;
    if !meta.is_dir()
        || meta.uid() != uid()
        || meta.mode() & 0o777 != 0o700
        || identity(&meta) != identity(&handle.metadata()?)
    {
        return Err(io::Error::other(
            "directory must be owned by this user and mode 0700",
        ));
    }
    Ok(path.to_owned())
}

pub(crate) fn directory_handle(path: &Path) -> io::Result<File> {
    OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
        .open(path)
}

fn file_meta(meta: &fs::Metadata) -> io::Result<()> {
    if !meta.is_file() || meta.uid() != uid() || meta.mode() & 0o777 != 0o600 || meta.nlink() != 1 {
        return Err(io::Error::other("unsafe supervision or lock file"));
    }
    Ok(())
}

pub(crate) fn check_file(path: &Path) -> io::Result<()> {
    file_meta(&fs::symlink_metadata(path)?)
}

pub(crate) fn lock(path: &Path, exclusive: bool, nonblocking: bool) -> io::Result<File> {
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(exclusive)
        .truncate(false)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)?;
    let meta = file.metadata()?;
    file_meta(&meta)?;
    if identity(&meta) != identity(&fs::symlink_metadata(path)?) {
        return Err(io::Error::other("lock identity changed"));
    }
    let op = if exclusive {
        libc::LOCK_EX
    } else {
        libc::LOCK_SH
    } | libc::LOCK_NB;
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        // SAFETY: the descriptor remains owned throughout the call and the lock's lifetime.
        if unsafe { libc::flock(file.as_raw_fd(), op) } == 0 {
            return Ok(file);
        }
        let err = io::Error::last_os_error();
        if err.kind() == io::ErrorKind::WouldBlock && !nonblocking && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(10));
        } else if err.kind() != io::ErrorKind::Interrupted {
            return Err(io::Error::other(format!(
                "exclusive runtime lock unavailable: {err}"
            )));
        }
    }
}

pub(crate) fn replace_record(from: &Path, to: &Path) -> io::Result<()> {
    fs::rename(from, to)?;
    File::open(to.parent().expect("record directory"))?.sync_all()
}

pub(crate) fn names(dir: &Path) -> io::Result<EndpointNames> {
    fn name(path: PathBuf) -> io::Result<String> {
        let path = path
            .into_os_string()
            .into_string()
            .map_err(|_| io::Error::other("socket path must be UTF-8"))?;
        if path.len() >= if cfg!(target_os = "macos") { 104 } else { 108 } {
            return Err(io::Error::other(
                "socket path too long; use a shorter state directory",
            ));
        }
        Ok(path)
    }
    Ok(EndpointNames {
        control: name(dir.join("run/ipabd.sock"))?,
        data: name(dir.join("run/ipabd-data.sock"))?,
    })
}

pub struct Listener {
    socket: UnixListener,
    node: SocketNode,
}

struct SocketNode {
    path: PathBuf,
    id: (u64, u64),
}

impl SocketNode {
    fn remove(&self) -> io::Result<()> {
        match fs::symlink_metadata(&self.path) {
            Ok(meta)
                if meta.file_type().is_socket()
                    && meta.uid() == uid()
                    && identity(&meta) == self.id =>
            {
                fs::remove_file(&self.path)
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(e),
            Ok(_) => Err(io::Error::other("socket identity changed")),
        }
    }
}

impl Drop for SocketNode {
    fn drop(&mut self) {
        if let Err(error) = self.remove() {
            eprintln!("ipabd: remove socket: {error}");
        }
    }
}

impl Listener {
    pub(crate) async fn bind(path: &str) -> io::Result<Self> {
        match fs::symlink_metadata(path) {
            Ok(meta) if meta.file_type().is_socket() && meta.uid() == uid() => {
                match timeout(Duration::from_secs(1), LocalStream::connect(path)).await {
                    Ok(Err(e)) if e.kind() == io::ErrorKind::ConnectionRefused => SocketNode {
                        path: path.into(),
                        id: identity(&meta),
                    }
                    .remove()?,
                    _ => return Err(io::Error::other("existing socket may still be active")),
                }
            }
            Ok(_) => return Err(io::Error::other("endpoint path is not an owned socket")),
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(e),
        }
        let socket = UnixListener::bind(path)?;
        let meta = fs::symlink_metadata(path)?;
        let listener = Self {
            socket,
            node: SocketNode {
                path: path.into(),
                id: identity(&meta),
            },
        };
        fs::set_permissions(path, fs::Permissions::from_mode(0o600))?;
        let meta = fs::symlink_metadata(path)?;
        if !meta.file_type().is_socket()
            || meta.uid() != uid()
            || meta.mode() & 0o777 != 0o600
            || identity(&meta) != listener.node.id
        {
            return Err(io::Error::other("socket permissions or identity changed"));
        }
        Ok(listener)
    }

    pub async fn accept(&mut self) -> io::Result<LocalStream> {
        self.socket.accept().await.map(|(stream, _)| stream)
    }

    pub fn close(self) -> io::Result<()> {
        let Self { socket, node } = self;
        drop(socket);
        node.remove()
    }
}

pub struct Signals(unix::Signal, unix::Signal);

impl Signals {
    pub fn register() -> io::Result<Self> {
        Ok(Self(
            unix::signal(unix::SignalKind::interrupt())?,
            unix::signal(unix::SignalKind::terminate())?,
        ))
    }

    pub async fn wait(&mut self) {
        tokio::select! { _ = self.0.recv() => {}, _ = self.1.recv() => {} }
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Epoch {
    version: u32,
    id: Uuid,
    open: bool,
    instances: BTreeSet<Uuid>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Registration {
    epoch: Uuid,
    instance: Uuid,
    group: i32,
    boot: String,
    start: u64,
}

pub(crate) struct Supervision {
    dir: PathBuf,
    epoch: Uuid,
}

impl Supervision {
    pub(crate) fn recover(dir: &Path, _: &EndpointNames, fresh: bool) -> io::Result<Self> {
        let dir = if fresh {
            private_dir(dir)?
        } else {
            if !fs::symlink_metadata(dir)?.is_dir() {
                return Err(io::Error::other("missing supervision directory"));
            }
            private_dir(dir)?
        };
        let _lock = lock(&dir.join("registration.lock"), true, false)?;
        let epoch_path = dir.join("epoch.json");
        if !fresh {
            close_and_converge(&dir, epoch_at(&dir)?)?;
        }
        let epoch = Uuid::new_v4();
        write_record(
            &epoch_path,
            &Epoch {
                version: 2,
                id: epoch,
                open: true,
                instances: BTreeSet::new(),
            },
        )?;
        Ok(Self { dir, epoch })
    }

    pub(crate) fn registration(&self) -> (&Path, Uuid) {
        (&self.dir, self.epoch)
    }

    pub(crate) fn verify_shutdown(&self) -> io::Result<()> {
        let _lock = lock(&self.dir.join("registration.lock"), true, false)?;
        close_and_converge(&self.dir, self.current_epoch()?)
    }

    pub(crate) fn prune(&self) -> io::Result<()> {
        let _lock = lock(&self.dir.join("registration.lock"), true, false)?;
        let mut epoch = self.current_epoch()?;
        let mut empty = Vec::new();
        for (path, record) in records(&self.dir, &epoch)? {
            if !group_has_live_members(record.group)? {
                empty.push((path, record));
            }
        }
        remove_empty(&self.dir, &mut epoch, empty)
    }

    fn current_epoch(&self) -> io::Result<Epoch> {
        let epoch = epoch_at(&self.dir)?;
        if epoch.id != self.epoch {
            return Err(io::Error::other("supervision epoch changed"));
        }
        Ok(epoch)
    }
}

fn close_and_converge(dir: &Path, mut epoch: Epoch) -> io::Result<()> {
    let records = records(dir, &epoch)?;
    epoch.open = false;
    write_record(&dir.join("epoch.json"), &epoch)?;
    for (_, record) in &records {
        converge(record)?;
    }
    remove_empty(dir, &mut epoch, records)
}

fn remove_empty(
    dir: &Path,
    epoch: &mut Epoch,
    empty: Vec<(PathBuf, Registration)>,
) -> io::Result<()> {
    // Drop membership durably before unlinking, so a crash can leave only extra records.
    let mut changed = false;
    for (_, record) in &empty {
        changed |= epoch.instances.remove(&record.instance);
    }
    if changed {
        write_record(&dir.join("epoch.json"), epoch)?;
    }
    if !empty.is_empty() {
        for (path, _) in empty {
            fs::remove_file(path)?;
        }
        File::open(dir)?.sync_all()?;
    }
    Ok(())
}

fn epoch_at(dir: &Path) -> io::Result<Epoch> {
    let epoch: Epoch = read_record(&dir.join("epoch.json"))?;
    if epoch.version != 2 || epoch.id.is_nil() {
        return Err(io::Error::other("unsupported supervision epoch"));
    }
    Ok(epoch)
}

fn records(dir: &Path, epoch: &Epoch) -> io::Result<Vec<(PathBuf, Registration)>> {
    let mut found = BTreeSet::new();
    let mut records = Vec::new();
    let mut temporary = Vec::new();
    for entry in fs::read_dir(dir)? {
        let path = entry?.path();
        let Some(stem) = path.file_stem().and_then(OsStr::to_str) else {
            return Err(io::Error::other("invalid supervision record name"));
        };
        if matches!(
            path.file_name().and_then(OsStr::to_str),
            Some("epoch.json" | "registration.lock")
        ) {
            continue;
        }
        if path.extension() == Some(OsStr::new("tmp"))
            && stem
                .strip_prefix('.')
                .is_some_and(|id| Uuid::parse_str(id).is_ok())
        {
            check_file(&path)?;
            temporary.push(path);
            continue;
        }
        let record: Registration = read_record(&path)?;
        if path.file_name() != Some(OsStr::new(&format!("{}.json", record.instance)))
            || record.epoch != epoch.id
            || record.group <= 1
            || Uuid::parse_str(&record.boot).is_err()
            || record.start == 0
        {
            return Err(io::Error::other("invalid process registration"));
        }
        found.insert(record.instance);
        records.push((path, record));
    }
    if !epoch.instances.is_subset(&found) {
        return Err(io::Error::other("missing process registration"));
    }
    for path in temporary {
        fs::remove_file(path)?;
    }
    // Extra records from an interrupted registration or removal still get checked for liveness.
    Ok(records)
}

fn converge(record: &Registration) -> io::Result<()> {
    if !record
        .boot
        .eq_ignore_ascii_case(&processes::boot_identity()?)
    {
        return Ok(());
    }
    let now = Instant::now();
    let mut sent_term = false;
    let mut sent_kill = false;
    while group_has_live_members(record.group)? {
        let elapsed = now.elapsed();
        if elapsed >= Duration::from_secs(5) {
            return Err(io::Error::other(
                "cannot confirm that the previous process group is empty",
            ));
        }
        if processes::inspect(record.group)?
            .is_some_and(|p| p.group == record.group && p.start == record.start)
        {
            let signal = if !sent_term {
                sent_term = true;
                Some(libc::SIGTERM)
            } else if !sent_kill && elapsed >= Duration::from_millis(250) {
                sent_kill = true;
                Some(libc::SIGKILL)
            } else {
                None
            };
            if let Some(signal) = signal {
                // SAFETY: group is positive and its leader identity was checked above.
                if unsafe { libc::killpg(record.group, signal) } != 0 {
                    let err = io::Error::last_os_error();
                    if cfg!(target_os = "macos")
                        && err.raw_os_error() == Some(libc::EPERM)
                        && !group_has_live_members(record.group)?
                    {
                        return Ok(());
                    }
                    if err.raw_os_error() != Some(libc::ESRCH) {
                        return Err(err);
                    }
                }
            }
        }
        thread::sleep(Duration::from_millis(25));
    }
    Ok(())
}

/// Register the L0-created process group before executing any application code.
pub fn exec_registered(
    dir: &Path,
    epoch: Uuid,
    instance: Uuid,
    runtime: &Path,
    args: &[OsString],
) -> io::Error {
    let register = || -> io::Result<()> {
        let _lock = lock(&dir.join("registration.lock"), true, false)?;
        let mut current = epoch_at(dir)?;
        if !current.open || current.id != epoch || !runtime.is_absolute() {
            return Err(io::Error::other("launch registration is closed or invalid"));
        }

        let pid = std::process::id() as i32;
        let p = processes::inspect(pid)?
            .filter(|p| p.group == pid)
            .ok_or_else(|| io::Error::other("launcher is not its own process group leader"))?;
        let path = dir.join(format!("{instance}.json"));
        match fs::symlink_metadata(&path) {
            Ok(_) => return Err(io::Error::other("duplicate instance registration")),
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(e),
        }
        if !current.instances.insert(instance) {
            return Err(io::Error::other("duplicate instance registration"));
        }
        // The application cannot exec until its record and membership are both durable.
        write_record(
            &path,
            &Registration {
                epoch,
                instance,
                group: pid,
                boot: processes::boot_identity()?,
                start: p.start,
            },
        )?;
        write_record(&dir.join("epoch.json"), &current)
    };
    match register() {
        Ok(()) => Command::new(runtime).args(args).exec(),
        Err(e) => e,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unix_state_lock_and_path_validation() {
        let temp = tempfile::tempdir_in(Path::new("/tmp").canonicalize().unwrap()).unwrap();
        let state = temp.path().join("private");
        let locked = crate::LockedRuntime::acquire(&state).unwrap();
        assert!(crate::LockedRuntime::acquire(&state).is_err());
        assert_eq!(fs::metadata(&state).unwrap().mode() & 0o777, 0o700);
        assert_eq!(
            fs::metadata(state.join("daemon.lock")).unwrap().mode() & 0o777,
            0o600
        );
        drop(locked);
        crate::LockedRuntime::acquire(&state).unwrap();

        let alias = temp.path().join("alias");
        std::os::unix::fs::symlink(&state, &alias).unwrap();
        assert!(crate::LockedRuntime::acquire(&alias).is_err());
        let unsafe_dir = temp.path().join("unsafe");
        fs::create_dir(&unsafe_dir).unwrap();
        fs::set_permissions(&unsafe_dir, fs::Permissions::from_mode(0o755)).unwrap();
        assert!(crate::LockedRuntime::acquire(&unsafe_dir).is_err());
    }
}
