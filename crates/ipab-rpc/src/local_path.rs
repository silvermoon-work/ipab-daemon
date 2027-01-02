use crate::{
    error::{Domain, Fault, Result},
    transfer::kind_name,
    RpcConfig, MAX_SAFE,
};
use cap_fs_ext::{DirExt, FollowSymlinks, OpenOptionsFollowExt};
use cap_std::{
    ambient_authority,
    fs::{Dir, OpenOptions, OpenOptionsExt},
};
use ipab_core_store::Captured;
use ipab_core_types::{ContentPath, NodeKind};
use ipab_host::{Host, HostTarget, Uploaded};
use serde_json::{json, Value};
use std::{
    ffi::{OsStr, OsString},
    fs::File,
    io::{self, Read, Write},
    path::{Component, Path, PathBuf},
};
use tokio_util::sync::CancellationToken;

fn path_error(error: io::Error) -> Fault {
    match error.kind() {
        io::ErrorKind::PermissionDenied => Domain::Forbidden,
        _ => Domain::InvalidPath,
    }
    .into()
}

fn destination_error(error: io::Error) -> Fault {
    if error.kind() == io::ErrorKind::AlreadyExists {
        Domain::TargetExists.into()
    } else {
        path_error(error)
    }
}

fn regular(meta: &std::fs::Metadata, dir: bool) -> bool {
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        const REPARSE_POINT: u32 = 0x400;
        if meta.file_attributes() & REPARSE_POINT != 0 {
            return false;
        }
    }
    if dir {
        meta.is_dir()
    } else {
        meta.is_file()
    }
}

fn valid_name(name: &OsStr) -> Result<()> {
    let name = name.to_str().ok_or(Domain::InvalidPath)?;
    if name.is_empty() || name.contains(['\0', '/', '\\']) || matches!(name, "." | "..") {
        return Err(Domain::InvalidPath.into());
    }
    #[cfg(windows)]
    {
        let base = name
            .split('.')
            .next()
            .expect("nonempty")
            .trim_end()
            .to_ascii_uppercase();
        if name.ends_with(['.', ' '])
            || name.contains([':', '*', '?', '<', '>', '|', '"'])
            || matches!(
                base.as_str(),
                "CON" | "NUL" | "PRN" | "AUX" | "CONIN$" | "CONOUT$"
            )
            || base
                .strip_prefix("COM")
                .or_else(|| base.strip_prefix("LPT"))
                .is_some_and(|suffix| {
                    matches!(
                        suffix,
                        "1" | "2"
                            | "3"
                            | "4"
                            | "5"
                            | "6"
                            | "7"
                            | "8"
                            | "9"
                            | "\u{b9}"
                            | "\u{b2}"
                            | "\u{b3}"
                    )
                })
        {
            return Err(Domain::InvalidPath.into());
        }
    }
    Ok(())
}

fn open_dir(parent: &Dir, name: &OsStr) -> Result<Dir> {
    let file = parent
        .open_dir_nofollow(name)
        .map_err(path_error)?
        .into_std_file();
    if !regular(&file.metadata().map_err(path_error)?, true) {
        return Err(Domain::InvalidPath.into());
    }
    Ok(Dir::from_std_file(file))
}

fn parent(path: &str) -> Result<(Dir, OsString)> {
    let mut components = Path::new(path).components().peekable();
    let mut anchor = PathBuf::new();
    if let Some(Component::Prefix(prefix)) = components.peek() {
        if !matches!(prefix.kind(), std::path::Prefix::Disk(_)) {
            return Err(Domain::InvalidPath.into());
        }
        anchor.push(prefix.as_os_str());
        components.next();
        if !matches!(components.peek(), Some(Component::RootDir)) {
            return Err(Domain::InvalidPath.into());
        }
    }
    if let Some(Component::RootDir) = components.peek() {
        if cfg!(windows) && anchor.as_os_str().is_empty() {
            return Err(Domain::InvalidPath.into());
        }
        anchor.push(components.next().unwrap().as_os_str());
    } else {
        anchor.push(".");
        if matches!(components.peek(), Some(Component::CurDir)) {
            components.next();
        }
    }
    let mut dir = Dir::open_ambient_dir(anchor, ambient_authority()).map_err(path_error)?;
    while let Some(component) = components.next() {
        let Component::Normal(name) = component else {
            return Err(Domain::InvalidPath.into());
        };
        valid_name(name)?;
        if components.peek().is_none() {
            return Ok((dir, name.to_owned()));
        }
        dir = open_dir(&dir, name)?;
    }
    Err(Domain::InvalidPath.into())
}

fn file_options() -> OpenOptions {
    let mut options = OpenOptions::new();
    options.follow(FollowSymlinks::No);
    #[cfg(unix)]
    options.custom_flags(rustix::fs::OFlags::NONBLOCK.bits() as i32);
    #[cfg(windows)]
    options.share_mode(1 | 2); // Deny renaming while the file is open.
    options
}

fn input_file(dir: &Dir, name: &OsStr) -> Result<File> {
    let file = dir
        .open_with(name, file_options().read(true))
        .map_err(path_error)?
        .into_std();
    if !regular(&file.metadata().map_err(path_error)?, false) {
        return Err(Domain::InvalidPath.into());
    }
    Ok(file)
}

pub(crate) fn import(
    host: &Host,
    path: &str,
    car: bool,
    config: &RpcConfig,
    cancel: &CancellationToken,
) -> Result<Uploaded> {
    let (dir, name) = parent(path)?;
    let mut import = Import {
        host,
        bytes: 0,
        entries: 0,
        config,
        cancel,
    };
    if car {
        import.file(input_file(&dir, &name)?, true)
    } else {
        import.node(&dir, &name, 0, 0)
    }
}

struct Import<'a> {
    host: &'a Host,
    bytes: u64,
    entries: u64,
    config: &'a RpcConfig,
    cancel: &'a CancellationToken,
}

impl Import<'_> {
    fn node(
        &mut self,
        parent: &Dir,
        name: &OsStr,
        depth: usize,
        length: usize,
    ) -> Result<Uploaded> {
        if self.cancel.is_cancelled() {
            return Err(Domain::Io.into());
        }
        self.entries += 1;
        if self.entries > self.config.max_import_files || depth > 128 || length > 4096 {
            return Err(Domain::Limit.into());
        }
        let metadata = parent.symlink_metadata(name).map_err(path_error)?;
        if !metadata.is_dir() {
            if !metadata.is_file() {
                return Err(Domain::InvalidPath.into());
            }
            return self.file(input_file(parent, name)?, false);
        }
        let directory = open_dir(parent, name)?;
        let before = self.bytes;
        let mut children = Vec::new();
        let mut pins = Vec::new();
        for entry in directory.entries().map_err(path_error)? {
            let name = entry.map_err(path_error)?.file_name();
            valid_name(&name)?;
            let name = name.to_str().ok_or(Domain::InvalidPath)?;
            ContentPath::parse(&format!("/{name}")).map_err(|_| Domain::InvalidPath)?;
            let child = self.node(
                &directory,
                name.as_ref(),
                depth + 1,
                length + name.len() + 1,
            )?;
            pins.push(self.host.capture(&HostTarget::cid(child.cid.clone()))?);
            children.push((name.to_owned(), child.cid));
        }
        Ok(self.host.stage_directory(&children, self.bytes - before)?)
    }

    fn file(&mut self, file: File, car: bool) -> Result<Uploaded> {
        let limit = self.config.max_import_bytes - self.bytes;
        if file.metadata().map_err(path_error)?.len() > limit {
            return Err(Domain::Limit.into());
        }
        let mut reader = LimitedRead {
            file,
            left: limit,
            exceeded: false,
            cancel: self.cancel,
        };
        let receipt = if car {
            self.host.import_car(&mut reader)
        } else {
            self.host.upload(&mut reader)
        };
        if reader.exceeded {
            return Err(Domain::Limit.into());
        }
        self.bytes += limit - reader.left;
        Ok(receipt?)
    }
}

struct LimitedRead<'a> {
    file: File,
    left: u64,
    exceeded: bool,
    cancel: &'a CancellationToken,
}

impl Read for LimitedRead<'_> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if self.cancel.is_cancelled() {
            return Err(io::Error::other("import cancelled"));
        }
        if buf.is_empty() {
            return Ok(0);
        }
        let n = buf
            .len()
            .min(usize::try_from(self.left + 1).unwrap_or(usize::MAX));
        let read = self.file.read(&mut buf[..n])?;
        if read as u64 > self.left {
            self.exceeded = true;
            return Err(io::Error::other("import byte budget"));
        }
        self.left -= read as u64;
        Ok(read)
    }
}

pub(crate) fn export(
    host: &Host,
    target: &HostTarget,
    path: &str,
    car: bool,
    overwrite: bool,
    cancel: &CancellationToken,
) -> Result<Value> {
    let capture = host.capture(target)?;
    let kind = capture.inspect()?.details.kind();
    let (parent, name) = parent(path)?;
    let bytes = export_node(&capture, kind, &parent, &name, car, overwrite, cancel, 0)?;
    Ok(json!({"cid":capture.cid().as_str(),"kind":kind_name(kind),"writtenBytes":bytes}))
}

#[allow(clippy::too_many_arguments)]
fn export_node(
    capture: &Captured,
    kind: NodeKind,
    parent: &Dir,
    name: &OsStr,
    car: bool,
    overwrite: bool,
    cancel: &CancellationToken,
    depth: usize,
) -> Result<u64> {
    if cancel.is_cancelled() {
        return Err(Domain::Io.into());
    }
    if depth > 128 {
        return Err(Domain::InvalidPath.into());
    }
    if car || kind == NodeKind::File {
        return export_file(capture, parent, name, car, overwrite, cancel);
    }
    if parent
        .symlink_metadata(name)
        .is_ok_and(|metadata| metadata.is_symlink())
    {
        return Err(Domain::InvalidPath.into());
    }
    parent.create_dir(name).map_err(destination_error)?;
    let directory = open_dir(parent, name)?;
    let result = (|| {
        let mut total: u64 = 0;
        for link in capture.raw_dir_links()? {
            let link = link?;
            valid_name(link.name.as_ref())?;
            let child = capture.child(&link.name)?.ok_or(Domain::InvalidGraph)?;
            let kind = child.inspect()?.details.kind();
            let added = export_node(
                &child,
                kind,
                &directory,
                link.name.as_ref(),
                false,
                false,
                cancel,
                depth + 1,
            )?;
            total = total
                .checked_add(added)
                .filter(|&bytes| bytes <= MAX_SAFE)
                .ok_or(Domain::Limit)?;
        }
        Ok(total)
    })();
    if result.is_err() {
        directory.remove_open_dir_all().map_err(path_error)?;
    }
    result
}

fn export_file(
    capture: &Captured,
    parent: &Dir,
    name: &OsStr,
    car: bool,
    overwrite: bool,
    cancel: &CancellationToken,
) -> Result<u64> {
    let (file, created) = match parent.open_with(name, file_options().write(true).create_new(true))
    {
        Ok(file) => (file.into_std(), true),
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
            let meta = parent.symlink_metadata(name).map_err(path_error)?;
            if !meta.is_file() {
                return Err(Domain::InvalidPath.into());
            }
            if !overwrite {
                return Err(Domain::TargetExists.into());
            }
            (
                parent
                    .open_with(name, file_options().write(true))
                    .map_err(path_error)?
                    .into_std(),
                false,
            )
        }
        Err(error) => return Err(path_error(error)),
    };
    let result = (|| {
        if !regular(&file.metadata().map_err(path_error)?, false) {
            return Err(Domain::InvalidPath.into());
        }
        if !created {
            file.set_len(0).map_err(path_error)?;
        }
        let mut writer = CancelWrite {
            file: &file,
            cancel,
        };
        let written = if car {
            capture.export_car(&mut writer)?.size_bytes
        } else {
            io::copy(&mut capture.open_file_reader(None)?, &mut writer).map_err(path_error)?
        };
        writer.flush().map_err(path_error)?;
        Ok(written)
    })();
    drop(file);
    if created && result.is_err() {
        parent.remove_file(name).map_err(path_error)?;
    }
    result
}

struct CancelWrite<'a> {
    file: &'a File,
    cancel: &'a CancellationToken,
}

impl Write for CancelWrite<'_> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if self.cancel.is_cancelled() {
            return Err(io::Error::other("export cancelled"));
        }
        self.file.write(buf)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.file.flush()
    }
}
