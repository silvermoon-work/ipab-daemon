use crate::{
    BundleEntry, BundleEntryKind, CancellationToken, InstanceError, MaterializationLimits,
};
use ipab_core_types::{BundleRelativePath, InstanceId, StartupError};
use std::{
    collections::BTreeMap,
    fs::{self, File},
    io::{self, Read, Write},
    path::{Path, PathBuf},
};

pub(crate) struct Workspace(PathBuf);

impl Workspace {
    pub(crate) fn create(root: &Path, id: InstanceId, generation: u64) -> io::Result<Self> {
        for suffix in 0..1024 {
            let path = root.join(format!("{id}-{generation}-{suffix}"));
            match permissions::create_workspace(&path) {
                Ok(()) => return Ok(Self(path)),
                Err(err) if err.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(err) => return Err(err),
            }
        }
        Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            "workspace name space exhausted",
        ))
    }

    pub(crate) fn path(&self) -> &Path {
        &self.0
    }

    pub(crate) fn remove(&self) -> io::Result<()> {
        fn remove_dir(path: &Path) -> io::Result<()> {
            let metadata = fs::symlink_metadata(path)?;
            if !ordinary_dir(&metadata) {
                return fs::remove_dir(path);
            }
            permissions::directory(path, false)?;
            for result in fs::read_dir(path)? {
                let entry = result?;
                let path = entry.path();
                let meta = fs::symlink_metadata(&path)?;
                if ordinary_dir(&meta) {
                    remove_dir(&path)?;
                } else if directory_link(&meta) {
                    fs::remove_dir(path)?;
                } else {
                    #[cfg(windows)]
                    if !reparse(&meta) {
                        permissions::unseal_file(&path, meta.permissions())?;
                    }
                    fs::remove_file(path)?;
                }
            }
            fs::remove_dir(path)
        }
        match fs::symlink_metadata(&self.0) {
            Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(()),
            Ok(_) => remove_dir(&self.0),
            Err(err) => Err(err),
        }
    }
}

fn reparse(meta: &fs::Metadata) -> bool {
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        meta.file_attributes() & 0x400 != 0
    }
    #[cfg(unix)]
    meta.file_type().is_symlink()
}

fn directory_link(meta: &fs::Metadata) -> bool {
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        meta.file_attributes() & 0x10 != 0
    }
    #[cfg(unix)]
    meta.is_dir()
}

pub(crate) fn ordinary_dir(meta: &fs::Metadata) -> bool {
    meta.is_dir() && !reparse(meta)
}

fn disk(err: io::Error) -> StartupError {
    StartupError::MaterializeFailed(err.to_string())
}

fn invalid(message: &str) -> StartupError {
    StartupError::InvalidBundle(message.into())
}

fn budget(message: &str) -> StartupError {
    StartupError::BundleBudgetExceeded(message.into())
}

fn check(token: &CancellationToken) -> Result<(), InstanceError> {
    if token.is_cancelled() {
        Err(InstanceError::Cancelled)
    } else {
        Ok(())
    }
}

fn device(segment: &str) -> bool {
    let stem = segment
        .split('.')
        .next()
        .expect("split has at least one item");
    let upper = stem.trim_end_matches(' ').to_ascii_uppercase();
    matches!(
        upper.as_str(),
        "CON" | "PRN" | "AUX" | "NUL" | "CONIN$" | "CONOUT$"
    ) || upper
        .strip_prefix("COM")
        .or_else(|| upper.strip_prefix("LPT"))
        .is_some_and(|n| {
            matches!(
                n,
                "0" | "1"
                    | "2"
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
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Node {
    ImplicitDirectory,
    Directory,
    File,
}

pub(crate) fn write(
    root: &Path,
    entry: &BundleRelativePath,
    mut entries: impl Iterator<Item = Result<BundleEntry, InstanceError>>,
    limits: &MaterializationLimits,
    token: &CancellationToken,
) -> Result<PathBuf, InstanceError> {
    let mut nodes = BTreeMap::<PathBuf, Node>::new();
    let mut directories = vec![root.to_owned()];
    let mut total = 0;
    let mut count = 0;
    loop {
        check(token)?;
        let Some(item) = entries.next() else { break };
        check(token)?;
        if count == limits.max_bundle_entries {
            return Err(budget("entry count").into());
        }
        count += 1;
        let item = item?;
        let mut segments = item.relative_path.as_str().split('/').peekable();
        if segments.clone().count() > limits.max_bundle_depth {
            return Err(budget("entry depth").into());
        }
        let mut path = root.to_owned();
        while let Some(segment) = segments.next() {
            if device(segment) {
                return Err(invalid("reserved device name").into());
            }
            path.push(segment);
            if segments.peek().is_some() {
                if nodes.get(&path) == Some(&Node::File) {
                    return Err(invalid("file used as a directory").into());
                }
                if !nodes.contains_key(&path) {
                    create_directory(&path)?;
                    nodes.insert(path.clone(), Node::ImplicitDirectory);
                    directories.push(path.clone());
                } else if !ordinary_dir(&fs::symlink_metadata(&path).map_err(disk)?) {
                    return Err(invalid("non-directory or link in workspace path").into());
                }
            }
        }
        match item.kind {
            BundleEntryKind::Directory if nodes.get(&path) == Some(&Node::ImplicitDirectory) => {
                nodes.insert(path, Node::Directory);
            }
            _ if nodes.contains_key(&path) => return Err(invalid("duplicate bundle entry").into()),
            BundleEntryKind::Directory => {
                create_directory(&path)?;
                nodes.insert(path.clone(), Node::Directory);
                directories.push(path);
            }
            BundleEntryKind::Symlink(_) => {
                return Err(invalid("link or special bundle entry").into())
            }
            BundleEntryKind::File {
                declared_size_bytes,
                mut reader,
            } => {
                if declared_size_bytes > limits.max_bundle_file_bytes
                    || declared_size_bytes > limits.max_bundle_total_bytes - total
                {
                    return Err(budget("declared bytes").into());
                }
                let mut file = File::create_new(&path).map_err(collision)?;
                copy(
                    &mut reader,
                    &mut file,
                    declared_size_bytes,
                    &mut total,
                    token,
                )?;
                permissions::file(&path, &file).map_err(disk)?;
                nodes.insert(path, Node::File);
            }
        }
    }
    let path = root.join(entry.as_str());
    if nodes.get(&path) != Some(&Node::File) {
        return Err(invalid("entry is not a materialized file").into());
    }
    for dir in directories.iter().rev() {
        check(token)?;
        permissions::directory(dir, true).map_err(disk)?;
    }
    let path = path.canonicalize().map_err(disk)?;
    if !path.starts_with(root) {
        return Err(invalid("entry escapes workspace").into());
    }
    Ok(path)
}

fn create_directory(path: &Path) -> Result<(), StartupError> {
    fs::create_dir(path).map_err(collision)
}

fn collision(err: io::Error) -> StartupError {
    if err.kind() == io::ErrorKind::AlreadyExists {
        invalid("duplicate or aliased bundle entry")
    } else {
        disk(err)
    }
}

fn copy(
    input: &mut dyn Read,
    output: &mut dyn Write,
    declared: u64,
    total: &mut u64,
    token: &CancellationToken,
) -> Result<(), InstanceError> {
    let mut buffer = [0u8; 32 * 1024];
    let mut read = 0;
    let mut written = 0;
    loop {
        check(token)?;
        // The declaration has already passed both byte budgets; probe one byte beyond it.
        let max = (declared - read).saturating_add(1).min(buffer.len() as u64) as usize;
        let n = match input.read(&mut buffer[..max]) {
            Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
            result => result.map_err(disk)?,
        };
        check(token)?;
        if n == 0 {
            return if read == declared && written == declared {
                Ok(())
            } else {
                Err(invalid("file shorter than declared").into())
            };
        }
        if n > max || n as u64 > declared - read {
            return Err(invalid("file longer than declared").into());
        }
        read += n as u64;
        let mut chunk = &buffer[..n];
        while !chunk.is_empty() {
            check(token)?;
            let n = match output.write(chunk) {
                Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
                result => result.map_err(disk)?,
            };
            if n == 0 {
                return Err(disk(io::Error::from(io::ErrorKind::WriteZero)).into());
            }
            written += n as u64;
            *total += n as u64;
            chunk = &chunk[n..];
        }
    }
}

#[cfg(unix)]
mod permissions {
    use super::*;
    use std::os::unix::fs::{DirBuilderExt, PermissionsExt};

    pub(super) fn create_workspace(path: &Path) -> io::Result<()> {
        fs::DirBuilder::new().mode(0o700).create(path)
    }

    pub(super) fn directory(path: &Path, seal: bool) -> io::Result<()> {
        fs::set_permissions(
            path,
            fs::Permissions::from_mode(if seal { 0o500 } else { 0o700 }),
        )
    }

    pub(super) fn file(_: &Path, file: &File) -> io::Result<()> {
        file.set_permissions(fs::Permissions::from_mode(0o500))
    }
}

#[cfg(windows)]
#[path = "materialize/windows.rs"]
mod permissions;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn streaming_copy_accounts_for_partial_reads_and_writes_and_reports_write_zero() {
        struct Chunks<'a>(&'a [u8]);
        impl Read for Chunks<'_> {
            fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
                let max = out.len().min(2);
                self.0.read(&mut out[..max])
            }
        }
        struct PartialWriter(Vec<u8>, usize);
        impl Write for PartialWriter {
            fn write(&mut self, data: &[u8]) -> io::Result<usize> {
                let bytes = data.len().min(self.1);
                self.0.extend_from_slice(&data[..bytes]);
                Ok(bytes)
            }
            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }
        let mut total = 0;
        let token = CancellationToken::default();
        let mut writer = PartialWriter(Vec::new(), 1);
        copy(&mut Chunks(b"seed"), &mut writer, 4, &mut total, &token).unwrap();
        assert_eq!((writer.0.as_slice(), total), (b"seed".as_slice(), 4));
        let error = copy(
            &mut Chunks(b"a"),
            &mut PartialWriter(Vec::new(), 0),
            1,
            &mut total,
            &token,
        );
        assert!(matches!(
            error,
            Err(InstanceError::Startup(StartupError::MaterializeFailed(_)))
        ));
        assert_eq!(total, 4);
    }
}
