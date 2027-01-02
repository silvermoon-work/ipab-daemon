#![allow(unsafe_code)]

use crate::{read_record, write_record, EndpointNames};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    ffi::{c_void, OsStr},
    fs::{self, File, OpenOptions},
    io,
    mem::size_of,
    os::windows::{
        ffi::OsStrExt,
        fs::{MetadataExt, OpenOptionsExt},
        io::{AsRawHandle, FromRawHandle, IntoRawHandle, OwnedHandle},
    },
    path::{Path, PathBuf},
    ptr::null_mut,
    thread,
    time::{Duration, Instant},
};
use tokio::{
    net::windows::named_pipe::{PipeMode, ServerOptions},
    signal::windows,
};
use uuid::Uuid;
use windows_sys::Win32::{
    Foundation::{
        LocalFree, ERROR_ALREADY_EXISTS, ERROR_FILE_NOT_FOUND, ERROR_NO_DATA, HANDLE,
        INVALID_HANDLE_VALUE,
    },
    Security::{Authorization::*, *},
    Storage::FileSystem::*,
    System::{JobObjects::*, Threading::*, IO::OVERLAPPED},
};

pub use tokio::net::windows::named_pipe::NamedPipeServer as LocalStream;

fn check(result: i32) -> io::Result<()> {
    if result == 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(())
    }
}

fn owned(handle: HANDLE) -> io::Result<OwnedHandle> {
    if handle.is_null() || handle == INVALID_HANDLE_VALUE {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: callers transfer ownership of a newly opened Win32 handle.
    Ok(unsafe { OwnedHandle::from_raw_handle(handle) })
}

fn wide(text: impl AsRef<OsStr>) -> io::Result<Vec<u16>> {
    let mut wide: Vec<_> = text.as_ref().encode_wide().collect();
    if wide.contains(&0) {
        return Err(io::Error::other("embedded NUL in Windows path"));
    }
    wide.push(0);
    Ok(wide)
}

struct LocalAlloc(*mut c_void);

impl Drop for LocalAlloc {
    fn drop(&mut self) {
        if !self.0.is_null() {
            // SAFETY: the pointer is returned by a Win32 API using LocalAlloc.
            unsafe { LocalFree(self.0) };
        }
    }
}

struct User(Vec<u32>);

impl User {
    fn current() -> io::Result<Self> {
        let mut token = null_mut();
        // SAFETY: the current-process pseudo-handle is valid and token is writable.
        check(unsafe { OpenProcessToken(GetCurrentProcess(), TOKEN_QUERY, &mut token) })?;
        let token = owned(token)?;
        let mut bytes = 0;
        // SAFETY: zero length queries the required size.
        unsafe { GetTokenInformation(token.as_raw_handle(), TokenUser, null_mut(), 0, &mut bytes) };
        if bytes == 0 {
            return Err(io::Error::last_os_error());
        }
        let mut buffer = vec![0usize; (bytes as usize).div_ceil(size_of::<usize>())];
        // SAFETY: the aligned buffer has at least bytes writable bytes.
        check(unsafe {
            GetTokenInformation(
                token.as_raw_handle(),
                TokenUser,
                buffer.as_mut_ptr().cast(),
                bytes,
                &mut bytes,
            )
        })?;
        // SAFETY: successful TokenUser fills a TOKEN_USER and a SID in buffer.
        let sid = unsafe { (*buffer.as_ptr().cast::<TOKEN_USER>()).User.Sid };
        let len = unsafe { GetLengthSid(sid) };
        let mut copy = vec![0u32; (len as usize).div_ceil(4)];
        // SAFETY: copy is DWORD-aligned and has at least len writable bytes.
        check(unsafe { CopySid(len, copy.as_mut_ptr().cast(), sid) })?;
        Ok(Self(copy))
    }

    fn sid(&self) -> PSID {
        self.0.as_ptr().cast_mut().cast()
    }

    fn attributes(&self, dir: bool) -> io::Result<LocalAlloc> {
        let mut sid = null_mut();
        // SAFETY: the SID is valid, and sid receives a LocalAlloc string.
        check(unsafe { ConvertSidToStringSidW(self.sid(), &mut sid) })?;
        let _free = LocalAlloc(sid.cast());
        // SAFETY: ConvertSidToStringSidW returns a terminated string.
        let sid = unsafe {
            let len = (0..).find(|&i| *sid.add(i) == 0).expect("terminated SID");
            String::from_utf16_lossy(std::slice::from_raw_parts(sid, len))
        };
        let flags = if dir { "OICI" } else { "" };
        let sddl = wide(format!("O:{sid}D:P(A;{flags};GA;;;{sid})"))?;
        let mut sd = null_mut();
        // SAFETY: sddl is terminated, and sd receives a LocalAlloc descriptor.
        check(unsafe {
            ConvertStringSecurityDescriptorToSecurityDescriptorW(
                sddl.as_ptr(),
                1,
                &mut sd,
                null_mut(),
            )
        })?;
        Ok(LocalAlloc(sd))
    }
}

impl LocalAlloc {
    fn attributes(&self) -> SECURITY_ATTRIBUTES {
        SECURITY_ATTRIBUTES {
            nLength: size_of::<SECURITY_ATTRIBUTES>() as u32,
            lpSecurityDescriptor: self.0,
            bInheritHandle: 0,
        }
    }
}

fn verify_owner_acl(
    handle: HANDLE,
    object: SE_OBJECT_TYPE,
    user: &User,
    dir: bool,
) -> io::Result<()> {
    let mut sd = null_mut();
    let mut owner = null_mut();
    let mut acl = null_mut();
    // SAFETY: handle is associated with object, and the three outputs are writable.
    let result = unsafe {
        GetSecurityInfo(
            handle,
            object,
            DACL_SECURITY_INFORMATION | OWNER_SECURITY_INFORMATION,
            &mut owner,
            null_mut(),
            &mut acl,
            null_mut(),
            &mut sd,
        )
    };
    let _free = LocalAlloc(sd);
    if result != 0 {
        return Err(io::Error::from_raw_os_error(result as i32));
    }
    let mut control = 0;
    let mut revision = 0;
    // SAFETY: GetSecurityInfo returned the live descriptor and its borrowed components.
    check(unsafe { GetSecurityDescriptorControl(sd, &mut control, &mut revision) })?;
    let invalid = || io::Error::other("object must have a protected current-user-only DACL");
    if owner.is_null()
        || acl.is_null()
        || control & SE_DACL_PROTECTED == 0
        || unsafe { EqualSid(owner, user.sid()) == 0 || (*acl).AceCount != 1 }
    {
        return Err(invalid());
    }
    let mut entry = null_mut();
    // SAFETY: ACL has one entry and entry receives its address inside the descriptor.
    check(unsafe { GetAce(acl, 0, &mut entry) })?;
    // SAFETY: only interpret an ACCESS_ALLOWED_ACE after checking its type.
    unsafe {
        let header = &*entry.cast::<ACE_HEADER>();
        let flags = if dir {
            (OBJECT_INHERIT_ACE | CONTAINER_INHERIT_ACE) as u8
        } else {
            0
        };
        if header.AceType != 0 || header.AceFlags != flags {
            return Err(invalid());
        }
        let entry = entry.cast::<ACCESS_ALLOWED_ACE>();
        if EqualSid((&raw const (*entry).SidStart).cast_mut().cast(), user.sid()) == 0 {
            return Err(invalid());
        }
    }
    Ok(())
}

fn is_reparse(meta: &fs::Metadata) -> bool {
    meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0
}

pub(crate) fn directory_handle(path: &Path) -> io::Result<File> {
    let f = OpenOptions::new()
        .read(true)
        .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE)
        .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT | FILE_FLAG_BACKUP_SEMANTICS)
        .open(path)?;
    let meta = f.metadata()?;
    if !meta.is_dir() || is_reparse(&meta) {
        return Err(io::Error::other("state path must be a real directory"));
    }
    Ok(f)
}

pub(crate) fn private_dir(path: &Path) -> io::Result<PathBuf> {
    use std::path::{Component, Prefix};
    match path.components().next() {
        Some(Component::Prefix(p))
            if matches!(p.kind(), Prefix::Disk(_) | Prefix::VerbatimDisk(_)) => {}
        _ => return Err(io::Error::other("state directory must be on a local drive")),
    }
    let root = path
        .ancestors()
        .filter(|p| p.has_root())
        .last()
        .ok_or_else(|| io::Error::other("state path lacks drive root"))?;
    let root = wide(root)?;
    // SAFETY: the drive root is a NUL-terminated path.
    if !matches!(unsafe { GetDriveTypeW(root.as_ptr()) }, 2 | 3) {
        return Err(io::Error::other(
            "state directory must be on a local fixed or removable drive",
        ));
    }
    if let Some(parent) = path.parent() {
        for ancestor in parent.ancestors().filter(|p| p.has_root()) {
            directory_handle(ancestor)?;
        }
    }
    let user = User::current()?;
    let sd = user.attributes(true)?;
    let name = wide(path)?;
    // SAFETY: terminated path and descriptor remain valid during creation.
    if unsafe { CreateDirectoryW(name.as_ptr(), &sd.attributes()) } == 0 {
        let error = io::Error::last_os_error();
        if error.raw_os_error() != Some(ERROR_ALREADY_EXISTS as i32) {
            return Err(error);
        }
    }
    let dir = directory_handle(path)?;
    verify_owner_acl(dir.as_raw_handle(), SE_FILE_OBJECT, &user, true)?;
    path.canonicalize()
}

pub(crate) fn check_file(path: &Path) -> io::Result<()> {
    let meta = fs::symlink_metadata(path)?;
    if !meta.is_file() || is_reparse(&meta) {
        return Err(io::Error::other("unsafe supervision or lock file"));
    }
    Ok(())
}

pub(crate) fn lock(path: &Path, exclusive: bool, nonblocking: bool) -> io::Result<File> {
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(exclusive)
        .truncate(false)
        .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT)
        .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE)
        .open(path)?;
    let meta = file.metadata()?;
    let mut info = BY_HANDLE_FILE_INFORMATION::default();
    // SAFETY: file and out buffer are live.
    check(unsafe { GetFileInformationByHandle(file.as_raw_handle(), &mut info) })?;
    if !meta.is_file() || is_reparse(&meta) || info.nNumberOfLinks != 1 {
        return Err(io::Error::other("unsafe runtime lock file"));
    }
    let flags = if exclusive {
        LOCKFILE_EXCLUSIVE_LOCK
    } else {
        0
    } | if nonblocking {
        LOCKFILE_FAIL_IMMEDIATELY
    } else {
        0
    };
    // SAFETY: a synchronous handle and zero-offset OVERLAPPED describe the byte-range lock.
    check(unsafe {
        LockFileEx(
            file.as_raw_handle(),
            flags,
            0,
            1,
            0,
            &mut OVERLAPPED::default(),
        )
    })
    .map_err(|e| io::Error::other(format!("exclusive runtime lock unavailable: {e}")))?;
    Ok(file)
}

pub(crate) fn replace_record(from: &Path, to: &Path) -> io::Result<()> {
    let (from, to) = (wide(from)?, wide(to)?);
    // SAFETY: both terminated paths are valid through the synchronous rename.
    check(unsafe {
        MoveFileExW(
            from.as_ptr(),
            to.as_ptr(),
            MOVEFILE_REPLACE_EXISTING | MOVEFILE_WRITE_THROUGH,
        )
    })
}

fn endpoint_hash(sid: &[u8], volume: u64, file: &[u8; 16]) -> String {
    let mut hash = Sha256::new();
    hash.update((sid.len() as u32).to_le_bytes());
    hash.update(sid);
    hash.update(volume.to_le_bytes());
    hash.update(file);
    format!("{:x}", hash.finalize())
}

pub(crate) fn names(dir: &Path) -> io::Result<EndpointNames> {
    let dir = directory_handle(dir)?;
    let mut id = FILE_ID_INFO::default();
    // SAFETY: file handle is live and id has the size and layout required by FileIdInfo.
    check(unsafe {
        GetFileInformationByHandleEx(
            dir.as_raw_handle(),
            FileIdInfo,
            (&raw mut id).cast(),
            size_of::<FILE_ID_INFO>() as u32,
        )
    })?;
    let user = User::current()?;
    // SAFETY: the validated SID remains live while hashed.
    let sid = unsafe {
        std::slice::from_raw_parts(user.sid().cast::<u8>(), GetLengthSid(user.sid()) as usize)
    };
    let hash = endpoint_hash(sid, id.VolumeSerialNumber, &id.FileId.Identifier);
    Ok(EndpointNames {
        control: format!(r"\\.\pipe\ipabd-{hash}"),
        data: format!(r"\\.\pipe\ipabd-data-{hash}"),
    })
}

pub struct Listener {
    pending: LocalStream,
    name: String,
    descriptor: LocalAlloc,
}

// SAFETY: the descriptor is uniquely owned and used only as immutable input in create().
unsafe impl Send for Listener {}

impl Listener {
    pub(crate) async fn bind(name: &str) -> io::Result<Self> {
        let descriptor = User::current()?.attributes(false)?;
        Ok(Self {
            pending: Self::create(name, &descriptor, true)?,
            name: name.into(),
            descriptor,
        })
    }

    fn create(name: &str, descriptor: &LocalAlloc, first: bool) -> io::Result<LocalStream> {
        let mut attrs = descriptor.attributes();
        // SAFETY: attrs and its descriptor stay live and non-inheritable throughout creation.
        unsafe {
            ServerOptions::new()
                .pipe_mode(PipeMode::Byte)
                .reject_remote_clients(true)
                .first_pipe_instance(first)
                .create_with_security_attributes_raw(name, (&raw mut attrs).cast())
        }
    }

    pub async fn accept(&mut self) -> io::Result<LocalStream> {
        loop {
            match self.pending.connect().await {
                Ok(()) => {
                    let next = Self::create(&self.name, &self.descriptor, false)?;
                    return Ok(std::mem::replace(&mut self.pending, next));
                }
                Err(e) if e.raw_os_error() == Some(ERROR_NO_DATA as i32) => {
                    self.pending = Self::create(&self.name, &self.descriptor, false)?;
                }
                Err(e) => return Err(e),
            }
        }
    }

    pub fn close(self) -> io::Result<()> {
        drop(self);
        Ok(())
    }
}

pub struct Signals(windows::CtrlC, windows::CtrlBreak);

impl Signals {
    pub fn register() -> io::Result<Self> {
        Ok(Self(windows::ctrl_c()?, windows::ctrl_break()?))
    }

    pub async fn wait(&mut self) {
        tokio::select! { _ = self.0.recv() => {}, _ = self.1.recv() => {} }
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Epoch {
    version: u32,
    job_epoch: Uuid,
}

pub(crate) struct Supervision(Option<OwnedHandle>);

fn active(job: &OwnedHandle) -> io::Result<u32> {
    let mut info = JOBOBJECT_BASIC_ACCOUNTING_INFORMATION::default();
    // SAFETY: info is the argument associated with JobObjectBasicAccountingInformation.
    check(unsafe {
        QueryInformationJobObject(
            job.as_raw_handle(),
            JobObjectBasicAccountingInformation,
            (&raw mut info).cast(),
            size_of_val(&info) as u32,
            null_mut(),
        )
    })?;
    Ok(info.ActiveProcesses)
}

impl Supervision {
    pub(crate) fn recover(dir: &Path, names: &EndpointNames, fresh: bool) -> io::Result<Self> {
        if !fresh && !fs::symlink_metadata(dir)?.is_dir() {
            return Err(io::Error::other("missing supervision directory"));
        }
        private_dir(dir)?;
        let user = User::current()?;
        let hash = names.control.rsplit_once('-').expect("hashed pipe name").1;
        let job_name = |epoch| wide(format!(r"Global\ipabd-{hash}-{epoch}"));
        let path = dir.join("epoch.json");
        if !fresh {
            let old: Epoch = read_record(&path)?;
            if old.version != 1 || old.job_epoch.is_nil() {
                return Err(io::Error::other("unsupported supervision epoch"));
            }
            let name = job_name(old.job_epoch)?;
            // SAFETY: name is terminated; the result is an owned non-inheritable handle.
            const JOB_OBJECT_QUERY: u32 = 0x0004;
            const JOB_OBJECT_TERMINATE: u32 = 0x0008;
            let job = owned(unsafe {
                OpenJobObjectW(
                    JOB_OBJECT_QUERY | JOB_OBJECT_TERMINATE | READ_CONTROL,
                    0,
                    name.as_ptr(),
                )
            });
            match job {
                Ok(job) => {
                    verify_owner_acl(job.as_raw_handle(), SE_KERNEL_OBJECT, &user, false)?;
                    if active(&job)? != 0 {
                        // SAFETY: the validated job represents the previous daemon's supervision domain.
                        check(unsafe { TerminateJobObject(job.as_raw_handle(), 1) })?;
                        let deadline = Instant::now() + Duration::from_secs(5);
                        while active(&job)? != 0 {
                            if Instant::now() >= deadline {
                                return Err(io::Error::other(
                                    "cannot confirm that the previous job is empty",
                                ));
                            }
                            thread::sleep(Duration::from_millis(25));
                        }
                    }
                }
                Err(e) if e.raw_os_error() == Some(ERROR_FILE_NOT_FOUND as i32) => {}
                Err(e) => return Err(e),
            }
        }
        let epoch = Uuid::new_v4();
        let name = job_name(epoch)?;
        let sd = user.attributes(false)?;
        // SAFETY: security attributes and name stay live during job creation.
        let raw = unsafe { CreateJobObjectW(&sd.attributes(), name.as_ptr()) };
        let status = io::Error::last_os_error();
        let job = owned(raw)?;
        if status.raw_os_error() == Some(ERROR_ALREADY_EXISTS as i32) {
            return Err(io::Error::other("supervision job already exists"));
        }
        let mut limits = JOBOBJECT_EXTENDED_LIMIT_INFORMATION::default();
        limits.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
        // SAFETY: limits is valid for the requested extended information class.
        check(unsafe {
            SetInformationJobObject(
                job.as_raw_handle(),
                JobObjectExtendedLimitInformation,
                (&raw const limits).cast(),
                size_of_val(&limits) as u32,
            )
        })?;
        write_record(
            &path,
            &Epoch {
                version: 1,
                job_epoch: epoch,
            },
        )?;
        // SAFETY: the new job and process are live. All subsequent children inherit the job.
        check(unsafe { AssignProcessToJobObject(job.as_raw_handle(), GetCurrentProcess()) })?;
        Ok(Self(Some(job)))
    }

    pub(crate) fn verify_shutdown(&self) -> io::Result<()> {
        if active(self.0.as_ref().expect("owned supervision job"))? != 1 {
            return Err(io::Error::other(
                "supervision job still contains child processes",
            ));
        }
        Ok(())
    }

    pub(crate) fn prune(&self) -> io::Result<()> {
        Ok(())
    }
}

impl Drop for Supervision {
    fn drop(&mut self) {
        // The daemon belongs to this job. The OS closes the final handle at process exit;
        // closing it here would terminate the daemon before its exit status is reported.
        if let Some(job) = self.0.take() {
            let _ = job.into_raw_handle();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::windows::named_pipe::ClientOptions;
    use windows_sys::Win32::System::Pipes::{GetNamedPipeInfo, PIPE_TYPE_MESSAGE};

    #[link(name = "ntdll")]
    extern "system" {
        fn NtQueryInformationFile(
            handle: HANDLE,
            status: *mut usize,
            info: *mut u32,
            len: u32,
            class: i32,
        ) -> i32;
    }

    fn assert_remote_clients_rejected(pipe: &LocalStream) {
        const FILE_PIPE_LOCAL_INFORMATION: i32 = 24;
        const FILE_PIPE_REJECT_REMOTE_CLIENTS: u32 = 2;
        let mut status = [0usize; 2]; // IO_STATUS_BLOCK
        let mut info = [0u32; 10]; // FILE_PIPE_LOCAL_INFORMATION
                                   // SAFETY: the handle is live and both buffers match the NT information class.
        let result = unsafe {
            NtQueryInformationFile(
                pipe.as_raw_handle(),
                status.as_mut_ptr(),
                info.as_mut_ptr(),
                size_of_val(&info) as u32,
                FILE_PIPE_LOCAL_INFORMATION,
            )
        };
        assert_eq!(result, 0, "query live named-pipe flags");
        assert_eq!(
            info[0], FILE_PIPE_REJECT_REMOTE_CLIENTS,
            "remote clients must be rejected on a byte pipe"
        );
    }

    #[test]
    fn windows_endpoint_identity_encoding_matches_vector() {
        let sid = [1, 1, 0, 0, 0, 0, 0, 5, 18, 0, 0, 0];
        let file = std::array::from_fn(|i| i as u8);
        assert_eq!(
            endpoint_hash(&sid, 0x0102030405060708, &file),
            "0136b4f1afbe5f3cb0cf7c6b89ea4524bfe6b90b029948b369dbd891a92fc6a8"
        );
    }

    #[tokio::test]
    async fn windows_first_and_replacement_pipe_instances_are_private_and_byte_oriented() {
        for prefix in ["ipabd-test", "ipabd-data-test"] {
            let name = format!(r"\\.\pipe\{prefix}-{}", Uuid::new_v4());
            let mut listener = Listener::bind(&name).await.unwrap();
            let user = User::current().unwrap();
            for _ in 0..2 {
                let client = ClientOptions::new().open(&name).unwrap();
                let server = listener.accept().await.unwrap();
                verify_owner_acl(server.as_raw_handle(), SE_FILE_OBJECT, &user, false).unwrap();
                let mut flags = 0;
                // SAFETY: the pipe is live and only flags is requested.
                check(unsafe {
                    GetNamedPipeInfo(
                        server.as_raw_handle(),
                        &mut flags,
                        null_mut(),
                        null_mut(),
                        null_mut(),
                    )
                })
                .unwrap();
                assert_eq!(flags & PIPE_TYPE_MESSAGE, 0);
                assert_remote_clients_rejected(&server);
                drop((client, server));
            }
        }
    }
}
