#![allow(unsafe_code)]

use super::Pipes;
use crate::{StdioConfig, StreamMode};
use ipab_core_types::ExitReason;
use std::{
    collections::BTreeMap,
    ffi::{OsStr, OsString},
    future::Future,
    io, mem,
    os::windows::{
        ffi::OsStrExt,
        io::{AsRawHandle, FromRawHandle, OwnedHandle},
    },
    path::Path,
    pin::Pin,
    ptr::{null, null_mut},
    task::{Context, Poll, Waker},
};
use tokio::net::windows::named_pipe::{NamedPipeServer, ServerOptions};
use windows_sys::Win32::{
    Foundation::{
        ERROR_NOT_FOUND, GENERIC_READ, GENERIC_WRITE, HANDLE, INVALID_HANDLE_VALUE, WAIT_FAILED,
        WAIT_OBJECT_0, WAIT_TIMEOUT,
    },
    Security::{
        Cryptography::{BCryptGenRandom, BCRYPT_USE_SYSTEM_PREFERRED_RNG},
        SECURITY_ATTRIBUTES,
    },
    Storage::FileSystem::{CreateFileW, FILE_ATTRIBUTE_NORMAL, OPEN_EXISTING},
    System::{JobObjects::*, Threading::*, IO::CancelIoEx},
};

pub(crate) type Input = NamedPipeServer;

pub(crate) fn flush_input(input: Pin<&mut Input>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
    loop {
        std::task::ready!(input.poll_write_ready(cx))?;
        // Mio allows one overlapped write. A zero-byte probe is accepted only after
        // the prior write has completed, and WouldBlock resets stale readiness.
        match input.try_write(&[]) {
            Ok(_) => return Poll::Ready(Ok(())),
            Err(err) if err.kind() == io::ErrorKind::WouldBlock => continue,
            Err(err) => return Poll::Ready(Err(err)),
        }
    }
}

pub(crate) fn revoke_input(pipe: &Input) {
    // SAFETY: the handle is still owned by Tokio, which retains overlapped buffers
    // until completion even when this endpoint is dropped immediately afterwards.
    if unsafe { CancelIoEx(pipe.as_raw_handle(), null()) } == 0 {
        let error = io::Error::last_os_error();
        if error.raw_os_error() != Some(ERROR_NOT_FOUND as i32) {
            eprintln!("ipab-core-instance: cancel stdin writes: {error}");
        }
    }
}

fn owned(raw: HANDLE) -> io::Result<OwnedHandle> {
    if raw.is_null() || raw == INVALID_HANDLE_VALUE {
        Err(io::Error::last_os_error())
    } else {
        // SAFETY: each caller transfers a newly acquired, uniquely owned handle.
        Ok(unsafe { OwnedHandle::from_raw_handle(raw) })
    }
}

fn checked(success: i32) -> io::Result<()> {
    if success == 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(())
    }
}

fn wide(text: &OsStr) -> io::Result<Vec<u16>> {
    let mut value: Vec<_> = text.encode_wide().collect();
    if value.contains(&0) {
        return Err(io::Error::new(io::ErrorKind::InvalidInput, "embedded NUL"));
    }
    value.push(0);
    Ok(value)
}

fn quote(line: &mut Vec<u16>, arg: impl IntoIterator<Item = u16>) {
    line.push(b'"'.into());
    let mut slashes = 0;
    for ch in arg {
        match ch {
            92 => slashes += 1,
            _ => {
                line.extend(std::iter::repeat_n(
                    92,
                    if ch == 34 { 2 * slashes + 1 } else { slashes },
                ));
                slashes = 0;
                line.push(ch);
            }
        }
    }
    line.extend(std::iter::repeat_n(92, 2 * slashes));
    line.push(b'"'.into());
}

fn child_port(
    name: &str,
    mode: StreamMode,
    input: bool,
) -> io::Result<(OwnedHandle, Option<NamedPipeServer>)> {
    let attributes = SECURITY_ATTRIBUTES {
        nLength: mem::size_of::<SECURITY_ATTRIBUTES>() as u32,
        lpSecurityDescriptor: null_mut(),
        bInheritHandle: 1,
    };
    let (target, pipe) = if mode == StreamMode::Piped {
        let pipe = ServerOptions::new()
            .access_inbound(!input)
            .access_outbound(input)
            .reject_remote_clients(true)
            .first_pipe_instance(true)
            .max_instances(1)
            .create(name)?;
        (name, Some(pipe))
    } else {
        ("NUL", None)
    };
    let path = wide(OsStr::new(target))?;
    // SAFETY: the path is terminated; attributes are valid. Only this synchronous child end is inheritable.
    let child = owned(unsafe {
        CreateFileW(
            path.as_ptr(),
            if input { GENERIC_READ } else { GENERIC_WRITE },
            0,
            &attributes,
            OPEN_EXISTING,
            FILE_ATTRIBUTE_NORMAL,
            null_mut(),
        )
    })?;
    if let Some(pipe) = &pipe {
        // The only peer was opened synchronously above. Complete Mio's readiness
        // handoff before any child code begins to use the pair.
        match std::pin::pin!(pipe.connect()).poll(&mut Context::from_waker(Waker::noop())) {
            Poll::Ready(result) => result?,
            Poll::Pending => {
                return Err(io::Error::other(
                    "stdio pipe peer did not connect synchronously",
                ))
            }
        }
    }
    Ok((child, pipe))
}

struct Attributes {
    storage: Vec<usize>,
}

impl Attributes {
    fn new(handles: &[HANDLE; 3]) -> io::Result<Self> {
        let mut bytes = 0;
        // SAFETY: the null list requests its size; bytes is a writable out-parameter.
        unsafe { InitializeProcThreadAttributeList(null_mut(), 1, 0, &mut bytes) };
        if bytes == 0 {
            return Err(io::Error::last_os_error());
        }
        let mut storage = vec![0; bytes.div_ceil(mem::size_of::<usize>())];
        // SAFETY: storage has pointer alignment and at least the requested number of bytes.
        checked(unsafe {
            InitializeProcThreadAttributeList(storage.as_mut_ptr().cast(), 1, 0, &mut bytes)
        })?;
        let mut list = Self { storage };
        // SAFETY: the list is initialized and handles outlives its use by CreateProcessW.
        checked(unsafe {
            UpdateProcThreadAttribute(
                list.ptr(),
                0,
                PROC_THREAD_ATTRIBUTE_HANDLE_LIST as usize,
                handles.as_ptr().cast(),
                mem::size_of_val(handles),
                null_mut(),
                null(),
            )
        })?;
        Ok(list)
    }

    fn ptr(&mut self) -> LPPROC_THREAD_ATTRIBUTE_LIST {
        self.storage.as_mut_ptr().cast()
    }
}

impl Drop for Attributes {
    fn drop(&mut self) {
        // SAFETY: only successfully initialized lists reach Drop, and storage remains live.
        unsafe { DeleteProcThreadAttributeList(self.ptr()) };
    }
}

pub(super) fn spawn(
    program: &Path,
    args: &[String],
    env: BTreeMap<OsString, OsString>,
    cwd: &Path,
    stdio: StdioConfig,
) -> io::Result<(ManagedTree, Pipes)> {
    spawn_with(program, args, env, cwd, stdio, |_, _| Ok(()))
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Step {
    Create,
    Assign,
    Resume,
}

fn spawn_with(
    program: &Path,
    args: &[String],
    env: BTreeMap<OsString, OsString>,
    cwd: &Path,
    stdio: StdioConfig,
    check: impl Fn(Step, Option<&OwnedHandle>) -> io::Result<()>,
) -> io::Result<(ManagedTree, Pipes)> {
    let app = wide(program.as_os_str())?;
    let cwd = wide(cwd.as_os_str())?;
    let mut command = Vec::new();
    quote(&mut command, app[..app.len() - 1].iter().copied());
    for arg in args {
        command.push(b' '.into());
        quote(&mut command, arg.encode_utf16());
    }
    command.push(0);
    let mut environment = Vec::new();
    for (key, value) in env {
        environment.extend(key.encode_wide());
        environment.push(b'='.into());
        environment.extend(wide(&value)?);
    }
    if environment.is_empty() {
        environment.push(0);
    }
    environment.push(0);
    // SAFETY: default job security, unnamed job, handle transferred to RAII.
    let job = owned(unsafe { CreateJobObjectW(null(), null()) })?;
    let mut limits = JOBOBJECT_EXTENDED_LIMIT_INFORMATION::default();
    limits.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
    // SAFETY: limits points to a live record of the specified information class and size.
    checked(unsafe {
        SetInformationJobObject(
            job.as_raw_handle(),
            JobObjectExtendedLimitInformation,
            (&limits as *const JOBOBJECT_EXTENDED_LIMIT_INFORMATION).cast(),
            mem::size_of_val(&limits) as u32,
        )
    })?;
    let mut nonce = [0; 16];
    // SAFETY: nonce is writable for exactly 16 bytes; the system RNG needs no algorithm handle.
    let status = unsafe {
        BCryptGenRandom(
            null_mut(),
            nonce.as_mut_ptr(),
            16,
            BCRYPT_USE_SYSTEM_PREFERRED_RNG,
        )
    };
    if status < 0 {
        return Err(io::Error::other(format!(
            "stdio pipe RNG failed: {status:#x}"
        )));
    }
    let name = format!(r"\\.\pipe\ipab-stdio-{:032x}", u128::from_ne_bytes(nonce));
    let (ci, stdin) = child_port(&format!("{name}-i"), stdio.stdin, true)?;
    let (co, stdout) = child_port(&format!("{name}-o"), stdio.stdout, false)?;
    let (ce, stderr) = child_port(&format!("{name}-e"), stdio.stderr, false)?;
    let handles = [ci.as_raw_handle(), co.as_raw_handle(), ce.as_raw_handle()];
    let mut attrs = Attributes::new(&handles)?;
    let mut startup = STARTUPINFOEXW::default();
    startup.StartupInfo.cb = mem::size_of_val(&startup) as u32;
    startup.StartupInfo.dwFlags = STARTF_USESTDHANDLES;
    startup.StartupInfo.hStdInput = handles[0];
    startup.StartupInfo.hStdOutput = handles[1];
    startup.StartupInfo.hStdError = handles[2];
    startup.lpAttributeList = attrs.ptr();
    let mut child = PROCESS_INFORMATION::default();
    check(Step::Create, None)?;
    // SAFETY: all strings and the Unicode environment are terminated, the command is mutable,
    // and the extended startup info and inherited handles live through the call.
    checked(unsafe {
        CreateProcessW(
            app.as_ptr(),
            command.as_mut_ptr(),
            null(),
            null(),
            1,
            EXTENDED_STARTUPINFO_PRESENT
                | CREATE_SUSPENDED
                | CREATE_UNICODE_ENVIRONMENT
                | CREATE_NO_WINDOW,
            environment.as_ptr().cast(),
            cwd.as_ptr(),
            &startup.StartupInfo,
            &mut child,
        )
    })?;
    // CreateProcessW success provides both valid handles.
    let process = owned(child.hProcess).expect("created process handle");
    let thread = owned(child.hThread).expect("created primary thread handle");
    drop((ci, co, ce));
    let mut suspended = Suspended {
        process: Some(process),
        job: Some(job),
        assigned: false,
    };
    check(Step::Assign, suspended.process.as_ref())?;
    // SAFETY: both handles are owned and the primary thread is still suspended.
    checked(unsafe {
        AssignProcessToJobObject(
            suspended
                .job
                .as_ref()
                .expect("uncommitted job")
                .as_raw_handle(),
            suspended.handle(),
        )
    })?;
    suspended.assigned = true;
    check(Step::Resume, suspended.process.as_ref())?;
    // SAFETY: thread is an owned handle for the newly created, job-contained primary thread.
    if unsafe { ResumeThread(thread.as_raw_handle()) } == u32::MAX {
        return Err(io::Error::last_os_error());
    }
    let process = suspended
        .process
        .take()
        .expect("still suspended until committed");
    Ok((
        ManagedTree {
            process,
            job: suspended.job.take().expect("committed job"),
            killed: false,
        },
        Pipes {
            stdin,
            stdout: stdout.map(|p| Box::new(p) as _),
            stderr: stderr.map(|p| Box::new(p) as _),
        },
    ))
}

struct Suspended {
    process: Option<OwnedHandle>,
    job: Option<OwnedHandle>,
    assigned: bool,
}

impl Suspended {
    fn handle(&self) -> HANDLE {
        self.process
            .as_ref()
            .expect("uncommitted child")
            .as_raw_handle()
    }
}

impl Drop for Suspended {
    fn drop(&mut self) {
        if let Some(process) = &self.process {
            // SAFETY: the guard owns both handles; on this path the primary thread never ran.
            unsafe {
                let killed = if self.assigned {
                    let job = self.job.take().expect("uncommitted job");
                    let result = TerminateJobObject(job.as_raw_handle(), 1);
                    drop(job);
                    result
                } else {
                    TerminateProcess(process.as_raw_handle(), 1)
                };
                if killed == 0 && TerminateProcess(process.as_raw_handle(), 1) == 0 {
                    eprintln!(
                        "ipab-core-instance: suspended process rollback: {}",
                        io::Error::last_os_error()
                    );
                }
                if WaitForSingleObject(process.as_raw_handle(), INFINITE) == WAIT_FAILED {
                    eprintln!(
                        "ipab-core-instance: suspended process reap: {}",
                        io::Error::last_os_error()
                    );
                }
            }
        }
    }
}

pub(crate) struct ManagedTree {
    process: OwnedHandle,
    job: OwnedHandle,
    killed: bool,
}

impl ManagedTree {
    #[cfg(test)]
    pub(crate) fn kill_requested(&self) -> bool {
        self.killed
    }

    pub(crate) fn exited(&self) -> io::Result<bool> {
        // SAFETY: the process handle remains owned and the wait is nonblocking.
        match unsafe { WaitForSingleObject(self.process.as_raw_handle(), 0) } {
            WAIT_OBJECT_0 => Ok(true),
            WAIT_TIMEOUT => Ok(false),
            _ => Err(io::Error::last_os_error()),
        }
    }

    pub(crate) fn stop(&self) -> io::Result<()> {
        Ok(()) // No OS-level graceful signal is promised on Windows.
    }

    pub(crate) fn kill(&mut self) -> io::Result<()> {
        if !self.killed {
            // SAFETY: the job handle is valid and contains only this instance's tree.
            checked(unsafe { TerminateJobObject(self.job.as_raw_handle(), 1) })?;
            self.killed = true;
        }
        Ok(())
    }

    pub(crate) fn reap(&mut self) -> io::Result<Option<ExitReason>> {
        let mut info = JOBOBJECT_BASIC_ACCOUNTING_INFORMATION::default();
        // SAFETY: info is writable for the size and class supplied and job is live.
        checked(unsafe {
            QueryInformationJobObject(
                self.job.as_raw_handle(),
                JobObjectBasicAccountingInformation,
                (&mut info as *mut JOBOBJECT_BASIC_ACCOUNTING_INFORMATION).cast(),
                mem::size_of_val(&info) as u32,
                null_mut(),
            )
        })?;
        if info.ActiveProcesses != 0 || !self.exited()? {
            return Ok(None);
        }
        let mut code = 0;
        // SAFETY: process is a live handle and code is a writable DWORD.
        checked(unsafe { GetExitCodeProcess(self.process.as_raw_handle(), &mut code) })?;
        Ok(Some(ExitReason::Code(code as i32)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::StreamMode::Null;
    use std::cell::RefCell;

    #[tokio::test]
    async fn suspended_spawn_failure_reaps_the_process() {
        for step in [Step::Create, Step::Assign, Step::Resume] {
            let witness = RefCell::new(None);
            let result = spawn_with(
                &std::env::current_exe().unwrap(),
                &[],
                BTreeMap::new(),
                &std::env::temp_dir(),
                StdioConfig {
                    stdin: Null,
                    stdout: Null,
                    stderr: Null,
                },
                |at, process| {
                    if at != step {
                        return Ok(());
                    }
                    witness.replace(process.map(|process| process.try_clone().unwrap()));
                    Err(io::Error::other("injected launch failure"))
                },
            );
            assert!(matches!(result, Err(e) if e.to_string() == "injected launch failure"));
            if step == Step::Create {
                assert!(witness.into_inner().is_none());
            } else {
                let process = witness.into_inner().expect("witness to suspended child");
                // SAFETY: the duplicated process handle is owned by this test.
                assert_eq!(
                    unsafe { WaitForSingleObject(process.as_raw_handle(), 0) },
                    WAIT_OBJECT_0
                );
            }
        }
    }
}
