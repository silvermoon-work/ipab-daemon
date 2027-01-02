#![allow(unsafe_code)]

use super::Pipes;
use crate::{StdioConfig, StreamMode};
use ipab_core_types::ExitReason;
use std::{
    collections::BTreeMap,
    ffi::OsString,
    io,
    mem::MaybeUninit,
    os::unix::process::ExitStatusExt,
    path::Path,
    pin::Pin,
    process::Stdio,
    task::{Context, Poll},
};
use tokio::{
    io::AsyncWrite,
    process::{Child, Command},
};

pub(crate) type Input = tokio::process::ChildStdin;

pub(crate) fn revoke_input(_: &Input) {}

pub(crate) fn flush_input(input: Pin<&mut Input>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
    input.poll_flush(cx)
}

pub(super) fn spawn(
    program: &Path,
    args: &[String],
    env: BTreeMap<OsString, OsString>,
    cwd: &Path,
    stdio: StdioConfig,
) -> io::Result<(ManagedTree, Pipes)> {
    let stream = |mode| match mode {
        StreamMode::Piped => Stdio::piped(),
        StreamMode::Null => Stdio::null(),
    };
    let mut child = Command::new(program)
        .args(args)
        .env_clear()
        .envs(env)
        .current_dir(cwd)
        .stdin(stream(stdio.stdin))
        .stdout(stream(stdio.stdout))
        .stderr(stream(stdio.stderr))
        .process_group(0)
        .kill_on_drop(true)
        .spawn()?;
    let pipes = Pipes {
        stdin: child.stdin.take(),
        stdout: child.stdout.take().map(|p| Box::new(p) as _),
        stderr: child.stderr.take().map(|p| Box::new(p) as _),
    };
    let pgid = child.id().expect("unreaped child has a PID") as libc::pid_t;
    Ok((
        ManagedTree {
            child,
            pgid,
            killed: false,
        },
        pipes,
    ))
}

pub(crate) struct ManagedTree {
    child: Child,
    pgid: libc::pid_t,
    killed: bool,
}

impl ManagedTree {
    #[cfg(test)]
    pub(crate) fn kill_requested(&self) -> bool {
        self.killed
    }

    pub(crate) fn exited(&self) -> io::Result<bool> {
        let mut info = MaybeUninit::<libc::siginfo_t>::zeroed();
        loop {
            // SAFETY: info is writable; WNOWAIT keeps the leader PID reserved until group kill.
            if unsafe {
                libc::waitid(
                    libc::P_PID,
                    self.pgid as _,
                    info.as_mut_ptr(),
                    libc::WEXITED | libc::WNOHANG | libc::WNOWAIT,
                )
            } == 0
            {
                // SAFETY: waitid initialized the result or left the zeroed no-event record.
                return Ok(unsafe { info.assume_init().si_pid() } != 0);
            }
            let error = io::Error::last_os_error();
            if error.kind() != io::ErrorKind::Interrupted {
                return Err(error);
            }
        }
    }

    fn signal(&self, sig: libc::c_int) -> io::Result<()> {
        // SAFETY: pgid is the positive PID of our leader, which we have not reaped.
        if unsafe { libc::killpg(self.pgid, sig) } == 0 {
            return Ok(());
        }
        let error = io::Error::last_os_error();
        if error.raw_os_error() == Some(libc::ESRCH)
            || (cfg!(target_os = "macos")
                && error.raw_os_error() == Some(libc::EPERM)
                && !crate::unix_process::group_has_live_members(self.pgid)?)
        {
            Ok(())
        } else {
            Err(error)
        }
    }

    pub(crate) fn stop(&self) -> io::Result<()> {
        self.signal(libc::SIGTERM)
    }

    pub(crate) fn kill(&mut self) -> io::Result<()> {
        if !self.killed {
            self.signal(libc::SIGKILL)?;
            self.killed = true;
        }
        Ok(())
    }

    pub(crate) fn reap(&mut self) -> io::Result<Option<ExitReason>> {
        debug_assert!(self.killed);
        if !self.exited()? || crate::unix_process::group_has_live_members(self.pgid)? {
            return Ok(None);
        }
        Ok(self.child.try_wait()?.map(|status| match status.code() {
            Some(code) => ExitReason::Code(code),
            None => ExitReason::Terminated {
                signal: status.signal(),
            },
        }))
    }
}

impl Drop for ManagedTree {
    fn drop(&mut self) {
        if let Err(error) = self.kill() {
            eprintln!("ipab-core-instance: process group cleanup: {error}");
        }
    }
}
