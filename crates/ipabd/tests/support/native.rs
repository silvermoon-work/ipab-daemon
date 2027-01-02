#![allow(unsafe_code)]

use std::{io, path::Path};
use tokio::process::Command;

#[cfg(unix)]
pub fn prepare_console() {}

#[cfg(unix)]
pub fn new_group(_: &mut Command) {}

#[cfg(unix)]
pub fn shutdown(pid: u32) {
    // SAFETY: PID belongs to the still-running child of this test.
    assert_eq!(unsafe { libc::kill(pid as i32, libc::SIGTERM) }, 0);
}

#[cfg(unix)]
pub fn is_live(pid: u32) -> bool {
    ipab_core_instance::unix_process::inspect(pid as i32)
        .unwrap()
        .is_some_and(|p| p.is_live())
}

#[cfg(unix)]
pub struct Witness(Vec<(i32, u64)>);

#[cfg(unix)]
impl Witness {
    pub fn new(pids: &[u32]) -> Self {
        Self(
            pids.iter()
                .map(|&pid| {
                    let pid = pid as i32;
                    (
                        pid,
                        ipab_core_instance::unix_process::inspect(pid)
                            .unwrap()
                            .unwrap()
                            .start,
                    )
                })
                .collect(),
        )
    }

    pub fn kill(&self, pid: u32) {
        let pid = pid as i32;
        if let Some(p) = ipab_core_instance::unix_process::inspect(pid).unwrap() {
            if p.is_live() && self.0.contains(&(pid, p.start)) {
                // SAFETY: the PID still identifies this test's previously observed child.
                unsafe { libc::kill(pid, libc::SIGKILL) };
            }
        }
    }
}

#[cfg(unix)]
impl Drop for Witness {
    fn drop(&mut self) {
        for &(pid, _) in &self.0 {
            self.kill(pid as u32);
        }
    }
}

#[cfg(unix)]
pub fn link_dir(target: &Path, link: &Path) -> io::Result<()> {
    std::os::unix::fs::symlink(target, link)
}

#[cfg(all(windows, feature = "test-checkpoints"))]
use windows_sys::Win32::System::JobObjects::*;
#[cfg(windows)]
use windows_sys::Win32::{
    Foundation::*,
    Storage::FileSystem::SYNCHRONIZE,
    System::{Console::*, Threading::*},
};

#[cfg(windows)]
pub fn prepare_console() {
    static CONSOLE: std::sync::OnceLock<()> = std::sync::OnceLock::new();
    CONSOLE.get_or_init(|| {
        // SAFETY: process-wide console setup occurs exactly once, before any daemon is spawned.
        unsafe {
            if GetConsoleCP() == 0 {
                assert_ne!(AllocConsole(), 0, "{}", io::Error::last_os_error());
            }
        }
    });
}

#[cfg(windows)]
pub fn new_group(command: &mut Command) {
    command.creation_flags(CREATE_NEW_PROCESS_GROUP);
}

#[cfg(windows)]
pub fn shutdown(pid: u32) {
    // SAFETY: CTRL_BREAK is restricted to the newly created test daemon process group.
    assert_ne!(
        unsafe { GenerateConsoleCtrlEvent(CTRL_BREAK_EVENT, pid) },
        0,
        "{}",
        io::Error::last_os_error()
    );
}

#[cfg(windows)]
pub fn is_live(pid: u32) -> bool {
    // SAFETY: the handle is a non-inheritable process synchronization handle.
    unsafe {
        let handle = OpenProcess(SYNCHRONIZE, 0, pid);
        if handle.is_null() {
            let error = io::Error::last_os_error();
            assert_eq!(error.raw_os_error(), Some(ERROR_INVALID_PARAMETER as i32));
            return false;
        }
        let state = WaitForSingleObject(handle, 0);
        CloseHandle(handle);
        match state {
            WAIT_OBJECT_0 => false,
            WAIT_TIMEOUT => true,
            _ => panic!("process state unavailable"),
        }
    }
}

#[cfg(windows)]
pub fn link_dir(target: &Path, link: &Path) -> io::Result<()> {
    // Junction creation does not require Developer Mode or symlink privilege.
    let normal = |p: &Path| p.to_str().unwrap().trim_start_matches(r"\\?\").to_owned();
    let status = std::process::Command::new("cmd.exe")
        .args(["/d", "/c", "mklink", "/J"])
        .arg(normal(link))
        .arg(normal(target))
        .stdout(std::process::Stdio::null())
        .status()?;
    if !status.success() {
        return Err(io::Error::other("junction creation failed"));
    }
    Ok(())
}

#[cfg(all(windows, feature = "test-checkpoints"))]
pub struct JobWitness(std::os::windows::io::OwnedHandle);

#[cfg(all(windows, feature = "test-checkpoints"))]
impl JobWitness {
    pub fn open(state: &Path, control: &str) -> Self {
        use std::os::windows::io::FromRawHandle;
        let epoch = std::fs::read(state.join("supervision").join("epoch.json")).unwrap();
        let epoch: serde_json::Value = serde_json::from_slice(&epoch).unwrap();
        let hash = control.rsplit_once('-').unwrap().1;
        let name: Vec<_> = format!(
            r"Global\ipabd-{hash}-{}",
            epoch["job_epoch"].as_str().unwrap()
        )
        .encode_utf16()
        .chain([0])
        .collect();
        const JOB_OBJECT_QUERY: u32 = 4;
        // SAFETY: name is terminated; query rights do not allow changes to the domain.
        let handle = unsafe { OpenJobObjectW(JOB_OBJECT_QUERY, 0, name.as_ptr()) };
        assert!(!handle.is_null(), "cannot observe old supervision job");
        // SAFETY: the handle is newly owned.
        Self(unsafe { std::os::windows::io::OwnedHandle::from_raw_handle(handle) })
    }

    pub fn active(&self) -> u32 {
        use std::os::windows::io::AsRawHandle;
        let mut info = JOBOBJECT_BASIC_ACCOUNTING_INFORMATION::default();
        // SAFETY: info has the exact size and layout of the requested information class.
        assert_ne!(
            unsafe {
                QueryInformationJobObject(
                    self.0.as_raw_handle(),
                    JobObjectBasicAccountingInformation,
                    (&raw mut info).cast(),
                    std::mem::size_of_val(&info) as u32,
                    std::ptr::null_mut(),
                )
            },
            0
        );
        info.ActiveProcesses
    }
}
