//! Native identities used to confirm that a managed process group is empty.
#![allow(unsafe_code)]

use std::io;

pub struct ProcessIdentity {
    pub group: i32,
    pub start: u64,
    zombie: bool,
}

impl ProcessIdentity {
    pub fn is_live(&self) -> bool {
        !self.zombie
    }
}

#[cfg(target_os = "linux")]
pub fn boot_identity() -> io::Result<String> {
    let boot = std::fs::read_to_string("/proc/sys/kernel/random/boot_id")?;
    let boot = boot.trim();
    if boot.is_empty() {
        return Err(io::Error::other("missing kernel boot ID"));
    }
    Ok(boot.to_owned())
}

#[cfg(target_os = "macos")]
pub fn boot_identity() -> io::Result<String> {
    let mut buf = [0u8; 64];
    let mut size = buf.len();
    // SAFETY: name is NUL-terminated; buf and size describe a live output buffer.
    if unsafe {
        libc::sysctlbyname(
            c"kern.bootsessionuuid".as_ptr(),
            buf.as_mut_ptr().cast(),
            &mut size,
            std::ptr::null_mut(),
            0,
        )
    } != 0
    {
        return Err(io::Error::last_os_error());
    }
    let id = std::ffi::CStr::from_bytes_until_nul(&buf[..size])
        .ok()
        .and_then(|id| id.to_str().ok())
        .filter(|id| !id.is_empty())
        .ok_or_else(|| io::Error::other("missing kernel boot session ID"))?;
    Ok(id.to_owned())
}

#[cfg(target_os = "linux")]
pub fn inspect(pid: i32) -> io::Result<Option<ProcessIdentity>> {
    let stat = match std::fs::read(format!("/proc/{pid}/stat")) {
        Ok(stat) => stat,
        Err(e) if e.kind() == io::ErrorKind::NotFound || e.raw_os_error() == Some(libc::ESRCH) => {
            return Ok(None)
        }
        Err(e) => return Err(e),
    };
    let invalid = || io::Error::other("invalid process stat");
    // The comm field can contain spaces, parentheses and non-UTF-8 bytes.
    let close = stat.iter().rposition(|&b| b == b')').ok_or_else(invalid)?;
    let mut fields = std::str::from_utf8(&stat[close + 1..])
        .map_err(io::Error::other)?
        .split_ascii_whitespace();
    let state = fields.next().ok_or_else(invalid)?;
    let group = fields
        .nth(1)
        .ok_or_else(invalid)?
        .parse()
        .map_err(io::Error::other)?;
    let start = fields
        .nth(16)
        .ok_or_else(invalid)?
        .parse()
        .map_err(io::Error::other)?;
    Ok(Some(ProcessIdentity {
        group,
        start,
        zombie: matches!(state, "Z" | "X"),
    }))
}

#[cfg(target_os = "macos")]
pub fn inspect(pid: i32) -> io::Result<Option<ProcessIdentity>> {
    let mut record = std::mem::MaybeUninit::<libc::proc_bsdinfo>::uninit();
    let size = std::mem::size_of::<libc::proc_bsdinfo>() as i32;
    // SAFETY: record is an aligned writable buffer of the documented size.
    let read = unsafe {
        libc::proc_pidinfo(
            pid,
            libc::PROC_PIDTBSDINFO,
            0,
            record.as_mut_ptr().cast(),
            size,
        )
    };
    if read != size {
        let e = io::Error::last_os_error();
        if read == 0 && e.raw_os_error() == Some(libc::ESRCH) {
            return Ok(None);
        }
        return Err(io::Error::other(format!("cannot inspect process: {e}")));
    }
    // SAFETY: the kernel wrote an entire BSD process info record.
    let p = unsafe { record.assume_init() };
    Ok(Some(ProcessIdentity {
        group: p.pbi_pgid as i32,
        start: p.pbi_start_tvsec * 1_000_000 + p.pbi_start_tvusec,
        zombie: p.pbi_status == libc::SZOMB,
    }))
}

pub fn group_has_live_members(group: i32) -> io::Result<bool> {
    if group <= 1 {
        return Err(io::Error::other("invalid process group"));
    }
    if inspect(group)?.is_some_and(|p| p.group == group && !p.zombie) {
        return Ok(true);
    }
    // SAFETY: signal 0 checks for existence without delivering a signal.
    if unsafe { libc::killpg(group, 0) } != 0 {
        let e = io::Error::last_os_error();
        if e.raw_os_error() == Some(libc::ESRCH) {
            return Ok(false);
        }
        // XNU skips zombies when signaling a group and reports EPERM if no member
        // accepted the signal. Enumerate the group before distinguishing that case
        // from a live member for which the caller lacks permission.
        if !cfg!(target_os = "macos") || e.raw_os_error() != Some(libc::EPERM) {
            return Err(e);
        }
    }
    scan_group(group)
}

#[cfg(target_os = "linux")]
fn scan_group(group: i32) -> io::Result<bool> {
    for entry in std::fs::read_dir("/proc")? {
        let entry = entry?;
        if let Some(pid) = entry.file_name().to_str().and_then(|s| s.parse().ok()) {
            if inspect(pid)?.is_some_and(|p| p.group == group && !p.zombie) {
                return Ok(true);
            }
        }
    }
    Ok(false)
}

#[cfg(target_os = "macos")]
fn scan_group(group: i32) -> io::Result<bool> {
    const PROC_PGRP_ONLY: u32 = 2;
    for capacity in [64, 1024, 16_384, 262_144] {
        let mut pids = vec![0i32; capacity];
        let bytes = std::mem::size_of_val(pids.as_slice()) as i32;
        // SAFETY: pids is an aligned buffer with exactly bytes writable bytes.
        let written = unsafe {
            *libc::__error() = 0;
            libc::proc_listpids(
                PROC_PGRP_ONLY,
                group as u32,
                pids.as_mut_ptr().cast(),
                bytes,
            )
        };
        let status = io::Error::last_os_error();
        if written < 0 || (written == 0 && status.raw_os_error() != Some(0)) {
            return Err(status);
        }
        if written % 4 != 0 {
            return Err(io::Error::other("invalid process group list"));
        }
        if written >= bytes {
            continue;
        }
        for &pid in &pids[..written as usize / 4] {
            if pid > 0 && inspect(pid)?.is_some_and(|p| p.group == group && !p.zombie) {
                return Ok(true);
            }
        }
        return Ok(false);
    }
    Err(io::Error::other("process group enumeration did not fit"))
}
