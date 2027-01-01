#![allow(unsafe_code)]

use super::*;
use std::{mem, os::windows::ffi::OsStrExt, ptr::null_mut};
use windows_sys::Win32::{
    Foundation::LocalFree,
    Security::{
        Authorization::ConvertStringSecurityDescriptorToSecurityDescriptorW, SetFileSecurityW,
        DACL_SECURITY_INFORMATION, PROTECTED_DACL_SECURITY_INFORMATION, PSECURITY_DESCRIPTOR,
        SECURITY_ATTRIBUTES,
    },
    Storage::FileSystem::CreateDirectoryW,
};

struct Security(PSECURITY_DESCRIPTOR);

impl Security {
    fn new(sddl: &str) -> io::Result<Self> {
        let sddl: Vec<_> = sddl.encode_utf16().chain([0]).collect();
        let mut descriptor = null_mut();
        // SAFETY: sddl is terminated and the descriptor out-parameter is writable.
        if unsafe {
            ConvertStringSecurityDescriptorToSecurityDescriptorW(
                sddl.as_ptr(),
                1,
                &mut descriptor,
                null_mut(),
            )
        } == 0
        {
            return Err(io::Error::last_os_error());
        }
        Ok(Self(descriptor))
    }
}

impl Drop for Security {
    fn drop(&mut self) {
        // SAFETY: the conversion allocated the descriptor with LocalAlloc and transferred ownership.
        unsafe { LocalFree(self.0) };
    }
}

pub(super) fn create_workspace(path: &Path) -> io::Result<()> {
    let descriptor = Security::new("D:P(A;OICI;FA;;;OW)(A;OICI;FA;;;SY)")?;
    let attrs = SECURITY_ATTRIBUTES {
        nLength: mem::size_of::<SECURITY_ATTRIBUTES>() as u32,
        lpSecurityDescriptor: descriptor.0,
        bInheritHandle: 0,
    };
    let path: Vec<_> = path.as_os_str().encode_wide().chain([0]).collect();
    // SAFETY: path is terminated and attrs borrows a live descriptor for this call.
    if unsafe { CreateDirectoryW(path.as_ptr(), &attrs) } == 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(())
    }
}

pub(super) fn directory(path: &Path, seal: bool) -> io::Result<()> {
    // Deny write-data, append, write-EA, delete-child, write-attributes and delete,
    // but not traversal or the owner's ability to restore permissions.
    let sddl = if seal {
        "D:P(D;;0x10156;;;WD)(A;;FA;;;OW)(A;;FA;;;SY)"
    } else {
        "D:P(A;;FA;;;OW)(A;;FA;;;SY)"
    };
    let descriptor = Security::new(sddl)?;
    let path: Vec<_> = path.as_os_str().encode_wide().chain([0]).collect();
    // SAFETY: descriptor is live and initialized, and SetFileSecurityW borrows it only for the call.
    if unsafe {
        SetFileSecurityW(
            path.as_ptr(),
            DACL_SECURITY_INFORMATION | PROTECTED_DACL_SECURITY_INFORMATION,
            descriptor.0,
        )
    } == 0
    {
        Err(io::Error::last_os_error())
    } else {
        Ok(())
    }
}

pub(super) fn file(path: &Path, file: &File) -> io::Result<()> {
    let mut permissions = file.metadata()?.permissions();
    permissions.set_readonly(true);
    file.set_permissions(permissions)?;
    directory(path, true)
}

#[allow(clippy::permissions_set_readonly_false)]
pub(super) fn unseal_file(path: &Path, mut permissions: fs::Permissions) -> io::Result<()> {
    directory(path, false)?;
    // On Windows this clears the attribute without granting rights in the DACL.
    permissions.set_readonly(false);
    fs::set_permissions(path, permissions)
}
