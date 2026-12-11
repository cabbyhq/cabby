//! What this process's effective user may do with a file.

use std::path::Path;

/// Whether this process's effective user has `access` to `path`. With the
/// real user the same, the check goes without `AT_EACCESS`, which some
/// container seccomp profiles refuse.
pub(crate) fn may_access(path: &Path, access: rustix::fs::Access) -> bool {
    use rustix::fs::{AtFlags, CWD, accessat};
    use rustix::process::{getegid, geteuid, getgid, getuid};
    let flags = if getuid() == geteuid() && getgid() == getegid() { AtFlags::empty() } else { AtFlags::EACCESS };
    accessat(CWD, path, access, flags).is_ok()
}
