//! Tells whether a data directory is on a shared network filesystem (NFS or SMB).
//!
//! `LOCK` does not protect such a directory: when a server loses its storage connection the
//! storage host may hand the lock to another server, and the first one goes on writing once
//! the connection is back. A block disk over the network (iSCSI, a managed disk) carries an
//! ordinary local filesystem and is not reported.

use std::path::Path;

/// The network filesystem `path` is on, or `None` for a local one and where it cannot be told
/// (a path that does not exist, macOS).
#[cfg(target_os = "linux")]
pub fn network_filesystem(path: &Path) -> Option<String> {
    use std::os::unix::fs::MetadataExt;

    let device = std::fs::metadata(path).ok()?.dev();
    let mounts = std::fs::read_to_string("/proc/self/mountinfo").ok()?;

    find_network_mount(&mounts, libc::major(device), libc::minor(device))
}

/// A mapped drive resolves to its `\\server\share` path too.
#[cfg(windows)]
pub fn network_filesystem(path: &Path) -> Option<String> {
    use std::path::{Component, Prefix};

    let resolved = std::fs::canonicalize(path).ok()?;
    let Some(Component::Prefix(prefix)) = resolved.components().next() else {
        return None;
    };

    matches!(prefix.kind(), Prefix::UNC(..) | Prefix::VerbatimUNC(..)).then(|| "smb".to_owned())
}

#[cfg(not(any(target_os = "linux", windows)))]
pub fn network_filesystem(_path: &Path) -> Option<String> {
    None
}

/// Looks up the mount of a device in the text of `/proc/self/mountinfo`. A line is
/// `id parent major:minor root mount-point options [optional fields] - type source options`.
#[cfg(target_os = "linux")]
fn find_network_mount(mounts: &str, major: u32, minor: u32) -> Option<String> {
    let device = format!("{major}:{minor}");

    mounts
        .lines()
        .filter(|line| line.split(' ').nth(2) == Some(device.as_str()))
        .filter_map(|line| line.split_once(" - ")?.1.split(' ').next())
        .find(|kind| matches!(*kind, "nfs" | "nfs4" | "cifs" | "smb3"))
        .map(str::to_owned)
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;

    const MOUNTS: &str = "\
28 1 254:0 / / rw,relatime shared:1 - ext4 /dev/vda rw
90 28 0:45 / /data/my\\040nfs rw,relatime shared:50 master:2 - nfs4 10.0.0.2:/export rw,vers=4.1
91 28 0:47 / /data/smb rw,relatime - cifs //10.0.0.2/smb rw,vers=3.1.1
92 28 8:0 / /data/iscsi rw,relatime shared:52 - ext4 /dev/sda rw
93 28 0:4 / /proc rw - proc proc rw
";

    #[test]
    fn nfs_and_smb_mounts_are_found_by_device() {
        assert_eq!(find_network_mount(MOUNTS, 0, 45).as_deref(), Some("nfs4"));
        assert_eq!(find_network_mount(MOUNTS, 0, 47).as_deref(), Some("cifs"));
    }

    #[test]
    fn local_and_block_disks_are_not_reported() {
        assert_eq!(find_network_mount(MOUNTS, 254, 0), None);
        assert_eq!(find_network_mount(MOUNTS, 8, 0), None);
        // `0:4` must not match `0:45` or `0:47`.
        assert_eq!(find_network_mount(MOUNTS, 0, 4), None);
        assert_eq!(find_network_mount(MOUNTS, 9, 9), None);
        assert_eq!(find_network_mount("not a mount line", 0, 45), None);
    }

    #[test]
    fn a_missing_path_is_not_reported() {
        assert_eq!(network_filesystem(Path::new("/no/such/directory")), None);
    }
}
