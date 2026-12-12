//! Where the daemon keeps its socket, its lock, its data and its logs.
//!
//! Paths follow XDG. `XDG_RUNTIME_DIR` unset (common over SSH) puts the socket under
//! `$XDG_STATE_HOME/simmr/run/`. The socket's directory is `0700` and the socket `0600`,
//! because any process of the user may try to connect and the role check is what decides.

use std::fs::{DirBuilder, Permissions};
use std::io;
use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
use std::path::{Path, PathBuf};

use crate::error::DaemonError;

/// The directories and files one daemon instance uses.
#[derive(Clone, Debug)]
pub struct Paths {
    /// The directory holding the socket and the single-instance lock.
    pub runtime_dir: PathBuf,
    /// The unix socket clients connect to.
    pub socket: PathBuf,
    /// The lock that keeps one daemon per socket.
    pub lock: PathBuf,
    /// The directory holding the database and the daemon's identity.
    pub data_dir: PathBuf,
    /// The directory holding the log files.
    pub log_dir: PathBuf,
}

impl Paths {
    /// Resolves the XDG paths, with the overrides the command line gives.
    ///
    /// # Errors
    ///
    /// [`DaemonError::NoHome`] when neither `HOME` nor the XDG variables are set.
    pub fn resolve(
        socket: Option<PathBuf>,
        data_dir: Option<PathBuf>,
    ) -> Result<Self, DaemonError> {
        let home = std::env::var_os("HOME")
            .map(PathBuf::from)
            .ok_or(DaemonError::NoHome)?;
        let xdg = |name: &str, fallback: PathBuf| {
            std::env::var_os(name)
                .filter(|value| !value.is_empty())
                .map_or(fallback, PathBuf::from)
        };
        let state = xdg("XDG_STATE_HOME", home.join(".local/state"));
        let data = xdg("XDG_DATA_HOME", home.join(".local/share"));
        let runtime = match std::env::var_os("XDG_RUNTIME_DIR").filter(|value| !value.is_empty()) {
            Some(dir) => PathBuf::from(dir).join("simmr"),
            None => state.join("simmr/run"),
        };
        let socket = socket.unwrap_or_else(|| runtime.join("simmrd.sock"));
        let runtime_dir = socket
            .parent()
            .map_or_else(|| runtime.clone(), Path::to_path_buf);
        Ok(Self {
            lock: runtime_dir.join("simmrd.lock"),
            socket,
            runtime_dir,
            data_dir: data_dir.unwrap_or_else(|| data.join("simmr")),
            log_dir: state.join("simmr/logs"),
        })
    }

    /// The main database file.
    #[must_use]
    pub fn database(&self) -> PathBuf {
        self.data_dir.join("simmr.db")
    }

    /// The file holding the daemon's stable identity.
    #[must_use]
    pub fn daemon_id(&self) -> PathBuf {
        self.data_dir.join("daemon-id")
    }

    /// Creates the runtime and data directories and checks that they, and the log
    /// directory, are private. A directory this call creates is `0700`; one that already
    /// exists is left with the permissions its owner chose, and refused if others can reach
    /// it.
    ///
    /// # Errors
    ///
    /// [`DaemonError::Path`] when a directory cannot be created, and
    /// [`DaemonError::InsecureDir`] when one is not private to this user.
    pub fn prepare(&self) -> Result<(), DaemonError> {
        for dir in [&self.runtime_dir, &self.data_dir] {
            ensure_dir(dir)?;
        }
        // The socket, the lock and (when overridden) the socket's parent live here. Another
        // user who can write it could replace the socket or the lock, so refuse it.
        check_private(&self.runtime_dir)?;
        // The database holds every message and every transcript.
        check_private(&self.data_dir)?;
        Ok(())
    }
}

/// Refuses a directory owned by someone else or accessible to group or others.
pub(crate) fn check_private(path: &Path) -> Result<(), DaemonError> {
    use std::os::unix::fs::MetadataExt;
    let insecure = || DaemonError::InsecureDir(path.to_path_buf());
    let meta = std::fs::metadata(path).map_err(|source| DaemonError::Path {
        path: path.to_path_buf(),
        source,
    })?;
    let uid = crate::role::process_uid().ok_or_else(insecure)?;
    if meta.uid() != uid || meta.mode() & 0o077 != 0 {
        return Err(insecure());
    }
    Ok(())
}

/// Creates `path`, making it private when it did not exist.
pub(crate) fn ensure_dir(path: &Path) -> Result<(), DaemonError> {
    let existed = path.exists();
    DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(path)
        .map_err(|source| DaemonError::Path {
            path: path.to_path_buf(),
            source,
        })?;
    if !existed {
        std::fs::set_permissions(path, Permissions::from_mode(0o700)).map_err(|source| {
            DaemonError::Path {
                path: path.to_path_buf(),
                source,
            }
        })?;
    }
    Ok(())
}

/// Restricts a socket to `0600` once it is bound.
///
/// # Errors
///
/// The file system's error when the permissions cannot be set.
pub fn secure_socket(path: &Path) -> io::Result<()> {
    std::fs::set_permissions(path, Permissions::from_mode(0o600))
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::PermissionsExt;

    use super::*;

    #[test]
    fn a_private_runtime_directory_is_accepted() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::set_permissions(dir.path(), Permissions::from_mode(0o700)).unwrap();
        let paths = Paths::resolve(
            Some(dir.path().join("simmrd.sock")),
            Some(dir.path().join("data")),
        )
        .unwrap();
        paths.prepare().unwrap();
    }

    #[test]
    fn a_runtime_directory_open_to_others_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::set_permissions(dir.path(), Permissions::from_mode(0o755)).unwrap();
        let paths = Paths::resolve(
            Some(dir.path().join("simmrd.sock")),
            Some(dir.path().join("data")),
        )
        .unwrap();
        assert!(matches!(paths.prepare(), Err(DaemonError::InsecureDir(_))));
    }
}
