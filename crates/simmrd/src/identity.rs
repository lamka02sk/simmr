//! The daemon's name, version and build identity, and the id that stays the same across
//! restarts.

use std::io::Read;
use std::path::Path;

use sha2::{Digest, Sha256};
use simmr_proto::{BuildId, DaemonId, Sha256Digest};

use crate::error::DaemonError;

/// The version of this binary.
#[must_use]
pub const fn app_version() -> &'static str {
    env!("CARGO_PKG_VERSION")
}

/// The name of the machine, for the handshake.
#[must_use]
pub fn host_name() -> String {
    std::fs::read_to_string("/proc/sys/kernel/hostname")
        .map(|name| name.trim().to_owned())
        .unwrap_or_else(|_| "localhost".to_owned())
}

/// This binary's build identity: the git commit it was built from, when the build knows it,
/// and the SHA-256 of the binary itself.
#[must_use]
pub fn build_id() -> BuildId {
    BuildId {
        git_sha: option_env!("GIT_SHA").unwrap_or("unknown").to_owned(),
        sha256: binary_digest(),
    }
}

/// The SHA-256 of the running binary, or zero when it cannot be read.
fn binary_digest() -> Sha256Digest {
    let mut hasher = Sha256::new();
    let Ok(path) = std::env::current_exe() else {
        return Sha256Digest::from_bytes([0; 32]);
    };
    let Ok(mut file) = std::fs::File::open(path) else {
        return Sha256Digest::from_bytes([0; 32]);
    };
    let mut buf = [0u8; 64 * 1024];
    loop {
        match file.read(&mut buf) {
            Ok(0) => break,
            Ok(read) => hasher.update(&buf[..read]),
            Err(_) => return Sha256Digest::from_bytes([0; 32]),
        }
    }
    Sha256Digest::from_bytes(hasher.finalize().into())
}

/// Reads the daemon's id, creating and saving one on the first start.
///
/// # Errors
///
/// [`DaemonError::Io`] when the file cannot be read or written.
pub fn load_or_create_daemon_id(path: &Path) -> Result<DaemonId, DaemonError> {
    use std::io::Write;
    use std::os::unix::fs::OpenOptionsExt;

    if let Ok(text) = std::fs::read_to_string(path)
        && let Ok(uuid) = uuid::Uuid::parse_str(text.trim())
    {
        return Ok(DaemonId::from_uuid(uuid));
    }
    let id = DaemonId::generate();
    // Created 0600 from the first byte, never world-readable even briefly.
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .open(path)?;
    file.write_all(id.as_uuid().to_string().as_bytes())?;
    Ok(id)
}
