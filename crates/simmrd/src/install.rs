//! The systemd user units, written wherever the caller asks and never into the daemon's
//! own configuration.

use std::path::Path;

/// The service unit, with `@SIMMRD@` standing for the binary's path.
pub const SERVICE: &str = include_str!("../../../dist/systemd/simmrd.service");
/// The socket unit.
pub const SOCKET: &str = include_str!("../../../dist/systemd/simmrd.socket");

/// Why the units could not be written.
#[derive(Debug, thiserror::Error)]
pub enum InstallError {
    /// The directory or a unit file could not be written.
    #[error("cannot write the systemd units")]
    Io(#[from] std::io::Error),
    /// The running binary's path is unknown.
    #[error("cannot find the path of the running binary")]
    NoExe,
}

/// Writes both units into `dir`, pointing `ExecStart` at this binary.
///
/// # Errors
///
/// [`InstallError`] when the directory cannot be created or a unit cannot be written.
pub fn install_units(dir: &Path) -> Result<(), InstallError> {
    let exe = std::env::current_exe().map_err(|_| InstallError::NoExe)?;
    std::fs::create_dir_all(dir)?;
    std::fs::write(
        dir.join("simmrd.service"),
        SERVICE.replace("@SIMMRD@", &exe.to_string_lossy()),
    )?;
    std::fs::write(dir.join("simmrd.socket"), SOCKET)?;
    Ok(())
}
