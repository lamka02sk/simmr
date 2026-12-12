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
    /// The binary's path cannot be put into a unit safely.
    #[error("the binary's path {0:?} cannot be used in a unit")]
    BadExePath(String),
}

/// Writes both units into `dir`, pointing `ExecStart` at this binary.
///
/// # Errors
///
/// [`InstallError`] when the directory cannot be created, a unit cannot be written, or the
/// binary's path cannot be quoted safely.
pub fn install_units(dir: &Path) -> Result<(), InstallError> {
    let exe = std::env::current_exe().map_err(|_| InstallError::NoExe)?;
    let exe = exe
        .to_str()
        .ok_or_else(|| InstallError::BadExePath(exe.to_string_lossy().into_owned()))?;
    let exec = exec_start(exe)?;
    std::fs::create_dir_all(dir)?;
    std::fs::write(
        dir.join("simmrd.service"),
        SERVICE.replace("@SIMMRD@", &exec),
    )?;
    std::fs::write(dir.join("simmrd.socket"), SOCKET)?;
    Ok(())
}

/// Quotes a binary path for `ExecStart`, with systemd's `%` and string escaping.
///
/// # Errors
///
/// [`InstallError::BadExePath`] for a path with control characters or one that names a
/// deleted binary, which would restart the wrong file.
pub fn exec_start(path: &str) -> Result<String, InstallError> {
    if path.contains(['\n', '\r', '\0']) || path.ends_with(" (deleted)") {
        return Err(InstallError::BadExePath(path.to_owned()));
    }
    let quoted = path.replace('\\', "\\\\").replace('"', "\\\"");
    Ok(format!("\"{}\"", quoted.replace('%', "%%")))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_plain_path_is_quoted() {
        assert_eq!(
            exec_start("/usr/bin/simmrd").unwrap(),
            "\"/usr/bin/simmrd\""
        );
    }

    #[test]
    fn percent_and_quotes_are_escaped() {
        assert_eq!(
            exec_start("/home/me/100%/simmrd").unwrap(),
            "\"/home/me/100%%/simmrd\""
        );
        assert_eq!(
            exec_start("/home/me/a\"b/simmrd").unwrap(),
            "\"/home/me/a\\\"b/simmrd\""
        );
    }

    #[test]
    fn spaces_and_backslashes_are_quoted() {
        assert_eq!(
            exec_start("/home/me/my app/simmrd").unwrap(),
            "\"/home/me/my app/simmrd\""
        );
        assert_eq!(
            exec_start("/home/me/a\\b/simmrd").unwrap(),
            "\"/home/me/a\\\\b/simmrd\""
        );
    }

    #[test]
    fn a_deleted_or_multiline_path_is_refused() {
        assert!(matches!(
            exec_start("/usr/bin/simmrd (deleted)"),
            Err(InstallError::BadExePath(_))
        ));
        assert!(matches!(
            exec_start("/usr/bin/simm\nrd"),
            Err(InstallError::BadExePath(_))
        ));
    }
}
