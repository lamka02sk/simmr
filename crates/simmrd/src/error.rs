//! The daemon's and the debug client's error types.

use std::path::PathBuf;

/// Something went wrong starting or running the daemon.
#[derive(Debug, thiserror::Error)]
pub enum DaemonError {
    /// Neither `HOME` nor the XDG variables say where the user's directories are.
    #[error("no home directory: set HOME or the XDG directories")]
    NoHome,
    /// A directory or file could not be prepared.
    #[error("cannot prepare {path}")]
    Path {
        /// What could not be created.
        path: PathBuf,
        /// The file system's error.
        #[source]
        source: std::io::Error,
    },
    /// The socket exists and a process is listening on it.
    #[error("the socket {0} belongs to a live process")]
    SocketInUse(PathBuf),
    /// The listening socket could not be set up.
    #[error("cannot listen on {path}")]
    Listen {
        /// The socket's path.
        path: PathBuf,
        /// The socket's error.
        #[source]
        source: std::io::Error,
    },
    /// The store could not be opened.
    #[error(transparent)]
    Store(#[from] simmr_store::StoreError),
    /// A file system or socket operation failed.
    #[error(transparent)]
    Io(#[from] std::io::Error),
    /// A directory the daemon writes to is readable by someone other than its owner.
    #[error("the directory {0} must be owned by this user and private to it")]
    InsecureDir(PathBuf),
    /// The process could not be confined.
    #[error("cannot confine the daemon process")]
    Process(#[source] std::io::Error),
    /// The chat engine failed or ended before the daemon was told to stop.
    #[error("the chat engine stopped")]
    Engine(#[source] simmr_engine::EngineError),
    /// A restart was asked for: exit with a failure so the service manager starts it again.
    #[error("restart requested")]
    RestartRequested,
}

/// Something went wrong in `ctl`.
#[derive(Debug, thiserror::Error)]
pub enum CtlError {
    /// The daemon's paths could not be resolved.
    #[error(transparent)]
    Daemon(#[from] DaemonError),
    /// The daemon could not be reached or the connection failed.
    #[error(transparent)]
    Io(#[from] std::io::Error),
    /// A frame could not be encoded or decoded.
    #[error(transparent)]
    Codec(#[from] simmr_proto::CodecError),
    /// The daemon does not speak this protocol.
    #[error(transparent)]
    Preamble(#[from] simmr_proto::PreambleError),
    /// The daemon refused the connection, usually because of a version or role mismatch.
    #[error("the daemon refused the connection: {0}")]
    Rejected(String),
    /// The daemon did not answer the way the protocol says.
    #[error("unexpected answer from the daemon: {0}")]
    Unexpected(String),
    /// A topic name on the command line could not be parsed.
    #[error(transparent)]
    Cli(#[from] crate::cli::CliError),
    /// The systemd units could not be written.
    #[error(transparent)]
    Install(#[from] crate::install::InstallError),
    /// Output could not be written as JSON.
    #[error(transparent)]
    Json(#[from] serde_json::Error),
}

/// Something went wrong in either half of the binary.
#[derive(Debug, thiserror::Error)]
pub enum RunError {
    /// The daemon failed.
    #[error(transparent)]
    Daemon(#[from] DaemonError),
    /// The debug client failed.
    #[error(transparent)]
    Ctl(#[from] CtlError),
}
