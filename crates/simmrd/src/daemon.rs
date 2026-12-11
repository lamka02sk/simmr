//! `simmrd serve`: paths, the single instance, the store, the socket, signals and the
//! lifecycle around the server.

use std::fs::{File, OpenOptions, Permissions};
use std::io;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::sync::Arc;

use simmr_store::Store;
use tokio::net::{UnixListener, UnixStream};
use tracing::{info, warn};

use crate::cli::ServeOptions;
use crate::error::DaemonError;
use crate::identity;
use crate::logging;
use crate::notify;
use crate::paths::{self, Paths};
use crate::server::Identity;
use crate::server::{HeadlessRouter, Limits, Server};
use crate::shutdown::{self, Shutdown};
use crate::source::StoreSource;

/// Runs the daemon until it is told to stop.
///
/// # Errors
///
/// [`DaemonError`] when a path, the store, the socket or a signal handler cannot be set up.
pub async fn serve(
    options: ServeOptions,
    socket: Option<std::path::PathBuf>,
) -> Result<(), DaemonError> {
    let paths = Paths::resolve(socket, options.data_dir)?;
    paths.prepare()?;
    logging::init(&paths.log_dir).map_err(|_| DaemonError::Logging(paths.log_dir.clone()))?;

    let Some(instance) = SingleInstance::acquire(&paths.lock)? else {
        info!("another simmrd is already running; exiting");
        return Ok(());
    };
    // The lock lives as long as this value.
    let _instance = instance;

    // Under socket activation systemd already listens on the socket, so it is live by
    // design and must not be checked or removed.
    let activated = listenfd::ListenFd::from_env()
        .take_unix_listener(3)
        .ok()
        .flatten();
    if activated.is_none() {
        clear_stale_socket(&paths.socket).await?;
    }

    let store = Store::open(&paths.database())?;
    let reader = store.reader()?;
    let identity = Identity {
        daemon: identity::load_or_create_daemon_id(&paths.daemon_id())?,
        host_name: identity::host_name(),
        app_version: identity::app_version().to_owned(),
        build: identity::build_id(),
    };

    let (listener, own_socket) = bind_listener(&paths.socket, activated)?;
    info!(socket = %paths.socket.display(), "simmrd listening");

    let shutdown = Shutdown::new();
    install_signals(&shutdown)?;
    spawn_watchdog(&shutdown);

    let server = Server::new(
        listener,
        Arc::new(StoreSource::new(reader)),
        Arc::new(HeadlessRouter),
        identity,
        Limits::default(),
    );
    notify::ready();
    let result = server.run(shutdown).await;
    notify::stopping();
    if own_socket {
        let _ = std::fs::remove_file(&paths.socket);
    }
    drop(store);
    info!("simmrd stopped");
    result.map_err(DaemonError::Io)
}

/// Takes the single-instance lock, or reports that another daemon holds it.
///
/// The lock is an `flock` on `simmrd.lock`, released by the kernel when the process ends, so
/// a crash never leaves it behind.
#[derive(Debug)]
pub struct SingleInstance {
    _file: File,
}

impl SingleInstance {
    /// Takes the lock, or returns `None` when another daemon holds it.
    ///
    /// # Errors
    ///
    /// The file system's error when the lock file cannot be opened or locked.
    pub fn acquire(path: &Path) -> Result<Option<Self>, DaemonError> {
        let file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(path)?;
        std::fs::set_permissions(path, Permissions::from_mode(0o600))?;
        match file.try_lock() {
            Ok(()) => Ok(Some(Self { _file: file })),
            Err(std::fs::TryLockError::WouldBlock) => Ok(None),
            Err(std::fs::TryLockError::Error(err)) => Err(err.into()),
        }
    }
}

/// Removes a socket left by a daemon that died, and refuses one a live process owns.
async fn clear_stale_socket(path: &Path) -> Result<(), DaemonError> {
    if !path.exists() {
        return Ok(());
    }
    match UnixStream::connect(path).await {
        Ok(_) => Err(DaemonError::SocketInUse(path.to_path_buf())),
        Err(err)
            if err.kind() == io::ErrorKind::ConnectionRefused
                || err.kind() == io::ErrorKind::NotFound =>
        {
            warn!(socket = %path.display(), "removing a stale socket");
            std::fs::remove_file(path).map_err(|source| DaemonError::Path {
                path: path.to_path_buf(),
                source,
            })
        }
        Err(err) => Err(DaemonError::Io(err)),
    }
}

/// Uses the socket systemd passed when socket activation is on, otherwise binds
/// `socket` itself. The flag says whether this process owns (and should remove) the file.
fn bind_listener(
    socket: &Path,
    activated: Option<std::os::unix::net::UnixListener>,
) -> Result<(UnixListener, bool), DaemonError> {
    if let Some(listener) = activated {
        listener.set_nonblocking(true)?;
        let listener = UnixListener::from_std(listener).map_err(|source| DaemonError::Listen {
            path: socket.to_path_buf(),
            source,
        })?;
        return Ok((listener, false));
    }
    let listener = UnixListener::bind(socket).map_err(|source| DaemonError::Listen {
        path: socket.to_path_buf(),
        source,
    })?;
    paths::secure_socket(socket)?;
    Ok((listener, true))
}

/// Stops the daemon on `SIGTERM` and `SIGINT`.
fn install_signals(shutdown: &Shutdown) -> Result<(), DaemonError> {
    use tokio::signal::unix::{SignalKind, signal};
    let mut terminate = signal(SignalKind::terminate())?;
    let mut interrupt = signal(SignalKind::interrupt())?;
    let shutdown = shutdown.clone();
    tokio::spawn(async move {
        tokio::select! {
            _ = terminate.recv() => {}
            _ = interrupt.recv() => {}
        }
        info!("signal received, shutting down");
        shutdown.trigger();
    });
    Ok(())
}

/// Pings systemd's watchdog while it is enabled.
fn spawn_watchdog(shutdown: &Shutdown) {
    let Some(interval) = notify::watchdog_interval() else {
        return;
    };
    let mut ticker = tokio::time::interval(interval);
    let mut stop = shutdown.subscribe();
    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = ticker.tick() => notify::watchdog(),
                _ = shutdown::wait(&mut stop) => break,
            }
        }
    });
}
