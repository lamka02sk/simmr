//! `simmrd serve`: paths, the single instance, the store, the socket, signals and the
//! lifecycle around the server.

use std::fs::{File, OpenOptions, Permissions};
use std::io;
use std::os::unix::fs::{FileTypeExt, PermissionsExt};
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
use crate::reaper::ChildReaper;
use crate::server::Identity;
use crate::server::{HeadlessRouter, Limits, Server};
use crate::shutdown::{self, Shutdown};
use crate::source::StoreSource;

/// Takes the socket systemd passed, if any. It must run before the tokio runtime is built:
/// `ListenFd::from_env` removes `LISTEN_*` from the environment, which edition 2024 only
/// allows in a single-threaded process.
#[must_use]
pub fn take_activation(fd: &mut listenfd::ListenFd) -> Option<std::os::unix::net::UnixListener> {
    // The argument is an index into the passed descriptors, and systemd passes the
    // listening socket as the first one.
    match fd.take_unix_listener(0) {
        Ok(listener) => listener,
        Err(err) => {
            if std::env::var_os("LISTEN_FDS").is_some() {
                warn!(error = %err, "socket activation was requested but the first descriptor is not a unix listener");
            }
            None
        }
    }
}

/// Runs the daemon until it is told to stop.
///
/// # Errors
///
/// [`DaemonError`] when a path, the store, the socket, a signal handler or a process setting
/// cannot be set up, and [`DaemonError::RestartRequested`] after a restart request.
pub async fn serve(
    options: ServeOptions,
    socket: Option<std::path::PathBuf>,
    activated: Option<std::os::unix::net::UnixListener>,
) -> Result<(), DaemonError> {
    let paths = Paths::resolve(socket, options.data_dir)?;
    paths.prepare()?;
    logging::init(&paths.log_dir)?;

    let Some(instance) = SingleInstance::acquire(&paths.lock)? else {
        info!("another simmrd is already running; exiting");
        return Ok(());
    };
    // The lock lives as long as this value.
    let _instance = instance;
    confine_process()?;

    // Under socket activation systemd already listens on the socket, so it is live by
    // design and must not be checked or removed.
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
    spawn_reaper(Arc::new(ChildReaper::new()), &shutdown)?;
    spawn_watchdog(&shutdown);
    // Tell systemd as soon as the stop starts, not after the drain.
    let mut stopping = shutdown.subscribe();
    tokio::spawn(async move {
        shutdown::wait(&mut stopping).await;
        notify::stopping();
    });

    let server = Server::new(
        listener,
        Arc::new(StoreSource::new(reader)),
        Arc::new(HeadlessRouter),
        identity,
        Limits::default(),
    );
    notify::ready();
    let result = server.run(shutdown.clone()).await;
    if own_socket {
        let _ = std::fs::remove_file(&paths.socket);
    }
    drop(store);
    info!("simmrd stopped");
    result.map_err(DaemonError::Io)?;
    if shutdown.restart_requested() {
        // A failure is what makes systemd's Restart=on-failure start it again.
        return Err(DaemonError::RestartRequested);
    }
    Ok(())
}

/// Sets the process up the way the design asks: not dumpable, so no core dumps and no other
/// process of this user can read its memory through `/proc`, and a child subreaper, so
/// orphaned agent descendants reparent to the daemon instead of init and stay inside the
/// tree the role check walks.
fn confine_process() -> Result<(), DaemonError> {
    rustix::process::set_dumpable_behavior(rustix::process::DumpableBehavior::NotDumpable)
        .map_err(|errno| {
            DaemonError::Process(io::Error::from_raw_os_error(errno.raw_os_error()))
        })?;
    // The kernel only looks at whether the argument is zero, so any real pid enables it;
    // rustix models that argument as an optional pid, where `None` would mean zero.
    rustix::process::set_child_subreaper(Some(rustix::process::getpid())).map_err(|errno| {
        DaemonError::Process(io::Error::from_raw_os_error(errno.raw_os_error()))
    })?;
    Ok(())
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
    let metadata = match std::fs::symlink_metadata(path) {
        Ok(metadata) => metadata,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(err) => return Err(DaemonError::Io(err)),
    };
    // Never unlink something that is not a socket, whatever its name.
    if !metadata.file_type().is_socket() {
        return Err(DaemonError::SocketInUse(path.to_path_buf()));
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

/// Reaps orphaned descendants whenever a child changes state.
///
/// The engine registers the pids it spawns through [`ChildReaper::track`]; everything else
/// that reparents to the daemon (because it is a subreaper) is reaped here.
fn spawn_reaper(reaper: Arc<ChildReaper>, shutdown: &Shutdown) -> Result<(), DaemonError> {
    use tokio::signal::unix::{SignalKind, signal};
    let mut child = signal(SignalKind::child())?;
    let mut stop = shutdown.subscribe();
    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = child.recv() => {
                    let reaped = reaper.reap();
                    if reaped > 0 {
                        tracing::debug!(reaped, "reaped orphaned descendants");
                    }
                }
                _ = shutdown::wait(&mut stop) => break,
            }
        }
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_empty_descriptor_set_has_no_activated_socket() {
        assert!(take_activation(&mut listenfd::ListenFd::empty()).is_none());
    }
}
