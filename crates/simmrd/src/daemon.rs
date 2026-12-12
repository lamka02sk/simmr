//! `simmrd serve`: paths, the single instance, the store, the socket, signals and the
//! lifecycle around the server.

use std::fs::{File, OpenOptions, Permissions};
use std::io;
use std::os::unix::fs::{FileTypeExt, PermissionsExt};
use std::path::Path;
use std::sync::Arc;

use simmr_driver::{EnvVars, HostEnv};
use simmr_driver_claude::{ClaudeDriver, POLICY};
use simmr_engine::{
    AgentSetup, Clock, Engine, EngineConfig, EngineError, EngineParts, NoHooks, SpecHooks,
    SystemClock,
};
use simmr_store::Store;
use tokio::net::{UnixListener, UnixStream};
use tracing::{info, warn};

use crate::cli::ServeOptions;
use crate::engine::{EngineRouter, SourceSink};
use crate::error::DaemonError;
use crate::identity;
use crate::logging;
use crate::notify;
use crate::paths::{self, Paths};
use crate::reaper::ChildReaper;
use crate::server::Identity;
use crate::server::{Limits, Server};
use crate::shutdown::{self, Shutdown};
use crate::source::StoreSource;

/// What socket activation handed to the daemon.
#[derive(Debug, Default)]
pub struct Activation {
    /// The listening socket systemd passed, if any.
    pub listener: Option<std::os::unix::net::UnixListener>,
    /// Why an announced socket could not be taken. It is logged once logging is up, so the
    /// daemon does not silently fall back to binding its own socket.
    pub error: Option<io::Error>,
}

/// Takes the socket systemd passed, if any. It must run before the tokio runtime is built:
/// `ListenFd::from_env` removes `LISTEN_*` from the environment, which edition 2024 only
/// allows in a single-threaded process.
///
/// `requested` says whether `LISTEN_FDS` was set before `from_env` removed it, so a failure
/// to take the socket can be reported instead of looking like a plain non-activated start.
#[must_use]
pub fn take_activation(fd: &mut listenfd::ListenFd, requested: bool) -> Activation {
    // The argument is an index into the passed descriptors, and systemd passes the
    // listening socket as the first one.
    match fd.take_unix_listener(0) {
        Ok(Some(listener)) => Activation {
            listener: Some(listener),
            error: None,
        },
        Ok(None) if requested => Activation {
            listener: None,
            error: Some(io::Error::other("no listening socket was passed")),
        },
        Ok(None) => Activation::default(),
        Err(err) if requested => Activation {
            listener: None,
            error: Some(err),
        },
        Err(_) => Activation::default(),
    }
}

/// Builds the agents a daemon runs. Tests replace it to inject a fake agent; the daemon
/// builds the real drivers with it.
pub type AgentFactory = Arc<dyn Fn() -> Vec<AgentSetup> + Send + Sync>;

/// The agents a daemon runs by default: Claude Code, with this process's environment as
/// the login environment (minus the daemon's own systemd variables).
#[must_use]
pub fn default_agents() -> Vec<AgentSetup> {
    let mut vars: EnvVars = std::env::vars_os().collect();
    vars.retain_names(|name| {
        let name = name.to_string_lossy();
        !(name == "NOTIFY_SOCKET" || name.starts_with("WATCHDOG_") || name.starts_with("LISTEN_"))
    });
    let binary = std::env::var_os("PATH")
        .and_then(|path| {
            std::env::split_paths(&path)
                .map(|dir| dir.join("claude"))
                .find(|candidate| candidate.is_file())
        })
        .unwrap_or_else(|| std::path::PathBuf::from("claude"));
    vec![AgentSetup {
        driver: Arc::new(ClaudeDriver::new()),
        env: HostEnv { binary, vars },
        policy: POLICY,
    }]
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
    activation: Activation,
) -> Result<(), DaemonError> {
    serve_with(options, socket, activation, Arc::new(default_agents)).await
}

/// Runs the daemon with the agents `agents` builds: what [`serve`] does, for tests that
/// inject a fake agent.
///
/// # Errors
///
/// As [`serve`].
pub async fn serve_with(
    options: ServeOptions,
    socket: Option<std::path::PathBuf>,
    activation: Activation,
    agents: AgentFactory,
) -> Result<(), DaemonError> {
    let paths = Paths::resolve(socket, options.data_dir)?;
    paths.prepare()?;
    logging::init(&paths.log_dir)?;
    if let Some(err) = &activation.error {
        warn!(error = %err, "socket activation was announced but no unix listener was taken");
    }

    let Some(instance) = SingleInstance::acquire(&paths.lock)? else {
        info!("another simmrd is already running; exiting");
        return Ok(());
    };
    // The lock lives as long as this value.
    let _instance = instance;
    confine_process()?;

    // Under socket activation systemd already listens on the socket, so it is live by
    // design and must not be checked or removed.
    if activation.listener.is_none() {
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

    let (listener, own_socket) = bind_listener(&paths.socket, activation.listener)?;
    info!(socket = %paths.socket.display(), "simmrd listening");

    let shutdown = Shutdown::new();
    install_signals(&shutdown)?;
    // The engine gets its own handle to register the children it spawns.
    let reaper = Arc::new(ChildReaper::new());
    crate::reaper::watch(Arc::clone(&reaper), shutdown.subscribe())?;
    spawn_watchdog(&shutdown);
    // Tell systemd as soon as the stop starts, not after the drain.
    let mut stopping = shutdown.subscribe();
    tokio::spawn(async move {
        shutdown::wait(&mut stopping).await;
        notify::stopping();
    });

    let chats_root = paths.data_dir.join("chats");
    paths::ensure_dir(&chats_root)?;
    let sink = Arc::new(SourceSink::pending());
    let (engine, handle) = Engine::new(EngineParts {
        store,
        agents: agents(),
        sink: sink.clone(),
        config: EngineConfig::new(identity.host_name.clone(), chats_root),
        hooks: Arc::new(NoHooks) as Arc<dyn SpecHooks>,
        clock: Arc::new(SystemClock) as Arc<dyn Clock>,
    });
    let source = Arc::new(StoreSource::with_live(reader, handle.live().clone()));
    sink.connect(Arc::clone(&source));
    let mut engine_task = tokio::spawn(engine.run());
    if let Err(err) = handle.ready().await {
        let joined = engine_task.await;
        if own_socket {
            let _ = std::fs::remove_file(&paths.socket);
        }
        return Err(engine_ended(joined, err));
    }
    let server = Server::new(
        listener,
        source,
        Arc::new(EngineRouter::new(handle.clone())),
        identity,
        Limits::default(),
    )
    .with_reaper(reaper);
    notify::ready();
    let mut engine_joined = None;
    let result = tokio::select! {
        biased;
        result = server.run(shutdown.clone()) => result.map_err(DaemonError::Io),
        joined = &mut engine_task => {
            // The engine ended before the daemon was told to stop: a crash.
            engine_joined = Some(joined);
            Ok(())
        }
    };
    let engine_outcome = match engine_joined {
        Some(joined) => joined
            .map_err(|_| EngineError::Stopped)
            .and_then(|joined| joined),
        None => {
            let _ = handle.shutdown().await;
            engine_task
                .await
                .map_err(|_| EngineError::Stopped)
                .and_then(|joined| joined)
        }
    };
    if own_socket {
        let _ = std::fs::remove_file(&paths.socket);
    }
    match engine_outcome {
        Ok(store) => drop(store),
        Err(err) => return Err(DaemonError::Engine(err)),
    }
    info!("simmrd stopped");
    result?;
    if shutdown.restart_requested() {
        // A failure is what makes systemd's Restart=on-failure start it again.
        return Err(DaemonError::RestartRequested);
    }
    Ok(())
}

/// The daemon error of an engine task that ended: its own error when it has one.
fn engine_ended(
    joined: Result<Result<Store, EngineError>, tokio::task::JoinError>,
    fallback: EngineError,
) -> DaemonError {
    match joined {
        Ok(Err(err)) => DaemonError::Engine(err),
        Ok(Ok(_)) | Err(_) => DaemonError::Engine(fallback),
    }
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
    use std::process::Command;

    use super::*;

    #[test]
    fn an_empty_descriptor_set_has_no_activated_socket() {
        let activation = take_activation(&mut listenfd::ListenFd::empty(), false);
        assert!(activation.listener.is_none());
        assert!(activation.error.is_none());
    }

    #[test]
    fn an_announced_socket_that_is_missing_is_reported() {
        let activation = take_activation(&mut listenfd::ListenFd::empty(), true);
        assert!(activation.listener.is_none());
        assert!(activation.error.is_some(), "the caller can log it");
    }

    /// Helper process: confines itself, then exits 42 only if both settings took.
    #[test]
    fn confine_helper() {
        if std::env::var_os("SIMMR_TEST_CONFINE").is_none() {
            return;
        }
        confine_process().expect("the process can be confined");
        let subreaper = rustix::process::child_subreaper().expect("readable");
        let dumpable = rustix::process::dumpable_behavior().expect("readable");
        let confined =
            subreaper.is_some() && dumpable == rustix::process::DumpableBehavior::NotDumpable;
        std::process::exit(if confined { 42 } else { 1 });
    }

    #[test]
    fn the_process_is_confined() {
        let status = Command::new(std::env::current_exe().expect("the test binary"))
            .args(["--exact", "daemon::tests::confine_helper", "--quiet"])
            .env("SIMMR_TEST_CONFINE", "1")
            .status()
            .expect("the helper runs");
        assert_eq!(
            status.code(),
            Some(42),
            "the helper is a non-dumpable subreaper"
        );
    }
}
