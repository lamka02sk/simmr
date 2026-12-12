//! `simmrd serve`: paths, the single instance, the store, the socket, signals and the
//! lifecycle around the server.

use std::ffi::{OsStr, OsString};
use std::fs::{File, OpenOptions, Permissions};
use std::io;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{FileTypeExt, PermissionsExt};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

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

/// Builds the agents a daemon runs, given the child reaper their processes register with.
/// Tests replace it to inject a fake agent; the daemon builds the real drivers with it.
pub type AgentFactory = Arc<dyn Fn(Arc<ChildReaper>) -> Vec<AgentSetup> + Send + Sync>;

/// Environment variables the daemon removes before it hands its environment to an agent:
/// the ones systemd sets for the daemon itself, which a child could use to pose as it, and
/// the daemon's own configuration, which belongs to the daemon and not to the agent or the
/// tools it runs.
pub const DAEMON_ENV_VARS: &[&str] = &[
    "NOTIFY_SOCKET",
    "INVOCATION_ID",
    "JOURNAL_STREAM",
    "SYSTEMD_EXEC_PID",
    "MANAGERPID",
    "MEMORY_PRESSURE_WATCH",
    "MEMORY_PRESSURE_WRITE",
    "CREDENTIALS_DIRECTORY",
    "RUNTIME_DIRECTORY",
    "STATE_DIRECTORY",
    "LOGS_DIRECTORY",
    "RUST_LOG",
];

/// Prefixes of the daemon's own variables and of the systemd watchdog and socket
/// activation settings, removed like [`DAEMON_ENV_VARS`].
pub const DAEMON_ENV_PREFIXES: &[&str] = &["WATCHDOG_", "LISTEN_", "SIMMR_"];

/// Removes the daemon's own variables from an agent's environment.
pub fn scrub_environment(vars: &mut EnvVars) {
    vars.retain_names(|name| {
        let name = name.to_string_lossy();
        !DAEMON_ENV_VARS.contains(&name.as_ref())
            && !DAEMON_ENV_PREFIXES
                .iter()
                .any(|prefix| name.starts_with(prefix))
    });
}

/// How long reading the login environment may take before the daemon gives up on it.
const LOGIN_ENV_TIMEOUT: Duration = Duration::from_secs(5);

/// The environment agents run in: the user's login environment, captured once per daemon
/// start from their login shell and scrubbed of the daemon's own variables. When the
/// capture fails, the daemon's own environment is used instead, with a warning that names
/// no values.
fn agent_environment() -> EnvVars {
    environment_for_agents(capture_login_environment())
}

/// Picks the environment agents get: the captured login environment when there is one,
/// otherwise the daemon's own, scrubbed either way.
fn environment_for_agents(captured: Option<EnvVars>) -> EnvVars {
    let mut vars = match captured {
        Some(vars) => vars,
        None => {
            warn!("could not read the login environment; agents run with the daemon's");
            std::env::vars_os().collect()
        }
    };
    scrub_environment(&mut vars);
    vars
}

/// Runs the user's login shell once and reads its environment.
///
/// The shell is `$SHELL` (or `/bin/sh`), started as a login shell (`-l`) so it reads the
/// same profile files a terminal does. It is not interactive: an interactive shell could
/// wait on a terminal or prompt, and only the profile is wanted. The output is
/// NUL-separated `NAME=VALUE` entries, read with [`LOGIN_ENV_TIMEOUT`] at most; a shell that
/// outlives it is killed. Nothing from the output is logged.
fn capture_login_environment() -> Option<EnvVars> {
    let shell: OsString = std::env::var_os("SHELL")
        .filter(|shell| !shell.is_empty())
        .unwrap_or_else(|| OsString::from("/bin/sh"));
    let mut child = std::process::Command::new(&shell)
        .args(["-l", "-c", "env -0"])
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null())
        .spawn()
        .ok()?;
    let mut stdout = child.stdout.take()?;
    let (ready, output) = std::sync::mpsc::channel();
    // A thread reads the pipe while this one watches the clock: a stuck shell must not
    // hold the daemon's start.
    std::thread::spawn(move || {
        let mut bytes = Vec::new();
        let mut buffer = [0u8; 8192];
        loop {
            match std::io::Read::read(&mut stdout, &mut buffer) {
                Ok(0) | Err(_) => break,
                Ok(n) => bytes.extend_from_slice(&buffer[..n]),
            }
        }
        let _ = ready.send(bytes);
    });
    let bytes = match output.recv_timeout(LOGIN_ENV_TIMEOUT) {
        Ok(bytes) => bytes,
        Err(_) => {
            let _ = child.kill();
            let _ = child.wait();
            return None;
        }
    };
    let _ = child.wait();
    if bytes.is_empty() {
        return None;
    }
    Some(parse_environment(&bytes))
}

/// Reads NUL-separated `NAME=VALUE` entries, skipping empty entries and those without a
/// non-empty name. A value may hold `=` and any other byte.
fn parse_environment(bytes: &[u8]) -> EnvVars {
    let mut vars = EnvVars::new();
    for entry in bytes.split(|byte| *byte == 0) {
        let Some(eq) = entry.iter().position(|byte| *byte == b'=') else {
            continue;
        };
        if eq == 0 {
            continue;
        }
        vars.set(
            OsStr::from_bytes(&entry[..eq]).to_os_string(),
            OsStr::from_bytes(&entry[eq + 1..]).to_os_string(),
        );
    }
    vars
}

/// The agents a daemon runs by default: Claude Code, in the user's login environment
/// (scrubbed of the daemon's own variables), so a binary installed only on the shell's
/// `PATH` such as `~/.local/bin/claude` is found.
#[must_use]
pub fn default_agents(reaper: Arc<ChildReaper>) -> Vec<AgentSetup> {
    let vars = agent_environment();
    let binary = vars
        .get("PATH")
        .and_then(|path| {
            std::env::split_paths(path)
                .map(|dir| dir.join("claude"))
                .find(|candidate| candidate.is_file())
        })
        .unwrap_or_else(|| std::path::PathBuf::from("claude"));
    let spawner = Arc::new(crate::reaper::ReaperSpawner::new(reaper));
    vec![AgentSetup {
        driver: Arc::new(ClaudeDriver::new().with_spawner(spawner)),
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
    serve_with(options, socket, activation, Arc::new(default_agents), None).await
}

/// Runs the daemon with the agents `agents` builds and the log directory `log_dir`:
/// what [`serve`] does, for tests that inject a fake agent and must not touch the user's
/// own directories.
///
/// # Errors
///
/// As [`serve`].
pub async fn serve_with(
    options: ServeOptions,
    socket: Option<std::path::PathBuf>,
    activation: Activation,
    agents: AgentFactory,
    log_dir: Option<std::path::PathBuf>,
) -> Result<(), DaemonError> {
    let mut paths = Paths::resolve(socket, options.data_dir)?;
    if let Some(log_dir) = log_dir {
        paths.log_dir = log_dir;
    }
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
    prepare_chats_root(&chats_root)?;
    let sink = Arc::new(SourceSink::pending());
    let (engine, handle) = Engine::new(EngineParts {
        store,
        agents: agents(Arc::clone(&reaper)),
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
    // Stopping the engine runs alongside the server's drain, not after it: the drain
    // waits for connections, the engine for interrupted turns, and both are bounded by
    // the service manager's stop timeout.
    let stopping = shutdown.subscribe();
    let stop_engine = async {
        let _ = handle.shutdown().await;
    };
    let server_run = stop_alongside(server.run(shutdown.clone()), stopping, stop_engine);
    tokio::pin!(server_run);
    let mut engine_joined = None;
    let result = tokio::select! {
        biased;
        result = &mut server_run => result.map_err(DaemonError::Io),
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
        None => finish_engine(&handle, engine_task).await,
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

/// Runs the server until it drains, stopping the engine as soon as the shutdown signal
/// fires: neither half waits for the other.
///
/// The drain waits for connections and the engine for interrupted turns, and the service
/// manager's stop timeout bounds both. When the drain finishes first, the engine's stop is
/// dropped mid-way, so the caller asks the engine again ([`finish_engine`]) and awaits its
/// task.
async fn stop_alongside<D, F>(
    drain: D,
    mut stopping: tokio::sync::watch::Receiver<bool>,
    stop_engine: F,
) -> D::Output
where
    D: std::future::Future,
    F: std::future::Future<Output = ()>,
{
    let stop = async {
        shutdown::wait(&mut stopping).await;
        stop_engine.await;
    };
    tokio::pin!(stop);
    tokio::pin!(drain);
    tokio::select! {
        biased;
        () = &mut stop => drain.await,
        output = &mut drain => output,
    }
}

/// Asks the engine to stop and waits for its task to hand the store back.
///
/// It asks even when the shutdown signal already started a stop: that stop is dropped when
/// the server's drain finishes first, possibly before its request reached the engine (the
/// input queue may be full). An engine that is already stopping answers the second request
/// while it stops, or drops it when it has stopped; either way its task returns.
async fn finish_engine(
    handle: &simmr_engine::EngineHandle,
    task: tokio::task::JoinHandle<Result<Store, EngineError>>,
) -> Result<Store, EngineError> {
    let _ = handle.shutdown().await;
    task.await
        .map_err(|_| EngineError::Stopped)
        .and_then(|joined| joined)
}

/// Creates the directory chats run in, refusing a symbolic link: a link planted there
/// would send every agent somewhere else.
fn prepare_chats_root(path: &Path) -> Result<(), DaemonError> {
    match std::fs::symlink_metadata(path) {
        Ok(meta) if meta.file_type().is_symlink() => {
            return Err(DaemonError::InsecureDir(path.to_path_buf()));
        }
        Ok(_) => return Ok(()),
        Err(err) if err.kind() == io::ErrorKind::NotFound => {}
        Err(err) => return Err(err.into()),
    }
    paths::ensure_dir(path)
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
    use std::time::Duration;

    use super::*;

    #[tokio::test]
    async fn the_engine_starts_stopping_while_the_server_drains() {
        let shutdown = Shutdown::new();
        let order = Arc::new(std::sync::Mutex::new(Vec::new()));
        let (release_drain, wait_drain) = tokio::sync::oneshot::channel::<()>();
        let (engine_stopped, wait_engine) = tokio::sync::oneshot::channel::<()>();
        let drain = {
            let order = Arc::clone(&order);
            async move {
                wait_drain.await.unwrap();
                order.lock().unwrap().push("drain");
            }
        };
        let stop = {
            let order = Arc::clone(&order);
            async move {
                order.lock().unwrap().push("engine");
                let _ = engine_stopped.send(());
            }
        };
        let running = tokio::spawn(stop_alongside(drain, shutdown.subscribe(), stop));
        shutdown.trigger();
        // The engine stops even though the drain has not finished.
        wait_engine.await.unwrap();
        assert_eq!(order.lock().unwrap().as_slice(), ["engine"]);
        let _ = release_drain.send(());
        running.await.unwrap();
        assert_eq!(order.lock().unwrap().as_slice(), ["engine", "drain"]);
    }

    #[tokio::test]
    async fn the_engine_stops_when_the_first_stop_was_dropped_before_it_was_queued() {
        use simmr_engine::{ChatCommand, INPUT_CAPACITY, NullSink, Origin, RenameChat};

        let dir = tempfile::tempdir().unwrap();
        let (engine, handle) = Engine::new(EngineParts {
            store: Store::open_in_memory().unwrap(),
            agents: Vec::new(),
            sink: Arc::new(NullSink),
            config: EngineConfig::new("laptop", dir.path().join("chats")),
            hooks: Arc::new(NoHooks),
            clock: Arc::new(SystemClock),
        });
        // A full input queue: a stop request has to wait for room.
        let mut queued = Vec::new();
        for n in 0..INPUT_CAPACITY {
            let rename = ChatCommand::Rename(RenameChat {
                command: simmr_proto::CommandId::generate(),
                chat: simmr_proto::ChatId::generate(),
                title: format!("chat {n}"),
            });
            queued.push(handle.submit(rename, Origin::Desktop).unwrap());
        }
        // The stop that the shutdown signal started, dropped while it waits, as when the
        // server's drain finishes first.
        let dropped = tokio::time::timeout(Duration::from_millis(50), handle.shutdown()).await;
        assert!(
            dropped.is_err(),
            "the first stop was still waiting for room"
        );

        let task = tokio::spawn(engine.run());
        let store = tokio::time::timeout(Duration::from_secs(5), finish_engine(&handle, task))
            .await
            .expect("the engine stops");
        assert!(store.is_ok(), "the engine hands its store back");
        drop(queued);
    }

    #[test]
    fn the_chats_root_is_a_real_directory() {
        let dir = tempfile::tempdir().unwrap();
        let real = dir.path().join("chats");
        prepare_chats_root(&real).unwrap();
        assert!(real.is_dir());

        let elsewhere = dir.path().join("elsewhere");
        std::fs::create_dir(&elsewhere).unwrap();
        let link = dir.path().join("linked");
        std::os::unix::fs::symlink(&elsewhere, &link).unwrap();
        assert!(matches!(
            prepare_chats_root(&link),
            Err(DaemonError::InsecureDir(_))
        ));
    }

    #[test]
    fn agents_do_not_inherit_the_daemon_s_own_variables() {
        let mut vars: EnvVars = [
            ("PATH", "/usr/bin"),
            ("ANTHROPIC_API_KEY", "kept"),
            ("NOTIFY_SOCKET", "/run/systemd/notify"),
            ("WATCHDOG_USEC", "1000"),
            ("LISTEN_FDS", "1"),
            ("INVOCATION_ID", "abc"),
            ("JOURNAL_STREAM", "8:1"),
            ("MEMORY_PRESSURE_WATCH", "/sys/x"),
            ("CREDENTIALS_DIRECTORY", "/run/creds"),
            ("RUNTIME_DIRECTORY", "/run/simmr"),
            ("RUST_LOG", "debug"),
            ("SIMMR_FAKE_AGENTS", "/tmp/agents"),
        ]
        .into_iter()
        .collect();
        scrub_environment(&mut vars);
        let names: Vec<String> = vars
            .names()
            .map(|name| name.to_string_lossy().into_owned())
            .collect();
        assert_eq!(names, ["PATH", "ANTHROPIC_API_KEY"]);
    }

    #[test]
    fn a_login_environment_is_read_as_nul_separated_entries() {
        let bytes = b"PATH=/usr/bin:/bin\0HOME=/home/x\0WITH_EQUALS=a=b\0\0NO_EQUALS\0=empty\0";
        let vars = parse_environment(bytes);
        let names: Vec<String> = vars
            .names()
            .map(|name| name.to_string_lossy().into_owned())
            .collect();
        assert_eq!(names, ["PATH", "HOME", "WITH_EQUALS"]);
        assert_eq!(vars.get("WITH_EQUALS"), Some(OsStr::new("a=b")));
        assert_eq!(vars.get("PATH"), Some(OsStr::new("/usr/bin:/bin")));
    }

    #[test]
    fn agents_get_the_scrubbed_login_environment_or_the_daemon_s() {
        let captured: EnvVars = [
            ("PATH", "/login/bin"),
            ("RUST_LOG", "debug"),
            ("NOTIFY_SOCKET", "/run/notify"),
        ]
        .into_iter()
        .collect();
        let vars = environment_for_agents(Some(captured));
        assert_eq!(vars.get("PATH"), Some(OsStr::new("/login/bin")));
        assert!(vars.get("RUST_LOG").is_none());
        assert!(vars.get("NOTIFY_SOCKET").is_none());
        // No capture: the daemon's own environment, scrubbed the same way.
        let vars = environment_for_agents(None);
        assert!(vars.get("PATH").is_some());
    }

    /// Helper process: builds the agents with `SHELL` pointing at a script that prints a
    /// known environment, and exits 42 when the agents got its `PATH` and not its
    /// `RUST_LOG`.
    #[test]
    fn login_helper() {
        if std::env::var_os("SIMMR_TEST_LOGIN").is_none() {
            return;
        }
        let agents = default_agents(Arc::new(ChildReaper::new()));
        let path = agents[0].env.vars.get("PATH");
        let rust_log = agents[0].env.vars.get("RUST_LOG");
        let captured = path == Some(OsStr::new("/login/bin")) && rust_log.is_none();
        std::process::exit(if captured { 42 } else { 1 });
    }

    #[test]
    fn agents_run_in_the_login_environment() {
        let dir = tempfile::tempdir().unwrap();
        let shell = dir.path().join("shell");
        std::fs::write(
            &shell,
            "#!/bin/sh\nprintf 'PATH=/login/bin\\0RUST_LOG=debug\\0'",
        )
        .unwrap();
        std::fs::set_permissions(&shell, Permissions::from_mode(0o755)).unwrap();
        let status = Command::new(std::env::current_exe().expect("the test binary"))
            .args(["--exact", "daemon::tests::login_helper", "--quiet"])
            .env("SIMMR_TEST_LOGIN", "1")
            .env("SHELL", &shell)
            .status()
            .expect("the helper runs");
        assert_eq!(
            status.code(),
            Some(42),
            "the login environment is captured and scrubbed"
        );
    }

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
