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

use simmr_driver::{EnvVars, HostEnv, ProcessSpawner, SessionLabels};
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
pub type AgentFactory = Arc<dyn Fn(Arc<ChildReaper>, EnvVars) -> Vec<AgentSetup> + Send + Sync>;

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

/// How long the whole login-environment capture may take: the shell's start, its output
/// and its cleanup.
const LOGIN_ENV_TIMEOUT: Duration = Duration::from_secs(5);

/// How long stopping the login shell may take after the capture.
const LOGIN_ENV_STOP: Duration = Duration::from_secs(1);

/// The most the login shell may print; more is not an environment, and the daemon falls
/// back to its own.
const LOGIN_ENV_MAX_BYTES: usize = 1024 * 1024;

/// Where the environment starts and ends in the login shell's output. The tag makes both
/// unique, so a profile's own output cannot pass for them.
const LOGIN_ENV_BEGIN: &str = "SIMMR-ENV-BEGIN-";
const LOGIN_ENV_END: &str = "SIMMR-ENV-END-";

/// The environment agents run in: `captured` (the login shell's) when there is one,
/// otherwise the daemon's own, scrubbed either way. A failed capture is one warning line,
/// without any value.
fn agent_environment(captured: Option<EnvVars>) -> EnvVars {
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

/// Runs the user's login shell and reads its environment, or returns `None` when it could
/// not be read within the bounds.
async fn capture_login_environment(reaper: Arc<ChildReaper>) -> Option<EnvVars> {
    let shell = std::env::var_os("SHELL")
        .filter(|shell| !shell.is_empty())
        .unwrap_or_else(|| OsString::from("/bin/sh"));
    LoginCapture {
        shell,
        variables: std::env::vars_os().collect(),
        tag: uuid::Uuid::now_v7().simple().to_string(),
        timeout: LOGIN_ENV_TIMEOUT,
        max_bytes: LOGIN_ENV_MAX_BYTES,
    }
    .run(&reaper)
    .await
}

/// One bounded read of a login shell's environment.
struct LoginCapture {
    /// The shell to run.
    shell: OsString,
    /// The daemon's environment, scrubbed before the shell gets it.
    variables: EnvVars,
    /// Makes the marker lines unique.
    tag: String,
    /// The bound on the whole capture, reading and cleanup alike.
    timeout: Duration,
    /// The bound on the output.
    max_bytes: usize,
}

impl LoginCapture {
    /// The shell's command line: the begin marker, the environment, the end marker.
    fn line(&self) -> String {
        format!(
            "printf '%s\\n' '{begin}{tag}'; env -0; printf '%s' '{end}{tag}'",
            begin = LOGIN_ENV_BEGIN,
            end = LOGIN_ENV_END,
            tag = self.tag
        )
    }

    /// Runs the shell and returns its environment, read between the marker lines.
    ///
    /// The shell is `$SHELL` (or `/bin/sh`), started as a login shell (`-l`) so it reads
    /// the profile files a terminal does, but not as an interactive one, which could wait
    /// on a terminal. It runs in its own process group, through the reaper's tracked
    /// spawn, with the daemon's variables scrubbed. The whole capture - reading, and
    /// stopping what is left - is bounded by [`LoginCapture::timeout`]: on it, on more
    /// than [`LoginCapture::max_bytes`], or on output without the end marker, the group is
    /// killed and `None` returned. Only the end marker ends the read: a background job a
    /// profile left behind may hold the pipe open, and is killed with the group after.
    async fn run(&self, reaper: &Arc<ChildReaper>) -> Option<EnvVars> {
        let deadline = tokio::time::Instant::now() + self.timeout;
        let mut variables = self.variables.clone();
        scrub_environment(&mut variables);
        let mut command = tokio::process::Command::new(&self.shell);
        command
            .args(["-l", "-c", &self.line()])
            .env_clear()
            .envs(variables.iter())
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::null())
            .process_group(0)
            .kill_on_drop(true);
        let spawner = crate::reaper::ReaperSpawner::new(Arc::clone(reaper));
        let mut child = spawner
            .spawn(&mut command, &SessionLabels::default())
            .ok()?;
        let Some(mut stdout) = child.take_stdout() else {
            kill_group(child.id());
            let _ = child.start_kill();
            return None;
        };
        let found = tokio::time::timeout_at(deadline, self.read(&mut stdout)).await;
        // Whatever the outcome, the shell's whole group goes: a profile's background job
        // may still hold the pipe or run on.
        kill_group(child.id());
        let _ = child.start_kill();
        let _ = tokio::time::timeout(LOGIN_ENV_STOP, child.wait()).await;
        found.ok().flatten()
    }

    /// Reads the output until the end marker, the output bound or the end of the stream.
    async fn read(&self, stdout: &mut tokio::process::ChildStdout) -> Option<EnvVars> {
        let begin = format!("{LOGIN_ENV_BEGIN}{}", self.tag);
        let end = format!("{LOGIN_ENV_END}{}", self.tag);
        let mut output = Vec::new();
        let mut buffer = [0u8; 8192];
        loop {
            let n = tokio::io::AsyncReadExt::read(stdout, &mut buffer)
                .await
                .ok()?;
            if n == 0 {
                return None;
            }
            output.extend_from_slice(&buffer[..n]);
            if output.len() > self.max_bytes {
                return None;
            }
            if let Some(vars) = parse_marked(&output, &begin, &end) {
                return Some(vars);
            }
        }
    }
}

/// The environment between the begin and end markers of `output`, once both are there.
fn parse_marked(output: &[u8], begin: &str, end: &str) -> Option<EnvVars> {
    let start = find(output, begin.as_bytes())? + begin.len();
    let start = start
        + output
            .get(start..)?
            .iter()
            .position(|byte| *byte == b'\n')?
        + 1;
    let stop = find(&output[start..], end.as_bytes())? + start;
    Some(parse_environment(&output[start..stop]))
}

/// The first place `needle` occurs in `haystack`.
fn find(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack
        .windows(needle.len())
        .position(|window| window == needle)
}

/// Kills the process group led by `pid`, if it still exists.
fn kill_group(pid: u32) {
    let Ok(raw) = i32::try_from(pid) else {
        return;
    };
    let Some(pid) = rustix::process::Pid::from_raw(raw) else {
        return;
    };
    let _ = rustix::process::kill_process_group(pid, rustix::process::Signal::KILL);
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

/// The agents a daemon runs by default: Claude Code, in `environment` (the user's login
/// environment, scrubbed of the daemon's own variables), so a binary installed only on the
/// shell's `PATH` such as `~/.local/bin/claude` is found.
#[must_use]
pub fn default_agents(reaper: Arc<ChildReaper>, environment: EnvVars) -> Vec<AgentSetup> {
    let binary = environment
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
        env: HostEnv {
            binary,
            vars: environment,
        },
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
    serve_with(
        options,
        socket,
        activation,
        Arc::new(default_agents),
        None,
        None,
    )
    .await
}

/// Runs the daemon with the agents `agents` builds and the log directory `log_dir`:
/// what [`serve`] does, for tests that inject a fake agent and must not touch the user's
/// own directories.
///
/// `environment` is what agents run in; `None` reads it from the user's login shell (what
/// [`serve`] does), and tests pass a fixed one instead.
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
    environment: Option<EnvVars>,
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

    let environment = match environment {
        Some(environment) => environment,
        None => agent_environment(capture_login_environment(Arc::clone(&reaper)).await),
    };
    let chats_root = paths.data_dir.join("chats");
    prepare_chats_root(&chats_root)?;
    let sink = Arc::new(SourceSink::pending());
    let (engine, handle) = Engine::new(EngineParts {
        store,
        agents: agents(Arc::clone(&reaper), environment),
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
    use std::path::PathBuf;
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

    /// An executable shell script in `dir`.
    fn shell_script(dir: &Path, body: &str) -> OsString {
        let path = dir.join("shell");
        std::fs::write(&path, format!("#!/bin/sh\n{body}\n")).unwrap();
        std::fs::set_permissions(&path, Permissions::from_mode(0o755)).unwrap();
        path.into_os_string()
    }

    /// A test capture with tag `TESTTAG` and these bounds.
    fn capture(
        shell: OsString,
        variables: EnvVars,
        timeout: Duration,
        max_bytes: usize,
    ) -> LoginCapture {
        LoginCapture {
            shell,
            variables,
            tag: "TESTTAG".to_owned(),
            timeout,
            max_bytes,
        }
    }

    /// A script that prints a banner, then its environment between the markers.
    const MARKED_ENVIRONMENT: &str = "printf 'welcome to the shell\\n\\nSIMMR-ENV-BEGIN-TESTTAG\\n'\nenv -0\nprintf 'SIMMR-ENV-END-TESTTAG'";

    /// Waits until `pid` is gone, up to two seconds.
    fn wait_gone(pid: u32) {
        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        while Path::new(&format!("/proc/{pid}")).exists() {
            assert!(
                std::time::Instant::now() < deadline,
                "process {pid} still runs"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    #[tokio::test]
    async fn the_login_shell_runs_with_the_scrubbed_environment() {
        let dir = tempfile::tempdir().unwrap();
        let shell = shell_script(dir.path(), MARKED_ENVIRONMENT);
        // The script itself finds `env` on this PATH.
        let path = std::env::var_os("PATH").expect("a PATH");
        let variables: EnvVars = [
            (OsString::from("PATH"), path.clone()),
            (OsString::from("RUST_LOG"), OsString::from("debug")),
            (
                OsString::from("NOTIFY_SOCKET"),
                OsString::from("/run/notify"),
            ),
        ]
        .into_iter()
        .collect();
        let reaper = Arc::new(ChildReaper::new());
        let vars = capture(shell, variables, LOGIN_ENV_TIMEOUT, LOGIN_ENV_MAX_BYTES)
            .run(&reaper)
            .await
            .expect("the environment is captured");
        assert_eq!(
            vars.get("PATH"),
            Some(path.as_os_str()),
            "a banner before the marker does not corrupt the first variable"
        );
        assert!(
            vars.get("RUST_LOG").is_none(),
            "the shell got no daemon variables"
        );
        assert!(vars.get("NOTIFY_SOCKET").is_none());
    }

    #[tokio::test]
    async fn the_login_shell_is_a_login_shell_and_not_interactive() {
        let dir = tempfile::tempdir().unwrap();
        let args_file = dir.path().join("args");
        let shell = shell_script(
            dir.path(),
            &format!(
                "printf '%s\\n' \"$@\" > {}\n{MARKED_ENVIRONMENT}",
                args_file.display()
            ),
        );
        let reaper = Arc::new(ChildReaper::new());
        capture(
            shell,
            EnvVars::new(),
            LOGIN_ENV_TIMEOUT,
            LOGIN_ENV_MAX_BYTES,
        )
        .run(&reaper)
        .await
        .expect("the environment is captured");
        let args = std::fs::read_to_string(&args_file).unwrap();
        let args: Vec<&str> = args.lines().collect();
        assert_eq!(
            &args[..2],
            ["-l", "-c"],
            "a login, non-interactive shell: {args:?}"
        );
        assert!(!args.contains(&"-i"), "{args:?}");
    }

    #[tokio::test]
    async fn a_stuck_login_shell_is_killed_at_the_deadline() {
        let dir = tempfile::tempdir().unwrap();
        let pid_file = dir.path().join("pid");
        // A job of its own, waited for: killing only the shell would leave it running.
        let shell = shell_script(
            dir.path(),
            &format!("sleep 30 & echo $! > {}\nwait", pid_file.display()),
        );
        let reaper = Arc::new(ChildReaper::new());
        let started = std::time::Instant::now();
        let vars = capture(
            shell,
            EnvVars::new(),
            Duration::from_millis(300),
            LOGIN_ENV_MAX_BYTES,
        )
        .run(&reaper)
        .await;
        assert!(vars.is_none());
        assert!(
            started.elapsed() < Duration::from_secs(3),
            "bounded by the deadline: {:?}",
            started.elapsed()
        );
        let pid: u32 = std::fs::read_to_string(&pid_file)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        wait_gone(pid);
    }

    #[tokio::test]
    async fn a_shell_that_keeps_running_without_output_does_not_hold_the_capture() {
        let dir = tempfile::tempdir().unwrap();
        // Its stdout closes at once, but the process runs on: the cleanup is bounded too.
        let shell = shell_script(dir.path(), "exec 1>&-\nsleep 30");
        let reaper = Arc::new(ChildReaper::new());
        let started = std::time::Instant::now();
        let vars = capture(
            shell,
            EnvVars::new(),
            LOGIN_ENV_TIMEOUT,
            LOGIN_ENV_MAX_BYTES,
        )
        .run(&reaper)
        .await;
        assert!(vars.is_none());
        assert!(
            started.elapsed() < Duration::from_secs(3),
            "reading and cleanup share the bound: {:?}",
            started.elapsed()
        );
    }

    #[tokio::test]
    async fn a_background_job_does_not_defeat_the_capture() {
        let dir = tempfile::tempdir().unwrap();
        let pid_file = dir.path().join("pid");
        let shell = shell_script(
            dir.path(),
            &format!(
                "sleep 30 & echo $! > {}\n{MARKED_ENVIRONMENT}",
                pid_file.display()
            ),
        );
        let reaper = Arc::new(ChildReaper::new());
        let started = std::time::Instant::now();
        let vars = capture(
            shell,
            EnvVars::new(),
            LOGIN_ENV_TIMEOUT,
            LOGIN_ENV_MAX_BYTES,
        )
        .run(&reaper)
        .await;
        assert!(
            vars.is_some(),
            "the end marker ends the read, not the pipe closing"
        );
        assert!(
            started.elapsed() < Duration::from_secs(3),
            "{:?}",
            started.elapsed()
        );
        let pid: u32 = std::fs::read_to_string(&pid_file)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        wait_gone(pid);
    }

    #[tokio::test]
    async fn too_much_output_gives_up() {
        let dir = tempfile::tempdir().unwrap();
        let shell = shell_script(
            dir.path(),
            "printf 'SIMMR-ENV-BEGIN-TESTTAG\\n'\nyes x | head -c 4096\nprintf 'SIMMR-ENV-END-TESTTAG'",
        );
        let reaper = Arc::new(ChildReaper::new());
        let vars = capture(shell, EnvVars::new(), LOGIN_ENV_TIMEOUT, 1024)
            .run(&reaper)
            .await;
        assert!(vars.is_none(), "the output bound refuses it");
    }

    #[tokio::test]
    async fn an_empty_login_output_falls_back_to_the_daemon_environment() {
        let dir = tempfile::tempdir().unwrap();
        let shell = shell_script(dir.path(), "true");
        let reaper = Arc::new(ChildReaper::new());
        let captured = capture(
            shell,
            EnvVars::new(),
            LOGIN_ENV_TIMEOUT,
            LOGIN_ENV_MAX_BYTES,
        )
        .run(&reaper)
        .await;
        assert!(captured.is_none());
        let vars = agent_environment(captured);
        assert!(vars.get("PATH").is_some(), "the daemon's own environment");
    }

    #[test]
    fn the_agent_binary_comes_from_the_captured_path() {
        let dir = tempfile::tempdir().unwrap();
        let binary = dir.path().join("claude");
        std::fs::write(&binary, "").unwrap();
        std::fs::set_permissions(&binary, Permissions::from_mode(0o755)).unwrap();
        let vars: EnvVars = [("PATH", dir.path().as_os_str())].into_iter().collect();
        let agents = default_agents(Arc::new(ChildReaper::new()), vars);
        assert_eq!(agents[0].env.binary, binary);
        let agents = default_agents(Arc::new(ChildReaper::new()), EnvVars::new());
        assert_eq!(agents[0].env.binary, PathBuf::from("claude"));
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
