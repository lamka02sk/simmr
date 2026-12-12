//! The [`Driver`] for Claude Code.
//!
//! [`ClaudeDriver::start`] spawns the user's own `claude` binary in its own process group,
//! performs the `initialize` handshake, and hands back a [`Session`]: a control handle
//! that writes stream-json lines to the process, and the channel of
//! [`DriverEvent`]s [`StreamParser`] produces from its output.
//!
//! Cancellation: a control call reserves room on the writer's channel before it records
//! anything in the parser, then records and writes without awaiting again. Dropping its
//! future therefore either left nothing recorded and wrote nothing, or the line was
//! already queued; the resulting events say what happened. Interrupting during a tool
//! call, during text streaming and with a permission request open all end with the
//! agent's own `result`, so the turn always ends with [`DriverEvent::TurnEnded`].
//!
//! Interrupts: whether a turn runs is read from the parser, which knows of an input as
//! soon as it is written, so an interrupt right after [`SessionControl::send`] reaches the
//! agent. The watchdog that stops a turn not ended 10 s after its interrupt waits for the
//! parser's count of ended turns to pass the count at the interrupt, so a turn that starts
//! afterwards, such as one for an input queued meanwhile, is never stopped by it.
//!
//! Stopping: `SIGTERM` to the process group, then `SIGKILL` to it 5 s later if the agent
//! has not exited, whether the session is shut down, dropped or its interrupt watchdog
//! fires. No signal is sent once the agent was reaped, because its group id can then
//! belong to another process. A tool process that left the group, or a grandchild still
//! running when the agent itself exited cleanly, is therefore not signalled by the
//! driver: the daemon reaps and ends such orphans as the subreaper of its agents.
//!
//! Dropping a session without shutting it down closes the agent's stdin and signals its
//! process group, so the agent does not outlive its owner. Open: the child is not tied to
//! the daemon's lifetime with `PR_SET_PDEATHSIG`, which needs `unsafe` `pre_exec`; if the
//! daemon is killed outright, the agent runs until it notices its closed stdin.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use nix::sys::signal::Signal;
use serde_json::{Value, json};
use simmr_driver::{
    AccountKind, AgentOutput, AgentProbe, AgentReply, AgentRequestId, BoxFuture, BusyInput,
    Capabilities, ConfigWhen, CostBasis, CostKind, DirectSpawner, Driver, DriverError, DriverEvent,
    DriverResult, EffectiveSettings, ExitInfo, HostEnv, InputId, LimitStatus, LimitWindow,
    LimitsKind, LimitsReading, NativeSessionId, NativeStart, ProcessSpawner, QueryReply, Session,
    SessionChange, SessionControl, SessionInfo, SessionLabels, SessionQuery, SessionSpec, Shutdown,
    SpawnedChild, TurnInput, Unavailable, VersionSupport, WindowKind,
};
use simmr_proto::{
    AgentKind, ContextUse, Effort, MessagePart, ModelId, ModelInfo, PermissionMode, Timestamp,
};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::process::{ChildStderr, ChildStdin, ChildStdout, Command};
use tokio::sync::mpsc::{self, WeakSender};
use tokio::sync::{oneshot, watch};
use tokio::task::JoinHandle;

use crate::env::child_env;
use crate::launch;
use crate::parse::{RequestKind, StreamParser};
use crate::version::{self, POLICY};
use crate::wire;

/// Runs Claude Code sessions.
///
/// Every process it starts, the agent and the `--version` probe, goes through its
/// [`ProcessSpawner`]: [`DirectSpawner`] by default, the daemon's child reaper inside the
/// daemon.
#[derive(Clone)]
pub struct ClaudeDriver {
    spawner: Arc<dyn ProcessSpawner>,
}

impl std::fmt::Debug for ClaudeDriver {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClaudeDriver").finish_non_exhaustive()
    }
}

impl Default for ClaudeDriver {
    fn default() -> Self {
        Self::new()
    }
}

impl ClaudeDriver {
    /// A driver for the `claude` binary found by probing, starting processes directly.
    #[must_use]
    pub fn new() -> Self {
        Self {
            spawner: Arc::new(DirectSpawner),
        }
    }

    /// The same driver, starting every process through `spawner`.
    ///
    /// The daemon passes the spawner of its child reaper, so its reaper never collects an
    /// exit status the driver waits for.
    #[must_use]
    pub fn with_spawner(mut self, spawner: Arc<dyn ProcessSpawner>) -> Self {
        self.spawner = spawner;
        self
    }

    /// The spawner in use.
    fn spawner(&self) -> &dyn ProcessSpawner {
        &*self.spawner
    }
}

impl Driver for ClaudeDriver {
    fn kind(&self) -> AgentKind {
        AgentKind::ClaudeCode
    }

    fn probe<'a>(&'a self, env: &'a HostEnv) -> BoxFuture<'a, DriverResult<AgentProbe>> {
        Box::pin(async move { probe(env, self.spawner()).await })
    }

    fn start(&self, spec: SessionSpec) -> BoxFuture<'_, DriverResult<Session>> {
        Box::pin(async move { start(spec, Timings::STANDARD, self.spawner()).await })
    }
}

/// How long the driver waits for the agent at each step.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Timings {
    /// How long an interrupted turn may take to end before the process is stopped.
    interrupt_grace: Duration,
    /// How long each step of stopping the process waits before the next, harsher one.
    stop_step: Duration,
    /// How long the handshake and each control request wait for the agent's answer.
    answer: Duration,
}

impl Timings {
    /// The waits in use: 10 s for an interrupted turn, 5 s per stopping
    /// step, 10 s for an answer.
    const STANDARD: Self = Self {
        interrupt_grace: Duration::from_secs(10),
        stop_step: Duration::from_secs(5),
        answer: Duration::from_secs(10),
    };
}

/// What a session can do. Fixed for this agent.
fn capabilities() -> Capabilities {
    let mut caps = Capabilities::none();
    caps.interrupt = true;
    caps.resume = true;
    caps.fork = true;
    caps.input_while_busy = BusyInput::Fold;
    caps.configure = ConfigWhen::BetweenTurns;
    caps.modes = vec![
        PermissionMode::AskFirst,
        PermissionMode::AcceptEdits,
        PermissionMode::PlanOnly,
        PermissionMode::FullAccess,
    ];
    caps.native_questions = true;
    caps.plan_approval = true;
    caps.compact = true;
    caps.streams_tool_output = false;
    caps.parts = vec![simmr_proto::PartKind::Text];
    caps.cost = CostKind::PerTurn {
        basis: CostBasis::ListPrice,
    };
    caps.limits = LimitsKind::Windows;
    caps
}

/// Finds the binary and its version.
///
/// A missing binary is a successful probe with `installed: false`, no path and no
/// version. Its `support` is [`VersionSupport::TooOld`], the one value that makes the
/// agent unavailable, so a caller that reads only `support` cannot start a missing agent;
/// `installed` tells the two cases apart. A binary below [`version::FLOOR`] is a successful
/// probe with `support: TooOld` and `installed: true`.
///
/// The `--version` process is killed if it outlives [`VERSION_TIMEOUT`] or this future, and
/// at most [`VERSION_OUTPUT_CAP`] bytes of each of its outputs are read.
async fn probe(env: &HostEnv, spawner: &dyn ProcessSpawner) -> DriverResult<AgentProbe> {
    let version = match version_of(env, spawner).await {
        Ok(version) => version,
        Err(DriverError::Unavailable(Unavailable::NotInstalled)) => {
            return Ok(AgentProbe {
                installed: false,
                path: None,
                version: None,
                support: VersionSupport::TooOld,
                account: AccountKind::Unknown,
                models: Vec::new(),
                caps: capabilities(),
            });
        }
        Err(err) => return Err(err),
    };
    Ok(AgentProbe {
        installed: true,
        path: Some(env.binary.clone()),
        version: Some(version),
        support: POLICY.support(version),
        account: AccountKind::Unknown,
        models: static_models(),
        caps: capabilities(),
    })
}

/// The models the CLI takes by alias, reported until a session's handshake lists the
/// real ones: the chat box menu before the first session. The first entry is the one the
/// menu preselects. The effort levels are the ones the CLI documents.
fn static_models() -> Vec<ModelInfo> {
    let efforts = vec![Effort::Low, Effort::Medium, Effort::High];
    [("sonnet", "Sonnet"), ("opus", "Opus"), ("haiku", "Haiku")]
        .into_iter()
        .map(|(id, name)| ModelInfo {
            id: ModelId(id.to_owned()),
            display_name: name.to_owned(),
            efforts: efforts.clone(),
            context_window: None,
        })
        .collect()
}

/// How long `claude --version` may take.
const VERSION_TIMEOUT: Duration = Duration::from_secs(5);

/// How much of `claude --version`'s output is read.
const VERSION_OUTPUT_CAP: u64 = 4096;

/// How long a `claude --version` that timed out may take to die and be waited on.
const VERSION_STOP: Duration = Duration::from_secs(1);

/// Runs `claude --version` and reads the version. A version command that fails is an
/// error even when it printed a version: a broken install can print one and still not run.
///
/// # Errors
///
/// [`Unavailable::NotInstalled`] when the binary does not exist, [`DriverError::Io`] when
/// it cannot be run, [`DriverError::StartFailed`] when it fails or prints nothing (its
/// stderr kept apart from the message), and [`DriverError::Protocol`] when it hangs or
/// prints something that is not a version.
async fn version_of(
    env: &HostEnv,
    spawner: &dyn ProcessSpawner,
) -> DriverResult<simmr_driver::AgentVersion> {
    let mut command = Command::new(&env.binary);
    command
        .arg("--version")
        .env_clear()
        .envs(env.vars.iter())
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    let mut child = match spawner.spawn(&mut command, &SessionLabels::default()) {
        Ok(child) => child,
        Err(source) if source.kind() == std::io::ErrorKind::NotFound => {
            return Err(DriverError::Unavailable(Unavailable::NotInstalled));
        }
        Err(source) => {
            return Err(DriverError::Io {
                context: "running the agent's --version",
                source,
            });
        }
    };
    let run = async {
        // Both pipes are read at once, so a child that fills one while the other is
        // being read cannot stall the probe.
        let (stdout, stderr) = tokio::join!(
            read_capped(child.take_stdout()),
            read_capped(child.take_stderr())
        );
        let stdout = stdout?;
        let stderr = String::from_utf8_lossy(&stderr?).trim().to_owned();
        let status = child.wait().await.map_err(|source| DriverError::Io {
            context: "waiting for the agent's --version",
            source,
        })?;
        Ok::<_, DriverError>((stdout, stderr, status))
    };
    let (stdout, stderr, status) = match tokio::time::timeout(VERSION_TIMEOUT, run).await {
        Ok(result) => result?,
        Err(_) => {
            // The timeout dropped the reads; the process itself is killed and waited on,
            // so its registration is released instead of staying tracked forever.
            let _ = child.start_kill();
            let _ = tokio::time::timeout(VERSION_STOP, child.wait()).await;
            return Err(DriverError::Protocol(
                "the agent did not answer --version in time".to_owned(),
            ));
        }
    };
    if !status.success() {
        return Err(DriverError::StartFailed {
            reason: "the agent's --version failed",
            stderr_tail: AgentOutput::new(stderr.to_string()),
        });
    }
    let text = String::from_utf8_lossy(&stdout);
    let version = version::parse_version_output(&text).map_err(|_| {
        let reported = text.trim();
        if reported.is_empty() {
            DriverError::StartFailed {
                reason: "the agent's --version printed nothing",
                stderr_tail: AgentOutput::new(stderr.to_string()),
            }
        } else {
            DriverError::Protocol(format!("unreadable version output: {reported:?}"))
        }
    })?;
    Ok(version)
}

/// Reads at most [`VERSION_OUTPUT_CAP`] bytes of a pipe, if there is one.
async fn read_capped(pipe: Option<impl tokio::io::AsyncRead + Unpin>) -> DriverResult<Vec<u8>> {
    let mut bytes = Vec::new();
    if let Some(pipe) = pipe {
        pipe.take(VERSION_OUTPUT_CAP)
            .read_to_end(&mut bytes)
            .await
            .map_err(|source| DriverError::Io {
                context: "reading the agent's --version output",
                source,
            })?;
    }
    Ok(bytes)
}

/// The native id known before the process says one, if any.
fn known_native(native: &NativeStart) -> Option<NativeSessionId> {
    match native {
        NativeStart::New { id } | NativeStart::Resume { id } => Some(id.clone()),
        NativeStart::Fork { .. } => None,
    }
}

/// State of the agent process shared by the session, its reader and the supervisor.
///
/// `reaped` is set as soon as the child was waited for, so no later signal can reach a
/// process group id that the system may have given to another process.
#[derive(Debug)]
struct ProcessState {
    /// The process group, which is the child's pid.
    group: Option<u32>,
    /// The child was waited for.
    reaped: AtomicBool,
    /// The session was dropped; late watchdogs must not signal.
    abandoned: AtomicBool,
    /// How long to wait at each step.
    timings: Timings,
}

impl ProcessState {
    fn new(group: Option<u32>, timings: Timings) -> Arc<Self> {
        Arc::new(Self {
            group,
            reaped: AtomicBool::new(false),
            abandoned: AtomicBool::new(false),
            timings,
        })
    }
}

/// Starts one Claude Code process and completes its handshake.
async fn start(
    spec: SessionSpec,
    timings: Timings,
    spawner: &dyn ProcessSpawner,
) -> DriverResult<Session> {
    let thinking_flag = if spec.thinking == simmr_driver::ThinkingDisplay::Summary {
        // The hidden flag is passed only to versions it was tested with.
        version_of(&spec.env, spawner)
            .await
            .map(|version| version <= version::HIGHEST_TESTED)
            .unwrap_or(false)
    } else {
        false
    };
    let (mcp_dir, mcp_path) = match launch::mcp_config(&spec) {
        Some(config) => {
            let dir = private_temp_dir()?;
            let path = dir.path().join("mcp.json");
            write_private(&path, &config)?;
            (Some(dir), Some(path))
        }
        None => (None, None),
    };
    let args = launch::args(&spec, mcp_path.as_deref(), thinking_flag);
    let env = child_env(&spec.env.vars, &spec.extra_env);
    let mut command = Command::new(&spec.env.binary);
    command
        .args(&args)
        .env_clear()
        .envs(env.iter())
        .current_dir(&spec.cwd)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .process_group(0);
    let mut child = spawner
        .spawn(&mut command, &spec.labels)
        .map_err(|source| {
            if source.kind() == std::io::ErrorKind::NotFound {
                DriverError::Unavailable(Unavailable::NotInstalled)
            } else {
                DriverError::Io {
                    context: "starting the agent",
                    source,
                }
            }
        })?;
    tracing::debug!(pid = child.id(), "spawned the agent");
    let process = ProcessState::new(Some(child.id()), timings);
    // If this future is dropped before the session exists, the agent must not survive it.
    let mut guard = SpawnGuard {
        process: Arc::clone(&process),
        armed: true,
    };

    let Some(stdin) = child.take_stdin() else {
        return Err(no_pipe("stdin"));
    };
    let Some(stdout) = child.take_stdout() else {
        return Err(no_pipe("stdout"));
    };
    let Some(stderr) = child.take_stderr() else {
        return Err(no_pipe("stderr"));
    };

    let (events_tx, events_rx) = mpsc::channel(Session::EVENT_CAPACITY);
    let (writer_tx, writer_rx) = mpsc::channel::<WriterMsg>(64);
    let (exit_tx, exit_rx) = watch::channel(None::<ExitInfo>);
    let (turns_tx, turns_rx) = watch::channel(0_u64);
    let parser = Arc::new(Mutex::new(StreamParser::new(known_native(&spec.native))));
    let pending: Arc<Mutex<HashMap<String, oneshot::Sender<ControlReply>>>> = Arc::default();
    let stderr_ring = Arc::new(Mutex::new(RingBuffer::new(64 * 1024)));
    // The reader only needs to answer rare CLI requests; it must not keep stdin open.
    let writer_weak = writer_tx.downgrade();

    tokio::spawn(write_lines(stdin, writer_rx));
    let stderr_task = tokio::spawn(read_stderr(stderr, Arc::clone(&stderr_ring)));
    let reader = tokio::spawn(read_stdout(
        stdout,
        Arc::clone(&parser),
        events_tx.clone(),
        Arc::clone(&pending),
        writer_weak,
        turns_tx,
    ));
    let notices = events_tx.clone();
    tokio::spawn(supervise(
        child,
        reader,
        stderr_task,
        Supervision {
            process: Arc::clone(&process),
            parser: Arc::clone(&parser),
            events: events_tx,
            exit: exit_tx,
            ring: stderr_ring.clone(),
        },
    ));
    let mut exit_rx = exit_rx;

    // The handshake: initialize, then read the CLI's answer.
    let initialize = json!({
        "type": "control_request",
        "request_id": FIRST_REQUEST_ID,
        "request": {"subtype": "initialize", "hooks": null},
    });
    let (tx, rx) = oneshot::channel();
    lock(&pending).insert(FIRST_REQUEST_ID.to_owned(), tx);
    let Ok(permit) = writer_tx.reserve().await else {
        return Err(failure(
            &process,
            &mut exit_rx,
            &stderr_ring,
            "the agent's input closed",
        )
        .await);
    };
    lock(&parser).sent(&initialize);
    permit.send(WriterMsg::Line(initialize.to_string()));
    let reply = match tokio::time::timeout(timings.answer, rx).await {
        Ok(Ok(reply)) => reply,
        Ok(Err(_)) => {
            return Err(failure(
                &process,
                &mut exit_rx,
                &stderr_ring,
                "the agent stopped before its handshake",
            )
            .await);
        }
        Err(_) => {
            return Err(failure(
                &process,
                &mut exit_rx,
                &stderr_ring,
                "the agent did not answer the handshake",
            )
            .await);
        }
    };
    let Some(payload) = reply.payload else {
        return Err(failure(
            &process,
            &mut exit_rx,
            &stderr_ring,
            "the handshake carried no answer",
        )
        .await);
    };
    let version_text = payload
        .get("claude_code_version")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let Ok(version) = version::parse_version_output(version_text) else {
        return Err(failure(
            &process,
            &mut exit_rx,
            &stderr_ring,
            "the handshake carried no readable version",
        )
        .await);
    };
    let support = POLICY.support(version);
    if support == VersionSupport::TooOld {
        return Err(DriverError::Unavailable(Unavailable::TooOld {
            found: version,
            minimum: version::FLOOR,
        }));
    }
    let models = models_of(&payload);
    let account = account_of(&payload);
    let native = known_native(&spec.native);
    tracing::debug!(%version, "the agent answered the handshake");
    if support == VersionSupport::NewerThanTested {
        let _ = notices
            .send(DriverEvent::Notice {
                kind: simmr_driver::NoticeKind::NewerThanTested,
                text: format!(
                    "Claude Code {version} is newer than the tested {}",
                    version::HIGHEST_TESTED
                ),
            })
            .await;
    }

    guard.armed = false;
    Ok(Session {
        control: Box::new(ClaudeSession {
            writer: writer_tx,
            parser,
            pending,
            exit: exit_rx,
            turns: turns_rx,
            process,
            _mcp_dir: mcp_dir,
            next_request: 1,
        }),
        events: events_rx,
        info: SessionInfo {
            native,
            version,
            support,
            caps: capabilities(),
            models,
            account,
        },
    })
}

/// The request id of the handshake, so the first control request is `simmr-2`.
const FIRST_REQUEST_ID: &str = "simmr-1";

/// Stops the agent after a failed handshake, and returns the reason with its stderr tail
/// kept apart from the message.
async fn failure(
    process: &ProcessState,
    exit: &mut watch::Receiver<Option<ExitInfo>>,
    ring: &Arc<Mutex<RingBuffer>>,
    reason: &'static str,
) -> DriverError {
    let step = process.timings.stop_step;
    signal_group(process, Signal::SIGTERM);
    if wait_for(exit, step).await.is_none() {
        signal_group(process, Signal::SIGKILL);
        let _ = wait_for(exit, step).await;
    }
    let tail = lock(ring).tail();
    DriverError::StartFailed {
        reason,
        stderr_tail: AgentOutput::new(tail.trim().to_owned()),
    }
}

/// Waits for the watched exit, up to `timeout`.
async fn wait_for(
    exit: &mut watch::Receiver<Option<ExitInfo>>,
    timeout: Duration,
) -> Option<ExitInfo> {
    let current = *exit.borrow();
    if current.is_some() {
        return current;
    }
    let _ = tokio::time::timeout(timeout, exit.changed()).await;
    *exit.borrow()
}

/// Waits until the parser has ended more than `seen` turns, or the process has exited, up
/// to `timeout`. Returns whether either happened.
///
/// The count only grows, so a turn that ends and another that starts between two wakeups
/// still count as the end the caller waits for.
async fn wait_for_turn_end(
    parser: &Mutex<StreamParser>,
    turns: &mut watch::Receiver<u64>,
    exit: &mut watch::Receiver<Option<ExitInfo>>,
    seen: u64,
    timeout: Duration,
) -> bool {
    let deadline = tokio::time::Instant::now() + timeout;
    let mut reader_alive = true;
    loop {
        // Marked before reading the parser, so a change after the read wakes the wait.
        turns.borrow_and_update();
        if lock(parser).turns_ended() > seen || exit.borrow_and_update().is_some() {
            return true;
        }
        tokio::select! {
            changed = turns.changed(), if reader_alive => {
                // The reader is gone: only the exit can still come.
                reader_alive = changed.is_ok();
            }
            changed = exit.changed() => {
                if changed.is_err() {
                    return exit.borrow().is_some();
                }
            }
            () = tokio::time::sleep_until(deadline) => return false,
        }
    }
}

/// Kills the agent's process group if the session future never completes.
struct SpawnGuard {
    process: Arc<ProcessState>,
    armed: bool,
}

impl Drop for SpawnGuard {
    fn drop(&mut self) {
        if self.armed {
            terminate(&self.process, None);
        }
    }
}

/// Ends the process group: `SIGTERM` first, then `SIGKILL` if it has not exited.
fn terminate(process: &Arc<ProcessState>, parser: Option<&Mutex<StreamParser>>) {
    send_signal(process, Signal::SIGTERM, parser);
    if let Ok(handle) = tokio::runtime::Handle::try_current() {
        let process = Arc::clone(process);
        handle.spawn(async move {
            tokio::time::sleep(process.timings.stop_step).await;
            if !process.reaped.load(Ordering::SeqCst) {
                signal_group(&process, Signal::SIGKILL);
            }
        });
    } else {
        signal_group(process, Signal::SIGKILL);
    }
}

/// Tells the parser about a signal, then sends it to the process group.
fn send_signal(process: &ProcessState, signal: Signal, parser: Option<&Mutex<StreamParser>>) {
    tracing::debug!(signal = signal as i32, "signalling the agent");
    if let Some(parser) = parser {
        lock(parser).signalled(signal as i32);
    }
    signal_group(process, signal);
}

/// A child without one of the pipes asked for. Only a programming error gets here.
fn no_pipe(pipe: &str) -> DriverError {
    DriverError::Io {
        context: "taking the agent's pipes",
        source: std::io::Error::other(format!("the child has no {pipe} pipe")),
    }
}

/// A private temporary directory for the MCP configuration.
fn private_temp_dir() -> DriverResult<tempfile::TempDir> {
    let base = std::env::var_os("XDG_RUNTIME_DIR")
        .filter(|dir| !dir.is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(std::env::temp_dir);
    let mut builder = tempfile::Builder::new();
    builder.prefix("simmr-claude-");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        builder.permissions(std::fs::Permissions::from_mode(0o700));
    }
    builder.tempdir_in(&base).map_err(|source| DriverError::Io {
        context: "creating the MCP configuration directory",
        source,
    })
}

/// Writes `config` as an owner-only file, so no other user can read the servers' tokens.
fn write_private(path: &Path, config: &Value) -> DriverResult<()> {
    use std::io::Write as _;
    use std::os::unix::fs::OpenOptionsExt as _;

    let bytes = serde_json::to_vec(config).map_err(|err| DriverError::Protocol(err.to_string()))?;
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
        .map_err(|source| DriverError::Io {
            context: "creating the MCP configuration file",
            source,
        })?;
    file.write_all(&bytes).map_err(|source| DriverError::Io {
        context: "writing the MCP configuration file",
        source,
    })
}

/// Locks a mutex, recovering the guard if a panic poisoned it: no invariant depends on
/// the panic.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// A line for the agent's stdin, or the end of its input.
enum WriterMsg {
    Line(String),
    Close,
}

/// The CLI's answer to one of Simmr's control requests.
struct ControlReply {
    success: bool,
    payload: Option<Value>,
    error: Option<String>,
}

/// Reads the CLI's answers out of a `control_response` line.
fn control_reply(value: &Value) -> Option<(String, ControlReply)> {
    if value.get("type").and_then(Value::as_str) != Some("control_response") {
        return None;
    }
    let response = value.get("response")?;
    let id = response.get("request_id")?.as_str()?.to_owned();
    Some((
        id,
        ControlReply {
            success: response.get("subtype").and_then(Value::as_str) == Some("success"),
            payload: response.get("response").cloned(),
            error: response
                .get("error")
                .and_then(Value::as_str)
                .map(str::to_owned),
        },
    ))
}

/// Writes lines to the agent and closes its stdin when told to.
async fn write_lines(mut stdin: ChildStdin, mut lines: mpsc::Receiver<WriterMsg>) {
    while let Some(message) = lines.recv().await {
        let WriterMsg::Line(line) = message else {
            break;
        };
        let mut bytes = line.into_bytes();
        bytes.push(b'\n');
        if stdin.write_all(&bytes).await.is_err() || stdin.flush().await.is_err() {
            break;
        }
    }
    let _ = stdin.shutdown().await;
}

/// Keeps the end of what the agent wrote to stderr.
async fn read_stderr(mut stderr: ChildStderr, ring: Arc<Mutex<RingBuffer>>) {
    let mut chunk = [0_u8; 8192];
    loop {
        match stderr.read(&mut chunk).await {
            Ok(0) | Err(_) => break,
            Ok(read) => lock(&ring).push(&chunk[..read]),
        }
    }
}

/// Reads the agent's stdout: resolves control answers, answers unknown CLI requests,
/// and feeds every line to the parser.
async fn read_stdout(
    stdout: ChildStdout,
    parser: Arc<Mutex<StreamParser>>,
    events: mpsc::Sender<DriverEvent>,
    pending: Arc<Mutex<HashMap<String, oneshot::Sender<ControlReply>>>>,
    writer: WeakSender<WriterMsg>,
    turns: watch::Sender<u64>,
) {
    let mut reader = BufReader::new(stdout);
    let mut line = Vec::new();
    loop {
        match read_capped_line(&mut reader, &mut line, LINE_CAP).await {
            Ok(Line::Read) => {}
            Ok(Line::Overlong) => {
                // `line` holds the start of the skipped line. A tool result lost this way
                // leaves its call open; the turn's end closes it.
                let kind = line_type(&line).unwrap_or("unknown");
                let _ = events
                    .send(DriverEvent::Notice {
                        kind: simmr_driver::NoticeKind::Other,
                        text: format!(
                            "the agent sent a `{kind}` line longer than {LINE_CAP} bytes; it was skipped"
                        ),
                    })
                    .await;
                continue;
            }
            Ok(Line::Eof) | Err(_) => break,
        }
        let text = String::from_utf8_lossy(&line);
        let value: Option<Value> = serde_json::from_str(&text).ok();
        if let Some(value) = &value {
            if let Some((id, reply)) = control_reply(value)
                && let Some(tx) = lock(&pending).remove(&id)
            {
                let _ = tx.send(reply);
            }
            if value.get("type").and_then(Value::as_str) == Some("control_request") {
                let subtype = value
                    .get("request")
                    .and_then(|request| request.get("subtype"))
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                if subtype != "can_use_tool"
                    && let Some(writer) = writer.upgrade()
                {
                    let request_id = value
                        .get("request_id")
                        .and_then(Value::as_str)
                        .unwrap_or_default();
                    let refusal = wire::error_line(
                        request_id,
                        &format!("Unsupported control request subtype: {subtype}"),
                    );
                    let _ = writer.send(WriterMsg::Line(refusal.to_string())).await;
                }
            }
        }
        let produced = match &value {
            Some(value) => {
                let mut parser = lock(&parser);
                parser.received_value(value)
            }
            None => Vec::new(),
        };
        let ended = lock(&parser).turns_ended();
        turns.send_if_modified(|seen| std::mem::replace(seen, ended) != ended);
        for event in produced {
            match &event {
                DriverEvent::TurnStarted { inputs } => {
                    tracing::debug!(inputs = inputs.len(), "turn started");
                }
                DriverEvent::TurnEnded { reason, .. } => {
                    tracing::debug!(?reason, "turn ended");
                }
                DriverEvent::SessionEnded { exit } => {
                    tracing::debug!(?exit, "the agent process ended");
                }
                _ => {}
            }
            if events.send(event).await.is_err() {
                return;
            }
        }
    }
    // No answer will come any more: release everything waiting on one.
    lock(&pending).clear();
}

/// The most bytes of one agent line the reader keeps.
const LINE_CAP: usize = 16 * 1024 * 1024;

/// How much of an overlong line is kept to name its type.
const OVERLONG_PREFIX: usize = 256;

/// What reading one line produced.
#[derive(Debug, PartialEq, Eq)]
enum Line {
    /// A line, in the buffer.
    Read,
    /// A line longer than the cap, dropped; the buffer holds its first
    /// [`OVERLONG_PREFIX`] bytes.
    Overlong,
    /// The end of the stream.
    Eof,
}

/// The `type` of a line from its first bytes, when it is the first field, as Claude Code
/// writes it.
fn line_type(start: &[u8]) -> Option<&str> {
    let rest = start.strip_prefix(br#"{"type":""#)?;
    let end = rest.iter().position(|byte| *byte == b'"')?;
    std::str::from_utf8(&rest[..end]).ok()
}

/// Reads one `\n`-terminated line, keeping at most `cap` bytes of it.
async fn read_capped_line(
    reader: &mut (impl tokio::io::AsyncBufRead + Unpin),
    line: &mut Vec<u8>,
    cap: usize,
) -> std::io::Result<Line> {
    line.clear();
    let mut overlong = false;
    loop {
        let mut consumed = 0;
        let mut found = false;
        let mut eof = false;
        {
            let available = reader.fill_buf().await?;
            if available.is_empty() {
                eof = true;
            } else if let Some(position) = available.iter().position(|byte| *byte == b'\n') {
                consumed = position + 1;
                found = true;
                push_capped(line, &available[..position], &mut overlong, cap);
            } else {
                consumed = available.len();
                push_capped(line, available, &mut overlong, cap);
            }
        }
        if eof {
            return Ok(if overlong {
                Line::Overlong
            } else if line.is_empty() {
                Line::Eof
            } else {
                Line::Read
            });
        }
        reader.consume(consumed);
        if found {
            return Ok(if overlong { Line::Overlong } else { Line::Read });
        }
    }
}

/// Appends to a line while it fits in `cap`, remembering that it no longer does. An
/// overlong line keeps only its first [`OVERLONG_PREFIX`] bytes.
fn push_capped(line: &mut Vec<u8>, chunk: &[u8], overlong: &mut bool, cap: usize) {
    if !*overlong && line.len().saturating_add(chunk.len()) <= cap {
        line.extend_from_slice(chunk);
        return;
    }
    *overlong = true;
    let keep = OVERLONG_PREFIX.saturating_sub(line.len()).min(chunk.len());
    line.extend_from_slice(&chunk[..keep]);
    line.truncate(OVERLONG_PREFIX);
}

/// What the supervisor shares with the rest of the session.
struct Supervision {
    process: Arc<ProcessState>,
    parser: Arc<Mutex<StreamParser>>,
    events: mpsc::Sender<DriverEvent>,
    exit: watch::Sender<Option<ExitInfo>>,
    ring: Arc<Mutex<RingBuffer>>,
}

/// Waits for the child, drains the readers, closes the stream and records the exit.
///
/// The [`SpawnedChild`] stays here until it has been waited on; its registration releases
/// the pid only then.
async fn supervise(
    mut child: SpawnedChild,
    mut reader: JoinHandle<()>,
    mut stderr: JoinHandle<()>,
    shared: Supervision,
) {
    let Supervision {
        process,
        parser,
        events,
        exit,
        ring,
    } = shared;
    let exit_info = match child.wait().await {
        Ok(status) => exit_of(&status),
        Err(err) => {
            tracing::warn!(error = %err, "waiting for the agent failed");
            ExitInfo::default()
        }
    };
    // From here on no signal may reach the group: its id can be given to another
    // process once the child is reaped.
    process.reaped.store(true, Ordering::SeqCst);
    tracing::debug!(?exit_info, "the agent exited");
    // A surviving grandchild can hold the pipes open after the agent itself is gone.
    if tokio::time::timeout(Duration::from_secs(2), &mut reader)
        .await
        .is_err()
    {
        reader.abort();
    }
    if tokio::time::timeout(Duration::from_secs(1), &mut stderr)
        .await
        .is_err()
    {
        stderr.abort();
    }
    let tail = lock(&ring).tail();
    let closed = {
        let mut parser = lock(&parser);
        parser.exited(exit_info, &tail)
    };
    for event in closed {
        if events.send(event).await.is_err() {
            break;
        }
    }
    let _ = exit.send(Some(exit_info));
}

/// How a process ended.
fn exit_of(status: &std::process::ExitStatus) -> ExitInfo {
    use std::os::unix::process::ExitStatusExt as _;
    ExitInfo {
        code: status.code(),
        signal: status.signal(),
    }
}

/// Sends a signal to the agent's process group, so tool children get it too. Does
/// nothing once the child has been reaped.
fn signal_group(process: &ProcessState, signal: Signal) {
    if process.reaped.load(Ordering::SeqCst) {
        return;
    }
    let Some(group) = process.group.and_then(|group| i32::try_from(group).ok()) else {
        return;
    };
    let _ = nix::sys::signal::kill(nix::unistd::Pid::from_raw(-group), signal);
}

/// The last bytes of a stream, up to its capacity.
#[derive(Debug)]
struct RingBuffer {
    bytes: Vec<u8>,
    capacity: usize,
}

impl RingBuffer {
    fn new(capacity: usize) -> Self {
        Self {
            bytes: Vec::with_capacity(capacity),
            capacity,
        }
    }

    fn push(&mut self, chunk: &[u8]) {
        if chunk.len() >= self.capacity {
            self.bytes.clear();
            self.bytes
                .extend_from_slice(&chunk[chunk.len().saturating_sub(self.capacity)..]);
            return;
        }
        let overflow = self
            .bytes
            .len()
            .saturating_add(chunk.len())
            .saturating_sub(self.capacity);
        if overflow > 0 {
            self.bytes.drain(..overflow);
        }
        self.bytes.extend_from_slice(chunk);
    }

    fn tail(&self) -> String {
        String::from_utf8_lossy(&self.bytes).into_owned()
    }
}

/// The models of an `initialize` answer.
fn models_of(payload: &Value) -> Vec<ModelInfo> {
    payload
        .get("models")
        .and_then(Value::as_array)
        .map(|models| {
            models
                .iter()
                .filter_map(|model| {
                    let id = model.get("value").and_then(Value::as_str)?;
                    let efforts = model
                        .get("supportedEffortLevels")
                        .and_then(Value::as_array)
                        .map(|levels| {
                            levels
                                .iter()
                                .filter_map(Value::as_str)
                                .filter_map(crate::parse::effort_of)
                                .collect()
                        })
                        .unwrap_or_default();
                    Some(ModelInfo {
                        id: ModelId(id.to_owned()),
                        display_name: model
                            .get("displayName")
                            .and_then(Value::as_str)
                            .unwrap_or(id)
                            .to_owned(),
                        efforts,
                        context_window: None,
                    })
                })
                .collect()
        })
        .unwrap_or_default()
}

/// How the agent is signed in, from its `initialize` answer.
fn account_of(payload: &Value) -> AccountKind {
    let Some(account) = payload.get("account").filter(|account| !account.is_null()) else {
        return AccountKind::Unknown;
    };
    match account
        .get("subscriptionType")
        .and_then(Value::as_str)
        .filter(|plan| !plan.is_empty())
    {
        Some(plan) => AccountKind::Subscription {
            plan: plan.to_owned(),
        },
        None => match account.get("apiProvider").and_then(Value::as_str) {
            Some(provider) if provider.contains("bedrock") || provider.contains("vertex") => {
                AccountKind::Cloud
            }
            Some("firstParty") => AccountKind::ApiKey,
            _ => AccountKind::Unknown,
        },
    }
}

/// The limits of a `get_usage` answer, read defensively: its shape is experimental and
/// varies between calls.
fn limits_of(payload: &Value) -> LimitsReading {
    let rate_limits = payload.get("rate_limits");
    let mut windows = Vec::new();
    if let Some(limits) = rate_limits
        .and_then(|limits| limits.get("limits"))
        .and_then(Value::as_array)
    {
        for limit in limits {
            let kind_name = limit.get("kind").and_then(Value::as_str);
            let kind = match kind_name {
                Some(name) if name.starts_with("session") || name == "five_hour" => {
                    WindowKind::Session
                }
                Some(name) if name.starts_with("weekly") || name == "seven_day" => WindowKind::Week,
                Some(name) => WindowKind::Other(name.to_owned()),
                None => WindowKind::Other("limits".to_owned()),
            };
            windows.push(LimitWindow {
                kind,
                used_pct: limit
                    .get("percent_precise")
                    .or_else(|| limit.get("percent"))
                    .and_then(Value::as_f64)
                    .map(|percent| percent as f32),
                resets_at: limit.get("resets_at").and_then(timestamp_of),
                status: match limit.get("severity").and_then(Value::as_str) {
                    Some("normal") => LimitStatus::Allowed,
                    Some("warning") => LimitStatus::Warning,
                    Some("critical") | Some("exceeded") => LimitStatus::Rejected,
                    _ => LimitStatus::Unknown,
                },
            });
        }
    }
    if windows.is_empty() {
        for (name, kind) in [
            ("five_hour", WindowKind::Session),
            ("seven_day", WindowKind::Week),
        ] {
            let Some(window) = rate_limits.and_then(|limits| limits.get(name)) else {
                continue;
            };
            windows.push(LimitWindow {
                kind,
                used_pct: window
                    .get("utilization")
                    .and_then(Value::as_f64)
                    .map(|percent| percent as f32),
                resets_at: window.get("resets_at").and_then(timestamp_of),
                status: LimitStatus::Unknown,
            });
        }
    }
    if windows.is_empty() {
        LimitsReading::Unknown
    } else {
        LimitsReading::Windows(windows)
    }
}

/// Refuses a reply that does not fit what the request asks for.
fn check_reply_fits(kind: RequestKind, reply: &AgentReply) -> DriverResult<()> {
    let fits = matches!(
        (kind, reply),
        (
            RequestKind::Permission,
            AgentReply::Allow | AgentReply::Deny { .. }
        ) | (RequestKind::Question, AgentReply::Answers(_))
            | (RequestKind::Plan, AgentReply::Plan { .. })
    );
    if fits {
        Ok(())
    } else {
        // The reply's content is left out: it may hold what the user typed.
        Err(DriverError::ReplyMismatch(format!(
            "the reply does not fit a {kind:?} request"
        )))
    }
}

/// A timestamp field: epoch milliseconds as a number, or an ISO-8601 string.
fn timestamp_of(value: &Value) -> Option<Timestamp> {
    value
        .as_i64()
        .or_else(|| value.as_str().and_then(parse_iso_ms))
        .map(Timestamp::new)
}

/// Parses an ISO-8601 timestamp such as `2027-01-01T00:00:00+00:00` into epoch
/// milliseconds. Fractional seconds are read to millisecond precision.
fn parse_iso_ms(text: &str) -> Option<i64> {
    let bytes = text.as_bytes();
    if bytes.len() < 19 {
        return None;
    }
    let number = |range: std::ops::Range<usize>| -> Option<i64> { text.get(range)?.parse().ok() };
    let year = number(0..4)?;
    let month = number(5..7)?;
    let day = number(8..10)?;
    let hour = number(11..13)?;
    let minute = number(14..16)?;
    let second = number(17..19)?;
    if !(1..=12).contains(&month) || !(1..=31).contains(&day) {
        return None;
    }
    let mut rest = text.get(19..)?;
    let mut millis = 0_i64;
    if let Some(fraction) = rest.strip_prefix('.') {
        let digits: String = fraction.chars().take_while(char::is_ascii_digit).collect();
        let padded = format!("{digits:0<3}");
        millis = padded.get(0..3)?.parse().ok()?;
        rest = fraction.get(digits.len()..)?;
    }
    let offset_seconds = match rest {
        "Z" | "" => 0,
        _ => {
            let sign = match rest.as_bytes().first()? {
                b'+' => -1,
                b'-' => 1,
                _ => return None,
            };
            let hours: i64 = rest.get(1..3)?.parse().ok()?;
            let minutes: i64 = rest.get(4..6)?.parse().ok()?;
            sign * (hours * 3600 + minutes * 60)
        }
    };
    let days = days_from_civil(year, month, day);
    let seconds = days
        .saturating_mul(86_400)
        .saturating_add(hour.saturating_mul(3600))
        .saturating_add(minute.saturating_mul(60))
        .saturating_add(second)
        .saturating_add(offset_seconds);
    Some(seconds.saturating_mul(1000).saturating_add(millis))
}

/// Days since 1970-01-01 of a civil date (Howard Hinnant's algorithm).
fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let year = if month <= 2 { year - 1 } else { year };
    let era = if year >= 0 { year } else { year - 399 } / 400;
    let year_of_era = year - era * 400;
    let month_prime = (month + 9) % 12;
    let day_of_year = (153 * month_prime + 2) / 5 + day - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    era * 146_097 + day_of_era - 719_468
}

/// One running Claude Code session.
struct ClaudeSession {
    writer: mpsc::Sender<WriterMsg>,
    parser: Arc<Mutex<StreamParser>>,
    pending: Arc<Mutex<HashMap<String, oneshot::Sender<ControlReply>>>>,
    exit: watch::Receiver<Option<ExitInfo>>,
    /// How many turns the parser has ended, published after each line the agent wrote.
    /// Only wakes waiters: they read the count from the parser.
    turns: watch::Receiver<u64>,
    process: Arc<ProcessState>,
    /// The MCP configuration's directory, kept for its `Drop` (it removes the file).
    _mcp_dir: Option<tempfile::TempDir>,
    next_request: u64,
}

impl Drop for ClaudeSession {
    fn drop(&mut self) {
        if self.exit.borrow().is_some() {
            return;
        }
        self.process.abandoned.store(true, Ordering::SeqCst);
        terminate(&self.process, Some(&self.parser));
    }
}

impl ClaudeSession {
    /// Sends a control request, optionally waiting for its answer. The request is
    /// recorded only once there is room to write it, so a cancelled call records nothing.
    async fn request(
        &mut self,
        subtype: &str,
        mut request: Value,
        wait: bool,
    ) -> DriverResult<Option<ControlReply>> {
        self.next_request = self.next_request.saturating_add(1);
        let id = format!("simmr-{}", self.next_request);
        if let Some(object) = request.as_object_mut() {
            object.insert("subtype".to_owned(), Value::String(subtype.to_owned()));
        }
        let line = json!({"type": "control_request", "request_id": id, "request": request});
        let permit = self
            .writer
            .reserve()
            .await
            .map_err(|_| DriverError::SessionEnded)?;
        // From here to `permit.send` nothing awaits, so a dropped call either recorded
        // and wrote the request, or neither.
        let (tx, rx) = oneshot::channel();
        lock(&self.parser).sent(&line);
        lock(&self.pending).insert(id.clone(), tx);
        permit.send(WriterMsg::Line(line.to_string()));
        if !wait {
            return Ok(None);
        }
        match tokio::time::timeout(self.process.timings.answer, rx).await {
            Ok(Ok(reply)) => Ok(Some(reply)),
            Ok(Err(_)) => Err(DriverError::SessionEnded),
            Err(_) => {
                // No answer is awaited any more: a late one changes nothing.
                lock(&self.pending).remove(&id);
                lock(&self.parser).forget_request(&id);
                Err(DriverError::Protocol(
                    "the agent did not answer a control request".to_owned(),
                ))
            }
        }
    }

    /// Writes one line and records it, with no room to be cancelled in between.
    async fn write_recorded(&self, line: &Value) -> DriverResult<()> {
        let permit = self
            .writer
            .reserve()
            .await
            .map_err(|_| DriverError::SessionEnded)?;
        lock(&self.parser).sent(line);
        permit.send(WriterMsg::Line(line.to_string()));
        Ok(())
    }

    /// Sends a user message.
    async fn send_user(&mut self, input: TurnInput) -> DriverResult<()> {
        let line = wire::user_line(&input)?;
        self.write_recorded(&line).await
    }

    /// Waits for the process to end, up to `timeout`.
    async fn wait_for_exit(&mut self, timeout: Duration) -> Option<ExitInfo> {
        wait_for(&mut self.exit, timeout).await
    }

    /// Whether a turn runs or inputs wait for one, and how many turns have ended, read
    /// together.
    fn busy_and_turns(&self) -> (bool, u64) {
        let parser = lock(&self.parser);
        (parser.busy(), parser.turns_ended())
    }

    /// Watches a turn that was just interrupted, when `seen` turns had ended: if it does
    /// not end within [`Timings::interrupt_grace`], the process is stopped so the engine
    /// can resume it. A turn that starts after it is not watched.
    fn watch_interrupt(&self, seen: u64) {
        let process = Arc::clone(&self.process);
        let parser = Arc::clone(&self.parser);
        let mut turns = self.turns.clone();
        let mut exit = self.exit.clone();
        tokio::spawn(async move {
            let grace = process.timings.interrupt_grace;
            if wait_for_turn_end(&parser, &mut turns, &mut exit, seen, grace).await
                || process.reaped.load(Ordering::SeqCst)
                || process.abandoned.load(Ordering::SeqCst)
            {
                return;
            }
            send_signal(&process, Signal::SIGTERM, Some(&parser));
            tokio::time::sleep(process.timings.stop_step).await;
            if !process.reaped.load(Ordering::SeqCst) {
                send_signal(&process, Signal::SIGKILL, Some(&parser));
            }
        });
    }

    /// Ends the session.
    async fn stop(mut self: Box<Self>, how: Shutdown) -> DriverResult<ExitInfo> {
        let step = self.process.timings.stop_step;
        match how {
            Shutdown::Kill => {
                send_signal(&self.process, Signal::SIGKILL, Some(&self.parser));
                let _ = self.wait_for_exit(step).await;
            }
            Shutdown::Graceful => {
                let (busy, seen) = self.busy_and_turns();
                if busy {
                    let _ = self.request("interrupt", json!({}), false).await;
                    let mut turns = self.turns.clone();
                    let mut exit = self.exit.clone();
                    let _ =
                        wait_for_turn_end(&self.parser, &mut turns, &mut exit, seen, step).await;
                }
                let _ = self.writer.send(WriterMsg::Close).await;
                if self.wait_for_exit(step).await.is_none() {
                    send_signal(&self.process, Signal::SIGTERM, Some(&self.parser));
                    if self.wait_for_exit(step).await.is_none() {
                        send_signal(&self.process, Signal::SIGKILL, Some(&self.parser));
                        let _ = self.wait_for_exit(step).await;
                    }
                }
            }
        }
        let exit = *self.exit.borrow();
        Ok(exit.unwrap_or_default())
    }
}

impl SessionControl for ClaudeSession {
    fn send(&mut self, input: TurnInput) -> BoxFuture<'_, DriverResult<()>> {
        Box::pin(async move { self.send_user(input).await })
    }

    fn respond(
        &mut self,
        req: AgentRequestId,
        reply: AgentReply,
    ) -> BoxFuture<'_, DriverResult<()>> {
        Box::pin(async move {
            let kind = lock(&self.parser)
                .open_request_kind(&req)
                .ok_or_else(|| DriverError::UnknownRequest(req.clone()))?;
            check_reply_fits(kind, &reply)?;
            if let AgentReply::Plan {
                approve: true,
                then_mode: Some(PermissionMode::FullAccess),
                ..
            } = &reply
            {
                return Err(DriverError::Unsupported(
                    "switching to full access without restarting the agent",
                ));
            }
            let input = lock(&self.parser)
                .open_request_input(&req)
                .cloned()
                .ok_or_else(|| DriverError::UnknownRequest(req.clone()))?;
            let line = wire::reply_line(req.as_str(), &input, &reply)?;
            self.write_recorded(&line).await?;
            if let AgentReply::Plan {
                approve: true,
                then_mode: Some(mode),
                ..
            } = reply
            {
                // The CLI emits `system/status {permissionMode:"default"}` as part of
                // handling the approval, so it is processed before this request.
                let answer = self
                    .request(
                        "set_permission_mode",
                        json!({"mode": launch::mode_arg(mode)}),
                        true,
                    )
                    .await?
                    .ok_or_else(|| {
                        DriverError::Protocol("no answer to the permission mode change".to_owned())
                    })?;
                if !answer.success {
                    return Err(DriverError::Refused(answer.error.unwrap_or_else(|| {
                        "the agent refused the permission mode".to_owned()
                    })));
                }
            }
            Ok(())
        })
    }

    fn interrupt(&mut self) -> BoxFuture<'_, DriverResult<()>> {
        Box::pin(async move {
            // The parser knows of inputs sent before the agent printed anything about
            // them, so an interrupt right after `send` is not lost.
            let (busy, seen) = self.busy_and_turns();
            if !busy {
                // Nothing to stop between turns.
                return Ok(());
            }
            self.request("interrupt", json!({}), false).await?;
            self.watch_interrupt(seen);
            Ok(())
        })
    }

    fn configure(&mut self, change: SessionChange) -> BoxFuture<'_, DriverResult<()>> {
        Box::pin(async move {
            let (subtype, request) = match change {
                SessionChange::Model(model) => ("set_model", json!({"model": model.0})),
                SessionChange::Effort(effort) => (
                    "apply_flag_settings",
                    json!({"settings": {"effortLevel": launch::effort_arg(effort)}}),
                ),
                SessionChange::Mode(mode) => (
                    "set_permission_mode",
                    json!({"mode": launch::mode_arg(mode)}),
                ),
            };
            let reply = self.request(subtype, request, true).await?.ok_or_else(|| {
                DriverError::Protocol("no answer to a control request".to_owned())
            })?;
            if reply.success {
                Ok(())
            } else {
                Err(DriverError::Refused(reply.error.unwrap_or_else(|| {
                    "the agent refused the change".to_owned()
                })))
            }
        })
    }

    fn compact(&mut self) -> BoxFuture<'_, DriverResult<()>> {
        Box::pin(async move {
            let input = TurnInput {
                id: InputId::generate(),
                parts: vec![MessagePart::Text {
                    text: "/compact".to_owned(),
                }],
            };
            self.send_user(input).await
        })
    }

    fn query(&mut self, query: SessionQuery) -> BoxFuture<'_, DriverResult<QueryReply>> {
        Box::pin(async move {
            let (subtype, request) = match query {
                SessionQuery::Context => ("get_context_usage", json!({})),
                SessionQuery::Limits => ("get_usage", json!({"skip_behaviors": true})),
                SessionQuery::Settings => ("get_settings", json!({})),
            };
            let reply = self
                .request(subtype, request, true)
                .await?
                .ok_or_else(|| DriverError::Protocol("no answer to a query".to_owned()))?;
            if !reply.success {
                return Err(DriverError::Refused(
                    reply
                        .error
                        .unwrap_or_else(|| "the agent refused the query".to_owned()),
                ));
            }
            let payload = reply.payload.unwrap_or(Value::Null);
            match query {
                SessionQuery::Context => Ok(QueryReply::Context(ContextUse {
                    used: payload
                        .get("totalTokens")
                        .and_then(Value::as_u64)
                        .unwrap_or(0),
                    window: payload
                        .get("maxTokens")
                        .and_then(Value::as_u64)
                        .unwrap_or(0),
                })),
                SessionQuery::Limits => Ok(QueryReply::Limits(limits_of(&payload))),
                SessionQuery::Settings => {
                    let applied = payload.get("applied");
                    Ok(QueryReply::Settings(EffectiveSettings {
                        model: applied
                            .and_then(|applied| applied.get("model"))
                            .and_then(Value::as_str)
                            .map(|model| ModelId(model.to_owned())),
                        effort: applied
                            .and_then(|applied| applied.get("effort"))
                            .and_then(Value::as_str)
                            .and_then(crate::parse::effort_of),
                        mode: applied
                            .and_then(|applied| applied.get("permissionMode"))
                            .and_then(Value::as_str)
                            .and_then(crate::parse::mode_of),
                    }))
                }
            }
        })
    }

    fn shutdown(self: Box<Self>, how: Shutdown) -> BoxFuture<'static, DriverResult<ExitInfo>> {
        Box::pin(async move { self.stop(how).await })
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use simmr_driver::{
        AgentVersion, EnvVars, InterruptCause, LimitsReading, McpServerSpec, NativeSessionId,
        NativeStart, SessionLabels, SessionQuery, ThinkingDisplay, TurnEnd, TurnInput,
    };
    use simmr_proto::Effort;
    use uuid::Uuid;

    use super::*;

    /// Writes a scenario script for the committed fake binary, which runs it with `sh`.
    /// It is data, not an executable, so writing it cannot race another test's spawn.
    fn fake(dir: &Path, body: &str) -> PathBuf {
        let path = dir.join("scenario.sh");
        std::fs::write(&path, format!("set -eu\n{body}")).unwrap();
        path
    }

    /// The committed fake `claude`.
    fn fake_binary() -> PathBuf {
        Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fake/claude")
    }

    fn spec(scenario: &Path, dir: &Path) -> SessionSpec {
        let env: EnvVars = [
            ("PATH", "/usr/bin:/bin"),
            ("HOME", dir.to_string_lossy().as_ref()),
            ("SIMMR_FAKE_SCRIPT", scenario.to_string_lossy().as_ref()),
        ]
        .into_iter()
        .collect();
        SessionSpec {
            env: HostEnv {
                binary: fake_binary(),
                vars: env,
            },
            cwd: dir.to_path_buf(),
            extra_dirs: Vec::new(),
            native: NativeStart::New {
                id: NativeSessionId::new(SESSION),
            },
            model: None,
            effort: None,
            mode: PermissionMode::AskFirst,
            thinking: ThinkingDisplay::Hidden,
            system_append: String::new(),
            mcp: Vec::new(),
            extra_env: EnvVars::new(),
            labels: SessionLabels::default(),
        }
    }

    const SESSION: &str = "11111111-1111-4111-8111-111111111111";

    fn initialize_response(request_id: &str) -> String {
        format!(
            r#"{{"type":"control_response","response":{{"subtype":"success","request_id":"{request_id}","response":{{"claude_code_version":"2.1.345","models":[{{"value":"haiku","displayName":"Haiku","supportedEffortLevels":["low","high"]}}],"account":{{"subscriptionType":"pro","apiProvider":"firstParty"}}}}}}}}"#
        )
    }

    fn input(text: &str) -> TurnInput {
        TurnInput {
            id: InputId::from_uuid(Uuid::from_u128(5)),
            parts: vec![MessagePart::Text {
                text: text.to_owned(),
            }],
        }
    }

    async fn next(session: &mut Session) -> DriverEvent {
        next_event(&mut session.events).await
    }

    /// The next event of a receiver, or a panic after the timeout.
    async fn next_event(events: &mut mpsc::Receiver<DriverEvent>) -> DriverEvent {
        tokio::time::timeout(Duration::from_secs(10), events.recv())
            .await
            .expect("an event within 10 s")
            .expect("the session still sends events")
    }

    /// Collects events until `SessionEnded` or `TurnEnded`, whichever comes first.
    async fn until_turn_end(session: &mut Session) -> Vec<DriverEvent> {
        let mut events = Vec::new();
        loop {
            let event = next(session).await;
            let done = matches!(event, DriverEvent::TurnEnded { .. });
            events.push(event);
            if done {
                return events;
            }
        }
    }

    #[tokio::test]
    async fn a_fake_session_streams_a_turn_and_exits_cleanly() {
        let dir = tempfile::tempdir().unwrap();
        let binary = fake(
            dir.path(),
            &format!(
                r#"read -r first
case "$first" in *'"subtype":"initialize"'*) ;; *) exit 2 ;; esac
printf '%s\n' '{}'
read -r second
case "$second" in *'"type":"user"'*) ;; *) exit 3 ;; esac
printf '%s\n' '{{"type":"system","subtype":"init","session_id":"{}","model":"claude-haiku-5-5","permissionMode":"default"}}'
printf '%s\n' '{{"type":"stream_event","api_message_id":"msg_1","event":{{"type":"message_start","message":{{"id":"msg_1","model":"claude-haiku-5-5","usage":{{"input_tokens":2,"cache_read_input_tokens":10,"cache_creation_input_tokens":0}}}}}}}}'
printf '%s\n' '{{"type":"stream_event","api_message_id":"msg_1","event":{{"type":"content_block_delta","index":0,"delta":{{"type":"text_delta","text":"hi"}}}}}}'
printf '%s\n' '{{"type":"assistant","message":{{"id":"msg_1","model":"claude-haiku-5-5","content":[{{"type":"text","text":"hi"}}],"usage":{{"input_tokens":2,"cache_read_input_tokens":10,"cache_creation_input_tokens":0}}}}}}'
printf '%s\n' '{{"type":"result","subtype":"success","is_error":false,"terminal_reason":"completed","num_turns":1,"usage":{{"input_tokens":2,"output_tokens":1,"cache_read_input_tokens":10}},"model_usage_since_last_result":{{"claude-haiku-5-5":{{"costUSD":0.000002,"costBasis":"list"}}}},"modelUsage":{{"claude-haiku-5-5":{{"contextWindow":1000}}}},"duration_ms":10}}'
while read -r line; do :; done
"#,
                initialize_response(FIRST_REQUEST_ID),
                SESSION
            ),
        );
        let mut session = ClaudeDriver::new()
            .start(spec(&binary, dir.path()))
            .await
            .unwrap();
        assert_eq!(session.info.version, AgentVersion::new(2, 1, 345));
        assert_eq!(session.info.models.len(), 1);
        assert!(matches!(
            session.info.account,
            AccountKind::Subscription { .. }
        ));
        session.control.send(input("hello")).await.unwrap();
        let events = until_turn_end(&mut session).await;
        assert!(matches!(events[0], DriverEvent::TurnStarted { .. }));
        assert!(
            events
                .iter()
                .any(|event| matches!(event, DriverEvent::TextDelta { .. }))
        );
        assert!(
            events
                .iter()
                .any(|event| matches!(event, DriverEvent::ContextUpdated { .. }))
        );
        let exit = session.control.shutdown(Shutdown::Graceful).await.unwrap();
        assert_eq!(exit.code, Some(0));
    }

    #[tokio::test]
    async fn resume_passes_the_session_id_and_knows_the_native_id() {
        let dir = tempfile::tempdir().unwrap();
        let argv = dir.path().join("argv");
        let binary = fake(
            dir.path(),
            &format!(
                r#"printf '%s\n' "$@" > '{}'
read -r first
printf '%s\n' '{}'
while read -r line; do :; done
"#,
                argv.display(),
                initialize_response(FIRST_REQUEST_ID)
            ),
        );
        let mut start = spec(&binary, dir.path());
        start.native = NativeStart::Resume {
            id: NativeSessionId::new(SESSION),
        };
        let session = ClaudeDriver::new().start(start).await.unwrap();
        assert_eq!(session.info.native, Some(NativeSessionId::new(SESSION)));
        let args = std::fs::read_to_string(&argv).unwrap();
        assert!(args.contains("--resume"), "{args}");
        assert!(args.contains(SESSION), "{args}");
        assert!(!args.contains("--session-id"), "{args}");
        session.control.shutdown(Shutdown::Graceful).await.unwrap();
    }

    #[tokio::test]
    async fn interrupt_during_a_tool_call_ends_the_turn() {
        let dir = tempfile::tempdir().unwrap();
        let binary = fake(
            dir.path(),
            &format!(
                r#"read -r first
printf '%s\n' '{}'
read -r second
printf '%s\n' '{{"type":"system","subtype":"init","session_id":"{}","model":"claude-haiku-5-5","permissionMode":"default"}}'
printf '%s\n' '{{"type":"stream_event","api_message_id":"msg_1","event":{{"type":"content_block_start","index":0,"content_block":{{"type":"tool_use","id":"toolu_1","name":"Bash","input":{{}}}}}}}}'
printf '%s\n' '{{"type":"assistant","message":{{"id":"msg_1","model":"claude-haiku-5-5","content":[{{"type":"tool_use","id":"toolu_1","name":"Bash","input":{{"command":"sleep 9"}}}}],"usage":{{"input_tokens":2}}}}}}'
read -r third
case "$third" in *'"subtype":"interrupt"'*) ;; *) exit 4 ;; esac
printf '%s\n' '{{"type":"user","message":{{"content":[{{"type":"tool_result","tool_use_id":"toolu_1","content":"stopped","is_error":true}}]}},"tool_result_meta":[{{"id":"toolu_1","call_ended":"stopped_during_run","non_execution_kind":"user-rejected"}}],"tool_use_result":"User rejected tool use"}}'
printf '%s\n' '{{"type":"result","subtype":"error_during_execution","is_error":true,"terminal_reason":"aborted_tools","num_turns":2,"usage":{{}},"model_usage_since_last_result":{{}},"duration_ms":5}}'
while read -r line; do :; done
"#,
                initialize_response(FIRST_REQUEST_ID),
                SESSION
            ),
        );
        let mut session = ClaudeDriver::new()
            .start(spec(&binary, dir.path()))
            .await
            .unwrap();
        session.control.send(input("run it")).await.unwrap();
        loop {
            if let DriverEvent::ToolCallInput { .. } = next(&mut session).await {
                break;
            }
        }
        session.control.interrupt().await.unwrap();
        let events = until_turn_end(&mut session).await;
        assert!(
            events.iter().any(|event| matches!(
                event,
                DriverEvent::ToolCallFinished {
                    outcome: simmr_proto::ToolOutcome::StoppedDuringRun,
                    ..
                }
            )),
            "{events:?}"
        );
        assert!(
            events.iter().any(|event| matches!(
                event,
                DriverEvent::TurnEnded {
                    reason: TurnEnd::Interrupted(InterruptCause::User),
                    ..
                }
            )),
            "{events:?}"
        );
        session.control.shutdown(Shutdown::Graceful).await.unwrap();
    }

    #[tokio::test]
    async fn a_permission_request_is_answered_with_its_input() {
        let dir = tempfile::tempdir().unwrap();
        let binary = fake(
            dir.path(),
            &format!(
                r#"read -r first
printf '%s\n' '{}'
read -r second
printf '%s\n' '{{"type":"system","subtype":"init","session_id":"{}","model":"claude-haiku-5-5","permissionMode":"default"}}'
printf '%s\n' '{{"type":"assistant","message":{{"id":"msg_1","model":"claude-haiku-5-5","content":[{{"type":"tool_use","id":"toolu_1","name":"Bash","input":{{"command":"touch x","description":"make x"}}}}],"usage":{{"input_tokens":2}}}}}}'
printf '%s\n' '{{"type":"control_request","request_id":"ask-1","request":{{"subtype":"can_use_tool","tool_name":"Bash","tool_use_id":"toolu_1","input":{{"command":"touch x","description":"make x"}},"description":"make x"}}}}'
read -r response
case "$response" in *'"request_id":"ask-1"'*) ;; *) exit 5 ;; esac
case "$response" in *'"behavior":"allow"'*) ;; *) exit 6 ;; esac
case "$response" in *'"updatedInput"'*) ;; *) exit 7 ;; esac
case "$response" in *'"command":"touch x"'*) ;; *) exit 7 ;; esac
case "$response" in *'"description":"make x"'*) ;; *) exit 7 ;; esac
printf '%s\n' '{{"type":"user","message":{{"content":[{{"type":"tool_result","tool_use_id":"toolu_1","content":"done"}}]}},"tool_result_meta":[{{"id":"toolu_1","permission_decision":{{"decision":"accept"}}}}],"tool_use_result":{{"stdout":"done"}}}}'
printf '%s\n' '{{"type":"result","subtype":"success","is_error":false,"terminal_reason":"completed","num_turns":1,"usage":{{}},"model_usage_since_last_result":{{}},"duration_ms":5}}'
while read -r line; do :; done
"#,
                initialize_response(FIRST_REQUEST_ID),
                SESSION
            ),
        );
        let mut session = ClaudeDriver::new()
            .start(spec(&binary, dir.path()))
            .await
            .unwrap();
        session.control.send(input("go")).await.unwrap();
        let req = loop {
            if let DriverEvent::PermissionRequested { req, .. } = next(&mut session).await {
                break req;
            }
        };
        session
            .control
            .respond(req, AgentReply::Allow)
            .await
            .unwrap();
        let events = until_turn_end(&mut session).await;
        assert!(
            events.iter().any(|event| matches!(
                event,
                DriverEvent::ToolCallFinished {
                    outcome: simmr_proto::ToolOutcome::Ok,
                    ..
                }
            )),
            "{events:?}"
        );
        session.control.shutdown(Shutdown::Graceful).await.unwrap();
    }

    #[tokio::test]
    async fn killing_the_session_ends_the_process_group() {
        let dir = tempfile::tempdir().unwrap();
        let grandchild = dir.path().join("grandchild");
        let scenario = fake(
            dir.path(),
            &format!(
                r#"read -r first
printf '%s\n' '{}'
sleep 30 &
echo $! > '{}'
while :; do sleep 1; done
"#,
                initialize_response(FIRST_REQUEST_ID),
                grandchild.display()
            ),
        );
        let session = ClaudeDriver::new()
            .start(spec(&scenario, dir.path()))
            .await
            .unwrap();
        let grandchild = read_when_written(&grandchild).await;
        let exit = session.control.shutdown(Shutdown::Kill).await.unwrap();
        assert_eq!(exit.signal, Some(9), "{exit:?}");
        assert_gone(grandchild.trim()).await;
    }

    #[tokio::test]
    async fn interrupt_during_streaming_ends_the_turn() {
        let dir = tempfile::tempdir().unwrap();
        let binary = fake(
            dir.path(),
            &format!(
                r#"read -r first
printf '%s\n' '{}'
read -r second
printf '%s\n' '{{"type":"system","subtype":"init","session_id":"{}","model":"claude-haiku-5-5","permissionMode":"default"}}'
printf '%s\n' '{{"type":"stream_event","api_message_id":"msg_1","event":{{"type":"content_block_start","index":0,"content_block":{{"type":"text","text":""}}}}}}'
printf '%s\n' '{{"type":"stream_event","api_message_id":"msg_1","event":{{"type":"content_block_delta","index":0,"delta":{{"type":"text_delta","text":"half a sen"}}}}}}'
read -r third
case "$third" in *'"subtype":"interrupt"'*) ;; *) exit 4 ;; esac
printf '%s\n' '{{"type":"user","message":{{"content":"[Request interrupted by user]"}}}}'
printf '%s\n' '{{"type":"result","subtype":"error_during_execution","is_error":true,"terminal_reason":"aborted_streaming","num_turns":1,"usage":{{}},"model_usage_since_last_result":{{}},"duration_ms":5}}'
while read -r line; do :; done
"#,
                initialize_response(FIRST_REQUEST_ID),
                SESSION
            ),
        );
        let mut session = ClaudeDriver::new()
            .start(spec(&binary, dir.path()))
            .await
            .unwrap();
        session.control.send(input("write")).await.unwrap();
        loop {
            if let DriverEvent::TextDelta { .. } = next(&mut session).await {
                break;
            }
        }
        session.control.interrupt().await.unwrap();
        let events = until_turn_end(&mut session).await;
        assert!(
            events.iter().any(|event| matches!(
                event,
                DriverEvent::TurnEnded {
                    reason: TurnEnd::Interrupted(InterruptCause::User),
                    ..
                }
            )),
            "{events:?}"
        );
        session.control.shutdown(Shutdown::Graceful).await.unwrap();
    }

    #[tokio::test]
    async fn interrupt_with_an_open_permission_request_cancels_it() {
        let dir = tempfile::tempdir().unwrap();
        let binary = fake(
            dir.path(),
            &format!(
                r#"read -r first
printf '%s\n' '{}'
read -r second
printf '%s\n' '{{"type":"system","subtype":"init","session_id":"{}","model":"claude-haiku-5-5","permissionMode":"default"}}'
printf '%s\n' '{{"type":"assistant","message":{{"id":"msg_1","model":"claude-haiku-5-5","content":[{{"type":"tool_use","id":"toolu_1","name":"Bash","input":{{"command":"touch x"}}}}],"usage":{{"input_tokens":2}}}}}}'
printf '%s\n' '{{"type":"control_request","request_id":"ask-1","request":{{"subtype":"can_use_tool","tool_name":"Bash","tool_use_id":"toolu_1","input":{{"command":"touch x"}},"description":"make x"}}}}'
read -r third
case "$third" in *'"subtype":"interrupt"'*) ;; *) exit 4 ;; esac
printf '%s\n' '{{"type":"control_cancel_request","request_id":"ask-1"}}'
printf '%s\n' '{{"type":"user","message":{{"content":[{{"type":"tool_result","tool_use_id":"toolu_1","content":"rejected","is_error":true}}]}},"tool_result_meta":[{{"id":"toolu_1","non_execution_kind":"user-rejected"}}],"tool_use_result":"User rejected tool use"}}'
printf '%s\n' '{{"type":"result","subtype":"error_during_execution","is_error":true,"terminal_reason":"aborted_tools","num_turns":1,"usage":{{}},"model_usage_since_last_result":{{}},"duration_ms":5}}'
while read -r line; do :; done
"#,
                initialize_response(FIRST_REQUEST_ID),
                SESSION
            ),
        );
        let mut session = ClaudeDriver::new()
            .start(spec(&binary, dir.path()))
            .await
            .unwrap();
        session.control.send(input("touch x")).await.unwrap();
        loop {
            if let DriverEvent::PermissionRequested { .. } = next(&mut session).await {
                break;
            }
        }
        session.control.interrupt().await.unwrap();
        let events = until_turn_end(&mut session).await;
        assert!(
            events
                .iter()
                .any(|event| matches!(event, DriverEvent::RequestCancelled { .. })),
            "{events:?}"
        );
        assert!(
            events.iter().any(|event| matches!(
                event,
                DriverEvent::ToolCallFinished {
                    outcome: simmr_proto::ToolOutcome::StoppedBeforeRun,
                    ..
                }
            )),
            "{events:?}"
        );
        assert!(
            events.iter().any(|event| matches!(
                event,
                DriverEvent::TurnEnded {
                    reason: TurnEnd::Interrupted(InterruptCause::User),
                    ..
                }
            )),
            "{events:?}"
        );
        session.control.shutdown(Shutdown::Graceful).await.unwrap();
    }

    #[test]
    fn the_mcp_file_is_private() {
        use std::os::unix::fs::PermissionsExt as _;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("mcp.json");
        write_private(&path, &json!({"mcpServers": {}})).unwrap();
        let mode = std::fs::metadata(&path).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600);
        assert_eq!(
            std::fs::read_to_string(&path).unwrap(),
            r#"{"mcpServers":{}}"#
        );
    }

    #[test]
    fn the_ring_keeps_the_end() {
        let mut ring = RingBuffer::new(8);
        ring.push(b"012345");
        ring.push(b"6789");
        assert_eq!(ring.tail(), "23456789");
        ring.push(b"abcdefghijkl");
        assert_eq!(ring.tail(), "efghijkl");
    }

    #[tokio::test]
    async fn a_newer_version_runs_with_a_notice() {
        let dir = tempfile::tempdir().unwrap();
        let binary = fake(
            dir.path(),
            r#"read -r first
printf '%s\n' '{"type":"control_response","response":{"subtype":"success","request_id":"simmr-1","response":{"claude_code_version":"2.1.400","models":[],"account":null}}}'
while read -r line; do :; done
"#,
        );
        let mut session = ClaudeDriver::new()
            .start(spec(&binary, dir.path()))
            .await
            .unwrap();
        assert_eq!(session.info.support, VersionSupport::NewerThanTested);
        match next(&mut session).await {
            DriverEvent::Notice {
                kind: simmr_driver::NoticeKind::NewerThanTested,
                ..
            } => {}
            other => panic!("expected the newer-than-tested notice, got {other:?}"),
        }
        session.control.shutdown(Shutdown::Graceful).await.unwrap();
    }

    #[tokio::test]
    async fn queries_read_the_agents_numbers() {
        let dir = tempfile::tempdir().unwrap();
        let binary = fake(
            dir.path(),
            &format!(
                r#"read -r first
printf '%s\n' '{}'
read -r context
printf '%s\n' '{{"type":"control_response","response":{{"subtype":"success","request_id":"simmr-2","response":{{"totalTokens":120,"maxTokens":1000}}}}}}'
read -r limits
printf '%s\n' '{{"type":"control_response","response":{{"subtype":"success","request_id":"simmr-3","response":{{"rate_limits":{{"seven_day":{{"utilization":42}}}}}}}}}}'
read -r settings
printf '%s\n' '{{"type":"control_response","response":{{"subtype":"success","request_id":"simmr-4","response":{{"applied":{{"model":"claude-haiku-5-5","effort":"high"}}}}}}}}'
while read -r line; do :; done
"#,
                initialize_response(FIRST_REQUEST_ID)
            ),
        );
        let mut session = ClaudeDriver::new()
            .start(spec(&binary, dir.path()))
            .await
            .unwrap();
        assert_eq!(
            session.control.query(SessionQuery::Context).await.unwrap(),
            QueryReply::Context(ContextUse {
                used: 120,
                window: 1000
            })
        );
        match session.control.query(SessionQuery::Limits).await.unwrap() {
            QueryReply::Limits(LimitsReading::Windows(windows)) => {
                assert_eq!(windows.len(), 1);
                assert_eq!(windows[0].kind, WindowKind::Week);
                assert_eq!(windows[0].used_pct, Some(42.0));
            }
            other => panic!("unexpected limits: {other:?}"),
        }
        match session.control.query(SessionQuery::Settings).await.unwrap() {
            QueryReply::Settings(settings) => {
                assert_eq!(settings.model, Some(ModelId("claude-haiku-5-5".to_owned())));
                assert_eq!(settings.effort, Some(Effort::High));
            }
            other => panic!("unexpected settings: {other:?}"),
        }
        session.control.shutdown(Shutdown::Graceful).await.unwrap();
    }

    /// Polls for a file a scenario wrote.
    async fn read_when_written(path: &Path) -> String {
        for _ in 0..200 {
            if let Ok(text) = std::fs::read_to_string(path)
                && !text.is_empty()
            {
                return text;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!("{} was never written", path.display());
    }

    /// Polls until a process is gone.
    #[cfg(target_os = "linux")]
    async fn assert_gone(pid: &str) {
        for _ in 0..250 {
            if !Path::new(&format!("/proc/{pid}")).exists() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!("process {pid} is still there");
    }

    /// Polls until a process is gone. Only Linux has `/proc`, so elsewhere there is
    /// nothing to check.
    #[cfg(not(target_os = "linux"))]
    async fn assert_gone(_pid: &str) {}

    /// The environment of a probe against `binary`, which runs `scenario` when given.
    fn probe_env(binary: &Path, dir: &Path, scenario: Option<&Path>) -> HostEnv {
        let mut vars: EnvVars = [
            ("PATH", "/usr/bin:/bin"),
            ("HOME", dir.to_string_lossy().as_ref()),
        ]
        .into_iter()
        .collect();
        if let Some(scenario) = scenario {
            vars.set("SIMMR_FAKE_SCRIPT", scenario.to_string_lossy().as_ref());
        }
        HostEnv {
            binary: binary.to_path_buf(),
            vars,
        }
    }

    #[tokio::test]
    async fn probe_reports_a_missing_binary_as_a_successful_probe() {
        let dir = tempfile::tempdir().unwrap();
        let env = probe_env(&dir.path().join("missing"), dir.path(), None);
        let probe = ClaudeDriver::new().probe(&env).await.unwrap();
        assert!(!probe.installed);
        assert_eq!(probe.path, None);
        assert_eq!(probe.version, None);
        assert_eq!(probe.support, VersionSupport::TooOld);
        assert!(probe.models.is_empty());
    }

    #[tokio::test]
    async fn a_probe_lists_the_documented_models() {
        let dir = tempfile::tempdir().unwrap();
        let scenario = fake(dir.path(), "echo '2.1.346 (Claude Code)'\n");
        let env = probe_env(&fake_binary(), dir.path(), Some(&scenario));
        let probe = ClaudeDriver::new().probe(&env).await.unwrap();
        let ids: Vec<&str> = probe
            .models
            .iter()
            .map(|model| model.id.0.as_str())
            .collect();
        assert_eq!(
            ids,
            ["sonnet", "opus", "haiku"],
            "the CLI's aliases, the menu's default first"
        );
        assert!(
            probe
                .models
                .iter()
                .all(|model| model.efforts.contains(&Effort::High)),
            "each with its effort levels"
        );
    }

    #[tokio::test]
    async fn probe_reports_a_too_old_agent_as_a_successful_probe() {
        let dir = tempfile::tempdir().unwrap();
        let scenario = fake(dir.path(), "echo '2.1.300 (Claude Code)'\n");
        let env = probe_env(&fake_binary(), dir.path(), Some(&scenario));
        let probe = ClaudeDriver::new().probe(&env).await.unwrap();
        assert!(probe.installed);
        assert_eq!(probe.version, Some(AgentVersion::new(2, 1, 300)));
        assert_eq!(probe.support, VersionSupport::TooOld);
    }

    #[tokio::test]
    async fn probe_refuses_a_version_command_that_fails() {
        let dir = tempfile::tempdir().unwrap();
        let scenario = fake(
            dir.path(),
            "echo '2.1.345 (Claude Code)'\necho 'broken install' >&2\nexit 3\n",
        );
        let env = probe_env(&fake_binary(), dir.path(), Some(&scenario));
        match ClaudeDriver::new().probe(&env).await {
            Err(error @ DriverError::StartFailed { .. }) => {
                assert!(!error.to_string().contains("broken install"), "{error}");
                let DriverError::StartFailed { stderr_tail, .. } = error else {
                    unreachable!()
                };
                assert!(stderr_tail.as_str().contains("broken install"));
            }
            other => panic!("expected a start failure, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn probe_reads_at_most_4_kib_of_output() {
        let dir = tempfile::tempdir().unwrap();
        // The version comes after 5000 spaces: past the cap, so it is never read.
        let scenario = fake(
            dir.path(),
            "head -c 5000 /dev/zero | tr '\\0' ' '\necho '2.1.345 (Claude Code)'\n",
        );
        let env = probe_env(&fake_binary(), dir.path(), Some(&scenario));
        match ClaudeDriver::new().probe(&env).await {
            Err(DriverError::StartFailed { .. }) => {}
            other => panic!("expected a start failure, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn probe_keeps_at_most_4_kib_of_stderr() {
        let dir = tempfile::tempdir().unwrap();
        let scenario = fake(
            dir.path(),
            "head -c 10000 /dev/zero | tr '\\0' 'e' >&2\nexit 1\n",
        );
        let env = probe_env(&fake_binary(), dir.path(), Some(&scenario));
        match ClaudeDriver::new().probe(&env).await {
            Err(DriverError::StartFailed { stderr_tail, .. }) => {
                let kept = stderr_tail.as_str().matches("eeee").count() * 4;
                assert!(kept > 4000 && kept <= 4096, "{kept} bytes of stderr kept");
            }
            other => panic!("expected a start failure, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn start_reports_a_missing_binary_as_unavailable() {
        let dir = tempfile::tempdir().unwrap();
        let mut start = spec(&dir.path().join("unused"), dir.path());
        start.env.binary = dir.path().join("missing");
        match ClaudeDriver::new().start(start).await {
            Err(DriverError::Unavailable(Unavailable::NotInstalled)) => {}
            other => panic!("expected NotInstalled, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn probe_gives_up_on_a_hanging_binary() {
        let dir = tempfile::tempdir().unwrap();
        let pid_file = dir.path().join("pid");
        let scenario = fake(
            dir.path(),
            &format!("echo $$ > '{}'\nexec sleep 30\n", pid_file.display()),
        );
        let env = probe_env(&fake_binary(), dir.path(), Some(&scenario));
        let started = std::time::Instant::now();
        match ClaudeDriver::new().probe(&env).await {
            Err(DriverError::Protocol(_)) => {}
            other => panic!("expected a protocol error, got {other:?}"),
        }
        assert!(started.elapsed() < Duration::from_secs(8));
        let pid = read_when_written(&pid_file).await;
        assert_gone(pid.trim()).await;
    }

    #[tokio::test]
    async fn probe_refuses_unreadable_output() {
        let dir = tempfile::tempdir().unwrap();
        let scenario = fake(dir.path(), "echo 'not a version at all'\n");
        let env = probe_env(&fake_binary(), dir.path(), Some(&scenario));
        match ClaudeDriver::new().probe(&env).await {
            Err(DriverError::Protocol(_)) => {}
            other => panic!("expected a protocol error, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn dropping_an_idle_session_kills_the_agent() {
        let dir = tempfile::tempdir().unwrap();
        let pid_file = dir.path().join("pid");
        let scenario = fake(
            dir.path(),
            &format!(
                r#"echo $$ > '{}'
read -r first
printf '%s\n' '{}'
while :; do sleep 1; done
"#,
                pid_file.display(),
                initialize_response(FIRST_REQUEST_ID)
            ),
        );
        let session = ClaudeDriver::new()
            .start(spec(&scenario, dir.path()))
            .await
            .unwrap();
        let pid = read_when_written(&pid_file).await;
        drop(session);
        assert_gone(pid.trim()).await;
    }

    #[tokio::test]
    async fn dropping_a_session_during_the_handshake_kills_the_agent() {
        let dir = tempfile::tempdir().unwrap();
        let pid_file = dir.path().join("pid");
        let scenario = fake(
            dir.path(),
            &format!(
                "echo $$ > '{}'\nwhile :; do sleep 1; done\n",
                pid_file.display()
            ),
        );
        let driver = ClaudeDriver::new();
        let start = driver.start(spec(&scenario, dir.path()));
        assert!(
            tokio::time::timeout(Duration::from_millis(300), start)
                .await
                .is_err()
        );
        let pid = read_when_written(&pid_file).await;
        assert_gone(pid.trim()).await;
    }

    /// A spec with one MCP server whose environment holds a token.
    fn with_mcp(mut spec: SessionSpec) -> SessionSpec {
        spec.mcp = vec![McpServerSpec {
            name: "simmr".to_owned(),
            command: PathBuf::from("/usr/bin/simmr-mcp"),
            args: vec!["--stdio".to_owned()],
            env: [("TOKEN", "canary-token")].into_iter().collect(),
        }];
        spec
    }

    /// The MCP path the scenario saw on its command line.
    fn mcp_path(argv: &Path) -> PathBuf {
        std::fs::read_to_string(argv)
            .unwrap()
            .lines()
            .find_map(|line| line.strip_prefix("--mcp-config="))
            .map(PathBuf::from)
            .expect("the mcp config path in argv")
    }

    #[tokio::test]
    async fn the_mcp_config_is_private_in_argv_and_removed_on_shutdown() {
        use std::os::unix::fs::PermissionsExt as _;
        let dir = tempfile::tempdir().unwrap();
        let argv = dir.path().join("argv");
        let scenario = fake(
            dir.path(),
            &format!(
                r#"printf '%s\n' "$@" > '{}'
read -r first
printf '%s\n' '{}'
while read -r line; do :; done
"#,
                argv.display(),
                initialize_response(FIRST_REQUEST_ID)
            ),
        );
        let session = ClaudeDriver::new()
            .start(with_mcp(spec(&scenario, dir.path())))
            .await
            .unwrap();
        let args = read_when_written(&argv).await;
        assert!(!args.contains("canary-token"), "{args}");
        let path = mcp_path(&argv);
        let metadata = std::fs::metadata(&path).unwrap();
        assert_eq!(metadata.permissions().mode() & 0o777, 0o600);
        let parent = path.parent().unwrap();
        assert_eq!(
            std::fs::metadata(parent).unwrap().permissions().mode() & 0o777,
            0o700
        );
        assert!(
            std::fs::read_to_string(&path)
                .unwrap()
                .contains("canary-token")
        );
        session.control.shutdown(Shutdown::Graceful).await.unwrap();
        assert!(!path.exists(), "the file is removed at shutdown");
    }

    #[tokio::test]
    async fn the_mcp_config_is_removed_when_start_fails() {
        let dir = tempfile::tempdir().unwrap();
        let argv = dir.path().join("argv");
        let scenario = fake(
            dir.path(),
            &format!(
                r#"printf '%s\n' "$@" > '{}'
echo 'not json'
echo 'the tail of stderr' >&2
exit 1
"#,
                argv.display()
            ),
        );
        match ClaudeDriver::new()
            .start(with_mcp(spec(&scenario, dir.path())))
            .await
        {
            Err(error @ DriverError::StartFailed { .. }) => {
                assert!(!format!("{error} {error:?}").contains("the tail of stderr"));
                let DriverError::StartFailed { stderr_tail, .. } = error else {
                    unreachable!()
                };
                assert!(stderr_tail.as_str().contains("the tail of stderr"));
            }
            other => panic!("expected a start failure, got {other:?}"),
        }
        assert!(!mcp_path(&argv).exists(), "the file is removed on error");
    }

    #[tokio::test]
    async fn the_mcp_config_is_removed_when_the_session_is_dropped() {
        let dir = tempfile::tempdir().unwrap();
        let argv = dir.path().join("argv");
        let scenario = fake(
            dir.path(),
            &format!(
                r#"printf '%s\n' "$@" > '{}'
read -r first
printf '%s\n' '{}'
while read -r line; do :; done
"#,
                argv.display(),
                initialize_response(FIRST_REQUEST_ID)
            ),
        );
        let session = ClaudeDriver::new()
            .start(with_mcp(spec(&scenario, dir.path())))
            .await
            .unwrap();
        let path = mcp_path(&argv);
        drop(session);
        assert!(!path.exists(), "the file is removed on drop");
    }

    /// A scenario that raises a plan and then waits for one answer.
    fn plan_scenario(dir: &Path) -> PathBuf {
        fake(
            dir,
            &format!(
                r##"read -r first
printf '%s\n' '{}'
read -r second
printf '%s\n' '{{"type":"system","subtype":"init","session_id":"{}","model":"claude-haiku-5-5","permissionMode":"plan"}}'
printf '%s\n' '{{"type":"assistant","message":{{"id":"msg_1","model":"claude-haiku-5-5","content":[{{"type":"tool_use","id":"toolu_1","name":"ExitPlanMode","input":{{"plan":"# Plan"}}}}],"usage":{{"input_tokens":2}}}}}}'
printf '%s\n' '{{"type":"control_request","request_id":"plan-1","request":{{"subtype":"can_use_tool","tool_name":"ExitPlanMode","tool_use_id":"toolu_1","input":{{"plan":"# Plan"}}}}}}'
read -r answer
case "$answer" in *'"request_id":"plan-1"'*) ;; *) exit 5 ;; esac
case "$answer" in *'"behavior":"allow"'*) ;; *) exit 6 ;; esac
read -r mode
case "$mode" in *'"subtype":"set_permission_mode"'*) ;; *) exit 7 ;; esac
case "$mode" in *'"mode":"acceptEdits"'*) ;; *) exit 8 ;; esac
printf '%s\n' '{{"type":"control_response","response":{{"subtype":"success","request_id":"simmr-2","response":{{"mode":"acceptEdits"}}}}}}'
printf '%s\n' '{{"type":"result","subtype":"success","is_error":false,"terminal_reason":"completed","num_turns":1,"usage":{{}},"model_usage_since_last_result":{{}},"duration_ms":5}}'
while read -r line; do :; done
"##,
                initialize_response(FIRST_REQUEST_ID),
                SESSION
            ),
        )
    }

    #[tokio::test]
    async fn a_plan_then_mode_is_applied_and_full_access_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let scenario = plan_scenario(dir.path());
        let mut session = ClaudeDriver::new()
            .start(spec(&scenario, dir.path()))
            .await
            .unwrap();
        session.control.send(input("plan it")).await.unwrap();
        let req = loop {
            if let DriverEvent::PlanReady { req, .. } = next(&mut session).await {
                break req;
            }
        };
        // A permission reply does not fit a plan, and nothing is written for it.
        assert!(matches!(
            session
                .control
                .respond(req.clone(), AgentReply::Allow)
                .await,
            Err(DriverError::ReplyMismatch(_))
        ));
        // Full access needs a restart, not a mode switch.
        assert!(matches!(
            session
                .control
                .respond(
                    req.clone(),
                    AgentReply::Plan {
                        approve: true,
                        then_mode: Some(PermissionMode::FullAccess),
                        note: None,
                    }
                )
                .await,
            Err(DriverError::Unsupported(_))
        ));
        // The mode change is sent and its answer awaited.
        session
            .control
            .respond(
                req,
                AgentReply::Plan {
                    approve: true,
                    then_mode: Some(PermissionMode::AcceptEdits),
                    note: None,
                },
            )
            .await
            .unwrap();
        session.control.shutdown(Shutdown::Graceful).await.unwrap();
    }

    #[tokio::test]
    async fn interrupt_between_turns_writes_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("log");
        let scenario = fake(
            dir.path(),
            &format!(
                r#"read -r first
printf '%s\n' '{}'
while read -r line; do printf '%s\n' "$line" >> '{}'; done
"#,
                initialize_response(FIRST_REQUEST_ID),
                log.display()
            ),
        );
        let mut session = ClaudeDriver::new()
            .start(spec(&scenario, dir.path()))
            .await
            .unwrap();
        session.control.interrupt().await.unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(!log.exists(), "no interrupt line reached the agent");
        session.control.shutdown(Shutdown::Graceful).await.unwrap();
    }

    #[tokio::test]
    async fn sigterm_during_a_tool_call_reports_stopped_during_run() {
        let dir = tempfile::tempdir().unwrap();
        let tool_result = dir.path().join("tool_result.jsonl");
        std::fs::write(
            &tool_result,
            r#"{"type":"user","message":{"content":[{"type":"tool_result","tool_use_id":"toolu_1","content":"stopped","is_error":true}]},"tool_use_result":"Error: stopped"}
"#,
        )
        .unwrap();
        let scenario = fake(
            dir.path(),
            &format!(
                r#"read -r first
printf '%s\n' '{}'
read -r second
printf '%s\n' '{{"type":"system","subtype":"init","session_id":"{}","model":"claude-haiku-5-5","permissionMode":"default"}}'
printf '%s\n' '{{"type":"assistant","message":{{"id":"msg_1","model":"claude-haiku-5-5","content":[{{"type":"tool_use","id":"toolu_1","name":"Bash","input":{{"command":"sleep 9"}}}}],"usage":{{"input_tokens":2}}}}}}'
trap 'cat "{}"; exit 143' TERM
while :; do sleep 1; done
"#,
                initialize_response(FIRST_REQUEST_ID),
                SESSION,
                tool_result.display()
            ),
        );
        let mut session = ClaudeDriver::new()
            .start(spec(&scenario, dir.path()))
            .await
            .unwrap();
        session.control.send(input("run")).await.unwrap();
        loop {
            if let DriverEvent::ToolCallInput { .. } = next(&mut session).await {
                break;
            }
        }
        // Dropping the session sends SIGTERM to the group, and the tool result that
        // follows is classified as stopped, not failed.
        let Session {
            control,
            mut events,
            ..
        } = session;
        drop(control);
        let mut seen = Vec::new();
        loop {
            let event = next_event(&mut events).await;
            let ended = matches!(event, DriverEvent::SessionEnded { .. });
            seen.push(event);
            if ended {
                break;
            }
        }
        assert!(
            seen.iter().any(|event| matches!(
                event,
                DriverEvent::ToolCallFinished {
                    outcome: simmr_proto::ToolOutcome::StoppedDuringRun,
                    ..
                }
            )),
            "{seen:?}"
        );
    }

    /// A session with no process behind it, writing to `writer`.
    fn test_session(
        writer: mpsc::Sender<WriterMsg>,
        parser: Arc<Mutex<StreamParser>>,
    ) -> ClaudeSession {
        let (exit_tx, exit) = watch::channel(None);
        // A process that already ended: nothing is signalled when the session drops.
        exit_tx.send_replace(Some(ExitInfo::default()));
        let (_turns_tx, turns) = watch::channel(0);
        ClaudeSession {
            writer,
            parser,
            pending: Arc::default(),
            exit,
            turns,
            process: ProcessState::new(None, FAST),
            _mcp_dir: None,
            next_request: 0,
        }
    }

    #[tokio::test]
    async fn a_dropped_write_records_nothing() {
        let (writer, mut lines) = mpsc::channel(1);
        writer.send(WriterMsg::Close).await.unwrap();
        let parser = Arc::new(Mutex::new(StreamParser::new(None)));
        let session = test_session(writer, Arc::clone(&parser));
        let line = json!({"type": "user", "uuid": Uuid::from_u128(9).to_string()});
        let mut write = Box::pin(session.write_recorded(&line));
        assert!(
            tokio::time::timeout(Duration::from_millis(50), &mut write)
                .await
                .is_err()
        );
        drop(write);
        let _ = lines.recv().await;
        let events = lock(&parser).received_value(&json!({
            "type": "system", "subtype": "init", "session_id": "s"
        }));
        assert!(
            events.iter().all(
                |event| !matches!(event, DriverEvent::TurnStarted { inputs } if !inputs.is_empty())
            ),
            "{events:?}"
        );
        drop(session);
    }

    /// Short waits, so the watchdog and the stopping steps can be tested quickly.
    const FAST: Timings = Timings {
        interrupt_grace: Duration::from_secs(1),
        stop_step: Duration::from_secs(1),
        answer: Duration::from_secs(2),
    };

    /// The untracked spawner, for the tests that do not record spawns.
    const DIRECT: DirectSpawner = DirectSpawner;

    #[test]
    fn the_standard_waits_are_10_5_and_10_seconds() {
        assert_eq!(Timings::STANDARD.interrupt_grace, Duration::from_secs(10));
        assert_eq!(Timings::STANDARD.stop_step, Duration::from_secs(5));
        assert_eq!(Timings::STANDARD.answer, Duration::from_secs(10));
    }

    fn input_n(n: u128, text: &str) -> TurnInput {
        TurnInput {
            id: InputId::from_uuid(Uuid::from_u128(n)),
            parts: vec![MessagePart::Text {
                text: text.to_owned(),
            }],
        }
    }

    /// A spawner that records every process it starts, then starts it untracked.
    #[derive(Clone, Default)]
    struct Recording {
        inner: DirectSpawner,
        spawns: Arc<Mutex<Vec<(String, SessionLabels)>>>,
    }

    impl ProcessSpawner for Recording {
        fn spawn(
            &self,
            command: &mut Command,
            label: &SessionLabels,
        ) -> std::io::Result<SpawnedChild> {
            let std_command = command.as_std();
            let mut line = std_command.get_program().to_string_lossy().into_owned();
            for arg in std_command.get_args() {
                line.push(' ');
                line.push_str(&arg.to_string_lossy());
            }
            lock(&self.spawns).push((line, *label));
            self.inner.spawn(command, label)
        }
    }

    #[tokio::test]
    async fn the_agent_and_its_version_probe_go_through_the_spawner() {
        let dir = tempfile::tempdir().unwrap();
        let scenario = fake(
            dir.path(),
            &format!(
                r#"if [ "$1" = "--version" ]; then
echo '2.1.345 (Claude Code)'
exit 0
fi
read -r first
printf '%s\n' '{}'
while read -r line; do :; done
"#,
                initialize_response(FIRST_REQUEST_ID)
            ),
        );
        let recording = Recording::default();
        let driver = ClaudeDriver::new().with_spawner(Arc::new(recording.clone()));
        let env = probe_env(&fake_binary(), dir.path(), Some(&scenario));
        assert_eq!(
            driver.probe(&env).await.unwrap().version,
            Some(AgentVersion::new(2, 1, 345))
        );
        let labels = SessionLabels {
            session: Some(simmr_proto::SessionId::from_uuid(Uuid::from_u128(0x5e55))),
            chat: Some(simmr_proto::ChatId::from_uuid(Uuid::from_u128(0x0a7))),
        };
        let mut session_spec = spec(&scenario, dir.path());
        session_spec.labels = labels;
        let session = driver.start(session_spec).await.unwrap();
        session.control.shutdown(Shutdown::Graceful).await.unwrap();
        let spawns = lock(&recording.spawns);
        assert_eq!(spawns.len(), 2, "{spawns:?}");
        assert!(spawns[0].0.contains("--version"), "{spawns:?}");
        assert_eq!(
            spawns[0].1,
            SessionLabels::default(),
            "a probe has no labels"
        );
        assert!(!spawns[1].0.contains("--version"), "{spawns:?}");
        assert_eq!(
            spawns[1].1, labels,
            "the session's labels reach the spawner"
        );
    }

    /// A spawner that counts the children it registered and has not released yet.
    #[derive(Clone, Default)]
    struct Registering {
        live: Arc<std::sync::atomic::AtomicUsize>,
    }

    struct Release(Arc<std::sync::atomic::AtomicUsize>);

    impl simmr_driver::ChildRegistration for Release {
        fn unregister(self: Box<Self>) {
            self.0.fetch_sub(1, Ordering::SeqCst);
        }
    }

    impl ProcessSpawner for Registering {
        fn spawn(
            &self,
            command: &mut Command,
            _label: &SessionLabels,
        ) -> std::io::Result<SpawnedChild> {
            let child = command.spawn()?;
            self.live.fetch_add(1, Ordering::SeqCst);
            SpawnedChild::new(child, Box::new(Release(Arc::clone(&self.live))))
        }
    }

    #[tokio::test]
    async fn every_registration_is_released_once_the_session_ended() {
        let dir = tempfile::tempdir().unwrap();
        let scenario = fake(
            dir.path(),
            &format!(
                r#"if [ "$1" = "--version" ]; then
echo '2.1.345 (Claude Code)'
exit 0
fi
read -r first
printf '%s\n' '{}'
while read -r line; do :; done
"#,
                initialize_response(FIRST_REQUEST_ID)
            ),
        );
        let spawner = Registering::default();
        let driver = ClaudeDriver::new().with_spawner(Arc::new(spawner.clone()));
        let env = probe_env(&fake_binary(), dir.path(), Some(&scenario));
        driver.probe(&env).await.unwrap();
        assert_eq!(spawner.live.load(Ordering::SeqCst), 0, "the probe");
        let session = driver.start(spec(&scenario, dir.path())).await.unwrap();
        session.control.shutdown(Shutdown::Graceful).await.unwrap();
        assert_eq!(spawner.live.load(Ordering::SeqCst), 0, "the agent");
    }

    #[tokio::test]
    async fn a_hung_version_probe_releases_its_registration() {
        let dir = tempfile::tempdir().unwrap();
        let scenario = fake(dir.path(), "exec sleep 30\n");
        let spawner = Registering::default();
        let driver = ClaudeDriver::new().with_spawner(Arc::new(spawner.clone()));
        let env = probe_env(&fake_binary(), dir.path(), Some(&scenario));
        assert!(matches!(
            driver.probe(&env).await,
            Err(DriverError::Protocol(_))
        ));
        assert_eq!(
            spawner.live.load(Ordering::SeqCst),
            0,
            "the killed probe was waited on and released"
        );
    }

    /// Collects events up to and including `SessionEnded`.
    async fn until_session_end(events: &mut mpsc::Receiver<DriverEvent>) -> Vec<DriverEvent> {
        let mut seen = Vec::new();
        loop {
            let event = next_event(events).await;
            let ended = matches!(event, DriverEvent::SessionEnded { .. });
            seen.push(event);
            if ended {
                return seen;
            }
        }
    }

    /// The exit `SessionEnded` reported.
    fn session_exit(events: &[DriverEvent]) -> ExitInfo {
        events
            .iter()
            .find_map(|event| match event {
                DriverEvent::SessionEnded { exit } => Some(*exit),
                _ => None,
            })
            .expect("a SessionEnded event")
    }

    fn turn_ends(events: &[DriverEvent]) -> Vec<TurnEnd> {
        events
            .iter()
            .filter_map(|event| match event {
                DriverEvent::TurnEnded { reason, .. } => Some(*reason),
                _ => None,
            })
            .collect()
    }

    const INIT_LINE: &str = r#"{"type":"system","subtype":"init","session_id":"11111111-1111-4111-8111-111111111111","model":"claude-haiku-5-5","permissionMode":"default"}"#;
    const TEXT_LINE: &str = r#"{"type":"stream_event","api_message_id":"msg_1","event":{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"half"}}}"#;
    const ABORTED_LINE: &str = r#"{"type":"result","subtype":"error_during_execution","is_error":true,"terminal_reason":"aborted_streaming","num_turns":1,"usage":{},"model_usage_since_last_result":{},"duration_ms":5}"#;
    const SUCCESS_LINE: &str = r#"{"type":"result","subtype":"success","is_error":false,"terminal_reason":"completed","num_turns":1,"usage":{},"model_usage_since_last_result":{},"duration_ms":5}"#;

    #[tokio::test]
    async fn interrupt_right_after_send_reaches_the_agent() {
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("log");
        let scenario = fake(
            dir.path(),
            &format!(
                r#"read -r first
printf '%s\n' '{}'
read -r second
read -r third
printf '%s\n' "$third" > '{}'
case "$third" in *'"subtype":"interrupt"'*) ;; *) exit 4 ;; esac
printf '%s\n' '{INIT_LINE}'
printf '%s\n' '{ABORTED_LINE}'
while read -r line; do :; done
"#,
                initialize_response(FIRST_REQUEST_ID),
                log.display()
            ),
        );
        let mut session = start(spec(&scenario, dir.path()), FAST, &DIRECT)
            .await
            .unwrap();
        session.control.send(input("go")).await.unwrap();
        session.control.interrupt().await.unwrap();
        let written = read_when_written(&log).await;
        assert!(written.contains(r#""subtype":"interrupt""#), "{written}");
        let events = until_turn_end(&mut session).await;
        assert_eq!(
            turn_ends(&events),
            vec![TurnEnd::Interrupted(InterruptCause::User)],
            "{events:?}"
        );
        session.control.shutdown(Shutdown::Graceful).await.unwrap();
    }

    #[tokio::test]
    async fn the_interrupt_watchdog_spares_the_next_turn() {
        let dir = tempfile::tempdir().unwrap();
        let scenario = fake(
            dir.path(),
            &format!(
                r#"read -r first
printf '%s\n' '{}'
read -r second
printf '%s\n' '{INIT_LINE}'
printf '%s\n' '{TEXT_LINE}'
read -r third
case "$third" in *'"type":"user"'*) ;; *) exit 4 ;; esac
read -r fourth
case "$fourth" in *'"subtype":"interrupt"'*) ;; *) exit 5 ;; esac
printf '%s\n' '{ABORTED_LINE}'
printf '%s\n' '{INIT_LINE}'
sleep 2.5
printf '%s\n' '{SUCCESS_LINE}'
while read -r line; do :; done
"#,
                initialize_response(FIRST_REQUEST_ID),
            ),
        );
        let mut session = start(spec(&scenario, dir.path()), FAST, &DIRECT)
            .await
            .unwrap();
        session.control.send(input_n(1, "first")).await.unwrap();
        loop {
            if let DriverEvent::TextDelta { .. } = next(&mut session).await {
                break;
            }
        }
        session.control.send(input_n(2, "second")).await.unwrap();
        session.control.interrupt().await.unwrap();
        let mut events = until_turn_end(&mut session).await;
        events.extend(until_turn_end(&mut session).await);
        assert_eq!(
            turn_ends(&events),
            vec![
                TurnEnd::Interrupted(InterruptCause::User),
                TurnEnd::Completed
            ],
            "{events:?}"
        );
        let exit = session.control.shutdown(Shutdown::Graceful).await.unwrap();
        assert_eq!(
            exit,
            ExitInfo {
                code: Some(0),
                signal: None
            }
        );
    }

    /// A scenario that streams a turn, takes the interrupt and then never ends the turn.
    fn stuck_after_interrupt(dir: &Path, ignore_term: bool) -> PathBuf {
        let trap = if ignore_term { "trap '' TERM\n" } else { "" };
        fake(
            dir,
            &format!(
                r#"read -r first
printf '%s\n' '{}'
read -r second
printf '%s\n' '{INIT_LINE}'
printf '%s\n' '{TEXT_LINE}'
read -r third
case "$third" in *'"subtype":"interrupt"'*) ;; *) exit 4 ;; esac
{trap}while :; do sleep 1; done
"#,
                initialize_response(FIRST_REQUEST_ID),
            ),
        )
    }

    /// Interrupts a turn of `scenario` and returns every event to the session's end.
    async fn interrupt_and_collect(scenario: &Path, dir: &Path) -> Vec<DriverEvent> {
        let session = start(spec(scenario, dir), FAST, &DIRECT).await.unwrap();
        let Session {
            mut control,
            mut events,
            ..
        } = session;
        control.send(input("go")).await.unwrap();
        loop {
            if let DriverEvent::TextDelta { .. } = next_event(&mut events).await {
                break;
            }
        }
        control.interrupt().await.unwrap();
        let seen = until_session_end(&mut events).await;
        drop(control);
        seen
    }

    #[tokio::test]
    async fn the_interrupt_watchdog_stops_a_turn_that_does_not_end() {
        let dir = tempfile::tempdir().unwrap();
        let scenario = stuck_after_interrupt(dir.path(), false);
        let events = interrupt_and_collect(&scenario, dir.path()).await;
        assert_eq!(turn_ends(&events), vec![TurnEnd::Failed], "{events:?}");
        assert_eq!(session_exit(&events).signal, Some(15), "{events:?}");
    }

    #[tokio::test]
    async fn the_interrupt_watchdog_kills_an_agent_that_ignores_sigterm() {
        let dir = tempfile::tempdir().unwrap();
        let scenario = stuck_after_interrupt(dir.path(), true);
        let events = interrupt_and_collect(&scenario, dir.path()).await;
        assert_eq!(turn_ends(&events), vec![TurnEnd::Failed], "{events:?}");
        assert_eq!(session_exit(&events).signal, Some(9), "{events:?}");
    }

    /// An agent that answers the handshake, then ignores `SIGTERM` and its closed stdin.
    fn deaf_agent(dir: &Path) -> PathBuf {
        fake(
            dir,
            &format!(
                r#"trap '' TERM
read -r first
printf '%s\n' '{}'
while :; do sleep 1; done
"#,
                initialize_response(FIRST_REQUEST_ID),
            ),
        )
    }

    #[tokio::test]
    async fn dropping_a_session_kills_an_agent_that_ignores_sigterm() {
        let dir = tempfile::tempdir().unwrap();
        let scenario = deaf_agent(dir.path());
        let Session {
            control,
            mut events,
            ..
        } = start(spec(&scenario, dir.path()), FAST, &DIRECT)
            .await
            .unwrap();
        drop(control);
        let seen = until_session_end(&mut events).await;
        assert_eq!(session_exit(&seen).signal, Some(9), "{seen:?}");
    }

    #[tokio::test]
    async fn a_graceful_shutdown_kills_an_agent_that_ignores_sigterm() {
        let dir = tempfile::tempdir().unwrap();
        let scenario = deaf_agent(dir.path());
        let session = start(spec(&scenario, dir.path()), FAST, &DIRECT)
            .await
            .unwrap();
        let exit = session.control.shutdown(Shutdown::Graceful).await.unwrap();
        assert_eq!(exit.signal, Some(9), "{exit:?}");
    }

    #[tokio::test]
    async fn a_dropped_interrupt_records_nothing() {
        let (writer, mut lines) = mpsc::channel(1);
        // The channel is full, so the interrupt waits for room and can be dropped there.
        writer.send(WriterMsg::Close).await.unwrap();
        let parser = Arc::new(Mutex::new(StreamParser::new(None)));
        lock(&parser).sent(&json!({
            "type": "user",
            "uuid": Uuid::from_u128(9).to_string(),
            "message": {"role": "user", "content": "go"}
        }));
        let started = lock(&parser).received_value(&json!({
            "type": "system", "subtype": "init", "session_id": "s"
        }));
        assert!(
            started
                .iter()
                .any(|event| matches!(event, DriverEvent::TurnStarted { .. })),
            "{started:?}"
        );
        let mut session = test_session(writer, Arc::clone(&parser));
        {
            let mut call = session.interrupt();
            assert!(
                tokio::time::timeout(Duration::from_millis(50), &mut call)
                    .await
                    .is_err(),
                "the interrupt waits for room"
            );
        }
        assert!(matches!(lines.recv().await, Some(WriterMsg::Close)));
        assert!(lines.try_recv().is_err(), "nothing was written");
        let ended = lock(&parser).received_value(&json!({
            "type": "result", "subtype": "error_during_execution", "is_error": true,
            "terminal_reason": "aborted_streaming"
        }));
        assert_eq!(
            turn_ends(&ended),
            vec![TurnEnd::Interrupted(InterruptCause::Agent)],
            "{ended:?}"
        );
        drop(session);
    }

    #[tokio::test]
    async fn a_request_that_gets_no_answer_is_forgotten() {
        let (writer, mut lines) = mpsc::channel(4);
        let parser = Arc::new(Mutex::new(StreamParser::new(None)));
        let mut session = test_session(writer, Arc::clone(&parser));
        let reply = session.query(SessionQuery::Settings).await;
        assert!(matches!(reply, Err(DriverError::Protocol(_))), "{reply:?}");
        assert!(matches!(lines.try_recv(), Ok(WriterMsg::Line(_))));
        assert_eq!(lock(&parser).awaited_answers(), 0);
        assert!(lock(&session.pending).is_empty());
    }

    #[tokio::test]
    async fn a_refused_plan_mode_is_reported() {
        let dir = tempfile::tempdir().unwrap();
        let scenario = fake(
            dir.path(),
            &format!(
                r##"read -r first
printf '%s\n' '{}'
read -r second
printf '%s\n' '{INIT_LINE}'
printf '%s\n' '{{"type":"assistant","message":{{"id":"msg_1","model":"claude-haiku-5-5","content":[{{"type":"tool_use","id":"toolu_1","name":"ExitPlanMode","input":{{"plan":"# Plan"}}}}],"usage":{{"input_tokens":2}}}}}}'
printf '%s\n' '{{"type":"control_request","request_id":"plan-1","request":{{"subtype":"can_use_tool","tool_name":"ExitPlanMode","tool_use_id":"toolu_1","input":{{"plan":"# Plan"}}}}}}'
read -r answer
read -r mode
printf '%s\n' '{{"type":"control_response","response":{{"subtype":"error","request_id":"simmr-2","error":"mode not allowed here"}}}}'
while read -r line; do :; done
"##,
                initialize_response(FIRST_REQUEST_ID),
            ),
        );
        let mut session = start(spec(&scenario, dir.path()), FAST, &DIRECT)
            .await
            .unwrap();
        session.control.send(input("plan it")).await.unwrap();
        let req = loop {
            if let DriverEvent::PlanReady { req, .. } = next(&mut session).await {
                break req;
            }
        };
        let answer = session
            .control
            .respond(
                req,
                AgentReply::Plan {
                    approve: true,
                    then_mode: Some(PermissionMode::AcceptEdits),
                    note: None,
                },
            )
            .await;
        match answer {
            Err(DriverError::Refused(message)) => assert_eq!(message, "mode not allowed here"),
            other => panic!("expected the refusal, got {other:?}"),
        }
        session.control.shutdown(Shutdown::Kill).await.unwrap();
    }

    #[tokio::test]
    async fn unknown_cli_requests_are_refused_on_the_wire() {
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("log");
        let scenario = fake(
            dir.path(),
            &format!(
                r#"read -r first
printf '%s\n' '{}'
printf '%s\n' '{{"type":"control_request","request_id":"cli-7","request":{{"subtype":"hook_callback","callback_id":"x"}}}}'
read -r reply
printf '%s\n' "$reply" > '{}'
while read -r line; do :; done
"#,
                initialize_response(FIRST_REQUEST_ID),
                log.display()
            ),
        );
        let session = start(spec(&scenario, dir.path()), FAST, &DIRECT)
            .await
            .unwrap();
        let reply: Value = serde_json::from_str(read_when_written(&log).await.trim()).unwrap();
        assert_eq!(
            reply,
            json!({
                "type": "control_response",
                "response": {
                    "subtype": "error",
                    "request_id": "cli-7",
                    "error": "Unsupported control request subtype: hook_callback"
                }
            })
        );
        session.control.shutdown(Shutdown::Graceful).await.unwrap();
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn no_signal_reaches_a_group_after_its_leader_was_reaped() {
        use std::os::unix::process::CommandExt as _;
        // A group the test owns stands in for one the system gave to another process.
        let mut other = std::process::Command::new("sleep")
            .arg("30")
            .process_group(0)
            .spawn()
            .unwrap();
        let process = ProcessState::new(Some(other.id()), FAST);
        process.reaped.store(true, Ordering::SeqCst);
        signal_group(&process, Signal::SIGKILL);
        std::thread::sleep(Duration::from_millis(100));
        let alive = other.try_wait().unwrap().is_none();
        let _ = other.kill();
        let _ = other.wait();
        assert!(alive, "the reaped group was signalled");
    }

    #[tokio::test]
    async fn lines_are_capped_and_an_overlong_line_keeps_its_start() {
        let mut input = Vec::new();
        input.extend_from_slice(b"{\"type\":\"ok\"}\n");
        input.extend_from_slice(b"{\"type\":\"user\",\"pad\":\"");
        input.extend(std::iter::repeat_n(b'a', 600));
        input.extend_from_slice(b"\"}\nlast");
        let mut reader = BufReader::with_capacity(16, input.as_slice());
        let mut line = Vec::new();
        assert_eq!(
            read_capped_line(&mut reader, &mut line, 100).await.unwrap(),
            Line::Read
        );
        assert_eq!(line, b"{\"type\":\"ok\"}");
        assert_eq!(
            read_capped_line(&mut reader, &mut line, 100).await.unwrap(),
            Line::Overlong
        );
        assert_eq!(line.len(), OVERLONG_PREFIX);
        assert_eq!(line_type(&line), Some("user"));
        assert_eq!(
            read_capped_line(&mut reader, &mut line, 100).await.unwrap(),
            Line::Read
        );
        assert_eq!(line, b"last");
        assert_eq!(
            read_capped_line(&mut reader, &mut line, 100).await.unwrap(),
            Line::Eof
        );
    }

    #[tokio::test]
    async fn the_line_cap_is_16_mib() {
        let mut input = vec![b'a'; LINE_CAP];
        input.push(b'\n');
        input.extend(std::iter::repeat_n(b'b', LINE_CAP + 1));
        input.push(b'\n');
        let mut reader = BufReader::new(input.as_slice());
        let mut line = Vec::new();
        assert_eq!(
            read_capped_line(&mut reader, &mut line, LINE_CAP)
                .await
                .unwrap(),
            Line::Read
        );
        assert_eq!(line.len(), 16 * 1024 * 1024);
        assert_eq!(
            read_capped_line(&mut reader, &mut line, LINE_CAP)
                .await
                .unwrap(),
            Line::Overlong
        );
    }

    #[tokio::test]
    async fn an_overlong_tool_result_is_noticed_and_its_call_closed() {
        let dir = tempfile::tempdir().unwrap();
        let scenario = fake(
            dir.path(),
            &format!(
                r#"read -r first
printf '%s\n' '{}'
read -r second
printf '%s\n' '{INIT_LINE}'
printf '%s\n' '{{"type":"assistant","message":{{"id":"msg_1","model":"claude-haiku-5-5","content":[{{"type":"tool_use","id":"toolu_1","name":"Bash","input":{{"command":"cat big"}}}}]}}}}'
printf '%s' '{{"type":"user","message":{{"content":[{{"type":"tool_result","tool_use_id":"toolu_1","content":"'
head -c {} /dev/zero | tr '\\0' 'a'
printf '%s\n' '"}}]}}}}'
printf '%s\n' '{SUCCESS_LINE}'
while read -r line; do :; done
"#,
                initialize_response(FIRST_REQUEST_ID),
                LINE_CAP
            ),
        );
        let mut session = start(spec(&scenario, dir.path()), FAST, &DIRECT)
            .await
            .unwrap();
        session.control.send(input("go")).await.unwrap();
        let events = until_turn_end(&mut session).await;
        assert!(
            events.iter().any(|event| matches!(
                event,
                DriverEvent::Notice { text, .. } if text.contains("`user` line")
            )),
            "{events:?}"
        );
        assert!(
            events.iter().any(|event| matches!(
                event,
                DriverEvent::ToolCallFinished {
                    outcome: simmr_proto::ToolOutcome::Error,
                    ..
                }
            )),
            "{events:?}"
        );
        assert_eq!(turn_ends(&events), vec![TurnEnd::Completed]);
        session.control.shutdown(Shutdown::Graceful).await.unwrap();
    }

    #[tokio::test]
    async fn invalid_utf8_in_a_line_is_replaced_not_dropped() {
        let dir = tempfile::tempdir().unwrap();
        let scenario = fake(
            dir.path(),
            &format!(
                r#"read -r first
printf '%s\n' '{}'
read -r second
printf '%s\n' '{INIT_LINE}'
printf '{{"type":"stream_event","api_message_id":"msg_1","event":{{"type":"content_block_delta","index":0,"delta":{{"type":"text_delta","text":"a\377b"}}}}}}\n'
printf '%s\n' '{SUCCESS_LINE}'
while read -r line; do :; done
"#,
                initialize_response(FIRST_REQUEST_ID),
            ),
        );
        let mut session = start(spec(&scenario, dir.path()), FAST, &DIRECT)
            .await
            .unwrap();
        session.control.send(input("go")).await.unwrap();
        let events = until_turn_end(&mut session).await;
        assert!(
            events.iter().any(|event| matches!(
                event,
                DriverEvent::TextDelta { text, .. } if text == "a\u{FFFD}b"
            )),
            "{events:?}"
        );
        session.control.shutdown(Shutdown::Graceful).await.unwrap();
    }

    #[test]
    fn iso_timestamps_parse() {
        assert_eq!(parse_iso_ms("1970-01-01T00:00:00Z"), Some(0));
        assert_eq!(
            parse_iso_ms("2027-01-01T00:00:00+00:00"),
            Some(1_798_761_600_000)
        );
        assert_eq!(
            parse_iso_ms("2027-01-01T00:00:00.500Z"),
            Some(1_798_761_600_500)
        );
        assert_eq!(
            parse_iso_ms("2026-12-31T22:00:00-02:00"),
            Some(1_798_761_600_000)
        );
        assert_eq!(parse_iso_ms("nonsense"), None);
    }

    #[tokio::test]
    async fn a_recorded_session_replays_through_the_process() {
        let dir = tempfile::tempdir().unwrap();
        let handshake = dir.path().join("handshake.jsonl");
        let turn = dir.path().join("turn.jsonl");
        // Split the recording where the user message was sent, and rewrite the
        // recorder's request id to the driver's.
        let mut before = Vec::new();
        let mut after = Vec::new();
        let mut seen_user = false;
        let recorded = std::fs::read_to_string(
            Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/plain_turn.jsonl"),
        )
        .unwrap();
        for line in recorded.lines() {
            let line: Value = serde_json::from_str(line).unwrap();
            if line["dir"] == "send" && line["line"]["type"] == "user" {
                seen_user = true;
                continue;
            }
            if line["dir"] != "recv" {
                continue;
            }
            let text = serde_json::to_string(&line["line"])
                .unwrap()
                .replace("req_1", FIRST_REQUEST_ID);
            if seen_user {
                after.push(text);
            } else {
                before.push(text);
            }
        }
        std::fs::write(&handshake, before.join("\n") + "\n").unwrap();
        std::fs::write(&turn, after.join("\n") + "\n").unwrap();
        let scenario = fake(
            dir.path(),
            &format!(
                r#"read -r first
cat '{}'
read -r second
cat '{}'
while read -r line; do :; done
"#,
                handshake.display(),
                turn.display()
            ),
        );
        let mut session = ClaudeDriver::new()
            .start(spec(&scenario, dir.path()))
            .await
            .unwrap();
        // The id the replay harness gives the recording's first message.
        session
            .control
            .send(TurnInput {
                id: InputId::from_uuid(Uuid::from_u128(1)),
                parts: vec![MessagePart::Text {
                    text: "Reply with exactly: hello from haiku".to_owned(),
                }],
            })
            .await
            .unwrap();
        let Session {
            control,
            mut events,
            ..
        } = session;
        let mut collected = Vec::new();
        loop {
            let event = next_event(&mut events).await;
            let ended = matches!(event, DriverEvent::TurnEnded { .. });
            collected.push(event);
            if ended {
                break;
            }
        }
        control.shutdown(Shutdown::Graceful).await.unwrap();
        while let Ok(event) = events.try_recv() {
            collected.push(event);
        }
        let golden = std::fs::read_to_string(
            Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/golden/plain_turn.jsonl"),
        )
        .unwrap();
        let expected: Vec<DriverEvent> = golden
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(collected, expected);
    }
}
