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
    AccountKind, AgentProbe, AgentReply, AgentRequestId, BoxFuture, BusyInput, Capabilities,
    ConfigWhen, CostBasis, CostKind, Driver, DriverError, DriverEvent, DriverResult,
    EffectiveSettings, ExitInfo, HostEnv, InputId, LimitStatus, LimitWindow, LimitsKind,
    LimitsReading, NativeSessionId, NativeStart, QueryReply, Session, SessionChange,
    SessionControl, SessionInfo, SessionQuery, SessionSpec, Shutdown, TurnInput, Unavailable,
    VersionSupport, WindowKind,
};
use simmr_proto::{
    AgentKind, ContextUse, MessagePart, ModelId, ModelInfo, PermissionMode, Timestamp,
};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStderr, ChildStdin, ChildStdout, Command};
use tokio::sync::mpsc::{self, WeakSender};
use tokio::sync::{oneshot, watch};
use tokio::task::JoinHandle;

use crate::env::child_env;
use crate::launch;
use crate::parse::{RequestKind, StreamParser};
use crate::version::{self, POLICY};
use crate::wire;

/// Runs Claude Code sessions.
#[derive(Clone, Copy, Debug, Default)]
pub struct ClaudeDriver;

impl ClaudeDriver {
    /// A driver for the `claude` binary found by probing.
    #[must_use]
    pub const fn new() -> Self {
        Self
    }
}

impl Driver for ClaudeDriver {
    fn kind(&self) -> AgentKind {
        AgentKind::ClaudeCode
    }

    fn probe<'a>(&'a self, env: &'a HostEnv) -> BoxFuture<'a, DriverResult<AgentProbe>> {
        Box::pin(async move { probe(env).await })
    }

    fn start(&self, spec: SessionSpec) -> BoxFuture<'_, DriverResult<Session>> {
        Box::pin(async move { start(spec).await })
    }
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
/// The `--version` process is killed if it outlives [`VERSION_TIMEOUT`] or this future, and
/// at most [`VERSION_OUTPUT_CAP`] bytes of its output are read.
async fn probe(env: &HostEnv) -> DriverResult<AgentProbe> {
    let version = version_of(env).await?;
    Ok(AgentProbe {
        installed: true,
        path: Some(env.binary.clone()),
        version: Some(version),
        support: POLICY.support(version),
        account: AccountKind::Unknown,
        models: Vec::new(),
        caps: capabilities(),
    })
}

/// How long `claude --version` may take.
const VERSION_TIMEOUT: Duration = Duration::from_secs(5);

/// How much of `claude --version`'s output is read.
const VERSION_OUTPUT_CAP: u64 = 4096;

/// Runs `claude --version` and reads the version.
async fn version_of(env: &HostEnv) -> DriverResult<simmr_driver::AgentVersion> {
    let mut command = Command::new(&env.binary);
    command
        .arg("--version")
        .env_clear()
        .envs(env.vars.iter())
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    let run = async {
        let mut child = match command.spawn() {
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
        let mut stdout = Vec::new();
        if let Some(pipe) = child.stdout.take() {
            pipe.take(VERSION_OUTPUT_CAP)
                .read_to_end(&mut stdout)
                .await
                .map_err(|source| DriverError::Io {
                    context: "reading the agent's --version output",
                    source,
                })?;
        }
        let mut stderr = String::new();
        if let Some(pipe) = child.stderr.take() {
            let mut bytes = Vec::new();
            pipe.take(VERSION_OUTPUT_CAP)
                .read_to_end(&mut bytes)
                .await
                .map_err(|source| DriverError::Io {
                    context: "reading the agent's --version output",
                    source,
                })?;
            stderr = String::from_utf8_lossy(&bytes).trim().to_owned();
        }
        let status = child.wait().await.map_err(|source| DriverError::Io {
            context: "waiting for the agent's --version",
            source,
        })?;
        Ok::<_, DriverError>((stdout, stderr, status))
    };
    let (stdout, stderr, status) = match tokio::time::timeout(VERSION_TIMEOUT, run).await {
        Ok(result) => result?,
        Err(_) => {
            return Err(DriverError::Protocol(
                "the agent did not answer --version in time".to_owned(),
            ));
        }
    };
    let text = String::from_utf8_lossy(&stdout);
    let version = version::parse_version_output(&text).map_err(|_| {
        let reported = text.trim();
        if reported.is_empty() {
            DriverError::Protocol(format!(
                "the agent's --version printed nothing ({}): {stderr}",
                status
            ))
        } else {
            DriverError::Protocol(format!("unreadable version output: {reported:?}"))
        }
    })?;
    Ok(version)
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
#[derive(Debug, Default)]
struct ProcessState {
    /// The process group, which is the child's pid.
    group: Option<u32>,
    /// The child was waited for.
    reaped: AtomicBool,
    /// The session was dropped; late watchdogs must not signal.
    abandoned: AtomicBool,
}

impl ProcessState {
    fn new(group: Option<u32>) -> Arc<Self> {
        Arc::new(Self {
            group,
            reaped: AtomicBool::new(false),
            abandoned: AtomicBool::new(false),
        })
    }
}

/// Starts one Claude Code process and completes its handshake.
async fn start(spec: SessionSpec) -> DriverResult<Session> {
    let thinking_flag = if spec.thinking == simmr_driver::ThinkingDisplay::Summary {
        // The hidden flag is passed only to versions it was tested with.
        version_of(&spec.env)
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
    let mut child = command.spawn().map_err(|source| DriverError::Io {
        context: "starting the agent",
        source,
    })?;
    tracing::debug!(pid = child.id(), "spawned the agent");
    let process = ProcessState::new(child.id());
    // If this future is dropped before the session exists, the agent must not survive it.
    let mut guard = SpawnGuard {
        process: Arc::clone(&process),
        armed: true,
    };

    let Some(stdin) = child.stdin.take() else {
        return Err(no_pipe("stdin"));
    };
    let Some(stdout) = child.stdout.take() else {
        return Err(no_pipe("stdout"));
    };
    let Some(stderr) = child.stderr.take() else {
        return Err(no_pipe("stderr"));
    };

    let (events_tx, events_rx) = mpsc::channel(Session::EVENT_CAPACITY);
    let (writer_tx, writer_rx) = mpsc::channel::<WriterMsg>(64);
    let (exit_tx, exit_rx) = watch::channel(None::<ExitInfo>);
    let (busy_tx, busy_rx) = watch::channel(false);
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
        busy_tx,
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
    let reply = match tokio::time::timeout(Duration::from_secs(10), rx).await {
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
            busy: busy_rx,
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

/// Stops the agent after a failed handshake, and returns the reason with its stderr tail.
async fn failure(
    process: &ProcessState,
    exit: &mut watch::Receiver<Option<ExitInfo>>,
    ring: &Arc<Mutex<RingBuffer>>,
    reason: &str,
) -> DriverError {
    signal_group(process, Signal::SIGTERM);
    if wait_for(exit, Duration::from_secs(5)).await.is_none() {
        signal_group(process, Signal::SIGKILL);
        let _ = wait_for(exit, Duration::from_secs(5)).await;
    }
    let tail = lock(ring).tail();
    let tail = tail.trim();
    if tail.is_empty() {
        DriverError::Protocol(reason.to_owned())
    } else {
        DriverError::Protocol(format!("{reason}: {tail}"))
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
            tokio::time::sleep(Duration::from_secs(5)).await;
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
    busy: watch::Sender<bool>,
) {
    let mut reader = BufReader::new(stdout);
    let mut line = Vec::new();
    let mut skipped = 0_u64;
    loop {
        match read_capped_line(&mut reader, &mut line).await {
            Ok(Line::Read) => {}
            Ok(Line::Overlong) => {
                skipped = skipped.saturating_add(1);
                if skipped == 1 {
                    let _ = events
                        .send(DriverEvent::Notice {
                            kind: simmr_driver::NoticeKind::Other,
                            text: format!(
                                "the agent sent a line longer than {LINE_CAP} bytes; it was skipped"
                            ),
                        })
                        .await;
                }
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
        let running = lock(&parser).busy();
        let _ = busy.send(running);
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

/// What reading one line produced.
enum Line {
    /// A line, in the buffer.
    Read,
    /// A line longer than [`LINE_CAP`], dropped.
    Overlong,
    /// The end of the stream.
    Eof,
}

/// Reads one `\n`-terminated line, keeping at most [`LINE_CAP`] bytes of it.
async fn read_capped_line(
    reader: &mut BufReader<ChildStdout>,
    line: &mut Vec<u8>,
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
                push_capped(line, &available[..position], &mut overlong);
            } else {
                consumed = available.len();
                push_capped(line, available, &mut overlong);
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

/// Appends to a line while it fits, remembering that it no longer does.
fn push_capped(line: &mut Vec<u8>, chunk: &[u8], overlong: &mut bool) {
    if *overlong {
        return;
    }
    if line.len().saturating_add(chunk.len()) > LINE_CAP {
        *overlong = true;
        line.clear();
        return;
    }
    line.extend_from_slice(chunk);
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
async fn supervise(
    mut child: Child,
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
    let exit_info = child
        .wait()
        .await
        .map(|status| exit_of(&status))
        .unwrap_or_default();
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
    busy: watch::Receiver<bool>,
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
        let (tx, rx) = oneshot::channel();
        lock(&self.parser).sent(&line);
        lock(&self.pending).insert(id, tx);
        permit.send(WriterMsg::Line(line.to_string()));
        if !wait {
            return Ok(None);
        }
        match tokio::time::timeout(Duration::from_secs(10), rx).await {
            Ok(Ok(reply)) => Ok(Some(reply)),
            Ok(Err(_)) => Err(DriverError::SessionEnded),
            Err(_) => Err(DriverError::Protocol(
                "the agent did not answer a control request".to_owned(),
            )),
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

    /// Waits for the turn in progress to end, up to `timeout`.
    async fn wait_for_idle(&mut self, timeout: Duration) {
        if !*self.busy.borrow() {
            return;
        }
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return;
            }
            if tokio::time::timeout(remaining, self.busy.changed())
                .await
                .is_err()
            {
                return;
            }
            if !*self.busy.borrow() {
                return;
            }
        }
    }

    /// Watches a turn that was just interrupted: if it does not end within
    /// [`INTERRUPT_GRACE`], the process is stopped so the engine can resume it.
    fn watch_interrupt(&self) {
        let process = Arc::clone(&self.process);
        let parser = Arc::clone(&self.parser);
        let mut busy = self.busy.clone();
        tokio::spawn(async move {
            let deadline = tokio::time::Instant::now() + INTERRUPT_GRACE;
            loop {
                if !*busy.borrow() {
                    return;
                }
                let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
                if remaining.is_zero() {
                    break;
                }
                if tokio::time::timeout(remaining, busy.changed())
                    .await
                    .is_err()
                {
                    break;
                }
            }
            if !*busy.borrow()
                || process.reaped.load(Ordering::SeqCst)
                || process.abandoned.load(Ordering::SeqCst)
            {
                return;
            }
            send_signal(&process, Signal::SIGTERM, Some(&parser));
            tokio::time::sleep(Duration::from_secs(5)).await;
            if !process.reaped.load(Ordering::SeqCst) {
                send_signal(&process, Signal::SIGKILL, Some(&parser));
            }
        });
    }

    /// Ends the session.
    async fn stop(mut self: Box<Self>, how: Shutdown) -> DriverResult<ExitInfo> {
        match how {
            Shutdown::Kill => {
                send_signal(&self.process, Signal::SIGKILL, Some(&self.parser));
                let _ = self.wait_for_exit(Duration::from_secs(5)).await;
            }
            Shutdown::Graceful => {
                if *self.busy.borrow() {
                    let _ = self.request("interrupt", json!({}), false).await;
                    self.wait_for_idle(Duration::from_secs(5)).await;
                }
                let _ = self.writer.send(WriterMsg::Close).await;
                if self.wait_for_exit(Duration::from_secs(5)).await.is_none() {
                    send_signal(&self.process, Signal::SIGTERM, Some(&self.parser));
                    if self.wait_for_exit(Duration::from_secs(5)).await.is_none() {
                        send_signal(&self.process, Signal::SIGKILL, Some(&self.parser));
                        let _ = self.wait_for_exit(Duration::from_secs(5)).await;
                    }
                }
            }
        }
        let exit = *self.exit.borrow();
        Ok(exit.unwrap_or_default())
    }
}

/// How long an interrupted turn may take to end before the process is stopped.
const INTERRUPT_GRACE: Duration = Duration::from_secs(10);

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
            if !*self.busy.borrow() {
                // Nothing to stop between turns.
                return Ok(());
            }
            self.request("interrupt", json!({}), false).await?;
            self.watch_interrupt();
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
    async fn probe_reports_a_missing_binary() {
        let dir = tempfile::tempdir().unwrap();
        let env = probe_env(&dir.path().join("missing"), dir.path(), None);
        match ClaudeDriver::new().probe(&env).await {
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
exit 1
"#,
                argv.display()
            ),
        );
        assert!(
            ClaudeDriver::new()
                .start(with_mcp(spec(&scenario, dir.path())))
                .await
                .is_err()
        );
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

    #[tokio::test]
    async fn a_dropped_write_records_nothing() {
        let (writer, mut lines) = mpsc::channel(1);
        writer.send(WriterMsg::Close).await.unwrap();
        let parser = Arc::new(Mutex::new(StreamParser::new(None)));
        let (_exit_tx, exit) = watch::channel(None);
        let (_busy_tx, busy) = watch::channel(false);
        let session = ClaudeSession {
            writer,
            parser: Arc::clone(&parser),
            pending: Arc::default(),
            exit,
            busy,
            process: ProcessState::new(None),
            _mcp_dir: None,
            next_request: 0,
        };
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
