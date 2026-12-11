//! The [`Driver`] for Claude Code.
//!
//! [`ClaudeDriver::start`] spawns the user's own `claude` binary in its own process group,
//! performs the `initialize` handshake, and hands back a [`Session`]: a control handle
//! that writes stream-json lines to the process, and the channel of
//! [`DriverEvent`]s [`StreamParser`] produces from its output.
//!
//! Cancellation: dropping a control future may still have written its line, since the
//! write happens before the future completes; the resulting events say what happened.
//! Interrupting during a tool call, during text streaming and with a permission request
//! open all end with the agent's own `result`, so the turn always ends with
//! [`DriverEvent::TurnEnded`].

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::process::Stdio;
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
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinHandle;

use crate::env::child_env;
use crate::launch;
use crate::parse::StreamParser;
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
async fn probe(env: &HostEnv) -> DriverResult<AgentProbe> {
    let output = match Command::new(&env.binary)
        .arg("--version")
        .env_clear()
        .envs(env.vars.iter())
        .stdin(Stdio::null())
        .output()
        .await
    {
        Ok(output) => output,
        Err(source) if source.kind() == std::io::ErrorKind::NotFound => {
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
        Err(source) => {
            return Err(DriverError::Io {
                context: "running the agent's --version",
                source,
            });
        }
    };
    let text = String::from_utf8_lossy(&output.stdout);
    let version = version::parse_version_output(&text).ok();
    let support = version.map_or(VersionSupport::TooOld, |version| POLICY.support(version));
    Ok(AgentProbe {
        installed: true,
        path: Some(env.binary.clone()),
        version,
        support,
        account: AccountKind::Unknown,
        models: Vec::new(),
        caps: capabilities(),
    })
}

/// The native id known before the process says one, if any.
fn known_native(native: &NativeStart) -> Option<NativeSessionId> {
    match native {
        NativeStart::New { id } | NativeStart::Resume { id } => Some(id.clone()),
        NativeStart::Fork { .. } => None,
    }
}

/// Starts one Claude Code process and completes its handshake.
async fn start(spec: SessionSpec) -> DriverResult<Session> {
    let (mcp_dir, mcp_path) = match launch::mcp_config(&spec)? {
        Some(config) => {
            let dir = private_temp_dir()?;
            let path = dir.path().join("mcp.json");
            write_private(&path, &config)?;
            (Some(dir), Some(path))
        }
        None => (None, None),
    };
    let args = launch::args(&spec, mcp_path.as_deref())?;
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
    let group = child.id();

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

    tokio::spawn(write_lines(stdin, writer_rx));
    let stderr_task = tokio::spawn(read_stderr(stderr, Arc::clone(&stderr_ring)));
    let reader = tokio::spawn(read_stdout(
        stdout,
        Arc::clone(&parser),
        events_tx.clone(),
        Arc::clone(&pending),
        writer_tx.clone(),
        busy_tx,
    ));
    let notices = events_tx.clone();
    tokio::spawn(supervise(
        child,
        reader,
        stderr_task,
        Arc::clone(&parser),
        events_tx,
        exit_tx,
        stderr_ring,
    ));

    // The handshake: initialize, then read the CLI's answer.
    let initialize = json!({
        "type": "control_request",
        "request_id": FIRST_REQUEST_ID,
        "request": {"subtype": "initialize", "hooks": null},
    });
    let (tx, rx) = oneshot::channel();
    lock(&pending).insert(FIRST_REQUEST_ID.to_owned(), tx);
    if let Err(err) = lock(&parser).sent(&initialize) {
        signal_group(group, Signal::SIGKILL);
        return Err(err);
    }
    if writer_tx
        .send(WriterMsg::Line(initialize.to_string()))
        .await
        .is_err()
    {
        signal_group(group, Signal::SIGKILL);
        return Err(DriverError::SessionEnded);
    }
    let reply = match tokio::time::timeout(Duration::from_secs(10), rx).await {
        Ok(Ok(reply)) => reply,
        Ok(Err(_)) => {
            signal_group(group, Signal::SIGKILL);
            return Err(DriverError::SessionEnded);
        }
        Err(_) => {
            signal_group(group, Signal::SIGKILL);
            return Err(DriverError::Protocol(
                "the agent did not answer the handshake".to_owned(),
            ));
        }
    };
    let Some(payload) = reply.payload else {
        signal_group(group, Signal::SIGKILL);
        return Err(DriverError::Protocol(
            "the handshake carried no answer".to_owned(),
        ));
    };
    let version_text = payload
        .get("claude_code_version")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let Ok(version) = version::parse_version_output(version_text) else {
        signal_group(group, Signal::SIGKILL);
        return Err(DriverError::Unavailable(Unavailable::UnknownVersion));
    };
    let support = POLICY.support(version);
    if support == VersionSupport::TooOld {
        signal_group(group, Signal::SIGKILL);
        return Err(DriverError::Unavailable(Unavailable::TooOld {
            found: version,
            minimum: version::FLOOR,
        }));
    }
    let models = models_of(&payload);
    let account = account_of(&payload);
    let native = known_native(&spec.native);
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

    Ok(Session {
        control: Box::new(ClaudeSession {
            writer: writer_tx,
            parser,
            pending,
            exit: exit_rx,
            busy: busy_rx,
            group,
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
    tempfile::Builder::new()
        .prefix("simmr-claude-")
        .tempdir_in(&base)
        .map_err(|source| DriverError::Io {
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
    writer: mpsc::Sender<WriterMsg>,
    busy: watch::Sender<bool>,
) {
    let mut lines = BufReader::new(stdout).lines();
    loop {
        let Ok(Some(line)) = lines.next_line().await else {
            break;
        };
        if let Ok(value) = serde_json::from_str::<Value>(&line) {
            if let Some((id, reply)) = control_reply(&value)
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
                if subtype != "can_use_tool" {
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
        let produced = {
            let mut parser = lock(&parser);
            parser.received(&line)
        };
        let running = lock(&parser).busy();
        let _ = busy.send(running);
        let Ok(produced) = produced else {
            continue;
        };
        for event in produced {
            if events.send(event).await.is_err() {
                return;
            }
        }
    }
}

/// Waits for the child, drains the readers, closes the stream and records the exit.
async fn supervise(
    mut child: Child,
    mut reader: JoinHandle<()>,
    mut stderr: JoinHandle<()>,
    parser: Arc<Mutex<StreamParser>>,
    events: mpsc::Sender<DriverEvent>,
    exit: watch::Sender<Option<ExitInfo>>,
    ring: Arc<Mutex<RingBuffer>>,
) {
    let exit_info = child
        .wait()
        .await
        .map(|status| exit_of(&status))
        .unwrap_or_default();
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
    if let Ok(closed) = closed {
        for event in closed {
            if events.send(event).await.is_err() {
                break;
            }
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

/// Sends a signal to the agent's process group, so tool children get it too.
fn signal_group(group: Option<u32>, signal: Signal) {
    let Some(group) = group.and_then(|group| i32::try_from(group).ok()) else {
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
                resets_at: limit
                    .get("resets_at")
                    .and_then(Value::as_i64)
                    .map(Timestamp::new),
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
                resets_at: window
                    .get("resets_at")
                    .and_then(Value::as_i64)
                    .map(Timestamp::new),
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

/// One running Claude Code session.
struct ClaudeSession {
    writer: mpsc::Sender<WriterMsg>,
    parser: Arc<Mutex<StreamParser>>,
    pending: Arc<Mutex<HashMap<String, oneshot::Sender<ControlReply>>>>,
    exit: watch::Receiver<Option<ExitInfo>>,
    busy: watch::Receiver<bool>,
    group: Option<u32>,
    /// The MCP configuration's directory, kept for its `Drop` (it removes the file).
    _mcp_dir: Option<tempfile::TempDir>,
    next_request: u64,
}

impl ClaudeSession {
    /// Writes one JSON line to the agent.
    async fn write(&self, line: &Value) -> DriverResult<()> {
        self.writer
            .send(WriterMsg::Line(line.to_string()))
            .await
            .map_err(|_| DriverError::SessionEnded)
    }

    /// Sends a control request, optionally waiting for its answer.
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
        lock(&self.parser).sent(&line)?;
        let (tx, rx) = oneshot::channel();
        lock(&self.pending).insert(id, tx);
        self.write(&line).await?;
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

    /// Sends a user message.
    async fn send_user(&mut self, input: TurnInput) -> DriverResult<()> {
        let line = wire::user_line(&input)?;
        lock(&self.parser).sent(&line)?;
        self.write(&line).await
    }

    /// Waits for the process to end, up to `timeout`.
    async fn wait_for_exit(&mut self, timeout: Duration) -> Option<ExitInfo> {
        let current = *self.exit.borrow();
        if current.is_some() {
            return current;
        }
        let _ = tokio::time::timeout(timeout, self.exit.changed()).await;
        *self.exit.borrow()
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

    /// Ends the session.
    async fn stop(mut self: Box<Self>, how: Shutdown) -> DriverResult<ExitInfo> {
        match how {
            Shutdown::Kill => {
                signal_group(self.group, Signal::SIGKILL);
                let _ = self.wait_for_exit(Duration::from_secs(5)).await;
            }
            Shutdown::Graceful => {
                let busy = *self.busy.borrow();
                if busy {
                    let _ = self.request("interrupt", json!({}), false).await;
                    self.wait_for_idle(Duration::from_secs(5)).await;
                }
                let _ = self.writer.send(WriterMsg::Close).await;
                if self.wait_for_exit(Duration::from_secs(5)).await.is_none() {
                    signal_group(self.group, Signal::SIGTERM);
                    if self.wait_for_exit(Duration::from_secs(5)).await.is_none() {
                        signal_group(self.group, Signal::SIGKILL);
                        let _ = self.wait_for_exit(Duration::from_secs(5)).await;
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
            let input = lock(&self.parser)
                .open_request_input(&req)
                .cloned()
                .ok_or_else(|| DriverError::UnknownRequest(req.clone()))?;
            let line = wire::reply_line(req.as_str(), &input, &reply)?;
            lock(&self.parser).sent(&line)?;
            self.write(&line).await?;
            if let AgentReply::Plan {
                approve: true,
                then_mode: Some(mode),
                ..
            } = reply
            {
                self.request(
                    "set_permission_mode",
                    json!({"mode": launch::mode_arg(mode)}),
                    false,
                )
                .await?;
            }
            Ok(())
        })
    }

    fn interrupt(&mut self) -> BoxFuture<'_, DriverResult<()>> {
        Box::pin(async move {
            self.request("interrupt", json!({}), false).await?;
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
    use std::ffi::OsStr;
    use std::os::unix::fs::PermissionsExt as _;
    use std::path::PathBuf;

    use simmr_driver::{
        AgentVersion, EnvVars, InterruptCause, LimitsReading, NativeSessionId, NativeStart,
        SessionLabels, SessionQuery, ThinkingDisplay, TurnEnd, TurnInput,
    };
    use simmr_proto::Effort;
    use uuid::Uuid;

    use super::*;

    /// Writes an executable fake `claude` that runs `body`.
    fn fake(dir: &Path, body: &str) -> PathBuf {
        let path = dir.join("claude");
        std::fs::write(&path, format!("#!/bin/sh\nset -eu\n{body}")).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
        path
    }

    fn spec(binary: &Path, dir: &Path) -> SessionSpec {
        let env: EnvVars = [
            ("PATH", "/usr/bin:/bin"),
            ("HOME", dir.to_string_lossy().as_ref()),
        ]
        .into_iter()
        .collect();
        SessionSpec {
            env: HostEnv {
                binary: binary.to_path_buf(),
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
        tokio::time::timeout(Duration::from_secs(10), session.events.recv())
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
        let binary = fake(
            dir.path(),
            &format!(
                r#"read -r first
printf '%s\n' '{}'
while :; do sleep 1; done
"#,
                initialize_response(FIRST_REQUEST_ID)
            ),
        );
        let session = ClaudeDriver::new()
            .start(spec(&binary, dir.path()))
            .await
            .unwrap();
        let exit = session.control.shutdown(Shutdown::Kill).await.unwrap();
        assert_eq!(exit.signal, Some(9), "{exit:?}");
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

    #[test]
    fn env_values_are_os_strings() {
        let env = EnvVars::new();
        assert_eq!(env.get("PATH"), None::<&OsStr>);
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
}
