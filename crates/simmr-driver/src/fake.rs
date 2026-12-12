//! A fake agent that replays a script, for tests of everything above the drivers.
//!
//! A [`FakeScript`] is a list of steps: events to emit, with an optional delay, and
//! expectations of what the engine calls next. The fake emits events until it reaches an
//! expectation, then waits for that call. A call the script does not expect fails with
//! [`DriverError::Script`] naming the script line.
//!
//! # Script format
//!
//! One JSON object per line; blank lines and lines starting with `#` are skipped.
//!
//! ```text
//! {"expect": "send"}
//! {"emit": {"TurnStarted": {"inputs": ["00000000-0000-0000-0000-000000000001"]}}}
//! {"emit": {"TextDelta": {"item": {"Block": {"message": "m1", "index": 0}}, "text": "Hi"}}, "delay_ms": 20}
//! {"expect": "respond", "req": "r1", "reply": "allow"}
//! {"expect": "respond", "req": "r2", "branches": {"allow": [...], "deny": [...]}}
//! {"expect": "interrupt"}
//! {"expect": "configure", "change": {"Model": "claude-haiku-5-5"}}
//! {"expect": "compact"}
//! {"expect": "query", "reply": {"Context": {"used": 1200, "window": 200000}}}
//! ```
//!
//! - **Inputs.** The engine chooses its own [`InputId`]s. The fake binds the script's input
//!   ids to the engine's as it emits events: a script id seen for the first time takes the
//!   oldest input the engine sent that no script id has taken yet. Emitted events carry the
//!   engine's ids, and branches not taken bind nothing.
//! - **Requests.** A `PermissionRequested`, `QuestionAsked` or `PlanReady` opens a request
//!   until it is answered or a `RequestCancelled` closes it. `respond` to a request that is
//!   not open fails with [`DriverError::UnknownRequest`]. A `respond` expectation matches
//!   wherever it is in the rest of the script, so answers may come in any order; `reply`
//!   checks the kind of answer, and `branches` continue the script by the answer given.
//! - **Interrupts** are honoured at any time while a turn runs. Between turns an interrupt
//!   does nothing, except that it meets an `interrupt` the script expects next, as when an
//!   agent is stopped right after an input and before its turn started. If the script expects one
//!   later in the turn, the fake skips to it. Otherwise it drops the rest of the turn,
//!   including a turn end that waits in a branch of an answer not given yet, withdraws open
//!   requests and ends the turn as [`TurnEnd::Interrupted`]`(`[`InterruptCause::User`]`)`.
//!   Skipping may drop `respond` expectations, whose requests the interrupt withdraws, but
//!   no other kind: an interrupt that would skip a `send`, `configure`, `compact` or `query`
//!   the script expects fails with [`DriverError::Script`] and changes nothing.
//! - **Shutdown** ends the replay at any point.
//! - **Checking the end.** Every error a call returned is recorded, also when the code
//!   under test swallowed it. [`FakeDriver::assert_finished`] fails a test when there was
//!   one, or when a started session still has expectations left.
//!
//! The fake runs each session in a task of its own, so [`Driver::start`] must be called
//! within a Tokio runtime.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::path::Path;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use simmr_proto::{AgentKind, PartKind, PermissionMode};
use tokio::sync::{mpsc, oneshot};

use crate::caps::{BusyInput, Capabilities, ConfigWhen, CostBasis, CostKind, LimitsKind};
use crate::control::{
    AgentReply, BoxFuture, Driver, ExitInfo, QueryReply, Session, SessionChange, SessionControl,
    SessionQuery, Shutdown,
};
use crate::error::{DriverError, DriverResult};
use crate::event::{AgentError, DriverEvent, InterruptCause, TurnCost, TurnEnd};
use crate::ids::{AgentRequestId, InputId};
use crate::probe::{AccountKind, AgentProbe, AgentVersion, SessionInfo, VersionSupport};
use crate::spec::{HostEnv, NativeStart, SessionSpec, TurnInput};

/// One step of a [`FakeScript`].
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum ScriptStep {
    /// Emit an event, after an optional delay.
    Emit {
        /// The event.
        emit: DriverEvent,
        /// Milliseconds to wait before emitting it.
        #[serde(default, skip_serializing_if = "is_zero")]
        delay_ms: u64,
    },
    /// Wait for the engine to make a call.
    Expect(Expect),
}

#[expect(
    clippy::trivially_copy_pass_by_ref,
    reason = "serde's skip_serializing_if passes a reference"
)]
const fn is_zero(n: &u64) -> bool {
    *n == 0
}

/// A call the script waits for.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "expect", rename_all = "snake_case")]
pub enum Expect {
    /// [`SessionControl::send`].
    Send,
    /// [`SessionControl::respond`] to one request.
    Respond {
        /// The request.
        req: AgentRequestId,
        /// The kind of answer required; any when absent.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reply: Option<ReplyKind>,
        /// Steps to continue with, by the kind of answer given. An answer with no branch
        /// continues with the steps after this one.
        #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
        branches: BTreeMap<ReplyKind, Vec<ScriptStep>>,
    },
    /// [`SessionControl::interrupt`].
    Interrupt,
    /// [`SessionControl::configure`], with this change when given.
    Configure {
        /// The change required; any when absent.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        change: Option<SessionChange>,
    },
    /// [`SessionControl::compact`].
    Compact,
    /// [`SessionControl::query`], answered with `reply`.
    Query {
        /// The query required; any when absent.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        query: Option<SessionQuery>,
        /// The answer the fake gives.
        reply: QueryReply,
    },
}

/// The kind of an [`AgentReply`], for matching answers in a script.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReplyKind {
    /// [`AgentReply::Allow`].
    Allow,
    /// [`AgentReply::Deny`].
    Deny,
    /// [`AgentReply::Answers`].
    Answers,
    /// [`AgentReply::Plan`] approving.
    Approve,
    /// [`AgentReply::Plan`] rejecting.
    Reject,
}

impl ReplyKind {
    /// The kind of `reply`.
    #[must_use]
    pub const fn of(reply: &AgentReply) -> Self {
        match reply {
            AgentReply::Allow => Self::Allow,
            AgentReply::Deny { .. } => Self::Deny,
            AgentReply::Answers(_) => Self::Answers,
            AgentReply::Plan { approve: true, .. } => Self::Approve,
            AgentReply::Plan { approve: false, .. } => Self::Reject,
        }
    }
}

/// A step and the script line it came from, counted from 1.
#[derive(Clone, Debug, PartialEq)]
struct Line {
    line: usize,
    step: ScriptStep,
}

/// What the fake agent does, step by step.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct FakeScript {
    steps: Vec<Line>,
}

impl FakeScript {
    /// Reads a script in the JSON lines format of the [module documentation](self).
    ///
    /// # Errors
    ///
    /// [`DriverError::Script`] with the line that is not a valid step.
    pub fn parse(text: &str) -> DriverResult<Self> {
        let mut steps = Vec::new();
        for (index, raw) in text.lines().enumerate() {
            let trimmed = raw.trim();
            if trimmed.is_empty() || trimmed.starts_with('#') {
                continue;
            }
            let step = serde_json::from_str(trimmed).map_err(|err| DriverError::Script {
                line: index + 1,
                message: err.to_string(),
            })?;
            steps.push(Line {
                line: index + 1,
                step,
            });
        }
        Ok(Self { steps })
    }

    /// Reads a script file.
    ///
    /// # Errors
    ///
    /// [`DriverError::Io`] when the file cannot be read, and the errors of
    /// [`FakeScript::parse`].
    pub fn load(path: &Path) -> DriverResult<Self> {
        let text = std::fs::read_to_string(path).map_err(|source| DriverError::Io {
            context: "reading a fake agent script",
            source,
        })?;
        Self::parse(&text)
    }

    /// A script of the given steps; step `n` counts as line `n + 1`.
    #[must_use]
    pub fn from_steps(steps: impl IntoIterator<Item = ScriptStep>) -> Self {
        Self {
            steps: steps
                .into_iter()
                .enumerate()
                .map(|(index, step)| Line {
                    line: index + 1,
                    step,
                })
                .collect(),
        }
    }

    /// A script that replays a recorded event sequence, such as a golden file of a
    /// driver's tests, with the calls that produced it inferred:
    ///
    /// - a `send` before each input first named by `TurnStarted` or `InputFolded`;
    /// - a `respond` of any kind right after each request that is not withdrawn later;
    /// - an `interrupt` in each turn that ends `Interrupted(User)`, before the first of
    ///   its `RequestCancelled`, its stopped tool calls and its `TurnEnded`.
    #[must_use]
    pub fn from_events(events: impl IntoIterator<Item = DriverEvent>) -> Self {
        let events: Vec<DriverEvent> = events.into_iter().collect();
        let cancelled: Vec<&AgentRequestId> = events
            .iter()
            .filter_map(|event| match event {
                DriverEvent::RequestCancelled { req } => Some(req),
                _ => None,
            })
            .collect();
        let mut steps = Vec::with_capacity(events.len() * 2);
        let mut seen: Vec<InputId> = Vec::new();
        let mut interrupted_here = false;
        for (index, event) in events.iter().enumerate() {
            let mut expect_send = |input: &InputId, steps: &mut Vec<ScriptStep>| {
                if !seen.contains(input) {
                    seen.push(*input);
                    steps.push(ScriptStep::Expect(Expect::Send));
                }
            };
            match event {
                DriverEvent::TurnStarted { inputs } => {
                    interrupted_here = false;
                    for input in inputs {
                        expect_send(input, &mut steps);
                    }
                }
                DriverEvent::InputFolded { input } => expect_send(input, &mut steps),
                _ => {}
            }
            if !interrupted_here && stops_turn(event) && turn_ends_by_user(&events[index..]) {
                steps.push(ScriptStep::Expect(Expect::Interrupt));
                interrupted_here = true;
            }
            steps.push(ScriptStep::Emit {
                emit: event.clone(),
                delay_ms: 0,
            });
            if let Some(req) = request_of(event)
                && !cancelled.contains(&req)
            {
                steps.push(ScriptStep::Expect(Expect::Respond {
                    req: req.clone(),
                    reply: None,
                    branches: BTreeMap::new(),
                }));
            }
        }
        Self::from_steps(steps)
    }

    /// The number of steps at the top level.
    #[must_use]
    pub fn len(&self) -> usize {
        self.steps.len()
    }

    /// Whether the script has no steps.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.steps.is_empty()
    }

    /// The steps at the top level, in order.
    pub fn steps(&self) -> impl Iterator<Item = &ScriptStep> {
        self.steps.iter().map(|line| &line.step)
    }
}

/// Whether the event is one that only happens once a turn is being stopped.
const fn stops_turn(event: &DriverEvent) -> bool {
    matches!(
        event,
        DriverEvent::RequestCancelled { .. }
            | DriverEvent::TurnEnded { .. }
            | DriverEvent::ToolCallFinished {
                outcome: simmr_proto::ToolOutcome::StoppedDuringRun
                    | simmr_proto::ToolOutcome::StoppedBeforeRun,
                ..
            }
    )
}

/// Whether the turn running at the start of `rest` ends because the user interrupted it.
fn turn_ends_by_user(rest: &[DriverEvent]) -> bool {
    rest.iter()
        .find_map(|event| match event {
            DriverEvent::TurnEnded { reason, .. } => Some(*reason),
            _ => None,
        })
        .is_some_and(|reason| reason == TurnEnd::Interrupted(InterruptCause::User))
}

const fn request_of(event: &DriverEvent) -> Option<&AgentRequestId> {
    match event {
        DriverEvent::PermissionRequested { req, .. }
        | DriverEvent::QuestionAsked { req, .. }
        | DriverEvent::PlanReady { req, .. } => Some(req),
        _ => None,
    }
}

/// A [`Driver`] that replays a [`FakeScript`] on every start.
///
/// [`Driver::start`] spawns a task, so it must run within a Tokio runtime. Clones share
/// the record [`FakeDriver::assert_finished`] checks.
#[derive(Clone, Debug)]
pub struct FakeDriver {
    kind: AgentKind,
    caps: Capabilities,
    script: FakeScript,
    log: Arc<Mutex<FakeLog>>,
}

/// What the fake's sessions recorded, for [`FakeDriver::assert_finished`].
#[derive(Debug, Default)]
struct FakeLog {
    /// Errors returned to the engine, in order, with their session.
    failures: Vec<String>,
    /// Per started session, the first expectation not met yet, if any.
    left: Vec<Option<String>>,
}

impl FakeLog {
    fn lock(log: &Mutex<Self>) -> std::sync::MutexGuard<'_, Self> {
        // A panic elsewhere cannot leave the record half-written in a way that matters.
        log.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl FakeDriver {
    /// A fake with [`FakeDriver::full_caps`] that stands in for Claude Code.
    #[must_use]
    pub fn new(script: FakeScript) -> Self {
        Self {
            kind: AgentKind::ClaudeCode,
            caps: Self::full_caps(),
            script,
            log: Arc::default(),
        }
    }

    /// What went wrong so far, in every session this fake started: errors returned to the
    /// engine, and expectations not met yet. Empty when everything went as scripted.
    #[must_use]
    pub fn problems(&self) -> Vec<String> {
        let log = FakeLog::lock(&self.log);
        let mut problems = log.failures.clone();
        problems.extend(log.left.iter().enumerate().filter_map(|(n, left)| {
            left.as_ref()
                .map(|left| format!("session {}: still expects {left}", n + 1))
        }));
        problems
    }

    /// Fails the test unless every session this fake started went exactly as scripted:
    /// no call returned an error and no expectation is left.
    ///
    /// # Panics
    ///
    /// When [`FakeDriver::problems`] is not empty, listing them.
    #[track_caller]
    pub fn assert_finished(&self) {
        let problems = self.problems();
        assert!(
            problems.is_empty(),
            "the fake agent did not finish as scripted:\n{}",
            problems.join("\n")
        );
    }

    /// Uses these capabilities, to test the engine against agents that lack some.
    #[must_use]
    pub fn with_caps(mut self, caps: Capabilities) -> Self {
        self.caps = caps;
        self
    }

    /// Stands in for another agent kind.
    #[must_use]
    pub const fn with_kind(mut self, kind: AgentKind) -> Self {
        self.kind = kind;
        self
    }

    /// The capabilities the fake uses by default: everything on, input folded into a
    /// running turn, settings changed between turns, cost per turn at list price.
    #[must_use]
    pub fn full_caps() -> Capabilities {
        Capabilities {
            interrupt: true,
            resume: true,
            fork: true,
            input_while_busy: BusyInput::Fold,
            configure: ConfigWhen::BetweenTurns,
            modes: vec![
                PermissionMode::AskFirst,
                PermissionMode::AcceptEdits,
                PermissionMode::PlanOnly,
                PermissionMode::FullAccess,
            ],
            native_questions: true,
            plan_approval: true,
            compact: true,
            streams_tool_output: false,
            parts: vec![PartKind::Text],
            cost: CostKind::PerTurn {
                basis: CostBasis::ListPrice,
            },
            limits: LimitsKind::Windows,
        }
    }

    /// The fake's version, as probes and sessions report it.
    pub const VERSION: AgentVersion = AgentVersion::new(0, 0, 0);
}

impl Driver for FakeDriver {
    fn kind(&self) -> AgentKind {
        self.kind
    }

    fn probe<'a>(&'a self, env: &'a HostEnv) -> BoxFuture<'a, DriverResult<AgentProbe>> {
        Box::pin(async move {
            Ok(AgentProbe {
                installed: true,
                path: Some(env.binary.clone()),
                version: Some(Self::VERSION),
                support: VersionSupport::Supported,
                account: AccountKind::Unknown,
                models: Vec::new(),
                caps: self.caps.clone(),
            })
        })
    }

    fn start(&self, spec: SessionSpec) -> BoxFuture<'_, DriverResult<Session>> {
        Box::pin(async move {
            let native = match spec.native {
                NativeStart::New { id } | NativeStart::Resume { id } => Some(id),
                NativeStart::Fork { .. } => None,
            };
            let (event_tx, events) = mpsc::channel(Session::EVENT_CAPACITY);
            let (command_tx, commands) = mpsc::channel(16);
            let number = {
                let mut log = FakeLog::lock(&self.log);
                log.left.push(None);
                log.left.len()
            };
            let mut runner = Runner::new(&self.script, self.caps.clone(), event_tx, commands);
            runner.log = Some((Arc::clone(&self.log), number));
            runner.record_left();
            tokio::spawn(runner.run());
            Ok(Session {
                control: Box::new(FakeControl {
                    commands: command_tx,
                }),
                events,
                info: SessionInfo {
                    native,
                    version: Self::VERSION,
                    support: VersionSupport::Supported,
                    caps: self.caps.clone(),
                    models: Vec::new(),
                    account: AccountKind::Unknown,
                },
            })
        })
    }
}

/// A call from the engine, on its way to the runner.
#[derive(Debug)]
enum Call {
    Send(TurnInput),
    Respond(AgentRequestId, AgentReply),
    Interrupt,
    Configure(SessionChange),
    Compact,
    Query(SessionQuery),
    Shutdown(Shutdown),
}

impl Call {
    const fn name(&self) -> &'static str {
        match self {
            Self::Send(_) => "send",
            Self::Respond(..) => "respond",
            Self::Interrupt => "interrupt",
            Self::Configure(_) => "configure",
            Self::Compact => "compact",
            Self::Query(_) => "query",
            Self::Shutdown(_) => "shutdown",
        }
    }
}

/// What the runner answers a call with.
#[derive(Debug)]
enum Answer {
    Done,
    Query(QueryReply),
    Exit(ExitInfo),
}

type Command = (Call, oneshot::Sender<DriverResult<Answer>>);

/// The engine's side of a fake session.
struct FakeControl {
    commands: mpsc::Sender<Command>,
}

impl FakeControl {
    fn call(&self, call: Call) -> BoxFuture<'static, DriverResult<Answer>> {
        let commands = self.commands.clone();
        Box::pin(async move {
            let (tx, rx) = oneshot::channel();
            commands
                .send((call, tx))
                .await
                .map_err(|_| DriverError::SessionEnded)?;
            rx.await.map_err(|_| DriverError::SessionEnded)?
        })
    }

    fn unit(&self, call: Call) -> BoxFuture<'static, DriverResult<()>> {
        let answer = self.call(call);
        Box::pin(async move { answer.await.map(|_| ()) })
    }
}

impl SessionControl for FakeControl {
    fn send(&mut self, input: TurnInput) -> BoxFuture<'_, DriverResult<()>> {
        self.unit(Call::Send(input))
    }

    fn respond(
        &mut self,
        req: AgentRequestId,
        reply: AgentReply,
    ) -> BoxFuture<'_, DriverResult<()>> {
        self.unit(Call::Respond(req, reply))
    }

    fn interrupt(&mut self) -> BoxFuture<'_, DriverResult<()>> {
        self.unit(Call::Interrupt)
    }

    fn configure(&mut self, change: SessionChange) -> BoxFuture<'_, DriverResult<()>> {
        self.unit(Call::Configure(change))
    }

    fn compact(&mut self) -> BoxFuture<'_, DriverResult<()>> {
        self.unit(Call::Compact)
    }

    fn query(&mut self, query: SessionQuery) -> BoxFuture<'_, DriverResult<QueryReply>> {
        let answer = self.call(Call::Query(query));
        Box::pin(async move {
            match answer.await? {
                Answer::Query(reply) => Ok(reply),
                other => Err(DriverError::Protocol(format!(
                    "the fake answered a query with {other:?}"
                ))),
            }
        })
    }

    fn shutdown(self: Box<Self>, how: Shutdown) -> BoxFuture<'static, DriverResult<ExitInfo>> {
        let answer = self.call(Call::Shutdown(how));
        Box::pin(async move {
            match answer.await? {
                Answer::Exit(exit) => Ok(exit),
                other => Err(DriverError::Protocol(format!(
                    "the fake answered a shutdown with {other:?}"
                ))),
            }
        })
    }
}

/// The fake agent: replays the script in a task of its own.
struct Runner {
    queue: VecDeque<Line>,
    caps: Capabilities,
    events: mpsc::Sender<DriverEvent>,
    commands: mpsc::Receiver<Command>,
    /// Calls that arrived while an event was delayed, in order.
    deferred: VecDeque<Command>,
    /// Script input ids bound to the engine's.
    bound: HashMap<InputId, InputId>,
    /// Inputs the engine sent that no script id has taken yet, oldest first.
    unbound: VecDeque<InputId>,
    open_requests: Vec<AgentRequestId>,
    /// The inputs of the running turn, when one runs.
    turn: Option<Vec<InputId>>,
    /// How the process ended, once it has.
    ended: Option<ExitInfo>,
    /// The line after the last one in the script, for errors at its end.
    end_line: usize,
    /// Where to record failures and what is left, with this session's number.
    log: Option<(Arc<Mutex<FakeLog>>, usize)>,
}

impl Runner {
    fn new(
        script: &FakeScript,
        caps: Capabilities,
        events: mpsc::Sender<DriverEvent>,
        commands: mpsc::Receiver<Command>,
    ) -> Self {
        Self {
            queue: script.steps.iter().cloned().collect(),
            caps,
            events,
            commands,
            deferred: VecDeque::new(),
            bound: HashMap::new(),
            unbound: VecDeque::new(),
            open_requests: Vec::new(),
            turn: None,
            ended: None,
            end_line: script.steps.last().map_or(1, |last| last.line + 1),
            log: None,
        }
    }

    /// Records the first expectation still waiting in the queue.
    fn record_left(&self) {
        if let Some((log, number)) = &self.log {
            let left = self.queue.iter().find_map(|line| match &line.step {
                ScriptStep::Expect(_) => {
                    Some(format!("{} (line {})", describe(&line.step), line.line))
                }
                ScriptStep::Emit { .. } => None,
            });
            if let Some(slot) = FakeLog::lock(log).left.get_mut(number - 1) {
                *slot = left;
            }
        }
    }

    /// Records an error returned to the engine.
    fn record_failure(&self, call: &str, err: &DriverError) {
        if let Some((log, number)) = &self.log {
            FakeLog::lock(log)
                .failures
                .push(format!("session {number}: {call}: {err}"));
        }
    }

    async fn run(mut self) {
        loop {
            if !self.emit_ready().await {
                return;
            }
            let command = match self.deferred.pop_front() {
                Some(command) => command,
                None => match self.commands.recv().await {
                    Some(command) => command,
                    None => return,
                },
            };
            let (call, reply) = command;
            let shutting_down = matches!(call, Call::Shutdown(_));
            let name = call.name();
            let answer = self.handle(call).await;
            if let Err(err) = &answer {
                self.record_failure(name, err);
            }
            if !shutting_down {
                self.record_left();
            }
            // The engine may have stopped waiting; nothing to do then.
            let _ = reply.send(answer);
            if shutting_down {
                return;
            }
        }
    }

    /// Emits events up to the next expectation. Returns false when the engine dropped
    /// the event receiver.
    async fn emit_ready(&mut self) -> bool {
        while self.ended.is_none() {
            let Some(Line {
                step: ScriptStep::Emit { delay_ms, .. },
                ..
            }) = self.queue.front()
            else {
                break;
            };
            let delay = *delay_ms;
            if delay > 0 && !self.wait(Duration::from_millis(delay)).await {
                // An interrupt changed the queue during the delay; look again.
                continue;
            }
            let Some(Line {
                step: ScriptStep::Emit { emit, .. },
                ..
            }) = self.queue.pop_front()
            else {
                break;
            };
            if !self.emit(emit).await {
                return false;
            }
        }
        true
    }

    /// Waits for `delay`, handling an interrupt that arrives meanwhile. Returns false when
    /// an interrupt was handled, so the caller looks at the queue again. Other calls wait
    /// in `deferred` until the script reaches an expectation.
    async fn wait(&mut self, delay: Duration) -> bool {
        let sleep = tokio::time::sleep(delay);
        tokio::pin!(sleep);
        loop {
            tokio::select! {
                () = &mut sleep => return true,
                command = self.commands.recv() => match command {
                    Some((Call::Interrupt, reply)) => {
                        let answer = self.interrupt().await;
                        if let Err(err) = &answer {
                            self.record_failure("interrupt", err);
                        }
                        self.record_left();
                        let _ = reply.send(answer);
                        return false;
                    }
                    Some(command) => self.deferred.push_back(command),
                    // The engine is gone; finish the delay and let `run` notice.
                    None => {
                        sleep.as_mut().await;
                        return true;
                    }
                },
            }
        }
    }

    /// Emits one event with the engine's input ids, and tracks turn and request state.
    async fn emit(&mut self, mut event: DriverEvent) -> bool {
        match &mut event {
            DriverEvent::TurnStarted { inputs } => {
                self.map_inputs(inputs);
                self.turn = Some(inputs.clone());
            }
            DriverEvent::InputFolded { input } => {
                *input = self.map_input(*input);
                if let Some(turn) = &mut self.turn {
                    turn.push(*input);
                }
            }
            DriverEvent::TurnEnded { inputs, .. } => {
                self.map_inputs(inputs);
                self.turn = None;
            }
            DriverEvent::PermissionRequested { req, .. }
            | DriverEvent::QuestionAsked { req, .. }
            | DriverEvent::PlanReady { req, .. } => self.open_requests.push(req.clone()),
            DriverEvent::RequestCancelled { req } => self.open_requests.retain(|r| r != req),
            DriverEvent::SessionEnded { exit } => {
                self.ended = Some(*exit);
                self.turn = None;
                self.open_requests.clear();
            }
            _ => {}
        }
        self.events.send(event).await.is_ok()
    }

    /// The engine's id for a script input id, binding it to the oldest unbound input when
    /// the script names it for the first time.
    fn map_input(&mut self, script_id: InputId) -> InputId {
        if let Some(real) = self.bound.get(&script_id) {
            return *real;
        }
        match self.unbound.pop_front() {
            Some(real) => {
                self.bound.insert(script_id, real);
                real
            }
            None => script_id,
        }
    }

    fn map_inputs(&mut self, inputs: &mut [InputId]) {
        for input in inputs {
            *input = self.map_input(*input);
        }
    }

    async fn handle(&mut self, call: Call) -> DriverResult<Answer> {
        if let Call::Shutdown(how) = call {
            return Ok(Answer::Exit(self.shutdown(how).await));
        }
        if self.ended.is_some() {
            return Err(DriverError::SessionEnded);
        }
        match call {
            Call::Send(input) => {
                if self.turn.is_some() && self.caps.input_while_busy == BusyInput::Reject {
                    return Err(DriverError::WrongState("running a turn"));
                }
                self.take_head("send", |expect| matches!(expect, Expect::Send))?;
                self.unbound.push_back(input.id);
                Ok(Answer::Done)
            }
            Call::Respond(req, reply) => self.respond(&req, &reply),
            Call::Interrupt => self.interrupt().await,
            Call::Configure(change) => {
                if self.turn.is_some() && self.caps.configure == ConfigWhen::BetweenTurns {
                    return Err(DriverError::WrongState("running a turn"));
                }
                self.take_head("configure", |expect| match expect {
                    Expect::Configure { change: wanted } => {
                        wanted.as_ref().is_none_or(|wanted| *wanted == change)
                    }
                    _ => false,
                })?;
                Ok(Answer::Done)
            }
            Call::Compact => {
                if !self.caps.compact {
                    return Err(DriverError::Unsupported("compaction"));
                }
                self.take_head("compact", |expect| matches!(expect, Expect::Compact))?;
                Ok(Answer::Done)
            }
            Call::Query(query) => {
                let expect = self.take_head("query", |expect| match expect {
                    Expect::Query { query: wanted, .. } => wanted.is_none_or(|w| w == query),
                    _ => false,
                })?;
                match expect {
                    Expect::Query { reply, .. } => Ok(Answer::Query(reply)),
                    _ => Err(DriverError::Protocol("query expectation lost".to_owned())),
                }
            }
            Call::Shutdown(_) => Err(DriverError::Protocol("shutdown handled above".to_owned())),
        }
    }

    /// Consumes the expectation at the head of the queue if `fits` accepts it.
    fn take_head(&mut self, call: &str, fits: impl Fn(&Expect) -> bool) -> DriverResult<Expect> {
        match self.queue.front() {
            Some(Line {
                step: ScriptStep::Expect(expect),
                ..
            }) if fits(expect) => match self.queue.pop_front() {
                Some(Line {
                    step: ScriptStep::Expect(expect),
                    ..
                }) => Ok(expect),
                _ => Err(DriverError::Protocol("expectation lost".to_owned())),
            },
            Some(line) => Err(DriverError::Script {
                line: line.line,
                message: format!("expected {}, got {call}", describe(&line.step)),
            }),
            None => Err(DriverError::Script {
                line: self.end_line,
                message: format!("the script has ended, got {call}"),
            }),
        }
    }

    fn respond(&mut self, req: &AgentRequestId, reply: &AgentReply) -> DriverResult<Answer> {
        if !self.open_requests.contains(req) {
            return Err(DriverError::UnknownRequest(req.clone()));
        }
        let position = self.queue.iter().position(|line| {
            matches!(&line.step, ScriptStep::Expect(Expect::Respond { req: r, .. }) if r == req)
        });
        let Some(position) = position else {
            let line = self.queue.front().map_or(self.end_line, |l| l.line);
            return Err(DriverError::Script {
                line,
                message: format!("no answer to {req} expected"),
            });
        };
        let Some(Line {
            line,
            step:
                ScriptStep::Expect(Expect::Respond {
                    reply: wanted,
                    mut branches,
                    ..
                }),
        }) = self.queue.remove(position)
        else {
            return Err(DriverError::Protocol("respond expectation lost".to_owned()));
        };
        let kind = ReplyKind::of(reply);
        if wanted.is_some_and(|wanted| wanted != kind) {
            return Err(DriverError::Script {
                line,
                message: format!("expected a {wanted:?} answer to {req}, got {kind:?}"),
            });
        }
        if let Some(branch) = branches.remove(&kind) {
            for (offset, step) in branch.into_iter().enumerate() {
                self.queue.insert(position + offset, Line { line, step });
            }
        }
        self.open_requests.retain(|r| r != req);
        Ok(Answer::Done)
    }

    async fn interrupt(&mut self) -> DriverResult<Answer> {
        if !self.caps.interrupt {
            return Err(DriverError::Unsupported("interrupt"));
        }
        if self.turn.is_none() {
            // Between turns an interrupt does nothing, unless the script expects one next:
            // an agent told to stop right after an input, before its turn started.
            if matches!(
                self.queue.front(),
                Some(Line {
                    step: ScriptStep::Expect(Expect::Interrupt),
                    ..
                })
            ) {
                self.queue.pop_front();
            }
            return Ok(Answer::Done);
        }
        // Where the running turn ends: its `TurnEnded`, or an answer whose branches hold it.
        let turn_end = self.queue.iter().position(|line| ends_turn(&line.step));
        let in_turn = turn_end.unwrap_or(self.queue.len());
        // An interrupt the script expects later in this turn: skip to it.
        let expected = self
            .queue
            .iter()
            .take(in_turn)
            .position(|line| matches!(line.step, ScriptStep::Expect(Expect::Interrupt)));
        if let Some(position) = expected {
            self.check_skippable(position)?;
            self.queue.drain(..=position);
            return Ok(Answer::Done);
        }
        // Otherwise end the turn here, as an agent would.
        let drop_to = turn_end.map_or(self.queue.len(), |end| end + 1);
        self.check_skippable(drop_to)?;
        self.queue.drain(..drop_to);
        self.end_turn(TurnEnd::Interrupted(InterruptCause::User), TurnCost::None)
            .await;
        Ok(Answer::Done)
    }

    /// Fails when dropping the first `count` steps would skip an expectation other than an
    /// answer to a request, which the interrupt withdraws.
    fn check_skippable(&self, count: usize) -> DriverResult<()> {
        let skipped = self.queue.iter().take(count).find(|line| {
            matches!(&line.step, ScriptStep::Expect(expect) if !matches!(expect, Expect::Respond { .. }))
        });
        match skipped {
            Some(line) => Err(DriverError::Script {
                line: line.line,
                message: format!(
                    "the interrupt would skip the expected {}",
                    describe(&line.step)
                ),
            }),
            None => Ok(()),
        }
    }

    /// Withdraws open requests and ends the running turn.
    async fn end_turn(&mut self, reason: TurnEnd, cost: TurnCost) {
        for req in std::mem::take(&mut self.open_requests) {
            self.emit(DriverEvent::RequestCancelled { req }).await;
        }
        let inputs = self.turn.clone().unwrap_or_default();
        self.emit(DriverEvent::TurnEnded {
            inputs,
            reason,
            usage: simmr_proto::Usage::default(),
            cost,
            duration_ms: 0,
        })
        .await;
    }

    async fn shutdown(&mut self, how: Shutdown) -> ExitInfo {
        if let Some(exit) = self.ended {
            return exit;
        }
        let exit = match how {
            Shutdown::Graceful => ExitInfo {
                code: Some(0),
                signal: None,
            },
            Shutdown::Kill => ExitInfo {
                code: None,
                signal: Some(9),
            },
        };
        if self.turn.is_some() {
            match how {
                Shutdown::Graceful => {
                    self.end_turn(
                        TurnEnd::Interrupted(InterruptCause::Shutdown),
                        TurnCost::None,
                    )
                    .await;
                }
                Shutdown::Kill => {
                    self.emit(DriverEvent::Error(AgentError::ProcessExited {
                        exit,
                        stderr_tail: String::new(),
                    }))
                    .await;
                    self.end_turn(TurnEnd::Failed, TurnCost::Lost).await;
                }
            }
        }
        self.record_left();
        self.queue.clear();
        self.emit(DriverEvent::SessionEnded { exit }).await;
        exit
    }
}

/// Whether the step ends a turn: a `TurnEnded`, or an expected answer one of whose branches
/// holds a `TurnEnded`.
fn ends_turn(step: &ScriptStep) -> bool {
    match step {
        ScriptStep::Emit {
            emit: DriverEvent::TurnEnded { .. },
            ..
        } => true,
        ScriptStep::Expect(Expect::Respond { branches, .. }) => {
            branches.values().flatten().any(ends_turn)
        }
        _ => false,
    }
}

fn describe(step: &ScriptStep) -> String {
    match step {
        ScriptStep::Emit { .. } => "an event".to_owned(),
        ScriptStep::Expect(Expect::Send) => "send".to_owned(),
        ScriptStep::Expect(Expect::Respond { req, .. }) => format!("respond to {req}"),
        ScriptStep::Expect(Expect::Interrupt) => "interrupt".to_owned(),
        ScriptStep::Expect(Expect::Configure { .. }) => "configure".to_owned(),
        ScriptStep::Expect(Expect::Compact) => "compact".to_owned(),
        ScriptStep::Expect(Expect::Query { .. }) => "query".to_owned(),
    }
}

#[cfg(test)]
mod tests;
