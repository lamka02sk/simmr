//! The engine's test harness: a store in a temporary directory, an engine run on a Tokio
//! task, fake agents that replay one script per session start, and a sink that records
//! what the engine published.
//!
//! The store lives in a file rather than in memory so a test can stop the engine (cleanly
//! or by aborting its task, which is how a crash looks to the journal) and start a new one
//! on the same journal, and so the harness can read while the engine writes.
//!
//! Scenario tests wait for journal events, never for time: [`Harness::wait_for`] polls the
//! journal until a condition holds, and fails with the journal's kinds after [`WAIT`].

#![allow(
    dead_code,
    reason = "each test file uses a different part of the harness"
)]
#![allow(
    clippy::expect_used,
    reason = "test harness: a setup step that fails must fail the test"
)]

use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::Duration;

use simmr_driver::fake::{Expect, ReplyKind, ScriptStep};
use simmr_driver::{
    AgentError, AgentProbe, AgentReply, AgentRequestId, AgentVersion, BlockBody, BoxFuture,
    Capabilities, CostBasis, Driver, DriverError, DriverEvent, DriverResult, EnvVars, ExitInfo,
    FakeDriver, FakeScript, HostEnv, InputId, ItemKey, QueryReply, Session, SessionChange,
    SessionControl, SessionQuery, SessionSpec, Shutdown, ToolResult, TurnCost, TurnEnd, TurnInput,
    VersionPolicy,
};
use simmr_engine::{
    AgentSetup, ChangeSink, ChatCommand, Engine, EngineConfig, EngineError, EngineHandle,
    EngineParts, LiveDelta, LiveView, NoHooks, Origin, PendingReply, SystemClock,
};
use simmr_proto::{
    AgentKind, Answer, AnswerItem, AnyId, ChatId, ChatView, CommandId, ConfigureSession,
    ContextUse, Effort, HostId, Interrupt, JournalPos, Message, ModelId, NeedsYou, NeedsYouRef,
    PermissionMode, Question, QuestionOption, Reply, SendMessage, SessionConfig, SessionRef,
    SidebarView, StartChat, Target, ToolKind, ToolOutcome, Topic, TopicSnapshot, TranscriptItem,
    TranscriptView, Usage, UsdMicros,
};
use simmr_store::{Change, EventKind, Reader, Store, StoredEvent};
use tempfile::TempDir;
use tokio::task::JoinHandle;
use uuid::Uuid;

/// How long [`Harness::wait_for`] waits before it fails the test: generous, because CI
/// machines are slow and a passing test never waits this long.
pub const WAIT: Duration = Duration::from_secs(15);

/// The model every test chat starts with.
pub const MODEL: &str = "claude-test-model";

/// The config every test chat starts with.
pub fn config() -> SessionConfig {
    SessionConfig {
        agent: AgentKind::ClaudeCode,
        model: ModelId(MODEL.to_owned()),
        effort: Some(Effort::Medium),
        mode: PermissionMode::AskFirst,
    }
}

/// The usage every scripted turn reports.
pub const USAGE: Usage = Usage {
    input: 1_000,
    output: 200,
    cache_read: 5_000,
    cache_write: 300,
    reasoning: 0,
};

/// The cost every scripted turn reports.
pub const COST: TurnCost = TurnCost::Reported {
    usd: UsdMicros::new(12_500),
    basis: CostBasis::ListPrice,
};

/// The script's id for the engine's `n`th input, counted from 1. The fake binds script
/// ids to the engine's own input ids in the order the engine sent them.
pub fn input(n: u128) -> InputId {
    InputId::from_uuid(Uuid::from_u128(n))
}

/// A tool call's key.
pub fn tool(id: &str) -> ItemKey {
    ItemKey::Tool(id.to_owned())
}

/// A text block's key.
pub fn block(message: &str, index: u32) -> ItemKey {
    ItemKey::Block {
        message: message.to_owned(),
        index,
    }
}

/// Builds a [`FakeScript`] step by step.
#[derive(Clone, Debug, Default)]
pub struct Script {
    steps: Vec<ScriptStep>,
}

impl Script {
    /// An empty script.
    pub fn new() -> Self {
        Self::default()
    }

    /// Emits an event.
    pub fn emit(mut self, event: DriverEvent) -> Self {
        self.steps.push(ScriptStep::Emit {
            emit: event,
            delay_ms: 0,
        });
        self
    }

    /// Emits an event `ms` milliseconds after the previous step.
    pub fn emit_after(mut self, ms: u64, event: DriverEvent) -> Self {
        self.steps.push(ScriptStep::Emit {
            emit: event,
            delay_ms: ms,
        });
        self
    }

    fn expect(mut self, expect: Expect) -> Self {
        self.steps.push(ScriptStep::Expect(expect));
        self
    }

    /// Waits for `send`.
    pub fn expect_send(self) -> Self {
        self.expect(Expect::Send)
    }

    /// Waits for `interrupt`.
    pub fn expect_interrupt(self) -> Self {
        self.expect(Expect::Interrupt)
    }

    /// Waits for `compact`.
    pub fn expect_compact(self) -> Self {
        self.expect(Expect::Compact)
    }

    /// Waits for `configure` with this change.
    pub fn expect_configure(self, change: SessionChange) -> Self {
        self.expect(Expect::Configure {
            change: Some(change),
        })
    }

    /// Waits for `respond` to `req` with this kind of answer.
    pub fn expect_respond(self, req: &str, reply: ReplyKind) -> Self {
        self.expect(Expect::Respond {
            req: AgentRequestId::new(req),
            reply: Some(reply),
            branches: Default::default(),
        })
    }

    /// A turn starts with these inputs.
    pub fn turn_started(self, inputs: &[u128]) -> Self {
        self.emit(DriverEvent::TurnStarted {
            inputs: inputs.iter().copied().map(input).collect(),
        })
    }

    /// An input joins the running turn.
    pub fn folded(self, n: u128) -> Self {
        self.emit(DriverEvent::InputFolded { input: input(n) })
    }

    /// Text streams in `chunks` for block 0 of `message`, without completing.
    pub fn text_deltas(mut self, message: &str, chunks: &[&str]) -> Self {
        for chunk in chunks {
            self = self.emit(DriverEvent::TextDelta {
                item: block(message, 0),
                text: (*chunk).to_owned(),
                parent: None,
            });
        }
        self
    }

    /// Block 0 of `message` completes with `text`.
    pub fn text_completed(self, message: &str, text: &str) -> Self {
        self.emit(DriverEvent::ItemCompleted {
            item: block(message, 0),
            body: BlockBody::Text {
                text: text.to_owned(),
            },
            parent: None,
        })
    }

    /// Text streams in `chunks` and completes as their concatenation.
    pub fn text(self, message: &str, chunks: &[&str]) -> Self {
        let whole: String = chunks.concat();
        self.text_deltas(message, chunks)
            .text_completed(message, &whole)
    }

    /// A tool call starts and gets its input.
    pub fn tool_call(self, id: &str, kind: ToolKind, name: &str, subject: &str) -> Self {
        self.emit(DriverEvent::ToolCallStarted {
            item: tool(id),
            tool: kind,
            name: name.to_owned(),
            mcp_server: None,
            parent: None,
        })
        .emit(DriverEvent::ToolCallInput {
            item: tool(id),
            input: serde_json::json!({ "command": subject }),
            title: format!("{name} {subject}"),
            subject: Some(subject.to_owned()),
        })
    }

    /// A tool call ends.
    pub fn tool_finished(self, id: &str, outcome: ToolOutcome, output: &str) -> Self {
        self.emit(DriverEvent::ToolCallFinished {
            item: tool(id),
            outcome,
            output: ToolResult {
                text: output.to_owned(),
                structured: None,
            },
        })
    }

    /// The agent asks to run `command` with the tool call `id`, as request `req`.
    pub fn permission(self, req: &str, id: &str, command: &str) -> Self {
        self.emit(DriverEvent::PermissionRequested {
            req: AgentRequestId::new(req),
            item: tool(id),
            tool: ToolKind::Run,
            subject: command.to_owned(),
            reason: Some("Run it".to_owned()),
            blocked_path: None,
        })
    }

    /// The agent asks [`question`] as request `req` from tool call `id`.
    pub fn question(self, req: &str, id: &str) -> Self {
        self.emit(DriverEvent::QuestionAsked {
            req: AgentRequestId::new(req),
            item: tool(id),
            questions: vec![question()],
        })
    }

    /// The agent asks to carry out `plan` as request `req` from tool call `id`.
    pub fn plan(self, req: &str, id: &str, plan: &str) -> Self {
        self.emit(DriverEvent::PlanReady {
            req: AgentRequestId::new(req),
            item: tool(id),
            plan: plan.to_owned(),
        })
    }

    /// The agent withdraws request `req`.
    pub fn cancelled(self, req: &str) -> Self {
        self.emit(DriverEvent::RequestCancelled {
            req: AgentRequestId::new(req),
        })
    }

    /// The agent reports its config.
    pub fn config_changed(
        self,
        model: Option<&str>,
        effort: Option<Effort>,
        mode: Option<PermissionMode>,
    ) -> Self {
        self.emit(DriverEvent::ConfigChanged {
            model: model.map(|m| ModelId(m.to_owned())),
            effort,
            mode,
        })
    }

    /// The context reading.
    pub fn context(self, used: u64) -> Self {
        self.emit(DriverEvent::ContextUpdated {
            context: ContextUse {
                used,
                window: 200_000,
            },
        })
    }

    /// The turn ends, answering `inputs`, with [`USAGE`] and [`COST`].
    pub fn turn_ended(self, inputs: &[u128], reason: TurnEnd) -> Self {
        self.emit(DriverEvent::TurnEnded {
            inputs: inputs.iter().copied().map(input).collect(),
            reason,
            usage: USAGE,
            cost: COST,
            duration_ms: 900,
        })
    }

    /// The agent reports an error.
    pub fn error(self, error: AgentError) -> Self {
        self.emit(DriverEvent::Error(error))
    }

    /// The process ends.
    pub fn session_ended(self, exit: ExitInfo) -> Self {
        self.emit(DriverEvent::SessionEnded { exit })
    }

    /// The script.
    pub fn build(self) -> FakeScript {
        FakeScript::from_steps(self.steps)
    }
}

/// The question every scripted question item asks.
pub fn question() -> Question {
    Question {
        header: "Rounding".to_owned(),
        text: "Round per line or per invoice?".to_owned(),
        options: vec![
            QuestionOption {
                label: "Per line".to_owned(),
                description: None,
            },
            QuestionOption {
                label: "Per invoice".to_owned(),
                description: Some("What the tax office expects".to_owned()),
            },
        ],
        multi_select: false,
    }
}

/// How one scripted session start goes.
pub enum Plan {
    /// The fake starts at once and replays its script.
    Run(FakeScript),
    /// As [`Plan::Run`], with a handshake that takes this long.
    Slow(FakeScript, Duration),
    /// The start fails with this error, and nothing runs.
    Fails(DriverError),
    /// As [`Plan::Fails`], after a handshake that takes this long.
    SlowFails(DriverError, Duration),
    /// The fake replays its script, but the session's event channel closes after this
    /// many events, without `SessionEnded`, as when a driver's reader task dies.
    ClosesAfter(FakeScript, usize),
    /// The fake replays its script, and the session's `interrupt` call panics in the
    /// session's actor.
    PanicsOnInterrupt(FakeScript),
    /// As [`Plan::Run`], recording in the flag that the session was shut down.
    RecordsShutdown(FakeScript, Arc<std::sync::atomic::AtomicBool>),
    /// The session's start panics in the session's actor.
    PanicsOnStart,
}

/// What [`SessionsDriver`] does at one start, prepared when the driver is built.
enum Prepared {
    Fake {
        fake: FakeDriver,
        delay: Option<Duration>,
        close_after: Option<usize>,
        panic_on_interrupt: bool,
        record_shutdown: Option<Arc<std::sync::atomic::AtomicBool>>,
    },
    Fail(DriverError, Option<Duration>),
    /// The start panics inside the session's actor.
    Panic,
}

/// A driver that hands each session start to the next plan in its list, and records the
/// specs it was started with.
#[derive(Clone)]
pub struct SessionsDriver {
    plans: Arc<Mutex<VecDeque<Prepared>>>,
    started: Arc<Mutex<Vec<FakeDriver>>>,
    specs: Arc<Mutex<Vec<SessionSpec>>>,
    probe: FakeDriver,
    probe_delay: Option<Duration>,
    probe_panics: bool,
    probe_models: Vec<simmr_proto::ModelInfo>,
}

impl SessionsDriver {
    /// One fake per expected session start, in order, with the fake's full capabilities.
    pub fn new(scripts: impl IntoIterator<Item = FakeScript>) -> Self {
        Self::with_caps(scripts, FakeDriver::full_caps())
    }

    /// One fake per expected session start, in order, with these capabilities.
    pub fn with_caps(scripts: impl IntoIterator<Item = FakeScript>, caps: Capabilities) -> Self {
        Self::planned_with_caps(scripts.into_iter().map(Plan::Run), caps)
    }

    /// One plan per expected session start, in order, with the fake's full capabilities.
    pub fn planned(plans: impl IntoIterator<Item = Plan>) -> Self {
        Self::planned_with_caps(plans, FakeDriver::full_caps())
    }

    /// One plan per expected session start, in order, with these capabilities.
    pub fn planned_with_caps(plans: impl IntoIterator<Item = Plan>, caps: Capabilities) -> Self {
        let fake = |script: FakeScript| FakeDriver::new(script).with_caps(caps.clone());
        let prepared: VecDeque<Prepared> = plans
            .into_iter()
            .map(|plan| match plan {
                Plan::Run(script) => Prepared::Fake {
                    fake: fake(script),
                    delay: None,
                    close_after: None,
                    panic_on_interrupt: false,
                    record_shutdown: None,
                },
                Plan::Slow(script, delay) => Prepared::Fake {
                    fake: fake(script),
                    delay: Some(delay),
                    close_after: None,
                    panic_on_interrupt: false,
                    record_shutdown: None,
                },
                Plan::Fails(error) => Prepared::Fail(error, None),
                Plan::SlowFails(error, delay) => Prepared::Fail(error, Some(delay)),
                Plan::ClosesAfter(script, events) => Prepared::Fake {
                    fake: fake(script),
                    delay: None,
                    close_after: Some(events),
                    panic_on_interrupt: false,
                    record_shutdown: None,
                },
                Plan::PanicsOnInterrupt(script) => Prepared::Fake {
                    fake: fake(script),
                    delay: None,
                    close_after: None,
                    panic_on_interrupt: true,
                    record_shutdown: None,
                },
                Plan::RecordsShutdown(script, stopped) => Prepared::Fake {
                    fake: fake(script),
                    delay: None,
                    close_after: None,
                    panic_on_interrupt: false,
                    record_shutdown: Some(stopped),
                },
                Plan::PanicsOnStart => Prepared::Panic,
            })
            .collect();
        let probe = FakeDriver::new(FakeScript::default()).with_caps(caps);
        Self {
            plans: Arc::new(Mutex::new(prepared)),
            started: Arc::default(),
            specs: Arc::default(),
            probe,
            probe_delay: None,
            probe_panics: false,
            probe_models: Vec::new(),
        }
    }

    /// The same driver, whose probe reports `models`.
    pub fn with_probe_models(mut self, models: Vec<simmr_proto::ModelInfo>) -> Self {
        self.probe_models = models;
        self
    }

    /// The same driver, whose probe takes `delay` before it answers.
    pub fn with_probe_delay(mut self, delay: Duration) -> Self {
        self.probe_delay = Some(delay);
        self
    }

    /// The same driver, whose probe panics.
    pub fn with_panicking_probe(mut self) -> Self {
        self.probe_panics = true;
        self
    }

    /// The specs sessions were started with, in order.
    pub fn specs(&self) -> Vec<SessionSpec> {
        lock(&self.specs).clone()
    }

    /// What the started fakes still expect or failed, without panicking: empty once they
    /// all finished as scripted.
    pub fn problems(&self) -> Vec<String> {
        lock(&self.started)
            .iter()
            .flat_map(FakeDriver::problems)
            .collect()
    }

    /// Fails the test unless every started session went as scripted and every script was
    /// started.
    #[track_caller]
    pub fn assert_finished(&self) {
        for fake in lock(&self.started).iter() {
            fake.assert_finished();
        }
        assert!(
            lock(&self.plans).is_empty(),
            "{} scripted sessions were never started",
            lock(&self.plans).len()
        );
    }
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Driver for SessionsDriver {
    fn kind(&self) -> AgentKind {
        AgentKind::ClaudeCode
    }

    fn probe<'a>(&'a self, env: &'a HostEnv) -> BoxFuture<'a, DriverResult<AgentProbe>> {
        Box::pin(async move {
            if let Some(delay) = self.probe_delay {
                tokio::time::sleep(delay).await;
            }
            assert!(!self.probe_panics, "a scripted panic in the agent's probe");
            let mut found = self.probe.probe(env).await?;
            if !self.probe_models.is_empty() {
                found.models = self.probe_models.clone();
            }
            Ok(found)
        })
    }

    fn start(&self, spec: SessionSpec) -> BoxFuture<'_, DriverResult<Session>> {
        lock(&self.specs).push(spec.clone());
        let next = lock(&self.plans).pop_front();
        Box::pin(async move {
            let (fake, delay, close_after, panic_on_interrupt, record_shutdown) = match next {
                None => {
                    return Err(DriverError::Script {
                        line: 0,
                        message: "no scripted session is left to start".to_owned(),
                    });
                }
                Some(Prepared::Fail(error, delay)) => {
                    if let Some(delay) = delay {
                        tokio::time::sleep(delay).await;
                    }
                    return Err(error);
                }
                Some(Prepared::Panic) => panic!("a scripted panic in the session's start"),
                Some(Prepared::Fake {
                    fake,
                    delay,
                    close_after,
                    panic_on_interrupt,
                    record_shutdown,
                }) => (
                    fake,
                    delay,
                    close_after,
                    panic_on_interrupt,
                    record_shutdown,
                ),
            };
            if let Some(delay) = delay {
                tokio::time::sleep(delay).await;
            }
            lock(&self.started).push(fake.clone());
            let mut session = fake.start(spec).await?;
            if let Some(events) = close_after {
                session.events = close_after_events(session.events, events);
            }
            if panic_on_interrupt {
                session.control = Box::new(PanicsOnInterrupt(session.control));
            }
            if let Some(stopped) = record_shutdown {
                session.control = Box::new(RecordsShutdown(session.control, stopped));
            }
            Ok(session)
        })
    }
}

/// Forwards the first `n` events, then closes the channel without `SessionEnded`.
fn close_after_events(
    mut from: tokio::sync::mpsc::Receiver<DriverEvent>,
    n: usize,
) -> tokio::sync::mpsc::Receiver<DriverEvent> {
    let (tx, rx) = tokio::sync::mpsc::channel(Session::EVENT_CAPACITY);
    tokio::spawn(async move {
        for _ in 0..n {
            let Some(event) = from.recv().await else {
                return;
            };
            if tx.send(event).await.is_err() {
                return;
            }
        }
    });
    rx
}

/// A session control whose `interrupt` panics; every other call goes to the fake.
struct PanicsOnInterrupt(Box<dyn SessionControl>);

impl SessionControl for PanicsOnInterrupt {
    fn send(&mut self, input: TurnInput) -> BoxFuture<'_, DriverResult<()>> {
        self.0.send(input)
    }

    fn respond(
        &mut self,
        req: AgentRequestId,
        reply: AgentReply,
    ) -> BoxFuture<'_, DriverResult<()>> {
        self.0.respond(req, reply)
    }

    fn interrupt(&mut self) -> BoxFuture<'_, DriverResult<()>> {
        panic!("a scripted panic in the session's actor")
    }

    fn configure(&mut self, change: SessionChange) -> BoxFuture<'_, DriverResult<()>> {
        self.0.configure(change)
    }

    fn compact(&mut self) -> BoxFuture<'_, DriverResult<()>> {
        self.0.compact()
    }

    fn query(&mut self, query: SessionQuery) -> BoxFuture<'_, DriverResult<QueryReply>> {
        self.0.query(query)
    }

    fn shutdown(self: Box<Self>, how: Shutdown) -> BoxFuture<'static, DriverResult<ExitInfo>> {
        self.0.shutdown(how)
    }
}

/// A session control that records that it was shut down; every other call goes to the
/// fake.
struct RecordsShutdown(Box<dyn SessionControl>, Arc<std::sync::atomic::AtomicBool>);

impl SessionControl for RecordsShutdown {
    fn send(&mut self, input: TurnInput) -> BoxFuture<'_, DriverResult<()>> {
        self.0.send(input)
    }

    fn respond(
        &mut self,
        req: AgentRequestId,
        reply: AgentReply,
    ) -> BoxFuture<'_, DriverResult<()>> {
        self.0.respond(req, reply)
    }

    fn interrupt(&mut self) -> BoxFuture<'_, DriverResult<()>> {
        self.0.interrupt()
    }

    fn configure(&mut self, change: SessionChange) -> BoxFuture<'_, DriverResult<()>> {
        self.0.configure(change)
    }

    fn compact(&mut self) -> BoxFuture<'_, DriverResult<()>> {
        self.0.compact()
    }

    fn query(&mut self, query: SessionQuery) -> BoxFuture<'_, DriverResult<QueryReply>> {
        self.0.query(query)
    }

    fn shutdown(self: Box<Self>, how: Shutdown) -> BoxFuture<'static, DriverResult<ExitInfo>> {
        self.1.store(true, std::sync::atomic::Ordering::SeqCst);
        self.0.shutdown(how)
    }
}

/// One call the engine made on its sink, in the order it made them.
#[derive(Clone, Debug, PartialEq)]
pub enum Published {
    /// A commit returned.
    Committed(JournalPos, Vec<Change>),
    /// A live delta.
    Live(Box<LiveDelta>),
}

/// Records what the engine published, and checks that the live view already held every
/// live delta when it was published.
#[derive(Debug, Default)]
pub struct RecordingSink {
    committed: Mutex<Vec<(JournalPos, Vec<Change>)>>,
    live: Mutex<Vec<LiveDelta>>,
    order: Mutex<Vec<Published>>,
    timed: Mutex<Vec<(std::time::Instant, LiveDelta)>>,
    view: OnceLock<LiveView>,
    stale: Mutex<Vec<LiveDelta>>,
    stall_ms: std::sync::atomic::AtomicU64,
}

impl RecordingSink {
    /// Every call, committed and live, in order.
    pub fn published(&self) -> Vec<Published> {
        lock(&self.order).clone()
    }

    /// The live deltas with when each was published.
    pub fn live_timed(&self) -> Vec<(std::time::Instant, LiveDelta)> {
        lock(&self.timed).clone()
    }

    /// Live deltas published before the live view held them. Must stay empty.
    pub fn stale(&self) -> Vec<LiveDelta> {
        lock(&self.stale).clone()
    }

    /// The commits announced, in order.
    pub fn committed(&self) -> Vec<(JournalPos, Vec<Change>)> {
        lock(&self.committed).clone()
    }

    /// The live deltas announced, in order.
    pub fn live(&self) -> Vec<LiveDelta> {
        lock(&self.live).clone()
    }

    /// Makes the next commit's announcement block the engine's thread for `time`, as a
    /// slow subscriber would: inputs queue up behind the command being committed. Only for
    /// tests on a multi-threaded runtime, or nothing else runs meanwhile.
    pub fn stall_next_commit(&self, time: Duration) {
        let ms = u64::try_from(time.as_millis()).unwrap_or(u64::MAX);
        self.stall_ms.store(ms, std::sync::atomic::Ordering::SeqCst);
    }

    /// The live deltas of one topic.
    pub fn live_on(&self, topic: &Topic) -> Vec<LiveDelta> {
        self.live()
            .into_iter()
            .filter(|delta| &delta.topic == topic)
            .collect()
    }
}

impl ChangeSink for RecordingSink {
    fn committed(&self, pos: JournalPos, changes: &[Change]) {
        let stall = self.stall_ms.swap(0, std::sync::atomic::Ordering::SeqCst);
        if stall > 0 {
            std::thread::sleep(Duration::from_millis(stall));
        }
        lock(&self.committed).push((pos, changes.to_vec()));
        lock(&self.order).push(Published::Committed(pos, changes.to_vec()));
    }

    fn live(&self, delta: LiveDelta) {
        if self
            .view
            .get()
            .is_some_and(|view| view.live_seq() < delta.live_seq)
        {
            lock(&self.stale).push(delta.clone());
        }
        lock(&self.order).push(Published::Live(Box::new(delta.clone())));
        lock(&self.timed).push((std::time::Instant::now(), delta.clone()));
        lock(&self.live).push(delta);
    }
}

/// An engine on a temporary journal with fake agents.
pub struct Harness {
    /// The journal's directory; kept to restart on the same journal.
    pub dir: TempDir,
    /// The engine's handle.
    pub handle: EngineHandle,
    /// What the engine published.
    pub sink: Arc<RecordingSink>,
    /// The fake agents.
    pub driver: SessionsDriver,
    task: Option<JoinHandle<Result<Store, EngineError>>>,
    reader: Reader,
}

impl Harness {
    /// A new journal and an engine whose agent replays `scripts`, one per session start.
    pub async fn start(scripts: impl IntoIterator<Item = FakeScript>) -> Self {
        let dir = tempfile::tempdir().expect("a temporary directory");
        Self::on(dir, SessionsDriver::new(scripts)).await
    }

    /// An engine on the journal in `dir`, as after a daemon restart.
    pub async fn on(dir: TempDir, driver: SessionsDriver) -> Self {
        let path = db_path(dir.path());
        let store = Store::open(&path).expect("the store opens");
        let reader = Reader::open(&path).expect("a reader opens");
        let sink = Arc::new(RecordingSink::default());
        let agent = AgentSetup {
            driver: Arc::new(driver.clone()),
            env: HostEnv {
                binary: PathBuf::from("/usr/bin/fake-agent"),
                vars: EnvVars::new(),
            },
            policy: VersionPolicy {
                floor: FakeDriver::VERSION,
                highest_tested: AgentVersion::new(0, 0, 0),
            },
        };
        let (engine, handle) = Engine::new(EngineParts {
            store,
            agents: vec![agent],
            sink: Arc::clone(&sink) as Arc<dyn ChangeSink>,
            config: EngineConfig::new("laptop", dir.path().join("chats")),
            hooks: Arc::new(NoHooks),
            clock: Arc::new(SystemClock),
        });
        let _ = sink.view.set(handle.live().clone());
        let task = tokio::spawn(engine.run());
        handle.ready().await.expect("the engine recovers");
        Self {
            dir,
            handle,
            sink,
            driver,
            task: Some(task),
            reader,
        }
    }

    /// Shuts the engine down cleanly and returns the journal's directory.
    pub async fn shutdown(mut self) -> TempDir {
        self.handle.shutdown().await.expect("the engine shuts down");
        if let Some(task) = self.task.take() {
            task.await
                .expect("the engine task ends")
                .expect("the engine returns its store");
        }
        self.dir
    }

    /// Waits for the engine task to return after a shutdown someone else asked for, and
    /// returns the journal's directory.
    pub async fn join(mut self) -> TempDir {
        if let Some(task) = self.task.take() {
            task.await
                .expect("the engine task ends")
                .expect("the engine returns its store");
        }
        self.dir
    }

    /// Waits until the agent was asked to start `n` sessions.
    pub async fn wait_for_starts(&self, n: usize) {
        let deadline = tokio::time::Instant::now() + WAIT;
        while self.driver.specs().len() < n {
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for {n} session starts"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// Ends the engine as a crash would: its task is aborted with whatever it was doing,
    /// and its session actors, which it owns, stop with it. Returns the journal's
    /// directory.
    pub async fn crash(mut self) -> TempDir {
        if let Some(task) = self.task.take() {
            task.abort();
            let _ = task.await;
        }
        self.dir
    }

    /// Runs a command from the desktop.
    pub async fn run(&self, command: ChatCommand) -> Result<Reply, EngineError> {
        self.handle.execute(command, Origin::Desktop).await
    }

    /// Queues a command from the desktop without waiting for its reply.
    pub fn submit(&self, command: ChatCommand) -> PendingReply {
        self.handle
            .submit(command, Origin::Desktop)
            .expect("the engine takes the command")
    }

    /// Archives `chat`.
    pub async fn archive(&self, chat: ChatId) -> Result<Reply, EngineError> {
        self.run(ChatCommand::Archive(simmr_proto::ArchiveChat {
            command: CommandId::generate(),
            chat,
        }))
        .await
    }

    /// Starts a chat with `text` and returns its id.
    pub async fn start_chat(&self, text: &str) -> ChatId {
        let reply = self
            .run(start_chat(CommandId::generate(), text))
            .await
            .expect("the chat starts");
        match reply {
            Reply::Created {
                id: AnyId::Chat(chat),
                ..
            } => chat,
            other => panic!("StartChat replied {other:?}"),
        }
    }

    /// Sends `text` to `chat`.
    pub async fn send(&self, chat: ChatId, text: &str) -> Result<Reply, EngineError> {
        self.run(ChatCommand::Send(SendMessage {
            command: CommandId::generate(),
            chat,
            message: Message::text(text),
        }))
        .await
    }

    /// Interrupts `chat`.
    pub async fn interrupt(&self, chat: ChatId) -> Result<Reply, EngineError> {
        self.run(ChatCommand::Interrupt(Interrupt {
            command: CommandId::generate(),
            target: Target::Chat(chat),
        }))
        .await
    }

    /// Changes `chat`'s model, effort or mode.
    pub async fn configure(
        &self,
        chat: ChatId,
        model: Option<&str>,
        effort: Option<Effort>,
        mode: Option<PermissionMode>,
    ) -> Result<Reply, EngineError> {
        self.run(ChatCommand::Configure(ConfigureSession {
            command: CommandId::generate(),
            target: Target::Chat(chat),
            model: model.map(|m| ModelId(m.to_owned())),
            effort,
            mode,
        }))
        .await
    }

    /// Answers `item`.
    pub async fn answer(&self, item: NeedsYouRef, answer: Answer) -> Result<Reply, EngineError> {
        self.run(ChatCommand::Answer(AnswerItem {
            command: CommandId::generate(),
            item,
            answer,
        }))
        .await
    }

    /// The whole journal.
    pub fn journal(&self) -> Vec<StoredEvent> {
        self.reader
            .events_after(JournalPos::new(0), 100_000)
            .expect("the journal reads")
    }

    /// The journal's kinds, in order.
    pub fn kinds(&self) -> Vec<&'static str> {
        self.journal()
            .iter()
            .map(|stored| stored.event.kind().name())
            .collect()
    }

    /// The kinds journaled after `pos`.
    pub fn kinds_after(&self, pos: JournalPos) -> Vec<&'static str> {
        self.journal()
            .iter()
            .filter(|stored| stored.envelope.pos > pos)
            .map(|stored| stored.event.kind().name())
            .collect()
    }

    /// The journal's last position.
    pub fn last_pos(&self) -> JournalPos {
        self.reader.last_pos().expect("the journal reads")
    }

    /// How many events of `kind` are journaled.
    pub fn count(&self, kind: EventKind) -> usize {
        self.journal()
            .iter()
            .filter(|stored| stored.event.kind() == kind)
            .count()
    }

    /// Waits until `done` holds for the journal.
    pub async fn wait_for(&self, what: &str, done: impl Fn(&[StoredEvent]) -> bool) {
        let deadline = tokio::time::Instant::now() + WAIT;
        loop {
            if done(&self.journal()) {
                return;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for {what}; journal: {:?}",
                self.kinds()
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// Waits until at least `n` events of `kind` are journaled.
    pub async fn wait_for_count(&self, kind: EventKind, n: usize) {
        self.wait_for(&format!("{n} × {}", kind.name()), |journal| {
            journal.iter().filter(|e| e.event.kind() == kind).count() >= n
        })
        .await;
    }

    /// Waits until the live view holds a streaming item of `session` with this text.
    pub async fn wait_for_live_text(&self, session: SessionRef, text: &str) {
        let deadline = tokio::time::Instant::now() + WAIT;
        loop {
            let live = self.handle.live().transcript(session);
            if live.items.iter().any(|item| body_text(item) == Some(text)) {
                return;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for live text {text:?}; live: {live:?}"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// Waits until the live view holds no item of `session`. The journal row of a commit
    /// is readable before the engine applies the commit to its overlay, so a test that saw
    /// the row waits for the overlay too.
    pub async fn wait_for_empty_overlay(&self, session: SessionRef) {
        let deadline = tokio::time::Instant::now() + WAIT;
        loop {
            let live = self.handle.live().transcript(session).items;
            if live.is_empty() {
                return;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "nothing stays streaming: {live:?}"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    fn snapshot(&self, topic: Topic) -> TopicSnapshot {
        self.reader
            .snapshot(&topic, None)
            .expect("the topic reads")
            .body
    }

    /// The chat topic's view.
    pub fn chat(&self, chat: ChatId) -> ChatView {
        match self.snapshot(Topic::Chat(chat)) {
            TopicSnapshot::Chat(view) => view,
            other => panic!("not a chat view: {other:?}"),
        }
    }

    /// The sidebar topic's view.
    pub fn sidebar(&self) -> SidebarView {
        match self.snapshot(Topic::Sidebar) {
            TopicSnapshot::Sidebar(view) => view,
            other => panic!("not a sidebar view: {other:?}"),
        }
    }

    /// The session behind `chat`.
    pub fn session(&self, chat: ChatId) -> SessionRef {
        self.chat(chat)
            .session
            .expect("the chat has a session")
            .session
    }

    /// The transcript as a new subscriber sees it: the journaled items merged with the
    /// engine's live ones.
    pub fn transcript(&self, session: SessionRef) -> TranscriptView {
        let TopicSnapshot::Transcript(mut view) =
            self.snapshot(Topic::Transcript { session, tail: 500 })
        else {
            panic!("not a transcript view");
        };
        let live = self.handle.live().transcript(session);
        view.items = simmr_engine::live::merge_transcript(view.items, &live);
        view
    }

    /// The open needs-you items of `chat`, oldest first.
    pub fn open_items(&self, chat: ChatId) -> Vec<NeedsYou> {
        self.chat(chat).needs_you
    }

    /// The only open item of `chat`.
    pub fn only_open_item(&self, chat: ChatId) -> NeedsYouRef {
        let items = self.open_items(chat);
        assert_eq!(items.len(), 1, "one open item expected: {items:?}");
        items[0].id
    }
}

/// Appends one event to the journal behind the running engine's back, as another writer
/// would: the engine's next commit on that aggregate then fails its version check.
pub fn plant_event(dir: &Path, aggregate: simmr_store::Aggregate, event: simmr_store::Event) {
    use simmr_store::{AggSeq, Commit, NewEvent};
    let path = db_path(dir);
    let current = Reader::open(&path)
        .expect("a reader opens")
        .events_after(JournalPos::new(0), 100_000)
        .expect("the journal reads")
        .iter()
        .filter(|stored| stored.envelope.aggregate == aggregate)
        .map(|stored| stored.envelope.agg_seq.get())
        .max()
        .unwrap_or(0);
    let mut store = Store::open(&path).expect("a second store opens");
    store
        .append(&Commit {
            events: vec![NewEvent {
                event_id: simmr_proto::EventId::generate(),
                at: simmr_proto::Timestamp::new(1_765_000_000_000),
                aggregate,
                agg_seq: AggSeq::new(current + 1),
                actor: simmr_store::Actor::Engine,
                cause: None,
                event,
            }],
            applied: None,
        })
        .expect("the planted event is appended");
}

/// The events of `kind` in `journal`, in order.
pub fn events_of(journal: &[StoredEvent], kind: EventKind) -> Vec<&StoredEvent> {
    journal
        .iter()
        .filter(|stored| stored.event.kind() == kind)
        .collect()
}

/// The `n`th event of `kind` in `journal`, counted from 0.
#[track_caller]
pub fn nth(journal: &[StoredEvent], kind: EventKind, n: usize) -> &StoredEvent {
    events_of(journal, kind)
        .get(n)
        .copied()
        .unwrap_or_else(|| panic!("no {} number {n}", kind.name()))
}

/// The database file in a journal directory.
pub fn db_path(dir: &Path) -> PathBuf {
    dir.join("simmr.db")
}

/// A `StartChat` command with [`config`].
pub fn start_chat(command: CommandId, text: &str) -> ChatCommand {
    ChatCommand::Start(StartChat {
        command,
        host: HostId::LOCAL,
        config: config(),
        message: Message::text(text),
    })
}

/// The text of an assistant or user item.
pub fn body_text(item: &TranscriptItem) -> Option<&str> {
    match &item.body {
        simmr_proto::ItemBody::Assistant { text } => Some(text),
        simmr_proto::ItemBody::User { message, .. } => match message.parts.first() {
            Some(simmr_proto::MessagePart::Text { text }) => Some(text),
            _ => None,
        },
        _ => None,
    }
}

/// The script of a session's first turn that answers input 1 with `reply`, streamed in
/// two chunks.
pub fn one_turn(reply: (&str, &str)) -> Script {
    Script::new()
        .expect_send()
        .turn_started(&[1])
        .text("m1", &[reply.0, reply.1])
        .context(42_000)
        .turn_ended(&[1], TurnEnd::Completed)
}

/// Asserts the journal's kinds after `pos`.
#[track_caller]
pub fn assert_kinds(actual: &[&str], expected: &[&str]) {
    assert_eq!(
        actual, expected,
        "\nactual journal:   {actual:?}\nexpected journal: {expected:?}"
    );
}

/// The kinds a `StartChat` commits.
pub const STARTED: &[&str] = &[
    "chat.created",
    "chat.message_sent",
    "session.started",
    "chat.session_attached",
];

/// The kinds of a turn that takes one message and answers with one text block.
pub const SIMPLE_TURN: &[&str] = &[
    "session.turn_started",
    "session.item_completed",
    "session.item_completed",
    "session.usage_recorded",
    "session.turn_ended",
];

/// A path that exists nowhere, for tests that need one.
pub fn nowhere() -> PathBuf {
    PathBuf::from("/nonexistent/simmr-engine-test")
}
