//! The engine's test harness: a store in a temporary directory, an engine run on a Tokio
//! task, fake agents that replay one script per session start, and a sink that records
//! what the engine published.
//!
//! The store lives in a file rather than in memory so a test can stop the engine (cleanly
//! or by aborting its task, which is how a crash looks to the journal) and start a new one
//! on the same journal, and so the harness can read while the engine writes.
//!
//! Scenario tests wait for journal events, never for time: [`Harness::wait_for`] polls the
//! journal until a condition holds, and fails with the journal's kinds after five seconds.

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
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use simmr_driver::fake::{Expect, ReplyKind, ScriptStep};
use simmr_driver::{
    AgentError, AgentProbe, AgentRequestId, AgentVersion, BlockBody, BoxFuture, Capabilities,
    CostBasis, Driver, DriverError, DriverEvent, DriverResult, EnvVars, ExitInfo, FakeDriver,
    FakeScript, HostEnv, InputId, ItemKey, Session, SessionChange, SessionSpec, ToolResult,
    TurnCost, TurnEnd, VersionPolicy,
};
use simmr_engine::{
    AgentSetup, ChangeSink, ChatCommand, Engine, EngineConfig, EngineError, EngineHandle,
    EngineParts, LiveDelta, NoHooks, Origin, SystemClock,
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

/// How long [`Harness::wait_for`] waits before it fails the test.
pub const WAIT: Duration = Duration::from_secs(5);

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

/// A driver that hands each session start to the next fake in its list, and records the
/// specs it was started with.
#[derive(Clone)]
pub struct SessionsDriver {
    fakes: Arc<Mutex<VecDeque<FakeDriver>>>,
    started: Arc<Mutex<Vec<FakeDriver>>>,
    specs: Arc<Mutex<Vec<SessionSpec>>>,
    probe: FakeDriver,
}

impl SessionsDriver {
    /// One fake per expected session start, in order, with the fake's full capabilities.
    pub fn new(scripts: impl IntoIterator<Item = FakeScript>) -> Self {
        Self::with_caps(scripts, FakeDriver::full_caps())
    }

    /// One fake per expected session start, in order, with these capabilities.
    pub fn with_caps(scripts: impl IntoIterator<Item = FakeScript>, caps: Capabilities) -> Self {
        let fakes: VecDeque<FakeDriver> = scripts
            .into_iter()
            .map(|script| FakeDriver::new(script).with_caps(caps.clone()))
            .collect();
        let probe = FakeDriver::new(FakeScript::default()).with_caps(caps);
        Self {
            fakes: Arc::new(Mutex::new(fakes)),
            started: Arc::default(),
            specs: Arc::default(),
            probe,
        }
    }

    /// The specs sessions were started with, in order.
    pub fn specs(&self) -> Vec<SessionSpec> {
        lock(&self.specs).clone()
    }

    /// Fails the test unless every started session went as scripted and every script was
    /// started.
    #[track_caller]
    pub fn assert_finished(&self) {
        for fake in lock(&self.started).iter() {
            fake.assert_finished();
        }
        assert!(
            lock(&self.fakes).is_empty(),
            "{} scripted sessions were never started",
            lock(&self.fakes).len()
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
        self.probe.probe(env)
    }

    fn start(&self, spec: SessionSpec) -> BoxFuture<'_, DriverResult<Session>> {
        lock(&self.specs).push(spec.clone());
        let next = lock(&self.fakes).pop_front();
        Box::pin(async move {
            let Some(fake) = next else {
                return Err(DriverError::Script {
                    line: 0,
                    message: "no scripted session is left to start".to_owned(),
                });
            };
            lock(&self.started).push(fake.clone());
            fake.start(spec).await
        })
    }
}

/// Records what the engine published.
#[derive(Debug, Default)]
pub struct RecordingSink {
    committed: Mutex<Vec<(JournalPos, Vec<Change>)>>,
    live: Mutex<Vec<LiveDelta>>,
}

impl RecordingSink {
    /// The commits announced, in order.
    pub fn committed(&self) -> Vec<(JournalPos, Vec<Change>)> {
        lock(&self.committed).clone()
    }

    /// The live deltas announced, in order.
    pub fn live(&self) -> Vec<LiveDelta> {
        lock(&self.live).clone()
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
        lock(&self.committed).push((pos, changes.to_vec()));
    }

    fn live(&self, delta: LiveDelta) {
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
