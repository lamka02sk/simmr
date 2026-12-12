//! The engine task, its handle, and what it is built from.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::future::Future;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use simmr_driver::{
    AgentError, AgentReply, AgentRequestId, BlockBody, BusyInput, Capabilities, Driver,
    DriverError, DriverEvent, EnvVars, ExitInfo, HostEnv, InputId, ItemKey, McpServerSpec,
    NativeSessionId, NativeStart, Session, SessionChange, SessionInfo, Shutdown, ThinkingDisplay,
    TurnCost, TurnEnd, TurnInput, VersionPolicy,
};
use simmr_proto::{
    AgentEntry, AgentKind, AgentsDelta, AnswerItem, ChatId, CommandId, ContextUse, Effort, EventId,
    HostId, ItemBody, ItemIdx, JournalPos, Marker, Message, MessagePart, ModelId, NeedsYouId,
    NeedsYouKind, NeedsYouOwner, PermissionMode, Reply, SessionConfig, SessionId, SessionRef,
    Timestamp, ToolCall, ToolKind, ToolOutput, Topic, TopicDelta, TranscriptDelta, TranscriptItem,
    TurnIdx, Usage, VoidReason,
};
use simmr_store::payload as p;
use simmr_store::payload::ItemContent;
use simmr_store::{
    Actor, AggSeq, Aggregate, Appended, AppliedCommand, AppliedReply, Commit, Event, NewEvent,
    Store, StoreError,
};
use tokio::sync::mpsc::error::TrySendError;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinSet;
use uuid::Uuid;

use crate::command::{ChatCommand, Origin};
use crate::error::{EngineError, StaleState};
use crate::lifecycle::{self, Liveness, SpecInput, build_spec};
use crate::live::{ChangeSink, LiveDelta, LiveView, LiveWriter, transcript_topic};
use crate::permission::RuleSet;

/// How many inputs may wait for the engine task: commands, driver events, call results.
///
/// When it is full, [`EngineHandle::submit`] refuses a command with [`EngineError::Busy`]
/// rather than wait, and session actors wait before forwarding the next event, which stops
/// them reading their agent: the same backpressure as a full driver event channel. The
/// loop never waits on an actor, so an actor waiting here cannot block the loop.
pub const INPUT_CAPACITY: usize = 1024;

/// How often at most the engine publishes streaming text of one item: about 30 times a
/// second. Consecutive text and thinking deltas of an item are merged until then
/// ([`events`](crate::events)).
pub const TEXT_DELTA_INTERVAL: Duration = Duration::from_millis(33);

/// How many journal events recovery reads per batch.
const RECOVERY_BATCH: u32 = 1_000;

/// How long a shutdown waits for a session's process to stop after asking it to.
const STOP_GRACE: Duration = Duration::from_secs(2);

/// Settings of the engine that are not in the journal.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EngineConfig {
    /// The machine's name, shown in permission items ("on laptop").
    pub host_name: String,
    /// The directory chats run in. Each chat gets its own directory below it, named by its
    /// id and created `0700` before its first session starts. Resuming needs the same
    /// working directory (Claude Code keeps its sessions per directory), so the path is a
    /// function of the chat id alone.
    pub chats_root: PathBuf,
    /// Who asks in a chat's needs-you items, as shown to the user.
    pub asker: String,
    /// How long a shutdown waits for interrupted turns to end before it journals them as
    /// interrupted itself.
    pub shutdown_grace: Duration,
    /// Whether sessions show summarised reasoning.
    pub thinking: ThinkingDisplay,
}

impl EngineConfig {
    /// The default asker of chat items: the persona chats speak as.
    pub const DEFAULT_ASKER: &'static str = "Tofu";

    /// The default shutdown grace period.
    pub const DEFAULT_SHUTDOWN_GRACE: Duration = Duration::from_secs(15);

    /// A configuration with the defaults: the persona as asker, a 15 s shutdown grace, and
    /// summarised reasoning.
    #[must_use]
    pub fn new(host_name: impl Into<String>, chats_root: impl Into<PathBuf>) -> Self {
        Self {
            host_name: host_name.into(),
            chats_root: chats_root.into(),
            asker: Self::DEFAULT_ASKER.to_owned(),
            shutdown_grace: Self::DEFAULT_SHUTDOWN_GRACE,
            thinking: ThinkingDisplay::Summary,
        }
    }

    /// The working directory of a chat's sessions.
    #[must_use]
    pub fn chat_dir(&self, chat: ChatId) -> PathBuf {
        self.chats_root.join(chat.to_string())
    }
}

/// One agent the engine can run: its driver, the binary and environment to run it with,
/// and its version policy.
///
/// The daemon builds these at start: it resolves the binary on the captured login `PATH`
/// and hands the driver its process spawner ([`wiring`](crate::wiring)).
#[derive(Clone)]
pub struct AgentSetup {
    /// The driver. Its [`Driver::kind`] names the agent.
    pub driver: Arc<dyn Driver>,
    /// The binary and the user's login environment.
    pub env: HostEnv,
    /// The oldest supported and newest tested versions, for the Agents topic.
    pub policy: VersionPolicy,
}

impl std::fmt::Debug for AgentSetup {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AgentSetup")
            .field("agent", &self.driver.kind())
            .field("env", &self.env)
            .field("policy", &self.policy)
            .finish()
    }
}

/// Where later work plugs into a session's [`SessionSpec`](simmr_driver::SessionSpec): the
/// persona prompt, the `simmr` MCP server and the variables it needs.
///
/// Called by the engine for every start and resume, because agents keep these per
/// process. The defaults add nothing, which is what chats get until the persona and the
/// MCP server exist.
pub trait SpecHooks: Send + Sync + 'static {
    /// Text appended to the agent's system prompt for this chat's sessions.
    fn system_append(&self, chat: ChatId) -> String {
        let _ = chat;
        String::new()
    }

    /// MCP servers the session gets, such as `simmr` with a token scoped to the session.
    fn mcp_servers(&self, chat: ChatId, session: SessionId) -> Vec<McpServerSpec> {
        let _ = (chat, session);
        Vec::new()
    }

    /// Variables added to the agent's environment, such as `SUDO_ASKPASS`. Never a secret.
    fn extra_env(&self, chat: ChatId, session: SessionId) -> EnvVars {
        let _ = (chat, session);
        EnvVars::new()
    }
}

/// [`SpecHooks`] that add nothing.
#[derive(Clone, Copy, Debug, Default)]
pub struct NoHooks;

impl SpecHooks for NoHooks {}

/// The engine's clock: the time it stamps on events.
///
/// Injected so tests can fix it. Ids are not injected: they are UUID v7 and tests read them
/// from replies and the journal.
pub trait Clock: Send + Sync + 'static {
    /// Now, in milliseconds since the Unix epoch.
    fn now(&self) -> Timestamp;
}

/// The system's wall clock.
#[derive(Clone, Copy, Debug, Default)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now(&self) -> Timestamp {
        let ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |since| {
                i64::try_from(since.as_millis()).unwrap_or(i64::MAX)
            });
        Timestamp::new(ms)
    }
}

/// Everything an [`Engine`] is built from.
pub struct EngineParts {
    /// The store, opened, migrated and rebuilt. The engine becomes its only writer and
    /// hands it back when [`Engine::run`] returns.
    pub store: Store,
    /// The agents it can run, one per [`AgentKind`](simmr_proto::AgentKind).
    pub agents: Vec<AgentSetup>,
    /// Where committed changes and live deltas go.
    pub sink: Arc<dyn ChangeSink>,
    /// Settings.
    pub config: EngineConfig,
    /// The persona and MCP seams of session specs.
    pub hooks: Arc<dyn SpecHooks>,
    /// The clock.
    pub clock: Arc<dyn Clock>,
}

impl std::fmt::Debug for EngineParts {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EngineParts")
            .field("agents", &self.agents)
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

/// An input of the engine task.
pub(crate) enum Input {
    /// A client command and where its reply goes.
    Command {
        command: ChatCommand,
        origin: Origin,
        reply: oneshot::Sender<Result<Reply, EngineError>>,
    },
    /// A driver event from a session's actor.
    Driver {
        session: SessionId,
        event: DriverEvent,
    },
    /// A session's start answered.
    Started {
        session: SessionId,
        info: Result<SessionInfo, DriverError>,
    },
    /// A driver call the loop sent returned.
    CallDone { session: SessionId, done: CallDone },
    /// A session's actor ended without the driver's event channel saying why.
    ActorGone { session: SessionId },
    /// An agent's probe answered.
    AgentProbed {
        agent: AgentKind,
        record: crate::agents::AgentRecord,
    },
    /// Probe every agent again.
    RefreshAgents {
        done: oneshot::Sender<Result<(), EngineError>>,
    },
    /// Stop: interrupt, suspend, flush, return.
    Shutdown { done: oneshot::Sender<()> },
}

/// What a driver call returned, for the loop to journal.
pub(crate) enum CallDone {
    Send(Result<(), DriverError>),
    Respond {
        reply: AgentReply,
        result: Result<(), DriverError>,
    },
    Interrupt(Result<(), DriverError>),
    Configure {
        change: SessionChange,
        result: Result<(), DriverError>,
    },
    Compact(Result<(), DriverError>),
    Shutdown(Result<ExitInfo, DriverError>),
}

/// A call the loop sends to a session's actor. The actor never answers it directly: what
/// it returns comes back as [`Input::CallDone`].
enum ActorCall {
    Send(TurnInput),
    Respond {
        req: AgentRequestId,
        reply: AgentReply,
    },
    Interrupt,
    Configure(SessionChange),
    Compact,
    Shutdown(Shutdown),
}

/// A request the store thread runs.
enum StoreRequest {
    Append(Commit, oneshot::Sender<Result<Appended, StoreError>>),
    Applied(
        CommandId,
        oneshot::Sender<Result<Option<Reply>, StoreError>>,
    ),
}

/// The engine: the task that owns chat and session state and writes the journal.
///
/// Build it with [`Engine::new`], spawn [`Engine::run`], and give the [`EngineHandle`] to
/// whoever sends commands. See the [crate documentation](crate) for the loop.
///
/// # State the loop keeps
///
/// Restored at the start of [`Engine::run`] by folding the journal
/// ([`Reader::events_after`](simmr_store::Reader::events_after) in batches), then kept up
/// to date by the loop's own commits:
///
/// - per aggregate, the last [`AggSeq`](simmr_store::AggSeq), for the next event's version;
/// - per chat: title, host, next-turn config, archived, its session, pending inputs;
/// - per session: owner, native id, config in effect, [`Liveness`](crate::lifecycle::Liveness),
///   the open turn and its index, the next item index, the item index of each item key
///   seen in this process, the input ids sent and not yet taken by a turn, the latest
///   context reading, a config change waiting for the turn to end;
/// - per open needs-you item: its id, kind, owner, place, and the agent's request id
///   (in memory only: after a restart the item is voided, so the id is never needed again);
/// - the "allow always" rules ([`RuleSet`](crate::permission::RuleSet));
/// - the agents' probes and the cached [`AgentsView`](simmr_proto::AgentsView), in the
///   [`LiveView`];
/// - the commands taken and not answered yet, by command id, each with the reply senders
///   waiting for it (`HashMap<CommandId, Vec<oneshot::Sender<..>>>`). A command whose id
///   is already there is not decided again: its sender joins the list and gets the same
///   reply ([`requests`](crate::requests), idempotence).
///
/// # Tasks and threads
///
/// - **The loop** ([`Engine::run`]) is one task. It decides, commits, publishes, and starts
///   driver calls; it never awaits a driver or an actor.
/// - **The store thread.** [`Store`] is synchronous, so a dedicated `std::thread` owns it.
///   The loop sends it `(Commit, oneshot::Sender<Result<Appended, StoreError>>)` and
///   awaits the answer; nothing else runs in the loop meanwhile, which keeps "one input,
///   one commit" without blocking the runtime's worker. The thread hands the store back
///   when its channel closes, and [`Engine::run`] returns it. [`EngineParts`] still takes
///   the opened [`Store`].
/// - **Session actors**, one task per live session, in a `JoinSet` the loop owns. An actor
///   owns its [`SessionControl`](simmr_driver::SessionControl) and its driver event
///   receiver; it runs the driver calls the loop sends it and forwards each event and each
///   call result as an input. The loop sends to an actor over an unbounded channel and
///   never awaits it. When an actor ends without having forwarded `SessionEnded` (it
///   panicked, or its driver's event channel closed first), the loop learns it from the
///   `JoinSet` (an `ActorGone { session }` input) and treats it as `SessionEnded` with an
///   unknown exit ([`events`](crate::events)).
/// - **Coalescing.** Text and thinking deltas of one item are merged and published at most
///   once per [`TEXT_DELTA_INTERVAL`]; whatever is pending for a session is published
///   before any commit that touches that session, so a delta never follows the item's
///   completion.
pub struct Engine {
    store: Store,
    inputs_tx: mpsc::Sender<Input>,
    inputs: mpsc::Receiver<Input>,
    agents: Vec<AgentSetup>,
    sink: Arc<dyn ChangeSink>,
    config: EngineConfig,
    hooks: Arc<dyn SpecHooks>,
    clock: Arc<dyn Clock>,
    live: LiveWriter,
    ready: watch::Sender<bool>,
}

impl std::fmt::Debug for Engine {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Engine")
            .field("agents", &self.agents)
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

impl Engine {
    /// Builds the engine and its handle. Nothing runs until [`Engine::run`] is polled;
    /// commands sent before then wait in the input channel.
    #[must_use]
    pub fn new(parts: EngineParts) -> (Self, EngineHandle) {
        let (input_tx, inputs) = mpsc::channel(INPUT_CAPACITY);
        let (ready, ready_rx) = watch::channel(false);
        let (view, live) = LiveView::with_writer();
        let handle = EngineHandle {
            inputs: input_tx.clone(),
            live: view,
            ready: ready_rx,
        };
        let engine = Self {
            store: parts.store,
            inputs_tx: input_tx,
            inputs,
            agents: parts.agents,
            sink: parts.sink,
            config: parts.config,
            hooks: parts.hooks,
            clock: parts.clock,
            live,
            ready,
        };
        (engine, handle)
    }

    /// Runs the loop until a shutdown finishes, and hands the store back.
    ///
    /// In order: recover what the journal shows open ([`lifecycle`](crate::lifecycle)),
    /// mark the handle ready, probe the agents, then take inputs one at a time. A shutdown
    /// request interrupts running turns, waits up to
    /// [`EngineConfig::shutdown_grace`], journals what did not end, suspends every live
    /// session, answers commands still waiting with [`EngineError::ShuttingDown`], and
    /// returns.
    ///
    /// # Errors
    ///
    /// [`EngineError::Store`] when recovery cannot read or write the journal; the daemon
    /// then stops rather than serve state it could not recover.
    pub async fn run(self) -> Result<Store, EngineError> {
        let Engine {
            store,
            inputs_tx,
            inputs,
            agents,
            sink,
            config,
            hooks,
            clock,
            live,
            ready,
        } = self;
        let reader = store.reader()?;
        let pos = reader.last_pos()?;
        let (store_tx, store_join) = spawn_store_thread(store)?;
        let mut running = Running {
            store: store_tx,
            agents,
            records: HashMap::new(),
            sink,
            config,
            hooks,
            clock,
            live,
            inputs_tx,
            inputs,
            ready,
            chats: HashMap::new(),
            sessions: HashMap::new(),
            items: HashMap::new(),
            closed: ClosedItems::default(),
            rules: RuleSet::new(),
            pending: HashMap::new(),
            seqs: HashMap::new(),
            pos,
            actors: JoinSet::new(),
            actor_ids: HashMap::new(),
            shutting_down: false,
            dirty: HashSet::new(),
            probing: HashSet::new(),
            deferred_starts: Vec::new(),
            refresh_waiters: Vec::new(),
        };
        let recovered = running.recover(&reader);
        drop(reader);
        let outcome = match recovered {
            Ok(()) => match running.repair().await {
                Ok(()) => {
                    let _ = running.ready.send(true);
                    running.probe_all();
                    running.serve().await
                }
                Err(err) => Err(err),
            },
            Err(err) => Err(err),
        };
        let Running { store, .. } = running;
        drop(store);
        let store = store_join.join();
        match outcome {
            Ok(()) => store.map_err(|_| EngineError::Stopped),
            Err(err) => Err(err),
        }
    }
}

/// Sends commands to the engine and reads its live state. Cloneable; every clone talks
/// to the same engine.
#[derive(Clone, Debug)]
pub struct EngineHandle {
    inputs: mpsc::Sender<Input>,
    live: LiveView,
    ready: watch::Receiver<bool>,
}

impl EngineHandle {
    /// Queues one command now and returns a future of its reply.
    ///
    /// The command takes its place in the engine's order during this call, not when the
    /// future is first polled: two commands submitted one after the other are decided in
    /// that order whichever reply is awaited first. The reply comes once the command's
    /// events are journaled and published, or at once for a command that changes nothing.
    /// For a start or a message that needs a session started or resumed, that is after
    /// the agent answered its handshake ([`requests`](crate::requests)). Dropping the
    /// [`PendingReply`] does not cancel the command.
    ///
    /// # Errors
    ///
    /// [`EngineError::Busy`] when the input queue is full (nothing was queued), and
    /// [`EngineError::Stopped`] when the engine task is gone.
    pub fn submit(
        &self,
        command: ChatCommand,
        origin: Origin,
    ) -> Result<PendingReply, EngineError> {
        let (reply, answer) = oneshot::channel();
        self.inputs
            .try_send(Input::Command {
                command,
                origin,
                reply,
            })
            .map_err(|err| match err {
                TrySendError::Full(_) => EngineError::Busy,
                TrySendError::Closed(_) => EngineError::Stopped,
            })?;
        Ok(PendingReply { answer })
    }

    /// Runs one command and returns its reply: [`EngineHandle::submit`], then its reply.
    ///
    /// # Errors
    ///
    /// The [`EngineError`] of the command's row in [`requests`](crate::requests),
    /// [`EngineError::Busy`] when the input queue is full, or [`EngineError::Stopped`]
    /// when the engine task is gone.
    pub async fn execute(
        &self,
        command: ChatCommand,
        origin: Origin,
    ) -> Result<Reply, EngineError> {
        self.submit(command, origin)?.await
    }

    /// Waits until recovery has finished, so the daemon can tell systemd it is ready.
    ///
    /// # Errors
    ///
    /// [`EngineError::Stopped`] when the engine ended before it was ready.
    pub async fn ready(&self) -> Result<(), EngineError> {
        let mut ready = self.ready.clone();
        ready
            .wait_for(|ready| *ready)
            .await
            .map(|_| ())
            .map_err(|_| EngineError::Stopped)
    }

    /// Probes every agent again ("look again" in the UI) and updates the Agents topic.
    ///
    /// # Errors
    ///
    /// [`EngineError::Stopped`] when the engine task is gone.
    pub async fn refresh_agents(&self) -> Result<(), EngineError> {
        let (done, finished) = oneshot::channel();
        self.inputs
            .send(Input::RefreshAgents { done })
            .await
            .map_err(|_| EngineError::Stopped)?;
        finished.await.map_err(|_| EngineError::Stopped)?
    }

    /// Asks the engine to shut down, and waits until its sessions are stopped and the
    /// journal is flushed. [`Engine::run`] returns right after.
    ///
    /// # Errors
    ///
    /// [`EngineError::Stopped`] when the engine task was already gone.
    pub async fn shutdown(&self) -> Result<(), EngineError> {
        let (done, finished) = oneshot::channel();
        self.inputs
            .send(Input::Shutdown { done })
            .await
            .map_err(|_| EngineError::Stopped)?;
        finished.await.map_err(|_| EngineError::Stopped)
    }

    /// The engine's live state, for snapshots.
    #[must_use]
    pub const fn live(&self) -> &LiveView {
        &self.live
    }
}

/// The reply to a command [`EngineHandle::submit`] queued.
///
/// Resolves to the command's reply, or to [`EngineError::Stopped`] when the engine ended
/// without answering. Dropping it does not cancel the command.
#[derive(Debug)]
#[must_use = "the command is queued either way; await this for its reply"]
pub struct PendingReply {
    answer: oneshot::Receiver<Result<Reply, EngineError>>,
}

impl Future for PendingReply {
    type Output = Result<Reply, EngineError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        Pin::new(&mut self.answer)
            .poll(cx)
            .map(|answer| answer.map_err(|_| EngineError::Stopped)?)
    }
}

/// The running engine: everything the loop owns after [`Engine::run`] took the store.
struct Running {
    store: std::sync::mpsc::Sender<StoreRequest>,
    agents: Vec<AgentSetup>,
    records: HashMap<AgentKind, crate::agents::AgentRecord>,
    sink: Arc<dyn ChangeSink>,
    config: EngineConfig,
    hooks: Arc<dyn SpecHooks>,
    clock: Arc<dyn Clock>,
    live: LiveWriter,
    inputs_tx: mpsc::Sender<Input>,
    inputs: mpsc::Receiver<Input>,
    ready: watch::Sender<bool>,
    chats: HashMap<ChatId, Chat>,
    sessions: HashMap<SessionId, SessionRun>,
    items: HashMap<NeedsYouId, OpenItem>,
    closed: ClosedItems,
    rules: RuleSet,
    pending: HashMap<CommandId, Vec<oneshot::Sender<Result<Reply, EngineError>>>>,
    seqs: HashMap<Aggregate, AggSeq>,
    pos: JournalPos,
    actors: JoinSet<()>,
    actor_ids: HashMap<tokio::task::Id, SessionId>,
    shutting_down: bool,
    /// Sessions whose last driver event could not be journaled; they are journaled lost on
    /// the next commit that works.
    dirty: HashSet<SessionId>,
    /// Agents whose probe is still running.
    probing: HashSet<AgentKind>,
    /// Starts waiting for their agent's probe.
    deferred_starts: Vec<(simmr_proto::StartChat, Origin)>,
    /// Callers waiting for a refresh of every agent.
    refresh_waiters: Vec<oneshot::Sender<Result<(), EngineError>>>,
}

/// How many closed needs-you items per chat are kept, so a late answer gets `Stale`
/// instead of `UnknownItem`.
const CLOSED_ITEMS_PER_CHAT: usize = 256;

/// How many closed needs-you items are kept across every chat.
const CLOSED_ITEMS_TOTAL: usize = 4096;

/// The needs-you items that are closed, per chat, oldest first, with how each closed.
///
/// Bounded per chat and in total: a chat that asks thousands of times keeps its newest
/// items only, many chats together keep the newest [`CLOSED_ITEMS_TOTAL`], and an answer
/// to a forgotten one is `UnknownItem` again, as after a restart.
#[derive(Default)]
struct ClosedItems {
    per_chat: HashMap<ChatId, VecDeque<NeedsYouId>>,
    states: HashMap<NeedsYouId, StaleState>,
    /// Every remembered item in the order it was remembered, for the total bound. Holds
    /// ids already forgotten too, never more than [`CLOSED_ITEMS_TOTAL`] of them.
    order: VecDeque<(ChatId, NeedsYouId)>,
}

impl ClosedItems {
    fn remember(&mut self, chat: ChatId, item: NeedsYouId, state: StaleState) {
        if self.states.insert(item, state).is_some() {
            return;
        }
        let queue = self.per_chat.entry(chat).or_default();
        queue.push_back(item);
        while queue.len() > CLOSED_ITEMS_PER_CHAT {
            if let Some(old) = queue.pop_front() {
                self.states.remove(&old);
            }
        }
        self.order.push_back((chat, item));
        while self.order.len() > CLOSED_ITEMS_TOTAL {
            let Some((old_chat, old)) = self.order.pop_front() else {
                break;
            };
            if self.states.remove(&old).is_none() {
                continue;
            }
            if let Some(queue) = self.per_chat.get_mut(&old_chat) {
                queue.retain(|id| *id != old);
                if queue.is_empty() {
                    self.per_chat.remove(&old_chat);
                }
            }
        }
    }

    fn state(&self, item: NeedsYouId) -> Option<StaleState> {
        self.states.get(&item).copied()
    }

    fn forget_chat(&mut self, chat: ChatId) {
        if let Some(queue) = self.per_chat.remove(&chat) {
            for item in queue {
                self.states.remove(&item);
            }
        }
    }

    /// How many items are remembered.
    #[cfg(test)]
    fn len(&self) -> usize {
        self.states.len()
    }
}

/// A chat as the engine keeps it.
struct Chat {
    title: String,
    config: SessionConfig,
    archived: bool,
    session: Option<SessionId>,
    /// A session being started for it, which becomes `session` once its start is journaled.
    starting: Option<SessionId>,
}

/// A session as the engine keeps it.
struct SessionRun {
    chat: ChatId,
    agent: AgentKind,
    native: Option<NativeSessionId>,
    /// The settings in effect in the agent.
    config: SessionConfig,
    liveness: Liveness,
    caps: Capabilities,
    turn: Option<Turn>,
    next_turn: u32,
    next_item: u32,
    /// Item index of every item key seen in this process.
    keys: HashMap<ItemKey, ItemIdx>,
    /// Items streaming in the live view, by key.
    live: BTreeMap<ItemKey, LiveItem>,
    /// Tool calls, by key, with what the journal knows of them.
    tools: HashMap<ItemKey, ToolState>,
    /// Tool calls the journal holds without an outcome, by index: what recovery closes.
    open_tools: BTreeMap<ItemIdx, ToolCall>,
    /// Inputs sent and not fully handled, by id.
    inputs: HashMap<InputId, SentInput>,
    /// Inputs sent to the driver that no turn has named yet, in order.
    sent: VecDeque<InputId>,
    /// Inputs held in the engine until the turn ends (agents that reject busy input).
    held: VecDeque<InputId>,
    /// Sends waiting for a start or resume in progress, in order.
    waiting: VecDeque<Waiting>,
    /// A configuration change waiting for the turn to end.
    pending_config: Option<SessionConfig>,
    /// A `Compact` command waiting for the session's resume to finish.
    compact: Option<CommandId>,
    /// A compaction the agent took but whose turn has not started yet.
    compacting: bool,
    /// Configure calls in flight, with the settings they will reach.
    config_calls: VecDeque<SessionChange>,
    /// The configuration the in-flight calls reach.
    config_target: Option<SessionConfig>,
    /// The context reading of the latest event in this turn.
    context: Option<ContextUse>,
    /// What the actor is starting, until it answers.
    start: Option<StartKind>,
    calls: Option<mpsc::UnboundedSender<ActorCall>>,
    /// The engine stopped this session itself; later events are ignored.
    ended_by_engine: bool,
    /// The driver's end was handled.
    ended: bool,
}

impl SessionRun {
    fn new(chat: ChatId, agent: AgentKind, config: SessionConfig) -> Self {
        Self {
            chat,
            agent,
            native: None,
            config,
            liveness: Liveness::Unstarted,
            caps: Capabilities::none(),
            turn: None,
            next_turn: 0,
            next_item: 0,
            keys: HashMap::new(),
            live: BTreeMap::new(),
            tools: HashMap::new(),
            open_tools: BTreeMap::new(),
            inputs: HashMap::new(),
            sent: VecDeque::new(),
            held: VecDeque::new(),
            waiting: VecDeque::new(),
            pending_config: None,
            compact: None,
            compacting: false,
            config_calls: VecDeque::new(),
            config_target: None,
            context: None,
            start: None,
            calls: None,
            ended_by_engine: false,
            ended: false,
        }
    }

    /// The turn an item journaled now belongs to.
    fn current_turn(&self) -> TurnIdx {
        match &self.turn {
            Some(turn) => turn.idx,
            None => TurnIdx::new(self.next_turn.saturating_sub(1)),
        }
    }
}

/// One running turn.
struct Turn {
    idx: TurnIdx,
}

/// One item streaming in the live view.
struct LiveItem {
    idx: ItemIdx,
    kind: LiveKind,
    /// Everything received, for the journal when the item closes.
    text: String,
    /// Received but not published yet.
    pending: String,
    /// The latest reasoning-token estimate.
    tokens: Option<u32>,
    /// When it was last published, for coalescing.
    last: Instant,
    /// Bytes of tool output already appended, for the 16 KiB cap.
    appended: usize,
    /// A tool call whose item is already in the journal; it is not journaled again.
    journaled: bool,
}

/// What kind of live item a key is.
#[derive(Clone, Copy, PartialEq, Eq)]
enum LiveKind {
    Assistant,
    Thinking,
    Tool,
}

/// A tool call as the journal and the live view track it.
struct ToolState {
    idx: ItemIdx,
    tool: ToolKind,
    name: String,
    title: String,
    subject: Option<String>,
    /// The tool call is journaled as an item.
    journaled: bool,
}

/// An input the engine sent, until its turn journals it.
struct SentInput {
    idx: ItemIdx,
    message: Message,
    whisper: bool,
    journaled: bool,
    origin: Origin,
    at: Timestamp,
}

/// A send waiting for a start or resume to finish.
struct Waiting {
    command: CommandId,
    message: Message,
    origin: Origin,
}

/// What a session's actor is starting.
enum StartKind {
    /// A `StartChat` whose chat is not journaled yet.
    NewChat {
        command: CommandId,
        message: Message,
        origin: Origin,
        title: String,
    },
    /// A resume of a suspended or lost session; its sends wait in the session.
    Resume,
    /// A fresh session after a resume the agent refused.
    Fresh {
        ended: Option<SessionId>,
        failed_resume: bool,
    },
}

/// One open needs-you item.
struct OpenItem {
    chat: ChatId,
    session: Option<SessionId>,
    req: AgentRequestId,
    kind: NeedsYouKind,
    turn: TurnIdx,
}

/// What one input decided to write, and where the aggregates it writes stand.
struct Pending {
    at: Timestamp,
    cause: Option<CommandId>,
    events: Vec<NewEvent>,
    seqs: HashMap<Aggregate, AggSeq>,
}

impl Pending {
    fn new(at: Timestamp, cause: Option<CommandId>) -> Self {
        Self {
            at,
            cause,
            events: Vec::new(),
            seqs: HashMap::new(),
        }
    }

    /// Adds one event, taking the aggregate's next version from `base` plus what this
    /// commit already wrote for it.
    fn push(
        &mut self,
        base: &HashMap<Aggregate, AggSeq>,
        aggregate: Aggregate,
        actor: Actor,
        event: impl Into<Event>,
    ) {
        let next = self
            .seqs
            .entry(aggregate)
            .or_insert_with(|| base.get(&aggregate).copied().unwrap_or(AggSeq::NONE));
        let seq = next.next();
        *next = seq;
        self.events.push(NewEvent {
            event_id: EventId::generate(),
            at: self.at,
            aggregate,
            agg_seq: seq,
            actor,
            cause: self.cause,
            event: event.into(),
        });
    }

    fn is_empty(&self) -> bool {
        self.events.is_empty()
    }

    /// Moves the events and versions out, leaving an empty decision behind.
    fn take(&mut self) -> Self {
        Self {
            at: self.at,
            cause: self.cause,
            events: std::mem::take(&mut self.events),
            seqs: std::mem::take(&mut self.seqs),
        }
    }
}

/// How a turn is closed into a pending commit.
struct TurnClose {
    turn: Option<TurnIdx>,
    reason: p::TurnEndReason,
    usage: Usage,
    cost: p::TurnCost,
    context: Option<ContextUse>,
    duration_ms: u64,
    /// Why open needs-you items are voided.
    void: VoidReason,
    /// Only items of this turn are voided; every item of the session when absent.
    only_turn: Option<TurnIdx>,
    /// Whether inputs sent but never taken by a turn are journaled with this close: yes
    /// when the session goes away, no for a turn's own end.
    close_inputs: bool,
}

/// What closing a turn decided to write, applied to memory once its commit returned.
#[derive(Default)]
struct TurnClosed {
    /// Live items whose commits returned; they leave the overlay.
    live: Vec<(SessionId, ItemKey, ItemIdx)>,
    /// Needs-you items closed with the session's end.
    items: Vec<NeedsYouId>,
    /// Inputs journaled by the close.
    inputs: Vec<InputId>,
}

impl Running {
    fn now(&self) -> Timestamp {
        self.clock.now()
    }

    fn setup_for(&self, agent: AgentKind) -> Option<&AgentSetup> {
        self.agents
            .iter()
            .find(|setup| setup.driver.kind() == agent)
    }

    fn caps_of(&self, agent: AgentKind) -> Capabilities {
        self.records
            .get(&agent)
            .map(|record| record.caps.clone())
            .unwrap_or_else(Capabilities::none)
    }

    /// Opens the store thread.
    fn send_store(&self, request: StoreRequest) -> Result<(), EngineError> {
        self.store.send(request).map_err(|_| EngineError::Stopped)
    }

    async fn applied(&mut self, command: CommandId) -> Result<Option<Reply>, EngineError> {
        let (tx, rx) = oneshot::channel();
        self.send_store(StoreRequest::Applied(command, tx))?;
        rx.await
            .map_err(|_| EngineError::Stopped)?
            .map_err(EngineError::Store)
    }

    /// Commits one decision and publishes its changes. Memory is the caller's to update,
    /// and only when this returns `Ok`.
    async fn commit(
        &mut self,
        pending: Pending,
        applied: Option<(CommandId, AppliedReply)>,
    ) -> Result<Option<Reply>, EngineError> {
        if pending.is_empty() && applied.is_none() {
            return Ok(None);
        }
        let Pending {
            at, events, seqs, ..
        } = pending;
        let commit = Commit {
            events,
            applied: applied.map(|(command, reply)| AppliedCommand { command, at, reply }),
        };
        let (tx, rx) = oneshot::channel();
        self.send_store(StoreRequest::Append(commit, tx))?;
        let appended = match rx.await.map_err(|_| EngineError::Stopped)? {
            Ok(appended) => appended,
            Err(err) => {
                // A version conflict means another writer reached the aggregate first:
                // take its version so the next attempt starts from the journal, not from
                // what this loop remembered.
                if let StoreError::SeqConflict {
                    aggregate, current, ..
                } = &err
                {
                    self.seqs.insert(*aggregate, *current);
                }
                return Err(EngineError::Store(err));
            }
        };
        if let Some(last) = appended.positions.last() {
            self.pos = self.pos.max(*last);
        }
        for (aggregate, seq) in seqs {
            self.seqs.insert(aggregate, seq);
        }
        if !appended.changes.is_empty() {
            self.sink.committed(self.pos, &appended.changes);
        }
        Ok(appended.reply)
    }

    /// Commits a driver event's decision; a failure is logged and the session marked so
    /// its loss is journaled on the next commit that works.
    async fn commit_event(&mut self, session: SessionId, pending: Pending) -> bool {
        match self.commit(pending, None).await {
            Ok(_) => true,
            Err(_) => {
                let incident = Uuid::now_v7();
                tracing::warn!(
                    incident = %incident,
                    session = %session,
                    "a driver event could not be journaled; the session will be journaled lost"
                );
                self.dirty.insert(session);
                false
            }
        }
    }

    /// Journals the loss of sessions whose events could not be written.
    async fn lose_dirty(&mut self) {
        let dirty: Vec<SessionId> = self.dirty.drain().collect();
        for session in dirty {
            if self.sessions.contains_key(&session) {
                self.lose_session(session, true).await;
            }
        }
    }

    /// Merges and publishes the pending text of one live item.
    fn flush_live(&mut self, session_id: SessionId, key: &ItemKey) {
        let pos = self.pos;
        let view = &self.live;
        let sink = &*self.sink;
        let session_ref = SessionRef::new(HostId::LOCAL, session_id);
        let Some(session) = self.sessions.get_mut(&session_id) else {
            return;
        };
        let Some(item) = session.live.get_mut(key) else {
            return;
        };
        if item.pending.is_empty() {
            return;
        }
        let text = std::mem::take(&mut item.pending);
        let Some(seq) = view.append_text(session_ref, item.idx, &text) else {
            return;
        };
        let delta = match item.kind {
            LiveKind::Thinking => TopicDelta::Transcript(TranscriptDelta::ThinkingDelta {
                item: item.idx,
                text: Some(text),
                estimated_tokens: item.tokens,
            }),
            LiveKind::Assistant | LiveKind::Tool => {
                TopicDelta::Transcript(TranscriptDelta::TextDelta {
                    item: item.idx,
                    text,
                })
            }
        };
        item.last = Instant::now();
        sink.live(LiveDelta {
            topic: transcript_topic(session_ref),
            delta,
            as_of: pos,
            live_seq: seq,
        });
    }

    /// Applies what a successful turn-closing commit wrote: the items leave the overlay
    /// and the open set, and their ids are remembered as voided for a late answer.
    fn apply_closed(&mut self, session: SessionId, closed: TurnClosed) {
        for (session_id, key, idx) in closed.live {
            if let Some(run) = self.sessions.get_mut(&session_id) {
                run.live.remove(&key);
            }
            self.remove_live_item(session_id, idx);
        }
        for id in closed.items {
            if let Some(open) = self.items.remove(&id) {
                self.closed.remember(open.chat, id, StaleState::Voided);
            }
        }
        let mut journaled = Vec::new();
        if let Some(run) = self.sessions.get_mut(&session) {
            for id in closed.inputs {
                if let Some(record) = run.inputs.remove(&id) {
                    journaled.push(record.idx);
                }
                run.sent.retain(|sent| *sent != id);
                run.held.retain(|held| *held != id);
            }
        }
        for idx in journaled {
            self.remove_live_item(session, idx);
        }
    }

    /// When the oldest unpublished delta is due, for the loop's timer.
    fn flush_deadline(&self) -> Option<tokio::time::Instant> {
        self.sessions
            .values()
            .flat_map(|run| run.live.values())
            .filter(|item| !item.pending.is_empty())
            .map(|item| tokio::time::Instant::from_std(item.last + TEXT_DELTA_INTERVAL))
            .min()
    }

    /// Publishes every delta whose interval has passed. Without it the last piece of a
    /// stream would wait for the next delta or the item's commit.
    fn flush_due(&mut self) {
        let due: Vec<(SessionId, ItemKey)> = self
            .sessions
            .iter()
            .flat_map(|(id, run)| {
                run.live
                    .iter()
                    .filter(|(_, item)| {
                        !item.pending.is_empty() && item.last.elapsed() >= TEXT_DELTA_INTERVAL
                    })
                    .map(|(key, _)| (*id, key.clone()))
            })
            .collect();
        for (session_id, key) in due {
            self.flush_live(session_id, &key);
        }
    }

    /// Publishes everything pending for one session, before a commit that touches it.
    fn flush_session(&mut self, session_id: SessionId) {
        let keys: Vec<ItemKey> = match self.sessions.get(&session_id) {
            Some(session) => session.live.keys().cloned().collect(),
            None => return,
        };
        for key in keys {
            self.flush_live(session_id, &key);
        }
    }

    /// Removes a journaled item from the live view. Publishes nothing: the committed item
    /// replaces it at the same index.
    fn remove_live_item(&mut self, session_id: SessionId, idx: ItemIdx) {
        self.live
            .remove_item(SessionRef::new(HostId::LOCAL, session_id), idx);
    }

    fn send_call(&mut self, session_id: SessionId, call: ActorCall) {
        if let Some(calls) = self
            .sessions
            .get(&session_id)
            .and_then(|session| session.calls.as_ref())
        {
            let _ = calls.send(call);
        }
    }

    fn finish(&mut self, command: CommandId, result: Result<Reply, EngineError>) {
        let Some(waiters) = self.pending.remove(&command) else {
            return;
        };
        match result {
            Ok(reply) => {
                for waiter in waiters {
                    let _ = waiter.send(Ok(reply.clone()));
                }
            }
            Err(err) => {
                let copies = waiters
                    .iter()
                    .skip(1)
                    .map(|_| copy_error(&err))
                    .collect::<Vec<_>>();
                let mut waiters = waiters.into_iter();
                if let Some(first) = waiters.next() {
                    let _ = first.send(Err(err));
                }
                for (waiter, copy) in waiters.zip(copies) {
                    let _ = waiter.send(Err(copy));
                }
            }
        }
    }
}

/// A copy of an error for a second waiter of the same command. Every variant that is not
/// clonable is rebuilt with the same client-visible code and message.
fn copy_error(err: &EngineError) -> EngineError {
    match err {
        EngineError::UnknownChat(chat) => EngineError::UnknownChat(*chat),
        EngineError::ChatArchived(chat) => EngineError::ChatArchived(*chat),
        EngineError::UnknownItem(item) => EngineError::UnknownItem(*item),
        EngineError::Stale { item, state } => EngineError::Stale {
            item: *item,
            state: *state,
        },
        EngineError::NotIdle(chat) => EngineError::NotIdle(*chat),
        EngineError::Busy => EngineError::Busy,
        EngineError::ModeRefused { mode } => EngineError::ModeRefused { mode: *mode },
        EngineError::Unsupported(what) => EngineError::Unsupported(what),
        EngineError::Message(err) => EngineError::Message(*err),
        EngineError::AnswerMismatch(why) => EngineError::AnswerMismatch(why),
        EngineError::EmptyTitle => EngineError::EmptyTitle,
        EngineError::CommandReused(command) => EngineError::CommandReused(*command),
        EngineError::UnknownAgent(agent) => EngineError::UnknownAgent(*agent),
        EngineError::AgentUnavailable { agent, reason } => EngineError::AgentUnavailable {
            agent: *agent,
            reason: reason.clone(),
        },
        EngineError::SignedOut(agent) => EngineError::SignedOut(*agent),
        EngineError::Driver { context, source } => EngineError::Driver {
            context,
            source: copy_driver_error(source),
        },
        EngineError::ChatDirectory(source) => {
            EngineError::ChatDirectory(std::io::Error::from(source.kind()))
        }
        EngineError::Store(_) => {
            EngineError::Store(StoreError::NotImplemented("the command's journal write"))
        }
        EngineError::Thread(source) => EngineError::Thread(std::io::Error::from(source.kind())),
        EngineError::ShuttingDown => EngineError::ShuttingDown,
        EngineError::Stopped => EngineError::Stopped,
        EngineError::NotImplemented(what) => EngineError::NotImplemented(what),
    }
}

/// A second copy of a driver error, for a second waiter of one command: the same variant,
/// with the same text where the text is the driver's own and never the agent's stderr.
fn copy_driver_error(err: &DriverError) -> DriverError {
    match err {
        DriverError::NotImplemented { what } => DriverError::NotImplemented { what },
        DriverError::Unavailable(reason) => DriverError::Unavailable(reason.clone()),
        DriverError::Unsupported(what) => DriverError::Unsupported(what),
        DriverError::UnknownRequest(req) => DriverError::UnknownRequest(req.clone()),
        DriverError::ReplyMismatch(text) => DriverError::ReplyMismatch(text.clone()),
        DriverError::WrongState(what) => DriverError::WrongState(what),
        DriverError::SessionEnded => DriverError::SessionEnded,
        DriverError::Protocol(text) => DriverError::Protocol(text.clone()),
        DriverError::StartFailed { reason, .. } => DriverError::StartFailed {
            reason,
            // The agent's stderr is shown to the user on purpose, never copied around.
            stderr_tail: simmr_driver::AgentOutput::default(),
        },
        DriverError::Refused(text) => DriverError::Refused(text.clone()),
        DriverError::Io { context, source } => DriverError::Io {
            context,
            source: std::io::Error::from(source.kind()),
        },
        DriverError::Script { line, message } => DriverError::Script {
            line: *line,
            message: message.clone(),
        },
        _ => DriverError::WrongState("the command failed; see the daemon log"),
    }
}

/// Milliseconds the store thread waits before its next append, set by a test.
#[cfg(test)]
static STORE_DELAY_MS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Whether the store thread is inside that wait, for a test's heartbeat.
#[cfg(test)]
static STORE_BUSY: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// Starts the thread that owns the write connection.
fn spawn_store_thread(
    mut store: Store,
) -> Result<
    (
        std::sync::mpsc::Sender<StoreRequest>,
        std::thread::JoinHandle<Store>,
    ),
    EngineError,
> {
    let (tx, rx) = std::sync::mpsc::channel();
    let join = std::thread::Builder::new()
        .name("simmr-engine-store".to_owned())
        .spawn(move || {
            while let Ok(request) = rx.recv() {
                #[cfg(test)]
                {
                    // Lets a test make one commit slow and prove the loop yields meanwhile.
                    let delay = if matches!(request, StoreRequest::Append(..)) {
                        STORE_DELAY_MS.swap(0, std::sync::atomic::Ordering::SeqCst)
                    } else {
                        0
                    };
                    if delay > 0 {
                        STORE_BUSY.store(true, std::sync::atomic::Ordering::SeqCst);
                        std::thread::sleep(Duration::from_millis(delay));
                        STORE_BUSY.store(false, std::sync::atomic::Ordering::SeqCst);
                    }
                }
                match request {
                    StoreRequest::Append(commit, done) => {
                        let _ = done.send(store.append(&commit));
                    }
                    StoreRequest::Applied(command, done) => {
                        let _ = done.send(store.applied_reply(command));
                    }
                }
            }
            store
        })
        .map_err(EngineError::Thread)?;
    Ok((tx, join))
}

/// Runs one session's actor: the start, then its driver calls and events.
async fn session_actor(
    driver: Arc<dyn Driver>,
    spec: simmr_driver::SessionSpec,
    session: SessionId,
    inputs: mpsc::Sender<Input>,
    mut calls: mpsc::UnboundedReceiver<ActorCall>,
) {
    let started = match driver.start(spec).await {
        Ok(started) => started,
        Err(err) => {
            let _ = inputs
                .send(Input::Started {
                    session,
                    info: Err(err),
                })
                .await;
            return;
        }
    };
    let Session {
        control,
        events,
        info,
    } = started;
    let mut control = Some(control);
    let mut events = events;
    if inputs
        .send(Input::Started {
            session,
            info: Ok(info),
        })
        .await
        .is_err()
    {
        if let Some(control) = control.take() {
            let _ = control.shutdown(Shutdown::Graceful).await;
        }
        return;
    }
    loop {
        tokio::select! {
            event = events.recv() => match event {
                Some(event) => {
                    if inputs.send(Input::Driver { session, event }).await.is_err() {
                        return;
                    }
                }
                None => {
                    let _ = inputs.send(Input::ActorGone { session }).await;
                    return;
                }
            },
            call = calls.recv() => {
                let Some(call) = call else {
                    // The engine dropped the actor: end the agent process.
                    if let Some(control) = control.take() {
                        let _ = control.shutdown(Shutdown::Graceful).await;
                    }
                    return;
                };
                if let ActorCall::Shutdown(how) = call {
                    if let Some(control) = control.take() {
                        let result = control.shutdown(how).await;
                        let _ = inputs
                            .send(Input::CallDone {
                                session,
                                done: CallDone::Shutdown(result),
                            })
                            .await;
                    }
                    return;
                }
                let Some(control) = control.as_mut() else {
                    return;
                };
                let done = match call {
                    ActorCall::Send(input) => CallDone::Send(control.send(input).await),
                    ActorCall::Respond { req, reply } => {
                        let result = control.respond(req, reply.clone()).await;
                        CallDone::Respond { reply, result }
                    }
                    ActorCall::Interrupt => CallDone::Interrupt(control.interrupt().await),
                    ActorCall::Configure(change) => {
                        let result = control.configure(change.clone()).await;
                        CallDone::Configure { change, result }
                    }
                    ActorCall::Compact => CallDone::Compact(control.compact().await),
                    ActorCall::Shutdown(_) => return,
                };
                if inputs.send(Input::CallDone { session, done }).await.is_err() {
                    return;
                }
            },
        }
    }
}

impl Running {
    /// Runs until shutdown, keeping the journal and the memory in step.
    ///
    /// The select only picks the next thing; handling it runs outside, so a commit or a
    /// start in progress is never cancelled by another branch becoming ready.
    async fn serve(&mut self) -> Result<(), EngineError> {
        enum Next {
            Flush,
            Joined(Option<Result<(tokio::task::Id, ()), tokio::task::JoinError>>),
            Input(Input),
            Closed,
        }
        loop {
            let deadline = self
                .flush_deadline()
                .unwrap_or_else(|| tokio::time::Instant::now() + Duration::from_secs(3600));
            let next = tokio::select! {
                _ = tokio::time::sleep_until(deadline), if self.flush_deadline().is_some() => Next::Flush,
                joined = self.actors.join_next_with_id(), if !self.actors.is_empty() => Next::Joined(joined),
                input = self.inputs.recv() => match input {
                    Some(input) => Next::Input(input),
                    None => Next::Closed,
                },
            };
            match next {
                Next::Flush => self.flush_due(),
                Next::Joined(joined) => {
                    if let Some(joined) = joined {
                        let id = match &joined {
                            Ok((id, ())) => *id,
                            Err(err) => err.id(),
                        };
                        let session = self.actor_ids.remove(&id);
                        if let Some(session) = session
                            && let Err(err) = joined
                            && err.is_panic()
                        {
                            let starting = self
                                .sessions
                                .get_mut(&session)
                                .and_then(|run| run.start.take());
                            match starting {
                                // A start that never finished is a start failure: nothing
                                // was journaled for it.
                                Some(start) => {
                                    self.start_failed(
                                        session,
                                        start,
                                        DriverError::WrongState("the start did not finish"),
                                    )
                                    .await;
                                }
                                None => self.actor_gone(session).await,
                            }
                        }
                    }
                }
                Next::Input(input) => {
                    if let Input::Shutdown { done } = input {
                        self.shutdown(done).await;
                        return Ok(());
                    }
                    self.handle(input).await;
                    self.lose_dirty().await;
                }
                Next::Closed => return Ok(()),
            }
        }
    }

    async fn handle(&mut self, input: Input) {
        match input {
            Input::Command {
                command,
                origin,
                reply,
            } => self.command(command, origin, reply).await,
            Input::Driver { session, event } => self.driver_event(session, event).await,
            Input::Started { session, info } => self.started(session, info).await,
            Input::CallDone { session, done } => self.call_done(session, done).await,
            Input::ActorGone { session } => self.actor_gone(session).await,
            Input::AgentProbed { agent, record } => self.agent_probed(agent, record).await,
            Input::RefreshAgents { done } => {
                self.refresh_waiters.push(done);
                self.probe_all();
            }
            Input::Shutdown { done } => {
                // A second shutdown request while one runs: it is already stopping.
                let _ = done.send(());
            }
        }
    }

    // ---- recovery ---------------------------------------------------------------------

    /// Folds the journal into memory, then journals what it left open.
    fn recover(&mut self, reader: &simmr_store::Reader) -> Result<(), EngineError> {
        let mut after = JournalPos::new(0);
        loop {
            let batch = reader.events_after(after, RECOVERY_BATCH)?;
            if batch.is_empty() {
                break;
            }
            let len = batch.len();
            for stored in &batch {
                self.fold(stored);
                after = stored.envelope.pos;
            }
            if len < usize::try_from(RECOVERY_BATCH).unwrap_or(usize::MAX) {
                break;
            }
        }
        Ok(())
    }

    /// Journals what the fold left active, one commit per session, as
    /// [`lifecycle`](crate::lifecycle) describes: an open turn ended interrupted with its
    /// cost lost, open needs-you items voided, a `DaemonRestarted` marker, `session.lost`.
    /// Nothing is started or resumed; the next message resumes the session.
    async fn repair(&mut self) -> Result<(), EngineError> {
        let active: Vec<SessionId> = self
            .sessions
            .iter()
            .filter(|(_, run)| run.liveness == Liveness::Live)
            .map(|(id, _)| *id)
            .collect();
        for session_id in active {
            let at = self.now();
            let mut pending = Pending::new(at, None);
            let (closed, marker) = {
                let Some(run) = self.sessions.get(&session_id) else {
                    continue;
                };
                // A tool call the journal left running is closed as stopped, so no item
                // stays "running" forever.
                let open_tools: Vec<(ItemIdx, ToolCall)> = run
                    .open_tools
                    .iter()
                    .map(|(idx, call)| (*idx, call.clone()))
                    .collect();
                for (idx, mut call) in open_tools {
                    call.outcome = Some(simmr_proto::ToolOutcome::StoppedDuringRun);
                    pending.push(
                        &self.seqs,
                        Aggregate::Session(session_id),
                        Actor::Engine,
                        p::ItemUpdated {
                            idx,
                            content: ItemContent::ToolCall(call),
                        },
                    );
                }
                let end = TurnClose {
                    turn: run.turn.as_ref().map(|turn| turn.idx),
                    reason: p::TurnEndReason::Interrupted,
                    usage: Usage::default(),
                    cost: p::TurnCost::Lost,
                    context: run.context,
                    duration_ms: 0,
                    void: VoidReason::SessionLost,
                    only_turn: None,
                    close_inputs: true,
                };
                let closed =
                    close_turn_into(&mut pending, &self.seqs, session_id, run, &self.items, end);
                let marker = ItemIdx::new(run.next_item);
                pending.push(
                    &self.seqs,
                    Aggregate::Session(session_id),
                    Actor::Engine,
                    p::ItemCompleted {
                        idx: marker,
                        turn: run.current_turn(),
                        at,
                        content: ItemContent::Marker(Marker::DaemonRestarted),
                    },
                );
                pending.push(
                    &self.seqs,
                    Aggregate::Session(session_id),
                    Actor::Engine,
                    p::SessionLost {},
                );
                (closed, marker)
            };
            self.commit(pending, None).await?;
            if let Some(run) = self.sessions.get_mut(&session_id) {
                run.turn = None;
                run.liveness = Liveness::Lost;
                run.ended = true;
                run.open_tools.clear();
                run.next_item = marker.get() + 1;
            }
            self.apply_closed(session_id, closed);
        }
        Ok(())
    }

    /// One journal event, into memory.
    fn fold(&mut self, stored: &simmr_store::StoredEvent) {
        let env = &stored.envelope;
        let current = self.seqs.entry(env.aggregate).or_insert(AggSeq::NONE);
        if env.agg_seq > *current {
            *current = env.agg_seq;
        }
        match &stored.event {
            Event::ChatCreated(created) => {
                let Aggregate::Chat(chat) = env.aggregate else {
                    return;
                };
                self.chats.insert(
                    chat,
                    Chat {
                        title: created.title.clone(),
                        config: created.config.clone(),
                        archived: false,
                        session: None,
                        starting: None,
                    },
                );
            }
            Event::ChatRenamed(renamed) => {
                if let Aggregate::Chat(chat) = env.aggregate
                    && let Some(chat) = self.chats.get_mut(&chat)
                {
                    chat.title.clone_from(&renamed.title);
                }
            }
            Event::ChatArchived(_) => {
                if let Aggregate::Chat(chat) = env.aggregate
                    && let Some(chat) = self.chats.get_mut(&chat)
                {
                    chat.archived = true;
                }
            }
            Event::ChatConfigSet(set) => {
                if let Aggregate::Chat(chat) = env.aggregate
                    && let Some(chat) = self.chats.get_mut(&chat)
                {
                    chat.config.clone_from(&set.config);
                }
            }
            Event::SessionAttached(attached) => {
                if let Aggregate::Chat(chat) = env.aggregate
                    && let Some(chat) = self.chats.get_mut(&chat)
                {
                    chat.session = Some(attached.session.id);
                }
            }
            Event::SessionStarted(started) => {
                let Aggregate::Session(session) = env.aggregate else {
                    return;
                };
                let p::SessionOwner::Chat(chat) = started.owner;
                let mut run = SessionRun::new(chat, started.config.agent, started.config.clone());
                run.native = started.native_id.clone().map(NativeSessionId::new);
                run.liveness = Liveness::Live;
                self.sessions.insert(session, run);
            }
            Event::SessionResumed(resumed) => {
                if let Aggregate::Session(session) = env.aggregate
                    && let Some(run) = self.sessions.get_mut(&session)
                {
                    if let Some(native) = &resumed.native_id {
                        run.native = Some(NativeSessionId::new(native.clone()));
                    }
                    run.liveness = Liveness::Live;
                }
            }
            Event::SessionConfigChanged(changed) => {
                if let Aggregate::Session(session) = env.aggregate
                    && let Some(run) = self.sessions.get_mut(&session)
                {
                    run.config.clone_from(&changed.config);
                }
            }
            Event::TurnStarted(started) => {
                if let Aggregate::Session(session) = env.aggregate
                    && let Some(run) = self.sessions.get_mut(&session)
                {
                    run.next_turn = run.next_turn.max(started.turn.get() + 1);
                    run.turn = Some(Turn { idx: started.turn });
                }
            }
            Event::ItemCompleted(item) => {
                if let Aggregate::Session(session) = env.aggregate
                    && let Some(run) = self.sessions.get_mut(&session)
                {
                    run.next_item = run.next_item.max(item.idx.get() + 1);
                    if let ItemContent::ToolCall(call) = &item.content
                        && call.outcome.is_none()
                    {
                        run.open_tools.insert(item.idx, call.clone());
                    }
                }
            }
            Event::ItemUpdated(updated) => {
                if let Aggregate::Session(session) = env.aggregate
                    && let Some(run) = self.sessions.get_mut(&session)
                    && matches!(&updated.content, ItemContent::ToolCall(call) if call.outcome.is_some())
                {
                    run.open_tools.remove(&updated.idx);
                }
            }
            Event::TurnEnded(ended) => {
                if let Aggregate::Session(session) = env.aggregate
                    && let Some(run) = self.sessions.get_mut(&session)
                {
                    run.turn = None;
                    run.next_turn = run.next_turn.max(ended.turn.get() + 1);
                }
            }
            Event::SessionSuspended(_) | Event::SessionLost(_) | Event::SessionEnded(_) => {
                if let Aggregate::Session(session) = env.aggregate
                    && let Some(run) = self.sessions.get_mut(&session)
                {
                    run.turn = None;
                    run.liveness = match &stored.event {
                        Event::SessionSuspended(_) => Liveness::Suspended,
                        Event::SessionLost(_) => Liveness::Lost,
                        _ => Liveness::Ended,
                    };
                }
            }
            Event::NeedsYouRaised(raised) => {
                let Aggregate::NeedsYou(item) = env.aggregate else {
                    return;
                };
                let NeedsYouOwner::Chat(owner) = raised.owner;
                let (idx, turn, session) = match raised.place {
                    Some(place) => (place.item, place.turn, Some(place.session.id)),
                    None => (ItemIdx::new(0), TurnIdx::new(0), None),
                };
                if let Some(session) = session
                    && let Some(run) = self.sessions.get_mut(&session)
                {
                    run.next_item = run.next_item.max(idx.get() + 1);
                }
                self.items.insert(
                    item,
                    OpenItem {
                        chat: owner,
                        session,
                        req: AgentRequestId::new(String::new()),
                        kind: raised.kind.clone(),
                        turn,
                    },
                );
            }
            Event::NeedsYouAnswered(answered) => {
                let Aggregate::NeedsYou(item) = env.aggregate else {
                    return;
                };
                if let Some(open) = self.items.remove(&item)
                    && let simmr_proto::RecordedAnswer::Permission(
                        simmr_proto::PermissionDecision::AllowAlways { matcher },
                    ) = &answered.answer
                {
                    self.rules.insert(crate::permission::PermissionRule {
                        created_by: env.event_id,
                        chat: open.chat,
                        matcher: matcher.clone(),
                    });
                }
            }
            Event::NeedsYouVoided(_) => {
                if let Aggregate::NeedsYou(item) = env.aggregate {
                    self.items.remove(&item);
                }
            }
            Event::MessageSent(_)
            | Event::UsageRecorded(_)
            | Event::LimitsObserved(_)
            | Event::SessionCompacted(_)
            | Event::SettingsChanged(_) => {}
        }
    }

    // ---- agents -----------------------------------------------------------------------

    /// Probes every agent and updates the Agents topic.
    fn probe_all(&mut self) {
        let agents: Vec<(Arc<dyn Driver>, HostEnv, VersionPolicy)> = self
            .agents
            .iter()
            .map(|setup| (Arc::clone(&setup.driver), setup.env.clone(), setup.policy))
            .collect();
        for (driver, env, policy) in agents {
            let agent = driver.kind();
            self.publish_agent(crate::agents::probing(agent));
            self.probing.insert(agent);
            let inputs = self.inputs_tx.clone();
            // The probe runs off the loop: a slow agent binary must not hold every chat.
            // It runs in a task of its own so that a probe that panics is still answered,
            // as a failed probe; otherwise the agent would stay probing and the starts
            // waiting for it would never be decided.
            tokio::spawn(async move {
                let probe = tokio::spawn(async move { driver.probe(&env).await });
                let record = match probe.await {
                    Ok(Ok(probe)) => crate::agents::from_probe(agent, &probe, &policy),
                    Ok(Err(err)) => {
                        tracing::debug!(
                            agent = ?agent,
                            driver_error = crate::driver_error_kind(&err),
                            "probing an agent failed"
                        );
                        crate::agents::probe_failed(agent, &err)
                    }
                    Err(_) => {
                        tracing::warn!(agent = ?agent, "probing an agent did not finish");
                        crate::agents::probe_failed(
                            agent,
                            &DriverError::WrongState("the probe did not finish"),
                        )
                    }
                };
                let _ = inputs.send(Input::AgentProbed { agent, record }).await;
            });
        }
        // With no agent to probe nothing answers the callers below: answer them now.
        self.answer_refresh();
    }

    /// Answers the callers waiting for a refresh, once no probe runs.
    fn answer_refresh(&mut self) {
        if self.probing.is_empty() {
            for done in self.refresh_waiters.drain(..) {
                let _ = done.send(Ok(()));
            }
        }
    }

    /// Takes a probe's record: the commands that waited for it are decided now.
    async fn agent_probed(&mut self, agent: AgentKind, record: crate::agents::AgentRecord) {
        self.publish_agent(record.entry.clone());
        self.records.insert(agent, record);
        self.probing.remove(&agent);
        let waiting = std::mem::take(&mut self.deferred_starts);
        let (mine, rest): (Vec<_>, Vec<_>) = waiting
            .into_iter()
            .partition(|(start, _)| start.config.agent == agent);
        self.deferred_starts = rest;
        for (start, origin) in mine {
            self.begin_start(start, origin).await;
        }
        self.answer_refresh();
    }

    fn publish_agent(&mut self, entry: AgentEntry) {
        let seq = self.live.upsert_agent(entry.clone());
        self.sink.live(LiveDelta {
            topic: Topic::Agents,
            delta: TopicDelta::Agents(AgentsDelta::AgentUpserted(entry)),
            as_of: self.pos,
            live_seq: seq,
        });
    }

    // ---- commands ---------------------------------------------------------------------

    /// Takes one command: joins an in-flight duplicate, replays an applied one, or
    /// decides it.
    async fn command(
        &mut self,
        command: ChatCommand,
        origin: Origin,
        reply: oneshot::Sender<Result<Reply, EngineError>>,
    ) {
        if self.shutting_down {
            let _ = reply.send(Err(EngineError::ShuttingDown));
            return;
        }
        let command_id = command.command();
        if let Some(waiters) = self.pending.get_mut(&command_id) {
            waiters.push(reply);
            return;
        }
        match self.applied(command_id).await {
            Ok(Some(recorded)) => {
                let _ = reply.send(Ok(recorded));
                return;
            }
            Ok(None) => {}
            Err(err) => {
                let _ = reply.send(Err(err));
                return;
            }
        }
        self.pending.insert(command_id, vec![reply]);
        match command {
            ChatCommand::Start(start) => self.start_chat(start, origin).await,
            ChatCommand::Send(send) => self.send_message(send, origin).await,
            ChatCommand::Configure(configure) => self.configure(configure, origin).await,
            ChatCommand::Rename(rename) => self.rename(rename, origin).await,
            ChatCommand::Archive(archive) => self.archive(archive, origin).await,
            ChatCommand::Interrupt(interrupt) => self.interrupt(interrupt, origin).await,
            ChatCommand::Answer(answer) => self.answer(answer, origin).await,
            ChatCommand::Compact(compact) => self.compact(compact).await,
        }
    }

    fn check_start(&self, start: &simmr_proto::StartChat) -> Result<(), EngineError> {
        start.message.validate()?;
        if start.host != HostId::LOCAL {
            return Err(EngineError::Unsupported("a chat on another host"));
        }
        if self.setup_for(start.config.agent).is_none() {
            return Err(EngineError::UnknownAgent(start.config.agent));
        }
        let entry = match self.records.get(&start.config.agent) {
            Some(record) => record.entry.clone(),
            None => crate::agents::probing(start.config.agent),
        };
        crate::agents::check_usable(&entry)?;
        crate::permission::check_mode(start.config.mode, &self.caps_of(start.config.agent))?;
        Ok(())
    }

    fn spec(
        &self,
        setup: &AgentSetup,
        chat: ChatId,
        session: SessionId,
        chat_config: &SessionConfig,
        native: NativeStart,
    ) -> simmr_driver::SessionSpec {
        build_spec(SpecInput {
            agent: setup,
            config: &self.config,
            hooks: &*self.hooks,
            chat,
            session,
            chat_config,
            native: &native,
        })
    }

    /// Spawns the actor of `session`, which starts it with `spec`.
    fn spawn_actor(&mut self, session: SessionId, spec: simmr_driver::SessionSpec) {
        let Some(agent) = self.sessions.get(&session).map(|run| run.agent) else {
            return;
        };
        let Some(setup) = self.setup_for(agent) else {
            return;
        };
        let driver = Arc::clone(&setup.driver);
        let (calls, calls_rx) = mpsc::unbounded_channel();
        if let Some(run) = self.sessions.get_mut(&session) {
            run.calls = Some(calls);
        }
        let inputs = self.inputs_tx.clone();
        let future = session_actor(driver, spec, session, inputs, calls_rx);
        let abort = self.actors.spawn(future);
        self.actor_ids.insert(abort.id(), session);
    }

    async fn start_chat(&mut self, start: simmr_proto::StartChat, origin: Origin) {
        if self.probing.contains(&start.config.agent) {
            // The mode check needs the agent's capabilities: decide once the probe is in.
            self.deferred_starts.push((start, origin));
            return;
        }
        self.begin_start(start, origin).await;
    }

    async fn begin_start(&mut self, start: simmr_proto::StartChat, origin: Origin) {
        let command = start.command;
        if let Err(err) = self.check_start(&start) {
            self.finish(command, Err(err));
            return;
        }
        let chat = ChatId::generate();
        let session = SessionId::generate();
        if let Err(err) = lifecycle::prepare_chat_dir(&self.config.chat_dir(chat)) {
            self.finish(command, Err(EngineError::ChatDirectory(err)));
            return;
        }
        let Some(setup) = self.setup_for(start.config.agent) else {
            self.finish(command, Err(EngineError::UnknownAgent(start.config.agent)));
            return;
        };
        let native = NativeSessionId::new(Uuid::now_v7().to_string());
        let spec = self.spec(
            setup,
            chat,
            session,
            &start.config,
            NativeStart::New { id: native.clone() },
        );
        let title = lifecycle::title_from(&start.message);
        let mut run = SessionRun::new(chat, start.config.agent, start.config.clone());
        run.liveness = Liveness::Starting;
        run.native = Some(native);
        run.start = Some(StartKind::NewChat {
            command,
            message: start.message,
            origin,
            title,
        });
        self.sessions.insert(session, run);
        self.spawn_actor(session, spec);
    }

    async fn send_message(&mut self, send: simmr_proto::SendMessage, origin: Origin) {
        let command = send.command;
        if let Err(err) = send.message.validate() {
            self.finish(command, Err(EngineError::Message(err)));
            return;
        }
        let chat_id = send.chat;
        let Some(chat) = self.chats.get(&chat_id) else {
            self.finish(command, Err(EngineError::UnknownChat(chat_id)));
            return;
        };
        if chat.archived {
            self.finish(command, Err(EngineError::ChatArchived(chat_id)));
            return;
        }
        let waiting = Waiting {
            command,
            message: send.message,
            origin,
        };
        if let Some(starting) = chat.starting {
            if let Some(run) = self.sessions.get_mut(&starting) {
                run.waiting.push_back(waiting);
            }
            return;
        }
        let Some(session_id) = chat.session else {
            self.start_for_send(chat_id, waiting, None).await;
            return;
        };
        let (liveness, native) = match self.sessions.get(&session_id) {
            Some(run) => (run.liveness, run.native.clone()),
            None => (Liveness::Unstarted, None),
        };
        match liveness {
            Liveness::Live => {
                let Waiting {
                    command,
                    message,
                    origin,
                } = waiting;
                self.accept_send(session_id, chat_id, message, origin, command)
                    .await;
            }
            Liveness::Starting => {
                if let Some(run) = self.sessions.get_mut(&session_id) {
                    run.waiting.push_back(waiting);
                }
            }
            Liveness::Suspended | Liveness::Lost => {
                let Some(native) = native else {
                    self.start_for_send(chat_id, waiting, Some(session_id))
                        .await;
                    return;
                };
                self.resume_for_send(session_id, chat_id, native, waiting)
                    .await;
            }
            Liveness::Unstarted => {
                self.start_for_send(chat_id, waiting, Some(session_id))
                    .await
            }
            Liveness::Ended => self.finish(command, Err(EngineError::ChatArchived(chat_id))),
        }
    }

    /// Journals a message and hands it to the live agent.
    async fn accept_send(
        &mut self,
        session_id: SessionId,
        chat: ChatId,
        message: Message,
        origin: Origin,
        command: CommandId,
    ) {
        let at = self.now();
        let mut pending = Pending::new(at, Some(command));
        pending.push(
            &self.seqs,
            Aggregate::Chat(chat),
            origin.actor(),
            p::MessageSent {
                message: message.clone(),
            },
        );
        let applied = (
            command,
            AppliedReply::AcceptedAtFirstEvent(simmr_proto::Delivery::Applied),
        );
        match self.commit(pending, Some(applied)).await {
            Ok(Some(reply)) => {
                self.finish(command, Ok(reply));
                self.deliver(session_id, message, origin);
            }
            Ok(None) => {}
            Err(err) => self.finish(command, Err(err)),
        }
    }

    /// Shows a sent message in the overlay and sends it, or holds it for the turn's end.
    fn deliver(&mut self, session_id: SessionId, message: Message, origin: Origin) {
        let id = InputId::generate();
        let at = self.now();
        let session_ref = SessionRef::new(HostId::LOCAL, session_id);
        let Some(run) = self.sessions.get_mut(&session_id) else {
            return;
        };
        let idx = reserve(run);
        let whisper = run.turn.is_some();
        let turn = run.current_turn();
        let item = TranscriptItem {
            idx,
            turn,
            at,
            state: simmr_proto::ItemState::Streaming,
            body: ItemBody::User {
                message: message.clone(),
                whisper,
            },
        };
        let seq = self.live.upsert_item(session_ref, item.clone());
        self.sink.live(LiveDelta {
            topic: transcript_topic(session_ref),
            delta: TopicDelta::Transcript(TranscriptDelta::ItemAppended(item)),
            as_of: self.pos,
            live_seq: seq,
        });
        run.inputs.insert(
            id,
            SentInput {
                idx,
                message: message.clone(),
                whisper,
                journaled: false,
                origin,
                at,
            },
        );
        run.sent.push_back(id);
        let hold = whisper && run.caps.input_while_busy == BusyInput::Reject;
        if hold {
            run.held.push_back(id);
            return;
        }
        self.send_call(
            session_id,
            ActorCall::Send(TurnInput {
                id,
                parts: message.parts,
            }),
        );
    }

    async fn resume_for_send(
        &mut self,
        session_id: SessionId,
        chat: ChatId,
        native: NativeSessionId,
        waiting: Waiting,
    ) {
        let command = waiting.command;
        if let Err(err) = lifecycle::prepare_chat_dir(&self.config.chat_dir(chat)) {
            self.finish(command, Err(EngineError::ChatDirectory(err)));
            return;
        }
        let config = match self.chats.get(&chat) {
            Some(chat) => chat.config.clone(),
            None => {
                self.finish(command, Err(EngineError::UnknownChat(chat)));
                return;
            }
        };
        let Some(setup) = self.setup_for(config.agent) else {
            self.finish(command, Err(EngineError::UnknownAgent(config.agent)));
            return;
        };
        let spec = self.spec(
            setup,
            chat,
            session_id,
            &config,
            NativeStart::Resume { id: native },
        );
        if let Some(run) = self.sessions.get_mut(&session_id) {
            run.liveness = Liveness::Starting;
            run.ended = false;
            run.waiting.push_back(waiting);
            run.start = Some(StartKind::Resume);
        }
        self.spawn_actor(session_id, spec);
    }

    /// Starts a fresh session for a message: a chat with no session yet, or one whose
    /// session has no native id to resume.
    async fn start_for_send(&mut self, chat: ChatId, waiting: Waiting, old: Option<SessionId>) {
        let command = waiting.command;
        if let Err(err) = lifecycle::prepare_chat_dir(&self.config.chat_dir(chat)) {
            self.finish(command, Err(EngineError::ChatDirectory(err)));
            return;
        }
        let config = match self.chats.get(&chat) {
            Some(chat) => chat.config.clone(),
            None => {
                self.finish(command, Err(EngineError::UnknownChat(chat)));
                return;
            }
        };
        let Some(setup) = self.setup_for(config.agent) else {
            self.finish(command, Err(EngineError::UnknownAgent(config.agent)));
            return;
        };
        let session_id = SessionId::generate();
        let native = NativeSessionId::new(Uuid::now_v7().to_string());
        let spec = self.spec(
            setup,
            chat,
            session_id,
            &config,
            NativeStart::New { id: native.clone() },
        );
        let mut run = SessionRun::new(chat, config.agent, config);
        run.liveness = Liveness::Starting;
        run.native = Some(native);
        run.waiting.push_back(waiting);
        run.start = Some(StartKind::Fresh {
            ended: old,
            failed_resume: false,
        });
        self.sessions.insert(session_id, run);
        if let Some(chat) = self.chats.get_mut(&chat) {
            // The session becomes the chat's only once its start is journaled; until then
            // the chat keeps the old one and knows a start is pending.
            chat.starting = Some(session_id);
        }
        self.spawn_actor(session_id, spec);
    }

    async fn configure(&mut self, configure: simmr_proto::ConfigureSession, origin: Origin) {
        let command = configure.command;
        let simmr_proto::Target::Chat(chat_id) = configure.target;
        let Some(chat) = self.chats.get(&chat_id) else {
            self.finish(command, Err(EngineError::UnknownChat(chat_id)));
            return;
        };
        if chat.archived {
            self.finish(command, Err(EngineError::ChatArchived(chat_id)));
            return;
        }
        let mut config = chat.config.clone();
        if let Some(model) = &configure.model {
            config.model = model.clone();
        }
        if let Some(effort) = configure.effort {
            config.effort = Some(effort);
        }
        if let Some(mode) = configure.mode {
            if let Err(err) = crate::permission::check_mode(mode, &self.caps_of(config.agent)) {
                self.finish(command, Err(err));
                return;
            }
            config.mode = mode;
        }
        if config == self.chats[&chat_id].config {
            self.finish(
                command,
                Ok(Reply::Accepted {
                    pos: self.pos,
                    delivery: simmr_proto::Delivery::Applied,
                }),
            );
            return;
        }
        let at = self.now();
        let mut pending = Pending::new(at, Some(command));
        pending.push(
            &self.seqs,
            Aggregate::Chat(chat_id),
            origin.actor(),
            p::ChatConfigSet {
                config: config.clone(),
            },
        );
        let applied = (
            command,
            AppliedReply::AcceptedAtFirstEvent(simmr_proto::Delivery::Applied),
        );
        match self.commit(pending, Some(applied)).await {
            Ok(Some(reply)) => {
                if let Some(chat) = self.chats.get_mut(&chat_id) {
                    chat.config = config.clone();
                }
                self.finish(command, Ok(reply));
                self.apply_config_now(chat_id, config);
            }
            Ok(None) => {}
            Err(err) => self.finish(command, Err(err)),
        }
    }

    /// Applies a configuration to a live session: now when it is idle, after the turn
    /// otherwise.
    fn apply_config_now(&mut self, chat_id: ChatId, config: SessionConfig) {
        let Some(session_id) = self.chats.get(&chat_id).and_then(|chat| chat.session) else {
            return;
        };
        let Some(run) = self.sessions.get_mut(&session_id) else {
            return;
        };
        if run.liveness != Liveness::Live {
            return;
        }
        if run.turn.is_some() {
            run.pending_config = Some(config);
            return;
        }
        let changes = config_changes(&run.config, &config);
        if changes.is_empty() {
            run.config = config;
            return;
        }
        run.config_calls = changes.into_iter().collect();
        run.config_target = Some(config);
        let calls: Vec<SessionChange> = run.config_calls.iter().cloned().collect();
        for change in calls {
            self.send_call(session_id, ActorCall::Configure(change));
        }
    }

    async fn apply_pending_config(&mut self, session_id: SessionId) {
        let changes = {
            let Some(run) = self.sessions.get_mut(&session_id) else {
                return;
            };
            let Some(config) = run.pending_config.take() else {
                return;
            };
            let changes = config_changes(&run.config, &config);
            if changes.is_empty() {
                run.config = config;
                return;
            }
            run.config_calls = changes.iter().cloned().collect();
            run.config_target = Some(config);
            changes
        };
        for change in changes {
            self.send_call(session_id, ActorCall::Configure(change));
        }
    }

    async fn rename(&mut self, rename: simmr_proto::RenameChat, origin: Origin) {
        let command = rename.command;
        let chat_id = rename.chat;
        let Some(chat) = self.chats.get(&chat_id) else {
            self.finish(command, Err(EngineError::UnknownChat(chat_id)));
            return;
        };
        let Some(title) = lifecycle::normalize_title(&rename.title, lifecycle::RENAME_MAX_CHARS)
        else {
            self.finish(command, Err(EngineError::EmptyTitle));
            return;
        };
        if title == chat.title {
            self.finish(
                command,
                Ok(Reply::Accepted {
                    pos: self.pos,
                    delivery: simmr_proto::Delivery::Applied,
                }),
            );
            return;
        }
        let at = self.now();
        let mut pending = Pending::new(at, Some(command));
        pending.push(
            &self.seqs,
            Aggregate::Chat(chat_id),
            origin.actor(),
            p::ChatRenamed {
                title: title.clone(),
            },
        );
        let applied = (
            command,
            AppliedReply::AcceptedAtFirstEvent(simmr_proto::Delivery::Applied),
        );
        match self.commit(pending, Some(applied)).await {
            Ok(Some(reply)) => {
                if let Some(chat) = self.chats.get_mut(&chat_id) {
                    chat.title = title;
                }
                self.finish(command, Ok(reply));
            }
            Ok(None) => {}
            Err(err) => self.finish(command, Err(err)),
        }
    }

    async fn archive(&mut self, archive: simmr_proto::ArchiveChat, origin: Origin) {
        let command = archive.command;
        let chat_id = archive.chat;
        let Some(chat) = self.chats.get(&chat_id) else {
            self.finish(command, Err(EngineError::UnknownChat(chat_id)));
            return;
        };
        if chat.archived {
            self.finish(
                command,
                Ok(Reply::Accepted {
                    pos: self.pos,
                    delivery: simmr_proto::Delivery::Applied,
                }),
            );
            return;
        }
        let session_id = chat.session;
        if chat.starting.is_some()
            || session_id.is_some_and(|session_id| {
                self.sessions
                    .get(&session_id)
                    .is_some_and(|run| run.liveness == Liveness::Starting)
            })
        {
            self.finish(command, Err(EngineError::NotIdle(chat_id)));
            return;
        }
        self.flush_sessions_of(chat_id);
        let at = self.now();
        let mut pending = Pending::new(at, Some(command));
        pending.push(
            &self.seqs,
            Aggregate::Chat(chat_id),
            origin.actor(),
            p::ChatArchived {},
        );
        let mut stop = false;
        let mut closed = TurnClosed::default();
        if let Some(session_id) = session_id
            && let Some(run) = self.sessions.get(&session_id)
        {
            match run.liveness {
                Liveness::Live => {
                    stop = true;
                    let end = TurnClose {
                        turn: run.turn.as_ref().map(|turn| turn.idx),
                        reason: p::TurnEndReason::Interrupted,
                        usage: Usage::default(),
                        cost: p::TurnCost::Lost,
                        context: run.context,
                        duration_ms: 0,
                        void: VoidReason::SessionLost,
                        only_turn: None,
                        close_inputs: true,
                    };
                    closed = close_turn_into(
                        &mut pending,
                        &self.seqs,
                        session_id,
                        run,
                        &self.items,
                        end,
                    );
                    pending.push(
                        &self.seqs,
                        Aggregate::Session(session_id),
                        Actor::Engine,
                        p::SessionEnded {},
                    );
                }
                Liveness::Suspended | Liveness::Lost => {
                    pending.push(
                        &self.seqs,
                        Aggregate::Session(session_id),
                        Actor::Engine,
                        p::SessionEnded {},
                    );
                }
                Liveness::Ended | Liveness::Unstarted | Liveness::Starting => {}
            }
        }
        let applied = (
            command,
            AppliedReply::AcceptedAtFirstEvent(simmr_proto::Delivery::Applied),
        );
        match self.commit(pending, Some(applied)).await {
            Ok(Some(reply)) => {
                if let Some(chat) = self.chats.get_mut(&chat_id) {
                    chat.archived = true;
                }
                self.rules.remove_chat(chat_id);
                if let Some(session_id) = session_id
                    && let Some(run) = self.sessions.get_mut(&session_id)
                {
                    run.turn = None;
                    run.liveness = Liveness::Ended;
                    run.ended_by_engine = true;
                }
                if let Some(session_id) = session_id {
                    self.apply_closed(session_id, closed);
                }
                // After the close above, which remembers the items it voided: an archived
                // chat keeps none of them.
                self.closed.forget_chat(chat_id);
                self.finish(command, Ok(reply));
                if stop && let Some(session_id) = session_id {
                    self.send_call(session_id, ActorCall::Shutdown(Shutdown::Graceful));
                }
            }
            Ok(None) => {}
            Err(err) => self.finish(command, Err(err)),
        }
    }

    /// Publishes pending deltas of every session of a chat.
    fn flush_sessions_of(&mut self, chat: ChatId) {
        let sessions: Vec<SessionId> = self
            .sessions
            .iter()
            .filter(|(_, run)| run.chat == chat)
            .map(|(id, _)| *id)
            .collect();
        for session in sessions {
            self.flush_session(session);
        }
    }

    async fn interrupt(&mut self, interrupt: simmr_proto::Interrupt, origin: Origin) {
        let command = interrupt.command;
        let simmr_proto::Target::Chat(chat_id) = interrupt.target;
        let Some(chat) = self.chats.get(&chat_id) else {
            self.finish(command, Err(EngineError::UnknownChat(chat_id)));
            return;
        };
        if chat.archived {
            self.finish(command, Err(EngineError::ChatArchived(chat_id)));
            return;
        }
        let Some(session_id) = chat.session else {
            self.finish(
                command,
                Ok(Reply::Accepted {
                    pos: self.pos,
                    delivery: simmr_proto::Delivery::Applied,
                }),
            );
            return;
        };
        let (running, caps) = match self.sessions.get(&session_id) {
            Some(run) => (
                run.turn.is_some() || !run.sent.is_empty(),
                run.caps.interrupt,
            ),
            None => (false, false),
        };
        if !running {
            self.finish(
                command,
                Ok(Reply::Accepted {
                    pos: self.pos,
                    delivery: simmr_proto::Delivery::Applied,
                }),
            );
            return;
        }
        if !caps {
            self.finish(
                command,
                Err(EngineError::Unsupported("interrupting this agent")),
            );
            return;
        }
        self.flush_session(session_id);
        let at = self.now();
        let mut pending = Pending::new(at, Some(command));
        {
            let Some(run) = self.sessions.get_mut(&session_id) else {
                return;
            };
            let idx = ItemIdx::new(run.next_item);
            let turn = run.current_turn();
            pending.push(
                &self.seqs,
                Aggregate::Session(session_id),
                origin.actor(),
                p::ItemCompleted {
                    idx,
                    turn,
                    at,
                    content: ItemContent::Marker(Marker::Interrupted),
                },
            );
        }
        let applied = (
            command,
            AppliedReply::AcceptedAtFirstEvent(simmr_proto::Delivery::Applied),
        );
        match self.commit(pending, Some(applied)).await {
            Ok(Some(reply)) => {
                if let Some(run) = self.sessions.get_mut(&session_id) {
                    run.next_item += 1;
                }
                self.finish(command, Ok(reply));
                self.send_call(session_id, ActorCall::Interrupt);
            }
            Ok(None) => {}
            Err(err) => self.finish(command, Err(err)),
        }
    }

    /// Compacts the chat's session now, resuming it first when it is not live.
    ///
    /// Needs an idle chat: a running turn, a start or resume in progress, or inputs
    /// waiting for one are [`EngineError::NotIdle`]. The agent must support compaction
    /// ([`Capabilities::compact`]).
    async fn compact(&mut self, compact: simmr_proto::Compact) {
        let command = compact.command;
        let simmr_proto::Target::Chat(chat_id) = compact.target;
        let Some(chat) = self.chats.get(&chat_id) else {
            self.finish(command, Err(EngineError::UnknownChat(chat_id)));
            return;
        };
        if chat.archived {
            self.finish(command, Err(EngineError::ChatArchived(chat_id)));
            return;
        }
        let starting = chat.starting.is_some();
        let Some(session_id) = chat.session else {
            self.finish(command, Err(EngineError::NotIdle(chat_id)));
            return;
        };
        let Some(run) = self.sessions.get(&session_id) else {
            self.finish(command, Err(EngineError::NotIdle(chat_id)));
            return;
        };
        let (liveness, can_compact, native) = (run.liveness, run.caps.compact, run.native.clone());
        if starting
            || liveness == Liveness::Starting
            || run.turn.is_some()
            || run.compacting
            || !run.sent.is_empty()
            || !run.waiting.is_empty()
            || !run.held.is_empty()
        {
            self.finish(command, Err(EngineError::NotIdle(chat_id)));
            return;
        }
        if !can_compact {
            self.finish(
                command,
                Err(EngineError::Unsupported("compacting this agent")),
            );
            return;
        }
        match liveness {
            Liveness::Live => {
                // The compaction runs as a turn of the agent; it shows as busy from its
                // own turn events.
                self.finish(
                    command,
                    Ok(Reply::Accepted {
                        pos: self.pos,
                        delivery: simmr_proto::Delivery::Applied,
                    }),
                );
                if let Some(run) = self.sessions.get_mut(&session_id) {
                    run.compacting = true;
                }
                self.send_call(session_id, ActorCall::Compact);
            }
            Liveness::Suspended | Liveness::Lost => {
                let Some(native) = native else {
                    self.finish(
                        command,
                        Err(EngineError::Unsupported("resuming a session without an id")),
                    );
                    return;
                };
                self.resume_for_compact(session_id, chat_id, native, command)
                    .await;
            }
            Liveness::Unstarted | Liveness::Starting | Liveness::Ended => {
                self.finish(command, Err(EngineError::NotIdle(chat_id)));
            }
        }
    }

    /// Resumes `session_id` so a `Compact` command can run in it. The command is answered
    /// with the `session.resumed` commit.
    async fn resume_for_compact(
        &mut self,
        session_id: SessionId,
        chat: ChatId,
        native: NativeSessionId,
        command: CommandId,
    ) {
        if let Err(err) = lifecycle::prepare_chat_dir(&self.config.chat_dir(chat)) {
            self.finish(command, Err(EngineError::ChatDirectory(err)));
            return;
        }
        let config = match self.chats.get(&chat) {
            Some(chat) => chat.config.clone(),
            None => {
                self.finish(command, Err(EngineError::UnknownChat(chat)));
                return;
            }
        };
        let Some(setup) = self.setup_for(config.agent) else {
            self.finish(command, Err(EngineError::UnknownAgent(config.agent)));
            return;
        };
        let spec = self.spec(
            setup,
            chat,
            session_id,
            &config,
            NativeStart::Resume { id: native },
        );
        if let Some(run) = self.sessions.get_mut(&session_id) {
            run.liveness = Liveness::Starting;
            run.ended = false;
            run.compact = Some(command);
            run.start = Some(StartKind::Resume);
        }
        self.spawn_actor(session_id, spec);
    }

    async fn answer(&mut self, answer: AnswerItem, origin: Origin) {
        let command = answer.command;
        // The secret, if any, is dropped with this binding; it never reaches a log, an
        // event or a driver.
        let (recorded, secret) = answer.answer.into_record();
        drop(secret);
        let item_ref = answer.item;
        let Some(open) = self.items.get(&item_ref.id) else {
            let error = match self.closed.state(item_ref.id) {
                Some(state) => EngineError::Stale {
                    item: item_ref,
                    state,
                },
                None => EngineError::UnknownItem(item_ref),
            };
            self.finish(command, Err(error));
            return;
        };
        let (chat, session_id, kind, req) =
            (open.chat, open.session, open.kind.clone(), open.req.clone());
        let live = session_id
            .and_then(|session| self.sessions.get(&session))
            .is_some_and(|run| run.liveness == Liveness::Live);
        if !live {
            let at = self.now();
            let mut pending = Pending::new(at, None);
            pending.push(
                &self.seqs,
                Aggregate::NeedsYou(item_ref.id),
                Actor::Engine,
                p::NeedsYouVoided {
                    reason: VoidReason::SessionLost,
                },
            );
            match self.commit(pending, None).await {
                Ok(_) => {
                    self.items.remove(&item_ref.id);
                    self.closed.remember(chat, item_ref.id, StaleState::Voided);
                    self.finish(
                        command,
                        Err(EngineError::Stale {
                            item: item_ref,
                            state: StaleState::Voided,
                        }),
                    );
                }
                Err(err) => self.finish(command, Err(err)),
            }
            return;
        }
        let caps = session_id
            .and_then(|session| self.sessions.get(&session))
            .map_or_else(Capabilities::none, |run| run.caps.clone());
        if let Err(err) = crate::permission::check_answer(&kind, &recorded, &caps) {
            self.finish(command, Err(err));
            return;
        }
        let at = self.now();
        let mut pending = Pending::new(at, Some(command));
        pending.push(
            &self.seqs,
            Aggregate::NeedsYou(item_ref.id),
            origin.actor(),
            p::NeedsYouAnswered {
                by: origin.answerer(),
                answer: recorded.clone(),
            },
        );
        let answered_id = pending.events.last().map(|event| event.event_id);
        // A plan approved into another mode continues there: the chat box shows the mode
        // the answer chose, in the same commit as the answer, and the driver applies it to
        // the agent (which reports it back as a config change).
        let mut approved = None;
        if let simmr_proto::RecordedAnswer::Plan(decision) = &recorded
            && decision.approve
            && let Some(chat_row) = self.chats.get(&chat)
            && chat_row.config.mode != decision.then_mode
        {
            let config = SessionConfig {
                mode: decision.then_mode,
                ..chat_row.config.clone()
            };
            pending.push(
                &self.seqs,
                Aggregate::Chat(chat),
                origin.actor(),
                p::ChatConfigSet {
                    config: config.clone(),
                },
            );
            approved = Some(config);
        }
        let applied = (
            command,
            AppliedReply::AcceptedAtFirstEvent(simmr_proto::Delivery::Applied),
        );
        match self.commit(pending, Some(applied)).await {
            Ok(Some(reply)) => {
                self.items.remove(&item_ref.id);
                self.closed
                    .remember(chat, item_ref.id, StaleState::Answered);
                if let Some(config) = approved {
                    if let Some(chat_row) = self.chats.get_mut(&chat) {
                        chat_row.config = config.clone();
                    }
                    // A change waiting for the turn's end must not put the old mode back
                    // after the answer chose a new one.
                    if let Some(run) = session_id.and_then(|id| self.sessions.get_mut(&id))
                        && let Some(pending) = run.pending_config.as_mut()
                    {
                        pending.mode = config.mode;
                    }
                }
                if let (
                    Some(created_by),
                    simmr_proto::RecordedAnswer::Permission(
                        simmr_proto::PermissionDecision::AllowAlways { matcher },
                    ),
                ) = (answered_id, &recorded)
                {
                    self.rules.insert(crate::permission::PermissionRule {
                        created_by,
                        chat,
                        matcher: matcher.clone(),
                    });
                }
                self.finish(command, Ok(reply));
                if let (Some(session_id), Some(reply)) =
                    (session_id, crate::permission::agent_reply(&recorded))
                {
                    self.send_call(session_id, ActorCall::Respond { req, reply });
                }
            }
            Ok(None) => {}
            Err(err) => self.finish(command, Err(err)),
        }
    }

    // ---- driver events ----------------------------------------------------------------

    async fn driver_event(&mut self, session_id: SessionId, event: DriverEvent) {
        let Some(run) = self.sessions.get(&session_id) else {
            return;
        };
        if run.ended || run.ended_by_engine {
            return;
        }
        let chat = run.chat;
        let at = self.now();
        match event {
            DriverEvent::NativeSessionAssigned { native } => {
                if let Some(run) = self.sessions.get_mut(&session_id) {
                    run.native = Some(native);
                }
            }
            DriverEvent::TurnStarted { inputs } => {
                self.on_turn_started(session_id, inputs, at).await;
            }
            DriverEvent::InputFolded { input } => {
                self.on_input_folded(session_id, input, at).await;
            }
            DriverEvent::TextDelta { item, text, .. } => self.on_text(session_id, item, text, at),
            DriverEvent::ThinkingDelta {
                item,
                text,
                estimated_tokens,
                ..
            } => self.on_thinking(session_id, item, text, estimated_tokens, at),
            DriverEvent::ToolOutputDelta { item, text } => {
                self.on_tool_output(session_id, item, text);
            }
            DriverEvent::ItemCompleted { item, body, .. } => {
                self.on_item_completed(session_id, item, body, at).await;
            }
            DriverEvent::ToolCallStarted {
                item, tool, name, ..
            } => self.on_tool_started(session_id, item, tool, name, at),
            DriverEvent::ToolCallInput {
                item,
                title,
                subject,
                ..
            } => {
                self.on_tool_input(session_id, item, title, subject, at)
                    .await
            }
            DriverEvent::ToolCallProgress { .. } => {}
            DriverEvent::ToolCallFinished {
                item,
                outcome,
                output,
            } => {
                self.on_tool_finished(session_id, item, outcome, output, at)
                    .await
            }
            DriverEvent::PermissionRequested {
                req,
                item,
                tool,
                subject,
                reason,
                ..
            } => {
                self.on_permission(session_id, chat, req, item, tool, subject, reason, at)
                    .await;
            }
            DriverEvent::QuestionAsked {
                req,
                item,
                questions,
            } => {
                let kind = NeedsYouKind::Question { questions };
                self.on_request(session_id, chat, req, item, kind, at).await;
            }
            DriverEvent::PlanReady { req, item, plan } => {
                let kind = NeedsYouKind::Plan { plan };
                self.on_request(session_id, chat, req, item, kind, at).await;
            }
            DriverEvent::RequestCancelled { req } => {
                self.on_cancelled(session_id, req, at).await;
            }
            DriverEvent::PermissionAutoDenied { item, tool, reason } => {
                self.on_auto_denied(session_id, item, tool, reason, at)
                    .await
            }
            DriverEvent::ContextUpdated { context } => {
                if let Some(run) = self.sessions.get_mut(&session_id) {
                    run.context = Some(context);
                }
            }
            DriverEvent::LimitsObserved { limits } => {
                let reading = crate::convert::limits_of(&limits);
                let mut pending = Pending::new(at, None);
                pending.push(
                    &self.seqs,
                    Aggregate::Session(session_id),
                    Actor::Engine,
                    p::LimitsObserved { reading },
                );
                self.commit_event(session_id, pending).await;
            }
            DriverEvent::ConfigChanged {
                model,
                effort,
                mode,
            } => {
                self.on_config_changed(session_id, model, effort, mode, at)
                    .await
            }
            DriverEvent::Compacting => {}
            DriverEvent::Compacted { before, after, .. } => {
                self.on_compacted(session_id, before, after, at).await;
            }
            DriverEvent::TurnEnded {
                inputs,
                reason,
                usage,
                cost,
                duration_ms,
            } => {
                self.on_turn_ended(session_id, inputs, reason, usage, cost, duration_ms, at)
                    .await;
            }
            DriverEvent::Notice { kind, .. } => {
                tracing::debug!(kind = ?kind, "agent notice");
            }
            DriverEvent::Error(error) => self.on_agent_error(session_id, error, at).await,
            DriverEvent::SessionEnded { .. } => {
                self.lose_session(session_id, false).await;
            }
        }
    }

    async fn on_turn_started(
        &mut self,
        session_id: SessionId,
        inputs: Vec<InputId>,
        at: Timestamp,
    ) {
        if let Some(run) = self.sessions.get_mut(&session_id) {
            run.compacting = false;
        }
        self.flush_session(session_id);
        let mut pending = Pending::new(at, None);
        let mut taken = Vec::new();
        let closed;
        let turn;
        {
            let Some(run) = self.sessions.get(&session_id) else {
                return;
            };
            closed = if run.turn.is_some() {
                let end = TurnClose {
                    turn: run.turn.as_ref().map(|turn| turn.idx),
                    reason: p::TurnEndReason::Failed,
                    usage: Usage::default(),
                    cost: p::TurnCost::Lost,
                    context: run.context,
                    duration_ms: 0,
                    void: VoidReason::SessionLost,
                    only_turn: None,
                    close_inputs: true,
                };
                close_turn_into(&mut pending, &self.seqs, session_id, run, &self.items, end)
            } else {
                TurnClosed::default()
            };
            turn = TurnIdx::new(run.next_turn);
            pending.push(
                &self.seqs,
                Aggregate::Session(session_id),
                Actor::Engine,
                p::TurnStarted { turn },
            );
            for input in &inputs {
                let Some(record) = run.inputs.get(input) else {
                    tracing::debug!(input = %input, "a turn named an input this engine did not send");
                    continue;
                };
                if record.journaled {
                    continue;
                }
                pending.push(
                    &self.seqs,
                    Aggregate::Session(session_id),
                    record.origin.actor(),
                    p::ItemCompleted {
                        idx: record.idx,
                        turn,
                        at: record.at,
                        content: ItemContent::User {
                            message: record.message.clone(),
                            whisper: false,
                        },
                    },
                );
                taken.push((*input, record.idx));
            }
        }
        if self.commit_event(session_id, pending).await {
            if let Some(run) = self.sessions.get_mut(&session_id) {
                for (input, _) in &taken {
                    if let Some(record) = run.inputs.get_mut(input) {
                        record.journaled = true;
                    }
                }
                run.sent.retain(|id| !inputs.contains(id));
                run.next_turn = turn.get() + 1;
                run.turn = Some(Turn { idx: turn });
            }
            for (_, idx) in taken {
                self.remove_live_item(session_id, idx);
            }
            self.apply_closed(session_id, closed);
        }
    }

    async fn on_input_folded(&mut self, session_id: SessionId, input: InputId, at: Timestamp) {
        self.flush_session(session_id);
        let mut pending = Pending::new(at, None);
        let removed;
        {
            let Some(run) = self.sessions.get(&session_id) else {
                return;
            };
            let turn = run.current_turn();
            let Some(record) = run.inputs.get(&input) else {
                return;
            };
            if record.journaled {
                return;
            }
            pending.push(
                &self.seqs,
                Aggregate::Session(session_id),
                record.origin.actor(),
                p::ItemCompleted {
                    idx: record.idx,
                    turn,
                    at: record.at,
                    content: ItemContent::User {
                        message: record.message.clone(),
                        whisper: true,
                    },
                },
            );
            removed = record.idx;
        }
        if self.commit_event(session_id, pending).await {
            if let Some(run) = self.sessions.get_mut(&session_id) {
                if let Some(record) = run.inputs.get_mut(&input) {
                    record.journaled = true;
                }
                run.sent.retain(|id| *id != input);
            }
            self.remove_live_item(session_id, removed);
        }
    }

    fn on_text(&mut self, session_id: SessionId, key: ItemKey, text: String, at: Timestamp) {
        let session_ref = SessionRef::new(HostId::LOCAL, session_id);
        let pos = self.pos;
        let live_view = &self.live;
        let sink = &*self.sink;
        let Some(run) = self.sessions.get_mut(&session_id) else {
            return;
        };
        if let Some(item) = run.live.get_mut(&key) {
            item.text.push_str(&text);
            item.pending.push_str(&text);
            if item.last.elapsed() >= TEXT_DELTA_INTERVAL {
                let pending = std::mem::take(&mut item.pending);
                if let Some(seq) = live_view.append_text(session_ref, item.idx, &pending) {
                    sink.live(LiveDelta {
                        topic: transcript_topic(session_ref),
                        delta: TopicDelta::Transcript(TranscriptDelta::TextDelta {
                            item: item.idx,
                            text: pending,
                        }),
                        as_of: pos,
                        live_seq: seq,
                    });
                    item.last = Instant::now();
                }
            }
            return;
        }
        let idx = reserve(run);
        run.keys.insert(key.clone(), idx);
        let turn = run.current_turn();
        let item = TranscriptItem {
            idx,
            turn,
            at,
            state: simmr_proto::ItemState::Streaming,
            body: ItemBody::Assistant { text: text.clone() },
        };
        run.live.insert(
            key,
            LiveItem {
                idx,
                kind: LiveKind::Assistant,
                text,
                pending: String::new(),
                tokens: None,
                last: Instant::now(),
                appended: 0,
                journaled: false,
            },
        );
        let seq = live_view.upsert_item(session_ref, item.clone());
        sink.live(LiveDelta {
            topic: transcript_topic(session_ref),
            delta: TopicDelta::Transcript(TranscriptDelta::ItemAppended(item)),
            as_of: pos,
            live_seq: seq,
        });
    }

    fn on_thinking(
        &mut self,
        session_id: SessionId,
        key: ItemKey,
        text: Option<String>,
        estimated_tokens: Option<u32>,
        at: Timestamp,
    ) {
        let session_ref = SessionRef::new(HostId::LOCAL, session_id);
        let pos = self.pos;
        let live_view = &self.live;
        let sink = &*self.sink;
        let Some(run) = self.sessions.get_mut(&session_id) else {
            return;
        };
        if let Some(item) = run.live.get_mut(&key) {
            if let Some(tokens) = estimated_tokens {
                item.tokens = Some(tokens);
            }
            let Some(text) = text else {
                return;
            };
            item.text.push_str(&text);
            item.pending.push_str(&text);
            if item.last.elapsed() >= TEXT_DELTA_INTERVAL {
                let pending = std::mem::take(&mut item.pending);
                if let Some(seq) = live_view.append_text(session_ref, item.idx, &pending) {
                    sink.live(LiveDelta {
                        topic: transcript_topic(session_ref),
                        delta: TopicDelta::Transcript(TranscriptDelta::ThinkingDelta {
                            item: item.idx,
                            text: Some(pending),
                            estimated_tokens: item.tokens,
                        }),
                        as_of: pos,
                        live_seq: seq,
                    });
                    item.last = Instant::now();
                }
            }
            return;
        }
        let idx = reserve(run);
        run.keys.insert(key.clone(), idx);
        let turn = run.current_turn();
        let item = TranscriptItem {
            idx,
            turn,
            at,
            state: simmr_proto::ItemState::Streaming,
            body: ItemBody::Thinking { text: text.clone() },
        };
        run.live.insert(
            key,
            LiveItem {
                idx,
                kind: LiveKind::Thinking,
                text: text.unwrap_or_default(),
                pending: String::new(),
                tokens: estimated_tokens,
                last: Instant::now(),
                appended: 0,
                journaled: false,
            },
        );
        let seq = live_view.upsert_item(session_ref, item.clone());
        sink.live(LiveDelta {
            topic: transcript_topic(session_ref),
            delta: TopicDelta::Transcript(TranscriptDelta::ItemAppended(item)),
            as_of: pos,
            live_seq: seq,
        });
    }

    fn on_tool_output(&mut self, session_id: SessionId, key: ItemKey, text: String) {
        let limit = crate::TOOL_OUTPUT_INLINE;
        let Some(run) = self.sessions.get_mut(&session_id) else {
            return;
        };
        let Some(item) = run.live.get_mut(&key) else {
            return;
        };
        if item.kind != LiveKind::Tool {
            return;
        }
        let room = limit.saturating_sub(item.appended);
        if room == 0 {
            return;
        }
        let mut end = text.len().min(room);
        while end > 0 && !text.is_char_boundary(end) {
            end -= 1;
        }
        if end == 0 {
            return;
        }
        let piece = &text[..end];
        item.appended += end;
        item.text.push_str(piece);
        item.pending.push_str(piece);
        if item.last.elapsed() >= TEXT_DELTA_INTERVAL {
            self.flush_live(session_id, &key);
        }
    }

    async fn on_item_completed(
        &mut self,
        session_id: SessionId,
        key: ItemKey,
        body: BlockBody,
        at: Timestamp,
    ) {
        self.flush_live_key(session_id, &key);
        let mut pending = Pending::new(at, None);
        let idx_out;
        {
            let Some(run) = self.sessions.get_mut(&session_id) else {
                return;
            };
            let idx = index_of(run, &key);
            let turn = run.current_turn();
            pending.push(
                &self.seqs,
                Aggregate::Session(session_id),
                Actor::Agent {
                    session: session_id,
                },
                p::ItemCompleted {
                    idx,
                    turn,
                    at,
                    content: crate::convert::block_content(body),
                },
            );
            run.live.remove(&key);
            idx_out = idx;
        }
        if self.commit_event(session_id, pending).await {
            self.remove_live_item(session_id, idx_out);
        }
    }

    fn on_tool_started(
        &mut self,
        session_id: SessionId,
        key: ItemKey,
        tool: ToolKind,
        name: String,
        at: Timestamp,
    ) {
        let session_ref = SessionRef::new(HostId::LOCAL, session_id);
        let pos = self.pos;
        let live_view = &self.live;
        let sink = &*self.sink;
        let Some(run) = self.sessions.get_mut(&session_id) else {
            return;
        };
        let idx = index_of(run, &key);
        run.tools.insert(
            key.clone(),
            ToolState {
                idx,
                tool: tool.clone(),
                name: name.clone(),
                title: name.clone(),
                subject: None,
                journaled: false,
            },
        );
        let turn = run.current_turn();
        let item = TranscriptItem {
            idx,
            turn,
            at,
            state: simmr_proto::ItemState::Streaming,
            body: ItemBody::ToolCall(ToolCall {
                tool,
                name: name.clone(),
                title: name,
                subject: None,
                outcome: None,
                output: None,
            }),
        };
        run.live.insert(
            key,
            LiveItem {
                idx,
                kind: LiveKind::Tool,
                text: String::new(),
                pending: String::new(),
                tokens: None,
                last: Instant::now(),
                appended: 0,
                journaled: false,
            },
        );
        let seq = live_view.upsert_item(session_ref, item.clone());
        sink.live(LiveDelta {
            topic: transcript_topic(session_ref),
            delta: TopicDelta::Transcript(TranscriptDelta::ItemAppended(item)),
            as_of: pos,
            live_seq: seq,
        });
    }

    async fn on_tool_input(
        &mut self,
        session_id: SessionId,
        key: ItemKey,
        title: String,
        subject: Option<String>,
        at: Timestamp,
    ) {
        self.flush_live_key(session_id, &key);
        let mut pending = Pending::new(at, None);
        {
            let Some(run) = self.sessions.get_mut(&session_id) else {
                return;
            };
            let turn = run.current_turn();
            let Some(state) = run.tools.get_mut(&key) else {
                return;
            };
            state.title.clone_from(&title);
            state.subject.clone_from(&subject);
            let call = ToolCall {
                tool: state.tool.clone(),
                name: state.name.clone(),
                title,
                subject,
                outcome: None,
                output: None,
            };
            let idx = state.idx;
            if state.journaled {
                pending.push(
                    &self.seqs,
                    Aggregate::Session(session_id),
                    Actor::Agent {
                        session: session_id,
                    },
                    p::ItemUpdated {
                        idx,
                        content: ItemContent::ToolCall(call),
                    },
                );
            } else {
                state.journaled = true;
                if let Some(live) = run.live.get_mut(&key) {
                    live.journaled = true;
                }
                pending.push(
                    &self.seqs,
                    Aggregate::Session(session_id),
                    Actor::Agent {
                        session: session_id,
                    },
                    p::ItemCompleted {
                        idx,
                        turn,
                        at,
                        content: ItemContent::ToolCall(call),
                    },
                );
            }
        }
        self.commit_event(session_id, pending).await;
    }

    async fn on_tool_finished(
        &mut self,
        session_id: SessionId,
        key: ItemKey,
        outcome: simmr_proto::ToolOutcome,
        output: simmr_driver::ToolResult,
        at: Timestamp,
    ) {
        self.flush_live_key(session_id, &key);
        let mut pending = Pending::new(at, None);
        {
            let Some(run) = self.sessions.get_mut(&session_id) else {
                return;
            };
            let (idx, tool, name, title, subject, journaled) = match run.tools.get(&key) {
                Some(state) => (
                    state.idx,
                    state.tool.clone(),
                    state.name.clone(),
                    state.title.clone(),
                    state.subject.clone(),
                    state.journaled,
                ),
                None => (
                    index_of(run, &key),
                    ToolKind::Other(String::new()),
                    String::new(),
                    String::new(),
                    None,
                    false,
                ),
            };
            let turn = run.current_turn();
            if !journaled {
                if let Some(state) = run.tools.get_mut(&key) {
                    state.journaled = true;
                }
                pending.push(
                    &self.seqs,
                    Aggregate::Session(session_id),
                    Actor::Agent {
                        session: session_id,
                    },
                    p::ItemCompleted {
                        idx,
                        turn,
                        at,
                        content: ItemContent::ToolCall(ToolCall {
                            tool: tool.clone(),
                            name: name.clone(),
                            title: title.clone(),
                            subject: subject.clone(),
                            outcome: None,
                            output: None,
                        }),
                    },
                );
            }
            pending.push(
                &self.seqs,
                Aggregate::Session(session_id),
                Actor::Agent {
                    session: session_id,
                },
                p::ItemUpdated {
                    idx,
                    content: ItemContent::ToolCall(ToolCall {
                        tool,
                        name,
                        title,
                        subject,
                        outcome: Some(outcome),
                        output: Some(crate::convert::tool_output(&output)),
                    }),
                },
            );
        }
        if self.commit_event(session_id, pending).await {
            self.remove_live_item(session_id, {
                let idx = self
                    .sessions
                    .get(&session_id)
                    .and_then(|run| run.tools.get(&key))
                    .map(|state| state.idx);
                match idx {
                    Some(idx) => idx,
                    None => return,
                }
            });
        }
    }

    /// The tool call of `key`, journaled first if it is not yet.
    fn ensure_tool_journaled(
        &mut self,
        pending: &mut Pending,
        session_id: SessionId,
        key: &ItemKey,
        at: Timestamp,
    ) {
        let turn = self.current_turn_of(session_id);
        if let Some(run) = self.sessions.get_mut(&session_id)
            && let Some(state) = run.tools.get_mut(key)
            && !state.journaled
        {
            state.journaled = true;
            if let Some(live) = run.live.get_mut(key) {
                live.journaled = true;
            }
            pending.push(
                &self.seqs,
                Aggregate::Session(session_id),
                Actor::Agent {
                    session: session_id,
                },
                p::ItemCompleted {
                    idx: state.idx,
                    turn,
                    at,
                    content: ItemContent::ToolCall(ToolCall {
                        tool: state.tool.clone(),
                        name: state.name.clone(),
                        title: state.title.clone(),
                        subject: state.subject.clone(),
                        outcome: None,
                        output: None,
                    }),
                },
            );
        }
    }

    fn current_turn_of(&self, session_id: SessionId) -> TurnIdx {
        self.sessions
            .get(&session_id)
            .map_or(TurnIdx::new(0), SessionRun::current_turn)
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "one call per driver event, whose fields are the arguments"
    )]
    async fn on_permission(
        &mut self,
        session_id: SessionId,
        chat: ChatId,
        req: AgentRequestId,
        key: ItemKey,
        tool: ToolKind,
        subject: String,
        reason: Option<String>,
        at: Timestamp,
    ) {
        self.flush_session(session_id);
        let mut pending = Pending::new(at, None);
        self.ensure_tool_journaled(&mut pending, session_id, &key, at);
        let kind = NeedsYouKind::Permission {
            tool: tool.clone(),
            subject: subject.clone(),
            reason,
            host_name: self.config.host_name.clone(),
        };
        self.raise_item(&mut pending, session_id, chat, req, kind, at)
            .await;
    }

    async fn on_request(
        &mut self,
        session_id: SessionId,
        chat: ChatId,
        req: AgentRequestId,
        key: ItemKey,
        kind: NeedsYouKind,
        at: Timestamp,
    ) {
        self.flush_session(session_id);
        let mut pending = Pending::new(at, None);
        self.ensure_tool_journaled(&mut pending, session_id, &key, at);
        self.raise_item(&mut pending, session_id, chat, req, kind, at)
            .await;
    }

    /// Journals a needs-you item and remembers it, or answers it by a rule in the same
    /// commit.
    async fn raise_item(
        &mut self,
        pending: &mut Pending,
        session_id: SessionId,
        chat: ChatId,
        req: AgentRequestId,
        kind: NeedsYouKind,
        _at: Timestamp,
    ) {
        let mut respond = false;
        let mut answer = None;
        let mut opened = None;
        {
            let Some(run) = self.sessions.get_mut(&session_id) else {
                return;
            };
            let idx = ItemIdx::new(run.next_item);
            let turn = run.current_turn();
            let id = NeedsYouId::generate();
            let place = p::ItemPlace {
                session: SessionRef::new(HostId::LOCAL, session_id),
                turn,
                item: idx,
            };
            pending.push(
                &self.seqs,
                Aggregate::NeedsYou(id),
                Actor::Agent {
                    session: session_id,
                },
                p::NeedsYouRaised {
                    place: Some(place),
                    owner: NeedsYouOwner::Chat(chat),
                    asker: self.config.asker.clone(),
                    kind: kind.clone(),
                },
            );
            let rule = match &kind {
                NeedsYouKind::Permission { tool, subject, .. } => self
                    .rules
                    .find(chat, tool, subject)
                    .map(|rule| rule.created_by),
                NeedsYouKind::Question { .. } | NeedsYouKind::Plan { .. } => None,
            };
            match rule {
                Some(created_by) => {
                    pending.push(
                        &self.seqs,
                        Aggregate::NeedsYou(id),
                        Actor::Rule { created_by },
                        p::NeedsYouAnswered {
                            by: simmr_proto::Answerer::Rule,
                            answer: simmr_proto::RecordedAnswer::Permission(
                                simmr_proto::PermissionDecision::AllowOnce,
                            ),
                        },
                    );
                    respond = true;
                    answer = Some(req);
                }
                None => {
                    opened = Some((
                        id,
                        OpenItem {
                            chat,
                            session: Some(session_id),
                            req,
                            kind,
                            turn,
                        },
                    ));
                }
            }
        }
        let pending = pending.take();
        if self.commit_event(session_id, pending).await {
            if let Some((id, item)) = opened {
                if let Some(run) = self.sessions.get_mut(&session_id) {
                    run.next_item += 1;
                }
                self.items.insert(id, item);
            }
            if respond && let Some(req) = answer {
                self.send_call(
                    session_id,
                    ActorCall::Respond {
                        req,
                        reply: AgentReply::Allow,
                    },
                );
            }
        }
    }

    async fn on_cancelled(&mut self, session_id: SessionId, req: AgentRequestId, at: Timestamp) {
        let found = self
            .items
            .iter()
            .find(|(_, open)| open.req == req)
            .map(|(id, open)| (*id, open.session));
        let Some((id, session)) = found else {
            return;
        };
        let mut pending = Pending::new(at, None);
        pending.push(
            &self.seqs,
            Aggregate::NeedsYou(id),
            session.map_or(Actor::Engine, |session| Actor::Agent { session }),
            p::NeedsYouVoided {
                reason: VoidReason::Withdrawn,
            },
        );
        if self.commit_event(session_id, pending).await
            && let Some(open) = self.items.remove(&id)
        {
            self.closed.remember(open.chat, id, StaleState::Voided);
        }
    }

    async fn on_auto_denied(
        &mut self,
        session_id: SessionId,
        key: ItemKey,
        tool: String,
        reason: String,
        at: Timestamp,
    ) {
        let mut pending = Pending::new(at, None);
        {
            let Some(run) = self.sessions.get_mut(&session_id) else {
                return;
            };
            let (idx, journaled) = match run.tools.get(&key) {
                Some(state) => (state.idx, state.journaled),
                None => (index_of(run, &key), false),
            };
            let turn = run.current_turn();
            let call = ToolCall {
                tool: ToolKind::Other(tool),
                name: String::new(),
                title: String::new(),
                subject: None,
                outcome: Some(simmr_proto::ToolOutcome::Denied),
                output: Some(ToolOutput {
                    text: reason,
                    truncated: false,
                    full: None,
                }),
            };
            if journaled {
                pending.push(
                    &self.seqs,
                    Aggregate::Session(session_id),
                    Actor::Agent {
                        session: session_id,
                    },
                    p::ItemUpdated {
                        idx,
                        content: ItemContent::ToolCall(call),
                    },
                );
            } else {
                if let Some(state) = run.tools.get_mut(&key) {
                    state.journaled = true;
                }
                pending.push(
                    &self.seqs,
                    Aggregate::Session(session_id),
                    Actor::Agent {
                        session: session_id,
                    },
                    p::ItemCompleted {
                        idx,
                        turn,
                        at,
                        content: ItemContent::ToolCall(call),
                    },
                );
            }
        }
        self.commit_event(session_id, pending).await;
    }

    async fn on_config_changed(
        &mut self,
        session_id: SessionId,
        model: Option<ModelId>,
        effort: Option<Effort>,
        mode: Option<PermissionMode>,
        at: Timestamp,
    ) {
        let config = {
            let Some(run) = self.sessions.get(&session_id) else {
                return;
            };
            let mut config = run.config.clone();
            let mut changed = false;
            if let Some(model) = model
                && model != config.model
            {
                config.model = model;
                changed = true;
            }
            if let Some(effort) = effort
                && Some(effort) != config.effort
            {
                config.effort = Some(effort);
                changed = true;
            }
            if let Some(mode) = mode
                && mode != config.mode
            {
                config.mode = mode;
                changed = true;
            }
            if !changed {
                return;
            }
            config
        };
        let mut pending = Pending::new(at, None);
        pending.push(
            &self.seqs,
            Aggregate::Session(session_id),
            Actor::Agent {
                session: session_id,
            },
            p::SessionConfigChanged {
                config: config.clone(),
            },
        );
        if self.commit_event(session_id, pending).await
            && let Some(run) = self.sessions.get_mut(&session_id)
        {
            run.config = config;
        }
    }

    async fn on_compacted(
        &mut self,
        session_id: SessionId,
        before: u64,
        after: u64,
        at: Timestamp,
    ) {
        let mut pending = Pending::new(at, None);
        {
            let Some(run) = self.sessions.get_mut(&session_id) else {
                return;
            };
            run.compacting = false;
            let idx = reserve(run);
            let turn = run.current_turn();
            pending.push(
                &self.seqs,
                Aggregate::Session(session_id),
                Actor::Engine,
                p::SessionCompacted { before, after },
            );
            pending.push(
                &self.seqs,
                Aggregate::Session(session_id),
                Actor::Engine,
                p::ItemCompleted {
                    idx,
                    turn,
                    at,
                    content: ItemContent::Marker(Marker::Compacted { before, after }),
                },
            );
        }
        self.commit_event(session_id, pending).await;
    }

    async fn on_agent_error(&mut self, session_id: SessionId, error: AgentError, at: Timestamp) {
        let message = crate::convert::safe_error_message(&error);
        let signed_out = matches!(error, AgentError::NotSignedIn);
        tracing::debug!("the agent reported an error");
        self.flush_session(session_id);
        let mut pending = Pending::new(at, None);
        {
            let Some(run) = self.sessions.get_mut(&session_id) else {
                return;
            };
            let idx = reserve(run);
            let turn = run.current_turn();
            pending.push(
                &self.seqs,
                Aggregate::Session(session_id),
                Actor::Agent {
                    session: session_id,
                },
                p::ItemCompleted {
                    idx,
                    turn,
                    at,
                    content: ItemContent::Error { message },
                },
            );
        }
        self.commit_event(session_id, pending).await;
        if signed_out && let Some(record) = self.records.get_mut(&self.agent_of(session_id)) {
            record.entry.status = simmr_proto::AgentStatus::SignedOut;
            let entry = record.entry.clone();
            self.publish_agent(entry);
        }
    }

    fn agent_of(&self, session_id: SessionId) -> AgentKind {
        self.sessions
            .get(&session_id)
            .map_or(AgentKind::ClaudeCode, |run| run.agent)
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "one call per driver event, whose fields are the arguments"
    )]
    async fn on_turn_ended(
        &mut self,
        session_id: SessionId,
        inputs: Vec<InputId>,
        reason: TurnEnd,
        usage: Usage,
        cost: TurnCost,
        duration_ms: u64,
        at: Timestamp,
    ) {
        if let Some(run) = self.sessions.get_mut(&session_id) {
            run.compacting = false;
        }
        self.flush_session(session_id);
        let turn = self
            .sessions
            .get(&session_id)
            .and_then(|run| run.turn.as_ref().map(|turn| turn.idx));
        let Some(turn_idx) = turn else {
            tracing::debug!(session = %session_id, "a turn ended without one open");
            return;
        };
        let interrupted = matches!(reason, TurnEnd::Interrupted(_));
        let mut pending = Pending::new(at, None);
        let mut taken = Vec::new();
        let closed;
        {
            let Some(run) = self.sessions.get(&session_id) else {
                return;
            };
            for input in &inputs {
                if let Some(record) = run.inputs.get(input)
                    && !record.journaled
                {
                    pending.push(
                        &self.seqs,
                        Aggregate::Session(session_id),
                        record.origin.actor(),
                        p::ItemCompleted {
                            idx: record.idx,
                            turn: turn_idx,
                            at: record.at,
                            content: ItemContent::User {
                                message: record.message.clone(),
                                whisper: record.whisper,
                            },
                        },
                    );
                    taken.push((*input, record.idx));
                }
            }
            if interrupted {
                // Inputs held for the turn's end are journaled with it, not sent.
                for input in &run.held {
                    if let Some(record) = run.inputs.get(input)
                        && !record.journaled
                        && !taken.iter().any(|(id, _)| id == input)
                    {
                        pending.push(
                            &self.seqs,
                            Aggregate::Session(session_id),
                            record.origin.actor(),
                            p::ItemCompleted {
                                idx: record.idx,
                                turn: turn_idx,
                                at: record.at,
                                content: ItemContent::User {
                                    message: record.message.clone(),
                                    whisper: true,
                                },
                            },
                        );
                        taken.push((*input, record.idx));
                    }
                }
            }
            let end = TurnClose {
                turn: Some(turn_idx),
                reason: crate::convert::turn_end_reason(reason),
                usage,
                cost: turn_cost(cost, reason),
                context: run.context,
                duration_ms,
                void: VoidReason::Withdrawn,
                only_turn: Some(turn_idx),
                close_inputs: false,
            };
            closed = close_turn_into(&mut pending, &self.seqs, session_id, run, &self.items, end);
        }
        if self.commit_event(session_id, pending).await {
            if let Some(run) = self.sessions.get_mut(&session_id) {
                for (input, _) in &taken {
                    if let Some(record) = run.inputs.get_mut(input) {
                        record.journaled = true;
                    }
                }
                for (input, _) in &taken {
                    run.sent.retain(|id| id != input);
                }
                for input in &inputs {
                    run.sent.retain(|id| id != input);
                }
                run.turn = None;
                if interrupted {
                    // Journaled with the interrupted turn above: they are never sent.
                    run.held.clear();
                }
            }
            for (_, idx) in taken {
                self.remove_live_item(session_id, idx);
            }
            self.apply_closed(session_id, closed);
            self.apply_pending_config(session_id).await;
            self.release_held(session_id);
            if let Some(run) = self.sessions.get_mut(&session_id) {
                prune_session(run);
            }
        }
    }

    /// Sends the inputs held for a turn's end.
    fn release_held(&mut self, session_id: SessionId) {
        let held: Vec<(InputId, Vec<MessagePart>)> = {
            let Some(run) = self.sessions.get_mut(&session_id) else {
                return;
            };
            run.held
                .drain(..)
                .filter_map(|id| {
                    run.inputs
                        .get(&id)
                        .map(|record| (id, record.message.parts.clone()))
                })
                .collect()
        };
        for (id, parts) in held {
            self.send_call(session_id, ActorCall::Send(TurnInput { id, parts }));
        }
    }

    /// Ends a session that ended on its own (or whose actor went away): closes its turn,
    /// journals what was open and `session.lost`. Memory changes only once the commit
    /// returned; a failed commit retries through the dirty set.
    async fn lose_session(&mut self, session_id: SessionId, stop_actor: bool) {
        let Some(run) = self.sessions.get(&session_id) else {
            return;
        };
        if run.ended || run.ended_by_engine {
            return;
        }
        self.flush_session(session_id);
        let at = self.now();
        let mut pending = Pending::new(at, None);
        let closed;
        {
            let Some(run) = self.sessions.get(&session_id) else {
                return;
            };
            let end = TurnClose {
                turn: run.turn.as_ref().map(|turn| turn.idx),
                reason: p::TurnEndReason::Failed,
                usage: Usage::default(),
                cost: p::TurnCost::Lost,
                context: run.context,
                duration_ms: 0,
                void: VoidReason::SessionLost,
                only_turn: None,
                close_inputs: true,
            };
            closed = close_turn_into(&mut pending, &self.seqs, session_id, run, &self.items, end);
            pending.push(
                &self.seqs,
                Aggregate::Session(session_id),
                Actor::Engine,
                p::SessionLost {},
            );
        }
        match self.commit(pending, None).await {
            Ok(_) => {
                if let Some(run) = self.sessions.get_mut(&session_id) {
                    run.ended = true;
                    run.liveness = Liveness::Lost;
                    run.calls = None;
                    run.turn = None;
                }
                self.apply_closed(session_id, closed);
                if stop_actor {
                    self.send_call(session_id, ActorCall::Shutdown(Shutdown::Graceful));
                }
            }
            Err(_) => {
                self.dirty.insert(session_id);
            }
        }
    }

    async fn actor_gone(&mut self, session_id: SessionId) {
        self.lose_session(session_id, false).await;
    }

    async fn call_done(&mut self, session_id: SessionId, done: CallDone) {
        match done {
            CallDone::Send(result) => {
                if let Err(err) = result {
                    tracing::debug!(
                        driver_error = crate::driver_error_kind(&err),
                        "a send failed"
                    );
                }
            }
            CallDone::Respond { reply, result } => {
                if let Err(err) = result {
                    self.answer_failed(session_id, reply, err).await;
                }
            }
            CallDone::Interrupt(result) => {
                if let Err(err) = result {
                    tracing::debug!(
                        driver_error = crate::driver_error_kind(&err),
                        "an interrupt failed"
                    );
                }
            }
            CallDone::Configure { change, result } => {
                self.configure_done(session_id, change, result).await;
            }
            CallDone::Compact(result) => {
                if let Err(err) = result {
                    tracing::warn!(
                        driver_error = crate::driver_error_kind(&err),
                        "a compaction failed"
                    );
                    self.compaction_failed(session_id).await;
                }
            }
            CallDone::Shutdown(result) => {
                if let Err(err) = result {
                    tracing::debug!(
                        driver_error = crate::driver_error_kind(&err),
                        "a shutdown failed"
                    );
                }
            }
        }
    }

    async fn configure_done(
        &mut self,
        session_id: SessionId,
        change: SessionChange,
        result: Result<(), DriverError>,
    ) {
        match result {
            Ok(()) => {
                let target = {
                    let Some(run) = self.sessions.get_mut(&session_id) else {
                        return;
                    };
                    if let Some(front) = run.config_calls.front()
                        && *front == change
                    {
                        run.config_calls.pop_front();
                    }
                    if run.config_calls.is_empty() {
                        run.config_target.take()
                    } else {
                        None
                    }
                };
                if let Some(config) = target {
                    self.journal_config_applied(session_id, config).await;
                }
            }
            Err(err) => {
                tracing::debug!(
                    driver_error = crate::driver_error_kind(&err),
                    "the agent refused a configuration"
                );
                let refused = {
                    let Some(run) = self.sessions.get_mut(&session_id) else {
                        return;
                    };
                    run.config_calls.clear();
                    run.config_target.take();
                    run.config.clone()
                };
                self.journal_config_refused(session_id, refused).await;
            }
        }
    }

    async fn journal_config_applied(&mut self, session_id: SessionId, config: SessionConfig) {
        let at = self.now();
        let mut pending = Pending::new(at, None);
        {
            let Some(run) = self.sessions.get_mut(&session_id) else {
                return;
            };
            let idx = reserve(run);
            let turn = run.current_turn();
            pending.push(
                &self.seqs,
                Aggregate::Session(session_id),
                Actor::Engine,
                p::SessionConfigChanged {
                    config: config.clone(),
                },
            );
            pending.push(
                &self.seqs,
                Aggregate::Session(session_id),
                Actor::Engine,
                p::ItemCompleted {
                    idx,
                    turn,
                    at,
                    content: ItemContent::Marker(Marker::ConfigChanged(config.clone())),
                },
            );
        }
        if self.commit_event(session_id, pending).await
            && let Some(run) = self.sessions.get_mut(&session_id)
        {
            run.config = config;
        }
    }

    async fn journal_config_refused(&mut self, session_id: SessionId, config: SessionConfig) {
        let at = self.now();
        let mut pending = Pending::new(at, None);
        let chat = {
            let Some(run) = self.sessions.get_mut(&session_id) else {
                return;
            };
            let chat = run.chat;
            let idx = reserve(run);
            let turn = run.current_turn();
            pending.push(
                &self.seqs,
                Aggregate::Session(session_id),
                Actor::Engine,
                p::ItemCompleted {
                    idx,
                    turn,
                    at,
                    content: ItemContent::Error {
                        message: "The agent refused the new settings.".to_owned(),
                    },
                },
            );
            pending.push(
                &self.seqs,
                Aggregate::Chat(chat),
                Actor::Engine,
                p::ChatConfigSet { config },
            );
            chat
        };
        let _ = chat;
        self.commit_event(session_id, pending).await;
    }

    /// A response to the agent failed after its answer was journaled. The item is closed
    /// and stays closed (the store refuses a second close), so the failure is journaled as
    /// an error item, and a mode the answer set for the chat is taken back to the session's.
    /// A request the agent no longer knows is not a failure: it withdrew it, and the answer
    /// stands ([`requests`](crate::requests)).
    async fn answer_failed(&mut self, session_id: SessionId, reply: AgentReply, err: DriverError) {
        if matches!(err, DriverError::UnknownRequest(_)) {
            tracing::debug!(
                driver_error = crate::driver_error_kind(&err),
                "the agent no longer knows an answered request"
            );
            return;
        }
        tracing::warn!(
            driver_error = crate::driver_error_kind(&err),
            "the agent did not take an answer"
        );
        let at = self.now();
        let mut pending = Pending::new(at, None);
        let restore = {
            let Some(run) = self.sessions.get_mut(&session_id) else {
                return;
            };
            let chat_id = run.chat;
            let session_mode = run.config.mode;
            let idx = reserve(run);
            let turn = run.current_turn();
            pending.push(
                &self.seqs,
                Aggregate::Session(session_id),
                Actor::Engine,
                p::ItemCompleted {
                    idx,
                    turn,
                    at,
                    content: ItemContent::Error {
                        message: crate::convert::ANSWER_FAILED.to_owned(),
                    },
                },
            );
            match reply {
                AgentReply::Plan {
                    approve: true,
                    then_mode: Some(mode),
                    ..
                } => self.chats.get(&chat_id).and_then(|chat| {
                    (chat.config.mode == mode).then(|| {
                        let config = SessionConfig {
                            mode: session_mode,
                            ..chat.config.clone()
                        };
                        (chat_id, config)
                    })
                }),
                _ => None,
            }
        };
        if let Some((chat_id, config)) = &restore {
            pending.push(
                &self.seqs,
                Aggregate::Chat(*chat_id),
                Actor::Engine,
                p::ChatConfigSet {
                    config: config.clone(),
                },
            );
        }
        if self.commit_event(session_id, pending).await
            && let Some((chat_id, config)) = restore
            && let Some(chat) = self.chats.get_mut(&chat_id)
        {
            chat.config = config;
        }
    }

    /// A compaction call failed: the chat is free again and the failure is journaled as an
    /// error item, because the command's reply has already been sent.
    async fn compaction_failed(&mut self, session_id: SessionId) {
        let at = self.now();
        let mut pending = Pending::new(at, None);
        {
            let Some(run) = self.sessions.get_mut(&session_id) else {
                return;
            };
            run.compacting = false;
            let idx = reserve(run);
            let turn = run.current_turn();
            pending.push(
                &self.seqs,
                Aggregate::Session(session_id),
                Actor::Engine,
                p::ItemCompleted {
                    idx,
                    turn,
                    at,
                    content: ItemContent::Error {
                        message: crate::convert::COMPACT_FAILED.to_owned(),
                    },
                },
            );
        }
        self.commit_event(session_id, pending).await;
    }

    // ---- starts -----------------------------------------------------------------------

    async fn started(&mut self, session_id: SessionId, info: Result<SessionInfo, DriverError>) {
        let start = self
            .sessions
            .get_mut(&session_id)
            .and_then(|run| run.start.take());
        let Some(start) = start else {
            return;
        };
        if self.shutting_down {
            self.quiet_stop(session_id);
            return;
        }
        match info {
            Ok(info) => self.start_ok(session_id, start, info).await,
            Err(err) => self.start_failed(session_id, start, err).await,
        }
    }

    /// Stops a session the engine will not journal: nothing was written for it yet.
    fn quiet_stop(&mut self, session_id: SessionId) {
        if let Some(run) = self.sessions.get_mut(&session_id) {
            run.ended_by_engine = true;
            run.liveness = Liveness::Ended;
        }
        self.send_call(session_id, ActorCall::Shutdown(Shutdown::Graceful));
    }

    async fn start_ok(&mut self, session_id: SessionId, start: StartKind, info: SessionInfo) {
        let agent = self.agent_of(session_id);
        if let Some(record) = self.records.get(&agent) {
            let updated = crate::agents::after_start(record, &info);
            self.publish_agent(updated.entry.clone());
            self.records.insert(agent, updated);
        }
        let caps = info.caps.clone();
        let reported_native = info.native.clone();
        match start {
            StartKind::NewChat {
                command,
                message,
                origin,
                title,
            } => {
                let at = self.now();
                let (chat, config, native) = {
                    let Some(run) = self.sessions.get_mut(&session_id) else {
                        return;
                    };
                    run.liveness = Liveness::Live;
                    run.caps = caps;
                    if let Some(native) = reported_native {
                        run.native = Some(native);
                    }
                    (run.chat, run.config.clone(), run.native.clone())
                };
                let mut pending = Pending::new(at, Some(command));
                pending.push(
                    &self.seqs,
                    Aggregate::Chat(chat),
                    origin.actor(),
                    p::ChatCreated {
                        title: title.clone(),
                        host: HostId::LOCAL,
                        config: config.clone(),
                    },
                );
                pending.push(
                    &self.seqs,
                    Aggregate::Chat(chat),
                    origin.actor(),
                    p::MessageSent {
                        message: message.clone(),
                    },
                );
                pending.push(
                    &self.seqs,
                    Aggregate::Session(session_id),
                    Actor::Engine,
                    p::SessionStarted {
                        owner: p::SessionOwner::Chat(chat),
                        config: config.clone(),
                        native_id: native.as_ref().map(ToString::to_string),
                    },
                );
                pending.push(
                    &self.seqs,
                    Aggregate::Chat(chat),
                    Actor::Engine,
                    p::SessionAttached {
                        session: SessionRef::new(HostId::LOCAL, session_id),
                    },
                );
                let applied = (
                    command,
                    AppliedReply::CreatedAtFirstEvent(simmr_proto::AnyId::Chat(chat)),
                );
                match self.commit(pending, Some(applied)).await {
                    Ok(Some(reply)) => {
                        self.chats.insert(
                            chat,
                            Chat {
                                title,
                                config,
                                archived: false,
                                session: Some(session_id),
                                starting: None,
                            },
                        );
                        self.finish(command, Ok(reply));
                        self.deliver(session_id, message, origin);
                    }
                    Ok(None) => {}
                    Err(err) => {
                        self.finish(command, Err(err));
                        self.quiet_stop(session_id);
                    }
                }
            }
            StartKind::Resume => {
                let at = self.now();
                let (chat, old_native, waiting, compact) = {
                    let Some(run) = self.sessions.get_mut(&session_id) else {
                        return;
                    };
                    let old_native = run.native.clone();
                    run.liveness = Liveness::Live;
                    run.caps = caps;
                    if let Some(native) = reported_native {
                        run.native = Some(native);
                    }
                    if let Some(chat) = self.chats.get(&run.chat) {
                        run.config.clone_from(&chat.config);
                    }
                    (
                        run.chat,
                        old_native,
                        std::mem::take(&mut run.waiting),
                        run.compact.take(),
                    )
                };
                let resumed = self
                    .sessions
                    .get(&session_id)
                    .and_then(|run| run.native.clone())
                    .filter(|native| Some(native) != old_native.as_ref())
                    .map(|native| native.to_string());
                let mut waiting = waiting;
                let first = waiting.pop_front();
                if first.is_some()
                    && let Some(command) = compact
                {
                    // A message took the resume first: the compaction would run in its
                    // turn, so it is refused instead, and nothing is journaled for it.
                    self.finish(command, Err(EngineError::NotIdle(chat)));
                }
                let Some(first) = first else {
                    if let Some(command) = compact {
                        self.resume_compacted(session_id, command, resumed).await;
                    }
                    return;
                };
                let mut pending = Pending::new(at, Some(first.command));
                pending.push(
                    &self.seqs,
                    Aggregate::Chat(chat),
                    first.origin.actor(),
                    p::MessageSent {
                        message: first.message.clone(),
                    },
                );
                pending.push(
                    &self.seqs,
                    Aggregate::Session(session_id),
                    Actor::Engine,
                    p::SessionResumed { native_id: resumed },
                );
                let applied = (
                    first.command,
                    AppliedReply::AcceptedAtFirstEvent(simmr_proto::Delivery::Applied),
                );
                match self.commit(pending, Some(applied)).await {
                    Ok(Some(reply)) => {
                        self.finish(first.command, Ok(reply));
                        self.deliver(session_id, first.message, first.origin);
                        for next in waiting {
                            self.accept_send(
                                session_id,
                                chat,
                                next.message,
                                next.origin,
                                next.command,
                            )
                            .await;
                        }
                    }
                    Ok(None) => {}
                    Err(err) => self.fail_waiting(std::iter::once(first).chain(waiting), err),
                }
            }
            StartKind::Fresh {
                ended,
                failed_resume,
            } => {
                let at = self.now();
                let mut waiting = match self.sessions.get_mut(&session_id) {
                    Some(run) => std::mem::take(&mut run.waiting),
                    None => return,
                };
                let Some(first) = waiting.pop_front() else {
                    return;
                };
                let chat = match self.sessions.get(&session_id) {
                    Some(run) => run.chat,
                    None => return,
                };
                let mut pending = Pending::new(at, Some(first.command));
                pending.push(
                    &self.seqs,
                    Aggregate::Chat(chat),
                    first.origin.actor(),
                    p::MessageSent {
                        message: first.message.clone(),
                    },
                );
                if let Some(ended) = ended {
                    pending.push(
                        &self.seqs,
                        Aggregate::Session(ended),
                        Actor::Engine,
                        p::SessionEnded {},
                    );
                }
                let (config, native) = {
                    let Some(run) = self.sessions.get_mut(&session_id) else {
                        return;
                    };
                    run.liveness = Liveness::Live;
                    run.caps = caps;
                    if let Some(native) = reported_native {
                        run.native = Some(native);
                    }
                    (run.config.clone(), run.native.clone())
                };
                pending.push(
                    &self.seqs,
                    Aggregate::Session(session_id),
                    Actor::Engine,
                    p::SessionStarted {
                        owner: p::SessionOwner::Chat(chat),
                        config: config.clone(),
                        native_id: native.as_ref().map(ToString::to_string),
                    },
                );
                pending.push(
                    &self.seqs,
                    Aggregate::Chat(chat),
                    Actor::Engine,
                    p::SessionAttached {
                        session: SessionRef::new(HostId::LOCAL, session_id),
                    },
                );
                if failed_resume {
                    let idx = match self.sessions.get_mut(&session_id) {
                        Some(run) => reserve(run),
                        None => return,
                    };
                    let turn = self.current_turn_of(session_id);
                    pending.push(
                        &self.seqs,
                        Aggregate::Session(session_id),
                        Actor::Engine,
                        p::ItemCompleted {
                            idx,
                            turn,
                            at,
                            content: ItemContent::Error {
                                message: crate::convert::RESUME_FAILED.to_owned(),
                            },
                        },
                    );
                }
                let applied = (
                    first.command,
                    AppliedReply::AcceptedAtFirstEvent(simmr_proto::Delivery::Applied),
                );
                match self.commit(pending, Some(applied)).await {
                    Ok(Some(reply)) => {
                        if let Some(chat_row) = self.chats.get_mut(&chat) {
                            chat_row.session = Some(session_id);
                            chat_row.starting = None;
                        }
                        if let Some(ended) = ended
                            && let Some(mut old) = self.sessions.remove(&ended)
                        {
                            old.liveness = Liveness::Ended;
                        }
                        self.finish(first.command, Ok(reply));
                        self.deliver(session_id, first.message, first.origin);
                        for next in waiting {
                            self.accept_send(
                                session_id,
                                chat,
                                next.message,
                                next.origin,
                                next.command,
                            )
                            .await;
                        }
                    }
                    Ok(None) => {}
                    Err(err) => {
                        self.discard_start(session_id);
                        self.fail_waiting(std::iter::once(first).chain(waiting), err);
                    }
                }
            }
        }
    }

    /// Journals the resume that a `Compact` command waited for, then sends the compaction.
    async fn resume_compacted(
        &mut self,
        session_id: SessionId,
        command: CommandId,
        native_id: Option<String>,
    ) {
        let at = self.now();
        let mut pending = Pending::new(at, Some(command));
        pending.push(
            &self.seqs,
            Aggregate::Session(session_id),
            Actor::Engine,
            p::SessionResumed { native_id },
        );
        let applied = (
            command,
            AppliedReply::AcceptedAtFirstEvent(simmr_proto::Delivery::Applied),
        );
        match self.commit(pending, Some(applied)).await {
            Ok(Some(reply)) => {
                self.finish(command, Ok(reply));
                self.send_call(session_id, ActorCall::Compact);
            }
            Ok(None) => {}
            Err(err) => {
                if let Some(run) = self.sessions.get_mut(&session_id) {
                    run.liveness = Liveness::Lost;
                    run.ended_by_engine = true;
                }
                // The agent was started for a resume the journal could not record: it
                // must not keep running beside the next one.
                self.send_call(session_id, ActorCall::Shutdown(Shutdown::Graceful));
                self.finish(command, Err(err));
            }
        }
    }

    /// Answers every send in `waiting` with `error`: the first with the error itself, the
    /// others with copies of it.
    fn fail_waiting(&mut self, waiting: impl IntoIterator<Item = Waiting>, error: EngineError) {
        let waiting: Vec<Waiting> = waiting.into_iter().collect();
        let copies: Vec<EngineError> = waiting.iter().skip(1).map(|_| copy_error(&error)).collect();
        let mut waiting = waiting.into_iter();
        if let Some(first) = waiting.next() {
            self.finish(first.command, Err(error));
        }
        for (next, copy) in waiting.zip(copies) {
            self.finish(next.command, Err(copy));
        }
    }

    /// Drops a session that never started: its run and the chat's pending marker.
    fn discard_start(&mut self, session_id: SessionId) {
        if let Some(run) = self.sessions.remove(&session_id)
            && let Some(chat) = self.chats.get_mut(&run.chat)
            && chat.starting == Some(session_id)
        {
            chat.starting = None;
        }
    }

    async fn start_failed(&mut self, session_id: SessionId, start: StartKind, err: DriverError) {
        tracing::debug!(
            driver_error = crate::driver_error_kind(&err),
            "starting a session failed"
        );
        match start {
            StartKind::NewChat { command, .. } => {
                self.sessions.remove(&session_id);
                self.finish(
                    command,
                    Err(EngineError::Driver {
                        context: "starting the session",
                        source: err,
                    }),
                );
            }
            StartKind::Resume => {
                let waiting = match self.sessions.get_mut(&session_id) {
                    Some(run) => std::mem::take(&mut run.waiting),
                    None => return,
                };
                let compact = self
                    .sessions
                    .get_mut(&session_id)
                    .and_then(|run| run.compact.take());
                if let Some(command) = compact {
                    if waiting.is_empty() {
                        if let Some(run) = self.sessions.get_mut(&session_id) {
                            run.liveness = Liveness::Lost;
                        }
                        self.finish(
                            command,
                            Err(EngineError::Driver {
                                context: "resuming the session",
                                source: err,
                            }),
                        );
                        return;
                    }
                    let chat = self.sessions.get(&session_id).map(|run| run.chat);
                    self.finish(
                        command,
                        Err(chat.map_or(EngineError::Stopped, EngineError::NotIdle)),
                    );
                }
                if matches!(err, DriverError::Unavailable(_)) {
                    let error = EngineError::Driver {
                        context: "resuming the session",
                        source: err,
                    };
                    self.fail_waiting(waiting, error);
                    if let Some(run) = self.sessions.get_mut(&session_id) {
                        run.liveness = Liveness::Lost;
                    }
                    return;
                }
                let (chat, config) = match self.sessions.get(&session_id) {
                    Some(run) => (
                        run.chat,
                        self.chats
                            .get(&run.chat)
                            .map(|chat| chat.config.clone())
                            .unwrap_or_else(|| run.config.clone()),
                    ),
                    None => return,
                };
                if let Err(err) = lifecycle::prepare_chat_dir(&self.config.chat_dir(chat)) {
                    self.fail_waiting(waiting, EngineError::ChatDirectory(err));
                    return;
                }
                // `resume_for_send` found this setup before the resume started, and the
                // agents never change while the engine runs.
                let Some(setup) = self.setup_for(config.agent) else {
                    self.fail_waiting(waiting, EngineError::UnknownAgent(config.agent));
                    return;
                };
                let new_session = SessionId::generate();
                let native = NativeSessionId::new(Uuid::now_v7().to_string());
                let spec = self.spec(
                    setup,
                    chat,
                    new_session,
                    &config,
                    NativeStart::New { id: native.clone() },
                );
                let mut run = SessionRun::new(chat, config.agent, config);
                run.liveness = Liveness::Starting;
                run.native = Some(native);
                run.waiting = waiting;
                run.start = Some(StartKind::Fresh {
                    ended: Some(session_id),
                    failed_resume: true,
                });
                // The old session stays, as the chat's, until the fresh start is
                // journaled; a failed one leaves the chat as it was.
                if let Some(old) = self.sessions.get_mut(&session_id) {
                    old.liveness = Liveness::Lost;
                }
                self.sessions.insert(new_session, run);
                if let Some(chat) = self.chats.get_mut(&chat) {
                    chat.starting = Some(new_session);
                }
                self.spawn_actor(new_session, spec);
            }
            StartKind::Fresh { .. } => {
                let waiting = match self.sessions.get_mut(&session_id) {
                    Some(run) => std::mem::take(&mut run.waiting),
                    None => return,
                };
                self.discard_start(session_id);
                let error = EngineError::Driver {
                    context: "starting the session",
                    source: err,
                };
                self.fail_waiting(waiting, error);
            }
        }
    }

    // ---- live deltas ------------------------------------------------------------------

    fn flush_live_key(&mut self, session_id: SessionId, key: &ItemKey) {
        let pending = self
            .sessions
            .get(&session_id)
            .and_then(|run| run.live.get(key))
            .is_some_and(|item| !item.pending.is_empty());
        if pending {
            self.flush_live(session_id, key);
        }
    }

    // ---- shutdown ---------------------------------------------------------------------

    async fn shutdown(&mut self, done: oneshot::Sender<()>) {
        self.shutting_down = true;
        let pending: Vec<CommandId> = self.pending.keys().copied().collect();
        for command in pending {
            self.finish(command, Err(EngineError::ShuttingDown));
        }
        let running: Vec<SessionId> = self
            .sessions
            .iter()
            .filter(|(_, run)| run.turn.is_some())
            .map(|(id, _)| *id)
            .collect();
        for session_id in running {
            self.send_call(session_id, ActorCall::Interrupt);
        }
        let deadline = Instant::now() + self.config.shutdown_grace;
        while self.sessions.values().any(|run| run.turn.is_some()) {
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                break;
            }
            match tokio::time::timeout(left, self.inputs.recv()).await {
                Ok(Some(Input::Shutdown { done })) => {
                    let _ = done.send(());
                }
                Ok(Some(input)) => self.handle(input).await,
                Ok(None) | Err(_) => break,
            }
        }
        // Turns that did not end in time are journaled interrupted.
        let open: Vec<SessionId> = self
            .sessions
            .iter()
            .filter(|(_, run)| run.turn.is_some())
            .map(|(id, _)| *id)
            .collect();
        for session_id in open {
            self.flush_session(session_id);
            let at = self.now();
            let mut pending = Pending::new(at, None);
            let closed;
            {
                let Some(run) = self.sessions.get(&session_id) else {
                    continue;
                };
                // A tool call the journal left running is closed as stopped, so no item
                // stays "running" forever.
                let open_tools: Vec<(ItemIdx, ToolCall)> = run
                    .open_tools
                    .iter()
                    .map(|(idx, call)| (*idx, call.clone()))
                    .collect();
                for (idx, mut call) in open_tools {
                    call.outcome = Some(simmr_proto::ToolOutcome::StoppedDuringRun);
                    pending.push(
                        &self.seqs,
                        Aggregate::Session(session_id),
                        Actor::Engine,
                        p::ItemUpdated {
                            idx,
                            content: ItemContent::ToolCall(call),
                        },
                    );
                }
                let end = TurnClose {
                    turn: run.turn.as_ref().map(|turn| turn.idx),
                    reason: p::TurnEndReason::Interrupted,
                    usage: Usage::default(),
                    cost: p::TurnCost::Lost,
                    context: run.context,
                    duration_ms: 0,
                    void: VoidReason::SessionLost,
                    only_turn: None,
                    close_inputs: true,
                };
                closed =
                    close_turn_into(&mut pending, &self.seqs, session_id, run, &self.items, end);
            }
            if self.commit_event(session_id, pending).await {
                if let Some(run) = self.sessions.get_mut(&session_id) {
                    run.turn = None;
                }
                self.apply_closed(session_id, closed);
            }
        }
        // Suspend every live session in one commit, then stop it.
        let live: Vec<SessionId> = self
            .sessions
            .iter()
            .filter(|(_, run)| run.liveness == Liveness::Live)
            .map(|(id, _)| *id)
            .collect();
        if !live.is_empty() {
            let at = self.now();
            let mut pending = Pending::new(at, None);
            for session_id in &live {
                pending.push(
                    &self.seqs,
                    Aggregate::Session(*session_id),
                    Actor::Engine,
                    p::SessionSuspended {},
                );
            }
            if self.commit(pending, None).await.is_ok() {
                for session_id in &live {
                    if let Some(run) = self.sessions.get_mut(session_id) {
                        run.liveness = Liveness::Suspended;
                        run.ended_by_engine = true;
                    }
                    self.send_call(*session_id, ActorCall::Shutdown(Shutdown::Graceful));
                }
            }
        }
        // Wait for the sessions to stop, then stop whatever is left (a start still in
        // progress is dropped with its actor).
        let mut remaining = live.len();
        let deadline = Instant::now() + STOP_GRACE;
        while remaining > 0 {
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                break;
            }
            match tokio::time::timeout(left, self.inputs.recv()).await {
                Ok(Some(Input::CallDone {
                    done: CallDone::Shutdown(_),
                    ..
                })) => remaining -= 1,
                Ok(Some(Input::Shutdown { done })) => {
                    let _ = done.send(());
                }
                Ok(Some(input)) => self.handle(input).await,
                Ok(None) | Err(_) => break,
            }
        }
        self.actors.abort_all();
        while self.actors.join_next().await.is_some() {}
        // Commands queued behind the shutdown are refused.
        while let Ok(input) = self.inputs.try_recv() {
            match input {
                Input::Shutdown { done } => {
                    let _ = done.send(());
                }
                input => self.handle(input).await,
            }
        }
        let _ = done.send(());
    }
}

/// Drops what a finished turn no longer needs: journaled inputs, and the key and tool maps
/// of its items. Keeps inputs still waiting for a turn.
fn prune_session(session: &mut SessionRun) {
    session.inputs.retain(|_, record| !record.journaled);
    let known = &session.inputs;
    session.sent.retain(|id| known.contains_key(id));
    session.held.retain(|id| known.contains_key(id));
    session.keys.clear();
    session.tools.clear();
}

/// The next item index of a session.
fn reserve(session: &mut SessionRun) -> ItemIdx {
    let idx = ItemIdx::new(session.next_item);
    session.next_item += 1;
    idx
}

/// The index of `key`, reserving the next one when it is new.
fn index_of(session: &mut SessionRun, key: &ItemKey) -> ItemIdx {
    if let Some(idx) = session.keys.get(key) {
        return *idx;
    }
    let idx = reserve(session);
    session.keys.insert(key.clone(), idx);
    idx
}

/// The driver changes between what is in effect and what the chat asks for, in the order
/// the driver takes them: model, effort, mode.
fn config_changes(current: &SessionConfig, wanted: &SessionConfig) -> Vec<SessionChange> {
    let mut changes = Vec::new();
    if wanted.model != current.model {
        changes.push(SessionChange::Model(wanted.model.clone()));
    }
    if wanted.effort != current.effort
        && let Some(effort) = wanted.effort
    {
        changes.push(SessionChange::Effort(effort));
    }
    if wanted.mode != current.mode {
        changes.push(SessionChange::Mode(wanted.mode));
    }
    changes
}

/// A turn's cost as the journal records it: a failed turn the agent reported no cost for
/// lost its cost.
fn turn_cost(cost: TurnCost, reason: TurnEnd) -> p::TurnCost {
    if reason == TurnEnd::Failed && cost == TurnCost::None {
        return p::TurnCost::Lost;
    }
    crate::convert::cost_of(cost)
}

/// Closes a turn into `pending`: open live items, unjournaled user inputs the turn names,
/// open needs-you items, usage and the turn's end. Returns the live indices to remove
/// after the commit.
fn close_turn_into(
    pending: &mut Pending,
    seqs: &HashMap<Aggregate, AggSeq>,
    session_id: SessionId,
    run: &SessionRun,
    items: &HashMap<NeedsYouId, OpenItem>,
    end: TurnClose,
) -> TurnClosed {
    let at = pending.at;
    let turn = end.turn;
    let actor = Actor::Agent {
        session: session_id,
    };
    let mut closed = TurnClosed::default();
    let mut keys: Vec<(ItemIdx, ItemKey)> = run
        .live
        .iter()
        .map(|(key, item)| (item.idx, key.clone()))
        .collect();
    keys.sort_by_key(|(idx, _)| *idx);
    for (_, key) in keys {
        let Some(item) = run.live.get(&key) else {
            continue;
        };
        closed.live.push((session_id, key.clone(), item.idx));
        if item.journaled {
            continue;
        }
        let content = match item.kind {
            LiveKind::Assistant => ItemContent::Assistant {
                text: item.text.clone(),
            },
            LiveKind::Thinking => ItemContent::Thinking {
                text: (!item.text.is_empty()).then(|| item.text.clone()),
            },
            LiveKind::Tool => {
                let (tool, name, title, subject) = match run.tools.get(&key) {
                    Some(state) => (
                        state.tool.clone(),
                        state.name.clone(),
                        state.title.clone(),
                        state.subject.clone(),
                    ),
                    None => (
                        ToolKind::Other(String::new()),
                        String::new(),
                        String::new(),
                        None,
                    ),
                };
                ItemContent::ToolCall(ToolCall {
                    tool,
                    name,
                    title,
                    subject,
                    outcome: None,
                    output: None,
                })
            }
        };
        pending.push(
            seqs,
            Aggregate::Session(session_id),
            actor,
            p::ItemCompleted {
                idx: item.idx,
                turn: turn.unwrap_or_else(|| run.current_turn()),
                at,
                content,
            },
        );
    }
    let mut ids: Vec<NeedsYouId> = items
        .iter()
        .filter(|(_, open)| {
            open.session == Some(session_id) && end.only_turn.is_none_or(|turn| open.turn == turn)
        })
        .map(|(id, _)| *id)
        .collect();
    ids.sort();
    for id in ids {
        pending.push(
            seqs,
            Aggregate::NeedsYou(id),
            Actor::Engine,
            p::NeedsYouVoided { reason: end.void },
        );
        closed.items.push(id);
    }
    if end.close_inputs {
        let turn = turn.unwrap_or_else(|| run.current_turn());
        for id in run.sent.iter().chain(run.held.iter()) {
            let Some(record) = run.inputs.get(id) else {
                continue;
            };
            if record.journaled {
                continue;
            }
            pending.push(
                seqs,
                Aggregate::Session(session_id),
                record.origin.actor(),
                p::ItemCompleted {
                    idx: record.idx,
                    turn,
                    at: record.at,
                    content: ItemContent::User {
                        message: record.message.clone(),
                        whisper: record.whisper,
                    },
                },
            );
            closed.inputs.push(*id);
        }
    }
    if let Some(turn) = end.turn {
        pending.push(
            seqs,
            Aggregate::Session(session_id),
            Actor::Engine,
            p::UsageRecorded {
                turn,
                usage: end.usage,
                cost: end.cost,
                context: end.context,
            },
        );
        pending.push(
            seqs,
            Aggregate::Session(session_id),
            Actor::Engine,
            p::TurnEnded {
                turn,
                reason: end.reason,
                duration_ms: end.duration_ms,
            },
        );
    }
    closed
}

#[cfg(test)]
mod tests {
    use simmr_driver::Unavailable;
    use simmr_proto::{CommandId, Message, Request, SendMessage};

    use super::*;
    use crate::live::NullSink;

    fn parts() -> EngineParts {
        EngineParts {
            store: Store::open_in_memory().unwrap(),
            agents: Vec::new(),
            sink: Arc::new(NullSink),
            config: EngineConfig::new("laptop", "/nonexistent/chats"),
            hooks: Arc::new(NoHooks),
            clock: Arc::new(SystemClock),
        }
    }

    #[tokio::test]
    async fn the_loop_keeps_running_while_the_store_answers() {
        use std::sync::atomic::{AtomicBool, Ordering};

        STORE_DELAY_MS.store(200, Ordering::SeqCst);
        let setup = AgentSetup {
            driver: Arc::new(simmr_driver::FakeDriver::new(
                simmr_driver::FakeScript::default(),
            )),
            env: simmr_driver::HostEnv {
                binary: PathBuf::from("/usr/bin/fake-agent"),
                vars: simmr_driver::EnvVars::new(),
            },
            policy: simmr_driver::VersionPolicy {
                floor: simmr_driver::AgentVersion::new(0, 0, 0),
                highest_tested: simmr_driver::AgentVersion::new(0, 0, 0),
            },
        };
        let dir = tempfile::tempdir().unwrap();
        let (engine, handle) = Engine::new(EngineParts {
            agents: vec![setup],
            config: EngineConfig::new("laptop", dir.path().join("chats")),
            ..parts()
        });
        let task = tokio::spawn(engine.run());
        handle.ready().await.unwrap();

        // A heartbeat that only succeeds if the runtime runs it while the store
        // thread is busy: a loop that blocks the worker on the reply never lets it run.
        let ran = Arc::new(AtomicBool::new(false));
        let ticking = tokio::spawn({
            let ran = Arc::clone(&ran);
            async move {
                loop {
                    if STORE_BUSY.load(Ordering::SeqCst) {
                        ran.store(true, Ordering::SeqCst);
                    }
                    tokio::task::yield_now().await;
                }
            }
        });
        let start = ChatCommand::Start(simmr_proto::StartChat {
            command: CommandId::generate(),
            host: HostId::LOCAL,
            config: SessionConfig {
                agent: AgentKind::ClaudeCode,
                model: ModelId("m".to_owned()),
                effort: None,
                mode: PermissionMode::AskFirst,
            },
            message: Message::text("hi"),
        });
        handle.execute(start, Origin::Desktop).await.unwrap();
        ticking.abort();
        let _ = ticking.await;
        assert!(
            ran.load(Ordering::SeqCst),
            "another task ran while the commit waited"
        );
        handle.shutdown().await.unwrap();
        task.await.unwrap().unwrap();
    }

    #[test]
    fn a_copied_error_keeps_its_kind() {
        let errors = [
            EngineError::Driver {
                context: "starting the session",
                source: DriverError::Unavailable(Unavailable::NotInstalled),
            },
            EngineError::Driver {
                context: "starting the session",
                source: DriverError::StartFailed {
                    reason: "the agent exited",
                    stderr_tail: simmr_driver::AgentOutput::new("canary".to_owned()),
                },
            },
            EngineError::ModeRefused {
                mode: PermissionMode::FullAccess,
            },
        ];
        for error in &errors {
            let copy = copy_error(error);
            assert_eq!(error.code(), copy.code(), "{error}");
            let (EngineError::Driver { source: a, .. }, EngineError::Driver { source: b, .. }) =
                (error, &copy)
            else {
                continue;
            };
            assert_eq!(crate::driver_error_kind(a), crate::driver_error_kind(b));
            assert!(!format!("{b:?}").contains("canary"));
        }
    }

    #[test]
    fn a_finished_turn_prunes_what_it_journaled() {
        let config = SessionConfig {
            agent: AgentKind::ClaudeCode,
            model: ModelId("m".to_owned()),
            effort: None,
            mode: PermissionMode::AskFirst,
        };
        let mut run = SessionRun::new(ChatId::generate(), AgentKind::ClaudeCode, config);
        let origin = Origin::Desktop;
        let at = Timestamp::new(1);
        let input = |n: u128, journaled: bool| SentInput {
            idx: ItemIdx::new(u32::try_from(n).unwrap()),
            message: Message::text("hi"),
            whisper: false,
            journaled,
            origin,
            at,
        };
        let done = InputId::generate();
        let waiting = InputId::generate();
        run.inputs.insert(done, input(0, true));
        run.inputs.insert(waiting, input(1, false));
        run.sent.extend([done, waiting]);
        run.keys
            .insert(ItemKey::Tool("t".to_owned()), ItemIdx::new(0));
        run.tools.insert(
            ItemKey::Tool("t".to_owned()),
            ToolState {
                idx: ItemIdx::new(0),
                tool: ToolKind::Run,
                name: "Bash".to_owned(),
                title: "Bash".to_owned(),
                subject: None,
                journaled: true,
            },
        );

        prune_session(&mut run);

        assert_eq!(run.inputs.keys().copied().collect::<Vec<_>>(), [waiting]);
        assert_eq!(run.sent, [waiting]);
        assert!(run.keys.is_empty() && run.tools.is_empty());
    }

    #[test]
    fn the_handle_can_be_shared_between_tasks() {
        fn shared<T: Clone + Send + Sync + 'static>() {}
        shared::<EngineHandle>();
        fn sendable<T: Send + 'static>() {}
        sendable::<Engine>();
    }

    #[test]
    fn chat_directories_are_named_by_the_chat() {
        let config = EngineConfig::new("laptop", "/data/chats");
        let chat = ChatId::from_uuid(uuid::Uuid::from_u128(1));
        assert_eq!(
            config.chat_dir(chat),
            PathBuf::from(format!("/data/chats/{chat}"))
        );
        assert_eq!(config.asker, "Tofu");
    }

    #[tokio::test]
    async fn the_loop_answers_commands_until_it_shuts_down() {
        let (engine, handle) = Engine::new(parts());
        let task = tokio::spawn(engine.run());
        handle.ready().await.unwrap();

        let request = Request::SendMessage(SendMessage {
            command: CommandId::generate(),
            chat: ChatId::generate(),
            message: Message::text("hi"),
        });
        let command = ChatCommand::from_request(request).unwrap();
        let error = handle.execute(command, Origin::Desktop).await.unwrap_err();
        assert!(matches!(error, EngineError::UnknownChat(_)));

        handle.shutdown().await.unwrap();
        task.await.unwrap().unwrap();
        let after = handle
            .execute(
                ChatCommand::Archive(simmr_proto::ArchiveChat {
                    command: CommandId::generate(),
                    chat: ChatId::generate(),
                }),
                Origin::Desktop,
            )
            .await;
        assert!(matches!(after, Err(EngineError::Stopped)));
    }

    fn rename(n: u128) -> ChatCommand {
        ChatCommand::Rename(simmr_proto::RenameChat {
            command: CommandId::from_uuid(uuid::Uuid::from_u128(n)),
            chat: ChatId::from_uuid(uuid::Uuid::from_u128(n)),
            title: format!("title {n}"),
        })
    }

    fn queued_command(input: Input) -> CommandId {
        match input {
            Input::Command { command, .. } => command.command(),
            _ => panic!("not a command"),
        }
    }

    #[tokio::test]
    async fn commands_keep_the_order_they_were_submitted_in_not_the_order_they_are_awaited() {
        let (mut engine, handle) = Engine::new(parts());
        let first = handle.submit(rename(1), Origin::Desktop).unwrap();
        let second = handle.submit(rename(2), Origin::Desktop).unwrap();
        // Neither future was polled, and both commands are already queued, in order.
        assert_eq!(
            queued_command(engine.inputs.try_recv().unwrap()),
            rename(1).command()
        );
        assert_eq!(
            queued_command(engine.inputs.try_recv().unwrap()),
            rename(2).command()
        );
        drop((first, second));

        let (engine, handle) = Engine::new(parts());
        let task = tokio::spawn(engine.run());
        let first = handle.submit(rename(1), Origin::Desktop).unwrap();
        let second = handle.submit(rename(2), Origin::Desktop).unwrap();
        assert!(second.await.is_err());
        assert!(first.await.is_err());
        handle.shutdown().await.unwrap();
        task.await.unwrap().unwrap();
    }

    #[test]
    fn a_full_queue_refuses_a_command_instead_of_waiting() {
        let (_engine, handle) = Engine::new(parts());
        let mut pending = Vec::new();
        for n in 0..INPUT_CAPACITY {
            pending.push(handle.submit(rename(n as u128), Origin::Desktop).unwrap());
        }
        let refused = handle.submit(rename(9_999), Origin::Desktop);
        assert!(matches!(refused, Err(EngineError::Busy)));
    }

    #[tokio::test]
    async fn a_refresh_with_no_agents_is_answered() {
        let (engine, handle) = Engine::new(parts());
        let task = tokio::spawn(engine.run());
        handle.ready().await.unwrap();
        tokio::time::timeout(Duration::from_secs(5), handle.refresh_agents())
            .await
            .expect("the refresh is answered")
            .unwrap();
        handle.shutdown().await.unwrap();
        task.await.unwrap().unwrap();
    }

    #[test]
    fn a_chat_keeps_its_newest_closed_items_only() {
        let mut closed = ClosedItems::default();
        let chat = ChatId::generate();
        let items: Vec<NeedsYouId> = (0..CLOSED_ITEMS_PER_CHAT + 10)
            .map(|_| NeedsYouId::generate())
            .collect();
        for item in &items {
            closed.remember(chat, *item, StaleState::Answered);
        }
        assert_eq!(closed.len(), CLOSED_ITEMS_PER_CHAT);
        assert_eq!(closed.state(items[0]), None, "the oldest is forgotten");
        assert_eq!(closed.state(items[9]), None);
        assert_eq!(closed.state(items[10]), Some(StaleState::Answered));
        assert_eq!(
            closed.state(items[items.len() - 1]),
            Some(StaleState::Answered)
        );
    }

    #[test]
    fn all_chats_together_keep_a_bounded_number_of_closed_items() {
        let mut closed = ClosedItems::default();
        let mut first = None;
        let mut last = None;
        // Few items per chat, so only the bound across chats applies.
        for _ in 0..(CLOSED_ITEMS_TOTAL / 2 + 100) {
            let chat = ChatId::generate();
            for _ in 0..2 {
                let item = NeedsYouId::generate();
                closed.remember(chat, item, StaleState::Voided);
                first.get_or_insert(item);
                last = Some(item);
            }
        }
        assert_eq!(closed.len(), CLOSED_ITEMS_TOTAL);
        assert!(closed.order.len() <= CLOSED_ITEMS_TOTAL);
        assert!(closed.per_chat.len() <= CLOSED_ITEMS_TOTAL / 2);
        assert_eq!(
            closed.state(first.unwrap()),
            None,
            "the oldest is forgotten"
        );
        assert_eq!(closed.state(last.unwrap()), Some(StaleState::Voided));

        // Forgetting a chat forgets its items.
        let chat = ChatId::generate();
        let item = NeedsYouId::generate();
        closed.remember(chat, item, StaleState::Answered);
        closed.forget_chat(chat);
        assert_eq!(closed.state(item), None);
    }

    #[test]
    fn the_system_clock_is_after_2025() {
        assert!(SystemClock.now().get() > 1_735_689_600_000);
    }
}
