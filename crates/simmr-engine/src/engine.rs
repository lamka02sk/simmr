//! The engine task, its handle, and what it is built from.

use std::future::Future;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use simmr_driver::{Driver, EnvVars, HostEnv, McpServerSpec, ThinkingDisplay, VersionPolicy};
use simmr_proto::{ChatId, Reply, SessionId, Timestamp};
use simmr_store::Store;
use tokio::sync::mpsc::error::TrySendError;
use tokio::sync::{mpsc, oneshot, watch};

use crate::command::{ChatCommand, Origin};
use crate::error::EngineError;
use crate::live::{ChangeSink, LiveView, LiveWriter};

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
    /// Probe every agent again.
    RefreshAgents {
        done: oneshot::Sender<Result<(), EngineError>>,
    },
    /// Stop: interrupt, suspend, flush, return.
    Shutdown { done: oneshot::Sender<()> },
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
    agents: Vec<AgentSetup>,
    #[expect(dead_code, reason = "read by the loop once it is filled in")]
    sink: Arc<dyn ChangeSink>,
    config: EngineConfig,
    #[expect(dead_code, reason = "read by the loop once it is filled in")]
    hooks: Arc<dyn SpecHooks>,
    #[expect(dead_code, reason = "read by the loop once it is filled in")]
    clock: Arc<dyn Clock>,
    #[expect(dead_code, reason = "read by the loop once it is filled in")]
    live: LiveWriter,
    inputs: mpsc::Receiver<Input>,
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
            inputs: input_tx,
            live: view,
            ready: ready_rx,
        };
        let engine = Self {
            store: parts.store,
            agents: parts.agents,
            sink: parts.sink,
            config: parts.config,
            hooks: parts.hooks,
            clock: parts.clock,
            live,
            inputs,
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
    pub async fn run(mut self) -> Result<Store, EngineError> {
        // Recovery and probing go here; until they exist the engine has nothing to recover
        // and reports no agents.
        let _ = self.ready.send(true);
        while let Some(input) = self.inputs.recv().await {
            match input {
                Input::Command {
                    command,
                    origin,
                    reply,
                } => {
                    tracing::debug!(command = command.kind(), ?origin, "command not served yet");
                    let _ = reply.send(Err(EngineError::NotImplemented(command.kind())));
                }
                Input::RefreshAgents { done } => {
                    let _ = done.send(Err(EngineError::NotImplemented("probing agents")));
                }
                Input::Shutdown { done } => {
                    let _ = done.send(());
                    break;
                }
            }
        }
        Ok(self.store)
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

#[cfg(test)]
mod tests {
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
    async fn the_unfinished_loop_refuses_commands_and_shuts_down() {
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
        assert!(matches!(error, EngineError::NotImplemented("SendMessage")));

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

    #[test]
    fn the_system_clock_is_after_2025() {
        assert!(SystemClock.now().get() > 1_735_689_600_000);
    }
}
