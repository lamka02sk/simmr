//! The bridge between the daemon's topics and the GPUI entities the window renders.
//!
//! The [`Client`](simmr_client::Client) runs on a tokio runtime handed in from
//! outside. Each subscription gets a tokio task that reads it and forwards its
//! events into a bounded channel, and a GPUI task that awaits the channel and
//! applies each batch to an entity. GPUI code never awaits socket I/O, and the
//! client never touches GPUI state: the channel is the only thing they share.
//!
//! Commands go the other way through the same pattern: [`DaemonHandle`]
//! dispatches a request on the runtime and returns a receiver that a GPUI task
//! awaits, and [`DaemonModel`] keeps the typed outcome so the chat box can show
//! it and retry with the same command id.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use gpui_kit::prelude::*;
use gpui_kit::{App, Context, Entity, Subscription, Task, WeakEntity};
use simmr_client::{
    Client, ClientConfig, ConnectionState as ClientConnection, ReconnectPolicy, RequestError,
    SubscriptionEvent,
};
use simmr_proto::{
    AnyId, ArchiveChat, ChatId, ClientRole, CommandId, EndReason, HostId, Message, RenameChat,
    Reply, Request, SessionConfig, SessionRef, StartChat, Topic,
};
use tokio::sync::{mpsc, oneshot};

use crate::models::{ChatModel, SidebarModel, TopicModel, TranscriptModel};

/// How many topic events may wait for the UI before the reader waits.
///
/// The same as the client's subscription buffer: a stalled UI then lets the
/// subscription lag, and the client resubscribes with a fresh snapshot,
/// instead of the channel growing without bound.
pub const UI_EVENTS: usize = 64;

/// The longest wait between attempts to reach the daemon.
const RETRY_MAX_DELAY: Duration = Duration::from_secs(2);

/// What the window shows about its link to the daemon.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConnectionState {
    /// The daemon answers.
    Connected,
    /// The link dropped and the client is trying again.
    Reconnecting,
    /// There is no daemon, or the client gave up reconnecting.
    Unavailable,
}

impl ConnectionState {
    /// Maps the client's connection state to what the window shows.
    pub fn from_client(state: &ClientConnection) -> Self {
        match state {
            ClientConnection::Connected => Self::Connected,
            ClientConnection::Connecting | ClientConnection::Reconnecting { .. } => {
                Self::Reconnecting
            }
            ClientConnection::Disconnected { .. } => Self::Unavailable,
            _ => Self::Unavailable,
        }
    }

    /// The banner's main line, or `None` while connected.
    pub fn banner(self) -> Option<&'static str> {
        match self {
            Self::Connected => None,
            Self::Reconnecting => Some("reconnecting to the daemon…"),
            Self::Unavailable => Some("daemon is not running"),
        }
    }
}

/// How many command outcomes are kept, for retries and for the views.
///
/// The oldest are dropped first; a view that asks about a command older than
/// this gets `None`, which reads as "no outcome", the same as one never sent.
pub const OUTCOMES_KEPT: usize = 128;

/// What became of a command sent to the daemon.
///
/// Kept on the [`DaemonModel`] after the reply arrives, so the chat box can
/// show a failure and send the same request again with the same id.
#[derive(Debug)]
pub enum CommandOutcome {
    /// Sent; the daemon has not answered yet.
    Pending(CommandId),
    /// The daemon answered.
    Accepted {
        /// The command's id.
        command: CommandId,
        /// What it replied.
        reply: Reply,
    },
    /// It failed. Sending the same request again with the same id is safe.
    Failed {
        /// The command's id.
        command: CommandId,
        /// The kind of request that failed, for the message the window shows.
        kind: &'static str,
        /// Why it failed.
        error: RequestError,
    },
}

impl CommandOutcome {
    /// The id of the command this is about.
    pub fn command(&self) -> CommandId {
        match self {
            Self::Pending(command)
            | Self::Accepted { command, .. }
            | Self::Failed { command, .. } => *command,
        }
    }
}

/// The two tasks of one subscription: the tokio reader and the GPUI applier.
struct TopicTask {
    reader: tokio::task::JoinHandle<()>,
    /// Kept only to be cancelled on drop.
    _applier: Task<()>,
}

impl Drop for TopicTask {
    fn drop(&mut self) {
        // Dropping the applier cancels it, which closes the channel. The reader
        // would then stop at its next send, but a quiet topic has none, so it
        // is aborted here: that drops the subscription, which unsubscribes.
        self.reader.abort();
    }
}

/// Whether an ended subscription is opened again.
///
/// A topic the daemon closed (or ended because it lagged) is worth another
/// try; a missing or forbidden one is not until the route changes.
fn should_resubscribe(reason: EndReason) -> bool {
    matches!(reason, EndReason::Closed | EndReason::Lagging)
}

/// The wait before attempt `attempt` (from 1): 100 ms doubling up to 2 s.
fn retry_delay(attempt: u32) -> Duration {
    let shift = attempt.saturating_sub(1).min(5);
    Duration::from_millis(100 * (1 << shift)).min(RETRY_MAX_DELAY)
}

/// Waits for a command's reply, turning a closed channel into a failure.
///
/// The client task can end without answering, for example when the
/// connection is lost: the outcome must not stay pending forever.
async fn await_reply(
    reply: oneshot::Receiver<Result<Reply, RequestError>>,
) -> Result<Reply, RequestError> {
    reply.await.unwrap_or(Err(RequestError::Closed))
}

/// Reads a topic on the tokio runtime and forwards its events to the UI.
///
/// The send waits when the UI is behind, so a stalled window makes the
/// subscription lag rather than the channel grow. A subscription the daemon
/// closes is opened again after a backoff.
async fn read_topic(client: Arc<Client>, topic: Topic, events: mpsc::Sender<SubscriptionEvent>) {
    let mut attempt = 0;
    loop {
        let mut subscription = client.subscribe(topic.clone());
        let mut retry = false;
        while let Some(event) = subscription.next().await {
            retry = matches!(&event, SubscriptionEvent::Ended { reason } if should_resubscribe(*reason));
            if events.send(event).await.is_err() {
                tracing::debug!("the topic model is gone; ending the subscription");
                return;
            }
            if retry {
                break;
            }
        }
        if !retry {
            return;
        }
        attempt += 1;
        let delay = retry_delay(attempt);
        tracing::debug!(
            ?topic,
            ?delay,
            "the daemon closed the subscription; subscribing again"
        );
        tokio::time::sleep(delay).await;
    }
}

/// Connects to the daemon, retrying with a backoff until it answers.
///
/// The app may start before the daemon, so the first attempt is not the last.
/// The connected client is sent once; the task then ends.
async fn connect_with_retry(socket: PathBuf, clients: mpsc::UnboundedSender<Arc<Client>>) {
    let mut policy = ReconnectPolicy::default();
    policy.jitter = 0;
    policy.max = RETRY_MAX_DELAY;
    let mut attempt = 0;
    loop {
        match Client::connect(&socket, ClientConfig::new(ClientRole::Desktop)).await {
            Ok(client) => {
                if clients.send(Arc::new(client)).is_err() {
                    tracing::debug!("the window is gone; dropping the connection");
                }
                return;
            }
            Err(error) => {
                attempt += 1;
                let delay = policy.delay(attempt, 0);
                tracing::debug!(%error, ?delay, "the daemon is not there yet; retrying");
                tokio::time::sleep(delay).await;
            }
        }
    }
}

/// Applies a topic's events to its entity, one batch per wake.
///
/// Everything already queued is drained before notifying, so a burst of
/// deltas costs one notification and one render instead of one per delta.
fn spawn_applier<M: TopicModel>(
    cx: &mut App,
    mut events: mpsc::Receiver<SubscriptionEvent>,
    model: WeakEntity<M>,
) -> Task<()> {
    cx.spawn(async move |cx| {
        let mut batch = Vec::new();
        while let Some(first) = events.recv().await {
            batch.clear();
            batch.push(first);
            while let Ok(event) = events.try_recv() {
                batch.push(event);
            }
            let applied = model.update(cx, |model, cx| {
                for event in batch.drain(..) {
                    model.apply(event);
                }
                cx.notify();
            });
            if applied.is_err() {
                // The entity is gone; dropping the receiver stops the reader.
                return;
            }
        }
    })
}

/// Sends requests to the daemon on the tokio runtime and hands replies back.
///
/// The chat box will use it for its commands. Each [`dispatch`](Self::dispatch)
/// returns a receiver that a GPUI task awaits, so no GPUI code awaits the
/// socket.
#[derive(Clone)]
pub struct DaemonHandle {
    client: Arc<Client>,
    runtime: tokio::runtime::Handle,
}

impl DaemonHandle {
    /// A handle that runs requests for `client` on `runtime`.
    pub fn new(client: Arc<Client>, runtime: tokio::runtime::Handle) -> Self {
        Self { client, runtime }
    }

    /// Starts `request` on the tokio runtime; the receiver gets its reply.
    pub fn dispatch(&self, request: Request) -> oneshot::Receiver<Result<Reply, RequestError>> {
        let (reply, answer) = oneshot::channel();
        let client = Arc::clone(&self.client);
        self.runtime.spawn(async move {
            // The window may close while the request is out. The daemon still
            // applies it once, so the dropped reply is only logged.
            if reply.send(client.request(request).await).is_err() {
                tracing::debug!("the reply arrived after the window closed");
            }
        });
        answer
    }
}

/// Owns the daemon connection and one entity per live subscription topic.
///
/// The sidebar, the open chat and its transcript are entities this model keeps,
/// and its `selected` chat is the one place the open route lives. Dropping the
/// model drops its tasks, which unsubscribes from the daemon.
pub struct DaemonModel {
    socket: PathBuf,
    client: Option<Arc<Client>>,
    runtime: tokio::runtime::Handle,
    connection: ConnectionState,
    sidebar: Entity<SidebarModel>,
    chat: Option<Entity<ChatModel>>,
    transcript: Option<Entity<TranscriptModel>>,
    transcript_session: Option<SessionRef>,
    selected: Option<ChatId>,
    commands: Option<DaemonHandle>,
    outcomes: Vec<CommandOutcome>,
    /// Where each kept outcome sits in `outcomes`, by command id.
    outcome_index: std::collections::HashMap<CommandId, usize>,
    sidebar_task: Option<TopicTask>,
    chat_task: Option<TopicTask>,
    transcript_task: Option<TopicTask>,
    connection_task: Option<TopicTask>,
    connect_task: Option<TopicTask>,
    /// Kept so a change in a topic entity re-notifies the daemon model, which
    /// is the only entity the shell observes.
    _sidebar_observer: Subscription,
    chat_observer: Option<Subscription>,
    transcript_observer: Option<Subscription>,
}

impl DaemonModel {
    /// A model for the daemon at `socket`, connected when `client` is.
    ///
    /// Without a client it keeps trying to connect in the background, so a
    /// daemon started after the app is still found.
    pub fn new(
        runtime: tokio::runtime::Handle,
        client: Option<Arc<Client>>,
        socket: PathBuf,
        cx: &mut Context<Self>,
    ) -> Self {
        let connection = if client.is_some() {
            ConnectionState::Connected
        } else {
            ConnectionState::Unavailable
        };
        let sidebar = cx.new(|_| SidebarModel::default());
        let sidebar_observer = cx.observe(&sidebar, |_, _, cx| cx.notify());
        let mut model = Self {
            socket,
            client: None,
            runtime,
            connection,
            sidebar,
            chat: None,
            transcript: None,
            transcript_session: None,
            selected: None,
            commands: None,
            outcomes: Vec::new(),
            outcome_index: std::collections::HashMap::new(),
            sidebar_task: None,
            chat_task: None,
            transcript_task: None,
            connection_task: None,
            connect_task: None,
            _sidebar_observer: sidebar_observer,
            chat_observer: None,
            transcript_observer: None,
        };
        match client {
            Some(client) => model.connected(client, cx),
            None => model.connect(cx),
        }
        model
    }

    /// The daemon socket, shown when it is not running.
    pub fn socket(&self) -> &Path {
        &self.socket
    }

    /// What the window shows about the connection.
    pub fn connection(&self) -> ConnectionState {
        self.connection
    }

    /// The sidebar's chats.
    pub fn sidebar(&self) -> &Entity<SidebarModel> {
        &self.sidebar
    }

    /// The open chat, once one is selected.
    pub fn chat(&self) -> Option<&Entity<ChatModel>> {
        self.chat.as_ref()
    }

    /// The open session's transcript.
    pub fn transcript(&self) -> Option<&Entity<TranscriptModel>> {
        self.transcript.as_ref()
    }

    /// The chat the window has open, which is what the route shows.
    pub fn selected(&self) -> Option<ChatId> {
        self.selected
    }

    /// The commands sent to the daemon, once connected.
    pub fn commands(&self) -> Option<&DaemonHandle> {
        self.commands.as_ref()
    }

    /// The outcomes of the commands sent so far, oldest first.
    ///
    /// A retried command updates its entry instead of adding another; only
    /// the newest [`OUTCOMES_KEPT`] are kept.
    pub fn command_outcomes(&self) -> &[CommandOutcome] {
        &self.outcomes
    }

    /// The outcome of `command`, in constant time.
    pub fn command_outcome(&self, command: CommandId) -> Option<&CommandOutcome> {
        self.outcome_index
            .get(&command)
            .map(|&ix| &self.outcomes[ix])
    }

    /// The most recent command's outcome, for a view that shows or retries it.
    pub fn last_command(&self) -> Option<&CommandOutcome> {
        self.outcomes.last()
    }

    /// Opens `chat`: subscribes to its topic and drops the previous one.
    ///
    /// The transcript follows once the chat's view names its session.
    pub fn select_chat(&mut self, chat: ChatId, cx: &mut Context<Self>) {
        if self.selected == Some(chat) {
            return;
        }
        self.selected = Some(chat);
        self.drop_chat();
        let entity = cx.new(|_| ChatModel::new(chat));
        self.chat_observer = Some(cx.observe(&entity, |daemon, chat, cx| {
            daemon.sync_transcript(chat, cx);
            cx.notify();
        }));
        self.chat = Some(entity);
        self.subscribe_chat(cx);
        cx.notify();
    }

    /// Closes the open chat and its subscriptions, back to the new-chat view.
    pub fn deselect(&mut self, cx: &mut Context<Self>) {
        if self.selected.is_none() && self.chat.is_none() {
            return;
        }
        self.selected = None;
        self.drop_chat();
        cx.notify();
    }

    /// Starts a chat with its first message and opens it when the daemon answers.
    ///
    /// `command` is the caller's idempotency key: a retry after a failure sends
    /// the same request with the same id. The outcome is kept in
    /// [`DaemonModel::last_command`].
    pub fn start_chat(
        &mut self,
        command: CommandId,
        config: SessionConfig,
        message: Message,
        cx: &mut Context<Self>,
    ) {
        self.send(
            command,
            Request::StartChat(StartChat {
                command,
                host: HostId::LOCAL,
                config,
                message,
            }),
            cx,
            |daemon, reply, cx| {
                if let Reply::Created {
                    id: AnyId::Chat(chat),
                    ..
                } = reply
                {
                    daemon.select_chat(*chat, cx);
                }
            },
        );
    }

    /// Gives a chat a new title.
    pub fn rename_chat(
        &mut self,
        command: CommandId,
        chat: ChatId,
        title: impl Into<String>,
        cx: &mut Context<Self>,
    ) {
        self.send(
            command,
            Request::RenameChat(RenameChat {
                command,
                chat,
                title: title.into(),
            }),
            cx,
            |_, _, _| {},
        );
    }

    /// Archives a chat, closing it when it is the open one.
    pub fn archive_chat(&mut self, command: CommandId, chat: ChatId, cx: &mut Context<Self>) {
        self.send(
            command,
            Request::ArchiveChat(ArchiveChat { command, chat }),
            cx,
            move |daemon, _, cx| {
                if daemon.selected == Some(chat) {
                    daemon.deselect(cx);
                }
            },
        );
    }

    /// Sends `request` on the runtime and records its outcome.
    ///
    /// `on_reply` runs on an accepted reply, before the outcome is recorded.
    pub(crate) fn send(
        &mut self,
        command: CommandId,
        request: Request,
        cx: &mut Context<Self>,
        on_reply: impl FnOnce(&mut Self, &Reply, &mut Context<Self>) + 'static,
    ) {
        let Some(commands) = self.commands.clone() else {
            return;
        };
        let kind = request.kind();
        let reply = commands.dispatch(request);
        self.record(CommandOutcome::Pending(command));
        cx.notify();
        cx.spawn(async move |daemon, cx| {
            let result = await_reply(reply).await;
            if let Err(error) = daemon.update(cx, |daemon, cx| {
                daemon.finish_command(command, kind, result, cx, on_reply);
            }) {
                tracing::debug!(%error, "the window closed before the reply arrived");
            }
        })
        .detach();
    }

    /// Records the connection state the window shows; called by the bridge task.
    pub(crate) fn set_connection(&mut self, connection: ConnectionState, cx: &mut Context<Self>) {
        if self.connection == connection {
            return;
        }
        self.connection = connection;
        cx.notify();
    }

    /// Records a command's reply and runs the caller's follow-up.
    fn finish_command(
        &mut self,
        command: CommandId,
        kind: &'static str,
        result: Result<Reply, RequestError>,
        cx: &mut Context<Self>,
        on_reply: impl FnOnce(&mut Self, &Reply, &mut Context<Self>),
    ) {
        match result {
            Ok(reply) => {
                on_reply(self, &reply, cx);
                self.record(CommandOutcome::Accepted { command, reply });
            }
            Err(error) => {
                tracing::warn!(%error, "a command failed");
                self.record(CommandOutcome::Failed {
                    command,
                    kind,
                    error,
                });
            }
        }
        cx.notify();
    }

    /// Adds an outcome, replacing the entry of a command sent again.
    ///
    /// The index keeps a lookup by id constant time, and the oldest outcomes
    /// are dropped past [`OUTCOMES_KEPT`] so the list cannot grow forever.
    fn record(&mut self, outcome: CommandOutcome) {
        let command = outcome.command();
        if let Some(&ix) = self.outcome_index.get(&command) {
            self.outcomes[ix] = outcome;
            return;
        }
        if self.outcomes.len() >= OUTCOMES_KEPT {
            let excess = self.outcomes.len() - OUTCOMES_KEPT + 1;
            self.outcomes.drain(..excess);
            self.outcome_index.clear();
            for (ix, kept) in self.outcomes.iter().enumerate() {
                self.outcome_index.insert(kept.command(), ix);
            }
        }
        self.outcome_index.insert(command, self.outcomes.len());
        self.outcomes.push(outcome);
    }

    /// Drops the chat, its transcript and their tasks.
    ///
    /// The tasks go first: the appliers hold only weak handles, but the tasks
    /// are what keep the subscriptions open, so clearing them unsubscribes.
    fn drop_chat(&mut self) {
        self.chat_observer = None;
        self.transcript_observer = None;
        self.chat_task = None;
        self.transcript_task = None;
        self.chat = None;
        self.transcript = None;
        self.transcript_session = None;
    }

    /// Starts the open chat's subscription, if there is a client.
    fn subscribe_chat(&mut self, cx: &mut Context<Self>) {
        let (Some(client), Some(chat), Some(entity)) = (&self.client, self.selected, &self.chat)
        else {
            return;
        };
        if self.chat_task.is_some() {
            return;
        }
        let task = self.subscribe(client, Topic::Chat(chat), entity.clone(), cx);
        self.chat_task = Some(task);
    }

    /// Follows the session named by `chat`, replacing the transcript topic when it changes.
    fn sync_transcript(&mut self, chat: Entity<ChatModel>, cx: &mut Context<Self>) {
        let session = chat.read(cx).session();
        if session == self.transcript_session {
            return;
        }
        self.transcript_task = None;
        self.transcript_observer = None;
        self.transcript = None;
        self.transcript_session = session;
        if let Some(session) = session {
            let entity = cx.new(|_| TranscriptModel::default());
            self.transcript_observer = Some(cx.observe(&entity, |_, _, cx| cx.notify()));
            if let Some(client) = &self.client {
                let task = self.subscribe(
                    client,
                    Topic::Transcript {
                        session,
                        tail: crate::models::TRANSCRIPT_TAIL,
                    },
                    entity.clone(),
                    cx,
                );
                self.transcript_task = Some(task);
            }
            self.transcript = Some(entity);
        }
        cx.notify();
    }

    /// Subscribes to `topic` and feeds its events into `model`.
    fn subscribe<M: TopicModel>(
        &self,
        client: &Arc<Client>,
        topic: Topic,
        model: Entity<M>,
        cx: &mut Context<Self>,
    ) -> TopicTask {
        let (events, receiver) = mpsc::channel(UI_EVENTS);
        let reader = self
            .runtime
            .spawn(read_topic(Arc::clone(client), topic, events));
        let applier = spawn_applier(cx, receiver, model.downgrade());
        TopicTask {
            reader,
            _applier: applier,
        }
    }

    /// Starts the sidebar's subscription.
    fn subscribe_sidebar(&mut self, cx: &mut Context<Self>) {
        let Some(client) = &self.client else {
            return;
        };
        let sidebar = self.sidebar.clone();
        self.sidebar_task = Some(self.subscribe(client, Topic::Sidebar, sidebar, cx));
    }

    /// Forwards the connection state from the client to the window.
    fn watch_connection(&mut self, cx: &mut Context<Self>) {
        let Some(client) = &self.client else {
            return;
        };
        let mut state = client.state();
        let (states, mut receiver) = mpsc::unbounded_channel();
        let reader = self.runtime.spawn(async move {
            loop {
                let current = state.borrow_and_update().clone();
                if states.send(current).is_err() {
                    return;
                }
                if state.changed().await.is_err() {
                    return;
                }
            }
        });
        let applier = cx.spawn(async move |daemon, cx| {
            while let Some(state) = receiver.recv().await {
                let connection = ConnectionState::from_client(&state);
                let gave_up = connection == ConnectionState::Unavailable;
                if daemon
                    .update(cx, |daemon, cx| daemon.set_connection(connection, cx))
                    .is_err()
                {
                    return;
                }
                if gave_up {
                    // The client stopped: look for the daemon again from
                    // scratch, in case it comes back.
                    if daemon
                        .update(cx, |daemon, cx| daemon.reconnect(cx))
                        .is_err()
                    {
                        return;
                    }
                    return;
                }
            }
        });
        self.connection_task = Some(TopicTask {
            reader,
            _applier: applier,
        });
    }

    /// Forgets a dead client and starts looking for the daemon again.
    fn reconnect(&mut self, cx: &mut Context<Self>) {
        self.client = None;
        self.commands = None;
        self.connect_task = None;
        self.connect(cx);
    }

    /// Starts the connect task, which retries until the daemon answers.
    fn connect(&mut self, cx: &mut Context<Self>) {
        let (clients, mut receiver) = mpsc::unbounded_channel();
        let reader = self
            .runtime
            .spawn(connect_with_retry(self.socket.clone(), clients));
        let applier = cx.spawn(async move |daemon, cx| {
            if let Some(client) = receiver.recv().await
                && let Err(error) = daemon.update(cx, |daemon, cx| daemon.connected(client, cx))
            {
                tracing::debug!(%error, "the window closed before the daemon connected");
            }
        });
        self.connect_task = Some(TopicTask {
            reader,
            _applier: applier,
        });
    }

    /// Installs a connected client and starts its subscriptions.
    fn connected(&mut self, client: Arc<Client>, cx: &mut Context<Self>) {
        if self.client.is_some() {
            return;
        }
        self.commands = Some(DaemonHandle::new(Arc::clone(&client), self.runtime.clone()));
        self.client = Some(client);
        self.set_connection(ConnectionState::Connected, cx);
        self.subscribe_sidebar(cx);
        self.watch_connection(cx);
        if self.chat.is_some() {
            // The old topics died with the old connection; start them again.
            self.transcript_task = None;
            self.transcript = None;
            self.transcript_session = None;
            self.subscribe_chat(cx);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::rc::Rc;
    use std::time::Duration;

    use gpui_kit::TestAppContext;
    use simmr_client::DisconnectReason;
    use simmr_proto::{
        ChatDelta, JournalPos, SidebarDelta, SidebarView, TopicDelta, TopicSnapshot, TranscriptView,
    };

    use super::*;
    use crate::testing::{self, RecordingRouter, TestDaemon};

    /// One sidebar delta as the client would deliver it.
    fn sidebar_event(seq: u64, delta: SidebarDelta) -> SubscriptionEvent {
        SubscriptionEvent::Delta {
            seq,
            as_of: JournalPos::new(i64::try_from(seq).unwrap()),
            body: TopicDelta::Sidebar(delta),
        }
    }

    /// Serves `chat`'s view and the transcript of the session it names.
    fn serve_chat(daemon: &TestDaemon, chat: ChatId, session: SessionRef) {
        daemon
            .source
            .set_view(
                Topic::Chat(chat),
                TopicSnapshot::Chat(testing::chat_view(chat, Some(session))),
            )
            .unwrap();
        daemon
            .source
            .set_view(
                Topic::Transcript {
                    session,
                    tail: crate::models::TRANSCRIPT_TAIL,
                },
                TopicSnapshot::Transcript(TranscriptView {
                    session,
                    items: Vec::new(),
                    more_before: false,
                }),
            )
            .unwrap();
    }

    #[gpui_kit::test]
    fn sidebar_events_reach_the_model(cx: &mut TestAppContext) {
        let runtime = testing::runtime();
        let daemon = TestDaemon::start(&runtime);
        let client = daemon.connect(&runtime);
        let model = cx.update(|cx| {
            cx.new(|cx| {
                DaemonModel::new(
                    runtime.handle().clone(),
                    Some(client),
                    daemon.socket().to_path_buf(),
                    cx,
                )
            })
        });
        testing::settle(&runtime, cx, |cx| {
            cx.update(|cx| model.read(cx).sidebar().read(cx).is_loaded())
        });

        let row = testing::chat_row(ChatId::generate(), "a chat", 1);
        daemon
            .source
            .publish(
                Topic::Sidebar,
                TopicDelta::Sidebar(SidebarDelta::ChatUpserted(row.clone())),
            )
            .unwrap();
        testing::settle(&runtime, cx, |cx| {
            cx.update(|cx| model.read(cx).sidebar().read(cx).chats().len() == 1)
        });
        cx.update(|cx| assert_eq!(model.read(cx).sidebar().read(cx).chats()[0], row));
    }

    #[gpui_kit::test]
    fn topics_are_unsubscribed_when_they_are_dropped(cx: &mut TestAppContext) {
        let runtime = testing::runtime();
        let daemon = TestDaemon::start(&runtime);
        let (first, second) = (ChatId::generate(), ChatId::generate());
        let (first_session, second_session) = (testing::session(), testing::session());
        serve_chat(&daemon, first, first_session);
        serve_chat(&daemon, second, second_session);
        let client = daemon.connect(&runtime);
        let model = cx.update(|cx| {
            cx.new(|cx| {
                DaemonModel::new(
                    runtime.handle().clone(),
                    Some(client),
                    daemon.socket().to_path_buf(),
                    cx,
                )
            })
        });

        testing::expect_subscriptions(&runtime, cx, &daemon.source, 1); // the sidebar
        model.update(cx, |model, cx| model.select_chat(first, cx));
        testing::settle(&runtime, cx, |cx| {
            cx.update(|cx| {
                model
                    .read(cx)
                    .transcript()
                    .is_some_and(|transcript| transcript.read(cx).is_loaded())
            })
        });
        testing::expect_subscriptions(&runtime, cx, &daemon.source, 3); // chat and transcript

        // The previous chat's two topics are gone, not added to.
        model.update(cx, |model, cx| model.select_chat(second, cx));
        testing::settle(&runtime, cx, |cx| {
            cx.update(|cx| {
                model
                    .read(cx)
                    .transcript()
                    .is_some_and(|transcript| transcript.read(cx).session() == Some(second_session))
            })
        });
        testing::expect_subscriptions(&runtime, cx, &daemon.source, 3);

        // A session that goes away drops the transcript topic.
        daemon
            .source
            .publish(
                Topic::Chat(second),
                TopicDelta::Chat(ChatDelta::SessionChanged(None)),
            )
            .unwrap();
        testing::settle(&runtime, cx, |cx| {
            cx.update(|cx| model.read(cx).transcript().is_none())
        });
        testing::expect_subscriptions(&runtime, cx, &daemon.source, 2);

        // Deselecting closes the chat too.
        model.update(cx, |model, cx| model.deselect(cx));
        testing::expect_subscriptions(&runtime, cx, &daemon.source, 1);

        // Dropping the model closes everything.
        model.update(cx, |model, cx| model.select_chat(first, cx));
        testing::settle(&runtime, cx, |cx| {
            cx.update(|cx| {
                model
                    .read(cx)
                    .transcript()
                    .is_some_and(|transcript| transcript.read(cx).is_loaded())
            })
        });
        testing::expect_subscriptions(&runtime, cx, &daemon.source, 3);
        drop(model);
        testing::expect_subscriptions(&runtime, cx, &daemon.source, 0);
    }

    #[test]
    fn the_reader_stops_when_the_ui_is_gone() {
        let runtime = testing::runtime();
        let daemon = TestDaemon::start(&runtime);
        let client = daemon.connect(&runtime);
        let (events, receiver) = mpsc::channel(UI_EVENTS);
        let reader = runtime.spawn(read_topic(Arc::clone(&client), Topic::Sidebar, events));
        drop(receiver);

        let deadline = std::time::Instant::now() + testing::IO_WAIT;
        while !reader.is_finished() && std::time::Instant::now() < deadline {
            runtime.block_on(async {
                tokio::time::sleep(Duration::from_millis(5)).await;
            });
            std::thread::sleep(Duration::from_millis(1));
        }
        assert!(
            reader.is_finished(),
            "the reader ended when its receiver closed"
        );
    }

    /// Runs the runtime until `check` holds, bound by real time.
    ///
    /// Virtual time moves too, so a resubscribe's backoff can fire, and the
    /// short real sleep lets loopback I/O progress on a slow machine.
    fn drive(runtime: &tokio::runtime::Runtime, what: &str, mut check: impl FnMut() -> bool) {
        let deadline = std::time::Instant::now() + testing::IO_WAIT;
        while std::time::Instant::now() < deadline {
            if check() {
                return;
            }
            runtime.block_on(async {
                tokio::task::yield_now().await;
                tokio::time::advance(Duration::from_millis(10)).await;
            });
            std::thread::sleep(Duration::from_millis(1));
        }
        panic!("the runtime did not reach {what} in {:?}", testing::IO_WAIT);
    }

    #[test]
    fn a_stalled_consumer_lags_instead_of_growing() {
        let runtime = testing::runtime();
        let daemon = TestDaemon::start(&runtime);
        let client = daemon.connect(&runtime);
        let (events, mut receiver) = mpsc::channel(UI_EVENTS);
        let probe = events.clone();
        let reader = runtime.spawn(read_topic(Arc::clone(&client), Topic::Sidebar, events));

        // The window is stalled: nothing reads `receiver`. Wait until the
        // first event is queued.
        drive(&runtime, "the first queued event", || {
            probe.capacity() < UI_EVENTS
        });

        // Flood it with upserts, then make the source's next delta fail: the
        // daemon ends the subscription, which the reader opens again. The
        // source's view is a different, short list, so the list is the
        // daemon's view only if that fresh snapshot was applied.
        let rows: Vec<_> = (0..150)
            .map(|ix| testing::chat_row(ChatId::generate(), "row", i64::from(ix)))
            .collect();
        for row in &rows {
            daemon
                .source
                .publish(
                    Topic::Sidebar,
                    TopicDelta::Sidebar(SidebarDelta::ChatUpserted(row.clone())),
                )
                .expect("the delta is published");
        }
        // The reader parks on the full channel instead of taking everything.
        drive(&runtime, "a full event channel", || probe.capacity() == 0);

        // Now end the subscription: a failing delta, with a different view for
        // the snapshot that follows the resubscribe.
        let view = vec![
            testing::chat_row(ChatId::generate(), "view one", 2),
            testing::chat_row(ChatId::generate(), "view two", 1),
        ];
        daemon
            .source
            .set_view(
                Topic::Sidebar,
                TopicSnapshot::Sidebar(SidebarView {
                    chats: view.clone(),
                }),
            )
            .expect("the sidebar view is set");
        daemon.source.fail_deltas(true);
        daemon
            .source
            .publish(
                Topic::Sidebar,
                TopicDelta::Sidebar(SidebarDelta::ChatRemoved(ChatId::generate())),
            )
            .expect("the delta is published");

        // Release the stall and consume as the applier does. The queue never
        // holds more than its bound, and the reopened subscription resets the
        // list to the daemon's view.
        let mut model = SidebarModel::default();
        let mut queued_max = 0;
        let mut snapshots = 0;
        let deadline = std::time::Instant::now() + testing::IO_WAIT;
        while std::time::Instant::now() < deadline {
            while let Ok(event) = receiver.try_recv() {
                if matches!(event, SubscriptionEvent::Snapshot { .. }) {
                    snapshots += 1;
                }
                model.apply(event);
            }
            queued_max = queued_max.max(UI_EVENTS - probe.capacity());
            if model.chats() == view.as_slice() {
                break;
            }
            // A turn of the runtime, then virtual time for the backoff. The
            // clock is the runtime's, paused: no wall clock is involved.
            runtime.block_on(async {
                tokio::task::yield_now().await;
                tokio::time::advance(Duration::from_millis(50)).await;
            });
            std::thread::sleep(Duration::from_millis(1));
        }
        assert!(!reader.is_finished(), "the reader is parked, not ended");
        assert!(
            queued_max <= UI_EVENTS,
            "the queue stayed bounded, at most {queued_max}"
        );
        assert_eq!(
            model.chats(),
            view.as_slice(),
            "the list is the daemon's view; snapshots {snapshots}, rows {}",
            model.chats().len()
        );
        reader.abort();
    }

    #[gpui_kit::test]
    fn a_delta_burst_notifies_once(cx: &mut TestAppContext) {
        let model = cx.update(|cx| cx.new(|_| SidebarModel::default()));
        let notifications = Rc::new(std::cell::Cell::new(0));
        let counter = Rc::clone(&notifications);
        cx.update(|cx| {
            cx.observe(&model, move |_, _| counter.set(counter.get() + 1))
                .detach();
        });

        let (events, receiver) = mpsc::channel(UI_EVENTS);
        cx.update(|cx| spawn_applier(cx, receiver, model.downgrade()).detach());
        for (seq, title) in [(1, "one"), (2, "two"), (3, "three")] {
            events
                .try_send(sidebar_event(
                    seq,
                    SidebarDelta::ChatUpserted(testing::chat_row(ChatId::generate(), title, 0)),
                ))
                .expect("the channel has room");
        }
        cx.run_until_parked();

        assert_eq!(
            notifications.get(),
            1,
            "one notification for the whole burst"
        );
        cx.update(|cx| assert_eq!(model.read(cx).chats().len(), 3));
    }

    #[gpui_kit::test]
    fn the_applier_stops_when_its_entity_is_gone(cx: &mut TestAppContext) {
        let model = cx.update(|cx| cx.new(|_| SidebarModel::default()));
        let (events, receiver) = mpsc::channel(UI_EVENTS);
        let applier = cx.update(|cx| spawn_applier(cx, receiver, model.downgrade()));
        drop(model);

        events
            .try_send(sidebar_event(
                1,
                SidebarDelta::ChatRemoved(ChatId::generate()),
            ))
            .expect("the channel has room");
        cx.run_until_parked();

        assert!(is_finished(applier), "the applier returned");
    }

    /// Polls a task once to see whether it has completed.
    fn is_finished<T: 'static>(task: Task<T>) -> bool {
        use std::future::Future as _;
        let mut task = std::pin::pin!(task);
        matches!(
            task.as_mut()
                .poll(&mut std::task::Context::from_waker(std::task::Waker::noop())),
            std::task::Poll::Ready(_)
        )
    }

    #[gpui_kit::test]
    fn topic_changes_wake_the_daemon_model(cx: &mut TestAppContext) {
        let runtime = testing::runtime();
        let model = cx.update(|cx| {
            cx.new(|cx| {
                DaemonModel::new(
                    runtime.handle().clone(),
                    None,
                    PathBuf::from("/tmp/simmr.sock"),
                    cx,
                )
            })
        });
        let notifications = Rc::new(std::cell::Cell::new(0));
        let counter = Rc::clone(&notifications);
        cx.update(|cx| {
            cx.observe(&model, move |_, _| counter.set(counter.get() + 1))
                .detach();
        });

        model.update(cx, |model, cx| {
            model.sidebar().update(cx, |sidebar, cx| {
                sidebar.apply(SubscriptionEvent::Snapshot {
                    seq: 0,
                    as_of: JournalPos::new(0),
                    body: TopicSnapshot::Sidebar(SidebarView { chats: Vec::new() }),
                });
                cx.notify();
            });
        });
        cx.run_until_parked();
        assert_eq!(notifications.get(), 1, "the shell's model was notified");
    }

    #[test]
    fn connection_states_map_to_the_banner() {
        assert_eq!(
            ConnectionState::from_client(&ClientConnection::Connected),
            ConnectionState::Connected
        );
        assert_eq!(
            ConnectionState::from_client(&ClientConnection::Reconnecting {
                attempt: 2,
                delay: Duration::from_millis(200),
            }),
            ConnectionState::Reconnecting
        );
        assert_eq!(
            ConnectionState::from_client(&ClientConnection::Disconnected {
                reason: DisconnectReason::Closed,
            }),
            ConnectionState::Unavailable
        );
        assert_eq!(ConnectionState::Connected.banner(), None);
        assert_eq!(
            ConnectionState::Reconnecting.banner(),
            Some("reconnecting to the daemon…")
        );
        assert_eq!(
            ConnectionState::Unavailable.banner(),
            Some("daemon is not running")
        );
    }

    #[gpui_kit::test]
    fn a_missing_chat_ends_with_not_found(cx: &mut TestAppContext) {
        let runtime = testing::runtime();
        let daemon = TestDaemon::start(&runtime);
        let client = daemon.connect(&runtime);
        let model = cx.update(|cx| {
            cx.new(|cx| {
                DaemonModel::new(
                    runtime.handle().clone(),
                    Some(client),
                    daemon.socket().to_path_buf(),
                    cx,
                )
            })
        });

        model.update(cx, |model, cx| model.select_chat(ChatId::generate(), cx));
        testing::settle(&runtime, cx, |cx| {
            cx.update(|cx| {
                model
                    .read(cx)
                    .chat()
                    .is_some_and(|chat| chat.read(cx).ended() == Some(EndReason::NotFound))
            })
        });
    }

    #[test]
    fn only_a_closed_subscription_is_opened_again() {
        assert!(should_resubscribe(EndReason::Closed));
        assert!(should_resubscribe(EndReason::Lagging));
        assert!(!should_resubscribe(EndReason::Forbidden));
        assert!(!should_resubscribe(EndReason::NotFound));
        assert_eq!(retry_delay(1), Duration::from_millis(100));
        assert_eq!(retry_delay(5), Duration::from_millis(1600));
        assert_eq!(retry_delay(50), RETRY_MAX_DELAY);
    }

    #[gpui_kit::test]
    fn a_lost_daemon_shows_reconnecting(cx: &mut TestAppContext) {
        let runtime = testing::runtime();
        let mut daemon = TestDaemon::start(&runtime);
        let client = daemon.connect(&runtime);
        let model = cx.update(|cx| {
            cx.new(|cx| {
                DaemonModel::new(
                    runtime.handle().clone(),
                    Some(client),
                    daemon.socket().to_path_buf(),
                    cx,
                )
            })
        });
        cx.update(|cx| assert_eq!(model.read(cx).connection(), ConnectionState::Connected));

        daemon.stop();
        testing::settle(&runtime, cx, |cx| {
            cx.update(|cx| model.read(cx).connection() == ConnectionState::Reconnecting)
        });
    }

    #[gpui_kit::test]
    fn a_daemon_started_later_is_picked_up(cx: &mut TestAppContext) {
        let runtime = testing::runtime();
        let dir = tempfile::tempdir().expect("a temp dir");
        let socket = dir.path().join("simmrd.sock");
        let model = cx.update(|cx| {
            cx.new(|cx| DaemonModel::new(runtime.handle().clone(), None, socket.clone(), cx))
        });
        cx.update(|cx| assert_eq!(model.read(cx).connection(), ConnectionState::Unavailable));

        let daemon = TestDaemon::start_at(&runtime, socket);
        testing::settle(&runtime, cx, |cx| {
            cx.update(|cx| model.read(cx).connection() == ConnectionState::Connected)
        });
        testing::settle(&runtime, cx, |cx| {
            cx.update(|cx| model.read(cx).sidebar().read(cx).is_loaded())
        });
        daemon
            .source
            .publish(
                Topic::Sidebar,
                TopicDelta::Sidebar(SidebarDelta::ChatUpserted(testing::chat_row(
                    ChatId::generate(),
                    "late",
                    1,
                ))),
            )
            .expect("the delta is published");
        testing::settle(&runtime, cx, |cx| {
            cx.update(|cx| model.read(cx).sidebar().read(cx).chats().len() == 1)
        });
    }

    #[gpui_kit::test]
    fn starting_a_chat_runs_the_command_and_opens_the_new_chat(cx: &mut TestAppContext) {
        let runtime = testing::runtime();
        let router = Arc::new(RecordingRouter::default());
        let dir = tempfile::tempdir().expect("a temp dir");
        let daemon =
            TestDaemon::start_with(&runtime, dir.path().join("simmrd.sock"), router.clone());
        let created = testing::created_chat();
        daemon
            .source
            .set_view(
                Topic::Chat(created),
                TopicSnapshot::Chat(testing::chat_view(created, None)),
            )
            .unwrap();
        let client = daemon.connect(&runtime);
        let model = cx.update(|cx| {
            cx.new(|cx| {
                DaemonModel::new(
                    runtime.handle().clone(),
                    Some(client),
                    daemon.socket().to_path_buf(),
                    cx,
                )
            })
        });

        let command = CommandId::generate();
        model.update(cx, |model, cx| {
            model.start_chat(command, testing::config(), Message::text("hello"), cx);
        });
        testing::settle(&runtime, cx, |cx| {
            cx.update(|cx| model.read(cx).selected() == Some(created))
        });
        cx.update(|cx| {
            let outcome = model.read(cx).last_command().expect("an outcome");
            assert_eq!(outcome.command(), command);
            assert!(matches!(outcome, CommandOutcome::Accepted { .. }));
        });
    }

    #[gpui_kit::test]
    fn rename_and_archive_go_through_the_command_path(cx: &mut TestAppContext) {
        let runtime = testing::runtime();
        let router = Arc::new(RecordingRouter::default());
        let dir = tempfile::tempdir().expect("a temp dir");
        let daemon =
            TestDaemon::start_with(&runtime, dir.path().join("simmrd.sock"), router.clone());
        let chat = testing::created_chat();
        daemon
            .source
            .set_view(
                Topic::Chat(chat),
                TopicSnapshot::Chat(testing::chat_view(chat, None)),
            )
            .unwrap();
        let client = daemon.connect(&runtime);
        let model = cx.update(|cx| {
            cx.new(|cx| {
                DaemonModel::new(
                    runtime.handle().clone(),
                    Some(client),
                    daemon.socket().to_path_buf(),
                    cx,
                )
            })
        });

        let rename = CommandId::generate();
        model.update(cx, |model, cx| {
            model.rename_chat(rename, chat, "a better title", cx)
        });
        testing::settle(&runtime, cx, |cx| {
            cx.update(|cx| {
                matches!(model.read(cx).last_command(), Some(CommandOutcome::Accepted { command, .. }) if *command == rename)
            })
        });

        // Archiving the open chat closes it once the daemon accepts.
        model.update(cx, |model, cx| model.select_chat(chat, cx));
        let archive = CommandId::generate();
        model.update(cx, |model, cx| model.archive_chat(archive, chat, cx));
        testing::settle(&runtime, cx, |cx| {
            cx.update(|cx| model.read(cx).selected().is_none())
        });

        let requests = router.requests();
        assert!(
            matches!(&requests[0], Request::RenameChat(request) if request.command == rename && request.chat == chat && request.title == "a better title"),
            "{requests:?}"
        );
        assert!(
            matches!(&requests[1], Request::ArchiveChat(request) if request.command == archive && request.chat == chat),
            "{requests:?}"
        );
    }

    #[gpui_kit::test]
    fn a_failed_command_is_kept_for_a_retry(cx: &mut TestAppContext) {
        let runtime = testing::runtime();
        let router = Arc::new(RecordingRouter::default());
        router.refuse_start(true);
        let dir = tempfile::tempdir().expect("a temp dir");
        let daemon =
            TestDaemon::start_with(&runtime, dir.path().join("simmrd.sock"), router.clone());
        let created = testing::created_chat();
        daemon
            .source
            .set_view(
                Topic::Chat(created),
                TopicSnapshot::Chat(testing::chat_view(created, None)),
            )
            .unwrap();
        let client = daemon.connect(&runtime);
        let model = cx.update(|cx| {
            cx.new(|cx| {
                DaemonModel::new(
                    runtime.handle().clone(),
                    Some(client),
                    daemon.socket().to_path_buf(),
                    cx,
                )
            })
        });

        let command = CommandId::generate();
        model.update(cx, |model, cx| {
            model.start_chat(command, testing::config(), Message::text("hello"), cx);
        });
        testing::settle(&runtime, cx, |cx| {
            cx.update(|cx| {
                matches!(
                    model.read(cx).last_command(),
                    Some(CommandOutcome::Failed { .. })
                )
            })
        });

        // A retry sends the same id again, so the daemon applies it once.
        router.refuse_start(false);
        model.update(cx, |model, cx| {
            model.start_chat(command, testing::config(), Message::text("hello"), cx);
        });
        testing::settle(&runtime, cx, |cx| {
            cx.update(|cx| model.read(cx).selected() == Some(created))
        });
        let ids: Vec<_> = router
            .requests()
            .iter()
            .filter_map(|request| match request {
                Request::StartChat(start) => Some(start.command),
                _ => None,
            })
            .collect();
        assert_eq!(ids, [command, command], "the retry reuses the command id");
        cx.update(|cx| {
            assert_eq!(
                model.read(cx).command_outcomes().len(),
                1,
                "the retry updates its outcome instead of adding another"
            )
        });
    }

    #[test]
    fn a_closed_reply_channel_is_a_failure() {
        let runtime = testing::runtime();
        let (sender, receiver) = oneshot::channel();
        drop(sender);
        let result = runtime.block_on(await_reply(receiver));
        assert!(
            matches!(result, Err(RequestError::Closed)),
            "a lost reply must not stay pending: {result:?}"
        );
    }

    #[test]
    fn a_reply_comes_through() {
        let runtime = testing::runtime();
        let (sender, receiver) = oneshot::channel();
        sender.send(Ok(Reply::Done)).expect("the receiver waits");
        assert!(matches!(
            runtime.block_on(await_reply(receiver)),
            Ok(Reply::Done)
        ));
    }

    #[gpui_kit::test]
    fn outcomes_are_kept_by_id_and_capped(cx: &mut TestAppContext) {
        let runtime = testing::runtime();
        let model = cx.update(|cx| {
            cx.new(|cx| DaemonModel::new(runtime.handle().clone(), None, PathBuf::from("/x"), cx))
        });
        let first = CommandId::generate();
        let last = CommandId::generate();
        model.update(cx, |model, _| {
            model.record(CommandOutcome::Pending(first));
            // A retry replaces its entry rather than adding one.
            model.record(CommandOutcome::Pending(first));
            for _ in 1..OUTCOMES_KEPT {
                model.record(CommandOutcome::Pending(CommandId::generate()));
            }
            model.record(CommandOutcome::Pending(last));
        });
        model.read_with(cx, |model, _| {
            assert_eq!(model.command_outcomes().len(), OUTCOMES_KEPT);
            assert!(
                model.command_outcome(first).is_none(),
                "the oldest outcome was dropped"
            );
            assert!(matches!(
                model.command_outcome(last),
                Some(CommandOutcome::Pending(command)) if *command == last
            ));
        });
    }
}
