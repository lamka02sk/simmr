//! The bridge between the daemon's topics and the GPUI entities the window renders.
//!
//! The [`Client`](simmr_client::Client) runs on a tokio runtime handed in from
//! outside. Each subscription gets a tokio task that reads it and forwards its
//! events into a channel, and a GPUI task that awaits the channel and applies
//! each batch to an entity. GPUI code never awaits socket I/O, and the client
//! never touches GPUI state: the channel is the only thing they share.
//!
//! Commands go the other way through the same pattern: [`DaemonHandle`]
//! dispatches a request on the runtime and returns a receiver that a GPUI task
//! awaits.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use gpui_kit::prelude::*;
use gpui_kit::{App, Context, Entity, Subscription, Task};
use simmr_client::{
    Client, ConnectionState as ClientConnection, RequestError, Subscription as TopicSubscription,
    SubscriptionEvent,
};
use simmr_proto::{
    AnyId, ChatId, CommandId, HostId, Message, Reply, Request, SessionConfig, SessionRef,
    StartChat, Topic,
};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;

use crate::models::{ChatModel, SidebarModel, TopicModel, TranscriptModel};

/// How many of the newest transcript items a chat subscribes to.
///
/// The view scrolls this window; older items are read with a request by the
/// transcript view that will replace the placeholder.
pub const TRANSCRIPT_TAIL: u32 = 200;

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

    /// The quiet line under the banner's main line.
    pub fn hint(self) -> Option<&'static str> {
        match self {
            Self::Unavailable => Some("start it with simmrd serve"),
            _ => None,
        }
    }
}

/// The two tasks of one subscription: the tokio reader and the GPUI applier.
struct TopicTask {
    reader: JoinHandle<()>,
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

/// Reads a subscription on the tokio runtime and forwards its events to the UI.
async fn read_subscription(
    mut subscription: TopicSubscription,
    events: mpsc::UnboundedSender<SubscriptionEvent>,
) {
    while let Some(event) = subscription.next().await {
        if events.send(event).is_err() {
            tracing::debug!("the topic model is gone; ending the subscription");
            return;
        }
    }
}

/// Applies a topic's events to its entity, one batch per wake.
///
/// Everything already queued is drained before notifying, so a burst of
/// deltas costs one notification and one render instead of one per delta.
fn spawn_applier<M: TopicModel>(
    cx: &mut App,
    mut events: mpsc::UnboundedReceiver<SubscriptionEvent>,
    model: gpui_kit::WeakEntity<M>,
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
/// The sidebar, the open chat and its transcript are entities this model keeps.
/// Dropping the model drops its tasks, which unsubscribes from the daemon.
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
    sidebar_task: Option<TopicTask>,
    chat_task: Option<TopicTask>,
    transcript_task: Option<TopicTask>,
    connection_task: Option<TopicTask>,
    /// Kept so a change in a topic entity re-notifies the daemon model, which
    /// is the only entity the shell observes.
    _sidebar_observer: Subscription,
    chat_observer: Option<Subscription>,
    transcript_observer: Option<Subscription>,
}

impl DaemonModel {
    /// A model for the daemon at `socket`, connected when `client` is.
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
            client,
            runtime,
            connection,
            sidebar,
            chat: None,
            transcript: None,
            transcript_session: None,
            selected: None,
            commands: None,
            sidebar_task: None,
            chat_task: None,
            transcript_task: None,
            connection_task: None,
            _sidebar_observer: sidebar_observer,
            chat_observer: None,
            transcript_observer: None,
        };
        if let Some(client) = &model.client {
            model.commands = Some(DaemonHandle::new(Arc::clone(client), model.runtime.clone()));
            model.subscribe_sidebar(cx);
            model.watch_connection(cx);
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

    /// The chat the window has open.
    pub fn selected(&self) -> Option<ChatId> {
        self.selected
    }

    /// The commands sent to the daemon, once connected.
    pub fn commands(&self) -> Option<&DaemonHandle> {
        self.commands.as_ref()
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
        if let Some(client) = &self.client {
            let task = self.subscribe(client, Topic::Chat(chat), entity.clone(), cx);
            self.chat_task = Some(task);
        }
        self.chat = Some(entity);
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
    /// This is the command half of the bridge: the request runs on the tokio
    /// runtime and its reply arrives through a channel in a GPUI task.
    pub fn start_chat(&mut self, config: SessionConfig, message: Message, cx: &mut Context<Self>) {
        let Some(commands) = self.commands.clone() else {
            return;
        };
        let request = Request::StartChat(StartChat {
            command: CommandId::generate(),
            host: HostId::LOCAL,
            config,
            message,
        });
        let reply = commands.dispatch(request);
        cx.spawn(async move |daemon, cx| {
            let Ok(result) = reply.await else {
                return;
            };
            match result {
                Ok(Reply::Created {
                    id: AnyId::Chat(chat),
                    ..
                }) => {
                    if let Err(error) = daemon.update(cx, |daemon, cx| daemon.select_chat(chat, cx))
                    {
                        tracing::debug!(%error, "the window closed before the chat opened");
                    }
                }
                Ok(_) => {}
                Err(error) => tracing::warn!(%error, "starting a chat failed"),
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

    /// Drops the chat, its transcript and their tasks.
    ///
    /// The tasks go first: the appliers hold their entities, so clearing them
    /// is what lets the entities drop.
    fn drop_chat(&mut self) {
        self.chat_observer = None;
        self.transcript_observer = None;
        self.chat_task = None;
        self.transcript_task = None;
        self.chat = None;
        self.transcript = None;
        self.transcript_session = None;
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
                        tail: TRANSCRIPT_TAIL,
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
        client: &Client,
        topic: Topic,
        model: Entity<M>,
        cx: &mut Context<Self>,
    ) -> TopicTask {
        let subscription = client.subscribe(topic);
        let (events, receiver) = mpsc::unbounded_channel();
        let reader = self.runtime.spawn(read_subscription(subscription, events));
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
                if daemon
                    .update(cx, |daemon, cx| daemon.set_connection(connection, cx))
                    .is_err()
                {
                    return;
                }
            }
        });
        self.connection_task = Some(TopicTask {
            reader,
            _applier: applier,
        });
    }
}

#[cfg(test)]
mod tests {
    use std::rc::Rc;
    use std::sync::Mutex;
    use std::time::Duration;

    use gpui_kit::TestAppContext;
    use simmr_client::DisconnectReason;
    use simmr_proto::{
        ErrorCode, JournalPos, ProtoError, SidebarDelta, SidebarView, TopicDelta, TopicSnapshot,
        TranscriptView,
    };

    use super::*;
    use crate::testing::{self, TestDaemon};

    /// One sidebar delta as the client would deliver it.
    fn sidebar_event(seq: u64, delta: SidebarDelta) -> SubscriptionEvent {
        SubscriptionEvent::Delta {
            seq,
            as_of: JournalPos::new(i64::try_from(seq).unwrap()),
            body: TopicDelta::Sidebar(delta),
        }
    }

    /// The fixed chat a recording router creates.
    fn created_chat() -> ChatId {
        ChatId::from_uuid(uuid::Uuid::from_u128(42))
    }

    /// A router that records every request and creates [`created_chat`].
    #[derive(Default)]
    struct RecordingRouter {
        requests: Mutex<Vec<Request>>,
    }

    impl simmrd::server::RequestRouter for RecordingRouter {
        fn route(&self, request: &Request) -> Result<Reply, ProtoError> {
            self.requests.lock().unwrap().push(request.clone());
            match request {
                Request::StartChat(_) => Ok(Reply::Created {
                    id: AnyId::Chat(created_chat()),
                    pos: JournalPos::new(1),
                }),
                _ => Err(ProtoError::new(ErrorCode::Unsupported, "not served")),
            }
        }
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
    fn selecting_a_chat_swaps_its_subscriptions(cx: &mut TestAppContext) {
        let runtime = testing::runtime();
        let daemon = TestDaemon::start(&runtime);
        let (first, second) = (ChatId::generate(), ChatId::generate());
        let (first_session, second_session) = (testing::session(), testing::session());
        for (chat, session) in [(first, first_session), (second, second_session)] {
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
                        tail: TRANSCRIPT_TAIL,
                    },
                    TopicSnapshot::Transcript(TranscriptView {
                        session,
                        items: Vec::new(),
                        more_before: false,
                    }),
                )
                .unwrap();
        }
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

        let chat = model
            .update(cx, |model, cx| {
                model.select_chat(first, cx);
                model.chat().cloned()
            })
            .expect("the chat model");
        testing::settle(&runtime, cx, |cx| {
            cx.update(|cx| {
                chat.read(cx).is_loaded()
                    && model
                        .read(cx)
                        .transcript()
                        .is_some_and(|transcript| transcript.read(cx).is_loaded())
            })
        });
        let old_chat = chat.downgrade();
        drop(chat);
        let old_transcript = cx.update(|cx| {
            model
                .read(cx)
                .transcript()
                .expect("the transcript model")
                .downgrade()
        });

        model.update(cx, |model, cx| model.select_chat(second, cx));
        cx.run_until_parked();

        assert!(
            old_chat.upgrade().is_none(),
            "the previous chat entity was dropped"
        );
        assert!(
            old_transcript.upgrade().is_none(),
            "the previous transcript entity was dropped"
        );
        testing::settle(&runtime, cx, |cx| {
            cx.update(|cx| {
                model
                    .read(cx)
                    .chat()
                    .is_some_and(|chat| chat.read(cx).is_loaded())
                    && model.read(cx).transcript().is_some_and(|transcript| {
                        transcript.read(cx).session() == Some(second_session)
                    })
            })
        });
    }

    #[test]
    fn the_reader_stops_when_the_ui_is_gone() {
        let runtime = testing::runtime();
        let daemon = TestDaemon::start(&runtime);
        let client = daemon.connect(&runtime);
        let subscription = client.subscribe(Topic::Sidebar);
        let (events, receiver) = mpsc::unbounded_channel();
        let reader = runtime.spawn(read_subscription(subscription, events));
        drop(receiver);

        for _ in 0..200 {
            if reader.is_finished() {
                break;
            }
            runtime.block_on(async {
                tokio::time::sleep(Duration::from_millis(5)).await;
            });
        }
        assert!(
            reader.is_finished(),
            "the reader ended when its receiver closed"
        );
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

        let (events, receiver) = mpsc::unbounded_channel();
        cx.update(|cx| spawn_applier(cx, receiver, model.downgrade()).detach());
        for (seq, title) in [(1, "one"), (2, "two"), (3, "three")] {
            events
                .send(sidebar_event(
                    seq,
                    SidebarDelta::ChatUpserted(testing::chat_row(ChatId::generate(), title, 0)),
                ))
                .unwrap();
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
        assert_eq!(
            ConnectionState::Unavailable.hint(),
            Some("start it with simmrd serve")
        );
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
    fn starting_a_chat_runs_the_command_and_opens_the_new_chat(cx: &mut TestAppContext) {
        let runtime = testing::runtime();
        let router = Arc::new(RecordingRouter::default());
        let daemon = TestDaemon::start_with(&runtime, router.clone());
        daemon
            .source
            .set_view(
                Topic::Chat(created_chat()),
                TopicSnapshot::Chat(testing::chat_view(created_chat(), None)),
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

        model.update(cx, |model, cx| {
            model.start_chat(testing::config(), Message::text("hello"), cx);
        });
        testing::settle(&runtime, cx, |cx| {
            cx.update(|cx| model.read(cx).selected() == Some(created_chat()))
        });
        let requests = router.requests.lock().unwrap();
        assert!(
            matches!(requests.first(), Some(Request::StartChat(_))),
            "{requests:?}"
        );
    }
}
