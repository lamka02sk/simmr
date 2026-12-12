//! Chats driven through the daemon's own `serve`, with a fake agent and the real client:
//! starting, messaging, answering a permission, a question and a plan, interrupting,
//! compacting, archiving, the Agents topic, and a daemon restart mid turn.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "tests panic on failure by design"
)]

use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use simmr_client::{Client, ClientConfig, Subscription, SubscriptionEvent};
use simmr_driver::fake::{Expect, FakeScript, ReplyKind, ScriptStep};
use simmr_driver::{
    AgentRequestId, AgentVersion, BlockBody, CompactTrigger, DriverEvent, EnvVars, FakeDriver,
    HostEnv, InputId, ItemKey, ToolResult, TurnCost, TurnEnd, VersionPolicy,
};
use simmr_engine::AgentSetup;
use simmr_proto::{
    AgentKind, Answer, AnswerItem, AnyId, ArchiveChat, ChatDelta, ChatId, ChatView, ClientRole,
    CommandId, Compact, HostId, Interrupt, ItemBody, ItemState, Message, ModelId, NeedsYou,
    NeedsYouKind, NeedsYouRef, PermissionDecision, PermissionMode, PlanDecision, Question,
    QuestionAnswer, QuestionOption, Reply, Request, SendMessage, SessionConfig, Shutdown,
    StartChat, Target, ToolKind, ToolOutcome, Topic, TopicDelta, TopicSnapshot, TranscriptDelta,
    Usage,
};
use simmr_store::{EventKind, Reader};
use simmrd::cli::ServeOptions;
use simmrd::daemon::{Activation, AgentFactory, serve_with};
use uuid::Uuid;

fn input(n: u128) -> InputId {
    InputId::from_uuid(Uuid::from_u128(n))
}

fn block(message: &str) -> ItemKey {
    ItemKey::Block {
        message: message.to_owned(),
        index: 0,
    }
}

fn tool(id: &str) -> ItemKey {
    ItemKey::Tool(id.to_owned())
}

/// One emitted driver event.
fn emit(event: DriverEvent) -> ScriptStep {
    ScriptStep::Emit {
        emit: event,
        delay_ms: 0,
    }
}

/// The agent waits for the engine's next `send`.
fn expect_send() -> ScriptStep {
    ScriptStep::Expect(Expect::Send)
}

/// The agent waits for the answer `req`, of this kind.
fn respond(req: &str, reply: ReplyKind) -> ScriptStep {
    ScriptStep::Expect(Expect::Respond {
        req: AgentRequestId::new(req),
        reply: Some(reply),
        branches: Default::default(),
    })
}

/// The turn `n` that answers input `n` with `chunks` streamed and then completed.
fn turn(n: u128, message: &str, chunks: &[&str]) -> Vec<ScriptStep> {
    let mut steps = vec![
        expect_send(),
        emit(DriverEvent::TurnStarted {
            inputs: vec![input(n)],
        }),
    ];
    for chunk in chunks {
        steps.push(emit(DriverEvent::TextDelta {
            item: block(message),
            text: (*chunk).to_owned(),
            parent: None,
        }));
    }
    steps.push(emit(DriverEvent::ItemCompleted {
        item: block(message),
        body: BlockBody::Text {
            text: chunks.concat(),
        },
        parent: None,
    }));
    steps.push(emit(DriverEvent::TurnEnded {
        inputs: vec![input(n)],
        reason: TurnEnd::Completed,
        usage: Usage::default(),
        cost: TurnCost::None,
        duration_ms: 10,
    }));
    steps
}

fn script() -> FakeScript {
    let steps = turn(1, "m1", &["Hel", "lo"])
        .into_iter()
        .chain(turn(2, "m2", &["Stre", "amed"]))
        .collect::<Vec<_>>();
    FakeScript::from_steps(steps)
}

/// The question the scripted question item asks.
fn question() -> Question {
    Question {
        header: "Pace".to_owned(),
        text: "Fast or thorough?".to_owned(),
        options: vec![
            QuestionOption {
                label: "Fast".to_owned(),
                description: None,
            },
            QuestionOption {
                label: "Thorough".to_owned(),
                description: Some("Checks every case".to_owned()),
            },
        ],
        multi_select: false,
    }
}

/// One session that asks a permission, a question and a plan, then takes a second
/// message, compacts, and is interrupted in a third turn.
fn full_script() -> FakeScript {
    let mut steps = vec![
        expect_send(),
        emit(DriverEvent::TurnStarted {
            inputs: vec![input(1)],
        }),
        emit(DriverEvent::ToolCallStarted {
            item: tool("t1"),
            tool: ToolKind::Run,
            name: "Bash".to_owned(),
            mcp_server: None,
            parent: None,
        }),
        emit(DriverEvent::ToolCallInput {
            item: tool("t1"),
            input: serde_json::json!({ "command": "make" }),
            title: "Bash make".to_owned(),
            subject: Some("make".to_owned()),
        }),
        emit(DriverEvent::PermissionRequested {
            req: AgentRequestId::new("r1"),
            item: tool("t1"),
            tool: ToolKind::Run,
            subject: "make".to_owned(),
            reason: None,
            blocked_path: None,
        }),
        respond("r1", ReplyKind::Allow),
        emit(DriverEvent::ToolCallFinished {
            item: tool("t1"),
            outcome: ToolOutcome::Ok,
            output: ToolResult {
                text: "built".to_owned(),
                structured: None,
            },
        }),
        emit(DriverEvent::ToolCallStarted {
            item: tool("t2"),
            tool: ToolKind::Ask,
            name: "AskUserQuestion".to_owned(),
            mcp_server: None,
            parent: None,
        }),
        emit(DriverEvent::QuestionAsked {
            req: AgentRequestId::new("r2"),
            item: tool("t2"),
            questions: vec![question()],
        }),
        respond("r2", ReplyKind::Answers),
        emit(DriverEvent::ToolCallStarted {
            item: tool("t3"),
            tool: ToolKind::Plan,
            name: "ExitPlanMode".to_owned(),
            mcp_server: None,
            parent: None,
        }),
        emit(DriverEvent::PlanReady {
            req: AgentRequestId::new("r3"),
            item: tool("t3"),
            plan: "1. Round per invoice.".to_owned(),
        }),
        respond("r3", ReplyKind::Approve),
        emit(DriverEvent::ConfigChanged {
            model: None,
            effort: None,
            mode: Some(PermissionMode::AcceptEdits),
        }),
        emit(DriverEvent::ItemCompleted {
            item: block("m1"),
            body: BlockBody::Text {
                text: "Done.".to_owned(),
            },
            parent: None,
        }),
        emit(DriverEvent::TurnEnded {
            inputs: vec![input(1)],
            reason: TurnEnd::Completed,
            usage: Usage::default(),
            cost: TurnCost::None,
            duration_ms: 10,
        }),
    ];
    steps.extend(turn(2, "m2", &["Again", "."]));
    steps.extend([
        ScriptStep::Expect(Expect::Compact),
        emit(DriverEvent::TurnStarted { inputs: Vec::new() }),
        emit(DriverEvent::Compacted {
            trigger: CompactTrigger::Manual,
            before: 100,
            after: 10,
        }),
        emit(DriverEvent::TurnEnded {
            inputs: Vec::new(),
            reason: TurnEnd::Completed,
            usage: Usage::default(),
            cost: TurnCost::None,
            duration_ms: 10,
        }),
        expect_send(),
        emit(DriverEvent::TurnStarted {
            inputs: vec![input(3)],
        }),
        emit(DriverEvent::TextDelta {
            item: block("m3"),
            text: "Working".to_owned(),
            parent: None,
        }),
        ScriptStep::Expect(Expect::Interrupt),
        emit(DriverEvent::TurnEnded {
            inputs: vec![input(3)],
            reason: TurnEnd::Interrupted(simmr_driver::InterruptCause::User),
            usage: Usage::default(),
            cost: TurnCost::Lost,
            duration_ms: 10,
        }),
    ]);
    FakeScript::from_steps(steps)
}

fn agents_with(script: FakeScript) -> AgentFactory {
    let fake = FakeDriver::new(script);
    Arc::new(move |_reaper, _environment| {
        vec![AgentSetup {
            driver: Arc::new(fake.clone()),
            env: HostEnv {
                binary: PathBuf::from("/usr/bin/fake-agent"),
                vars: EnvVars::new(),
            },
            policy: VersionPolicy {
                floor: AgentVersion::new(0, 0, 0),
                highest_tested: AgentVersion::new(0, 0, 0),
            },
        }]
    })
}

fn config() -> SessionConfig {
    SessionConfig {
        agent: AgentKind::ClaudeCode,
        model: ModelId("claude-test-model".to_owned()),
        effort: None,
        mode: PermissionMode::AskFirst,
    }
}

/// The next subscription event, or a panic after ten seconds.
async fn next(sub: &mut Subscription) -> SubscriptionEvent {
    tokio::time::timeout(Duration::from_secs(10), sub.next())
        .await
        .expect("an event arrives")
        .expect("the subscription is open")
}

/// A private directory for a daemon's socket, data and logs.
fn daemon_dir() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    dir
}

/// Connects, retrying until the daemon listens.
async fn connect(socket: &Path) -> Client {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    loop {
        match Client::connect(socket, ClientConfig::new(ClientRole::Desktop)).await {
            Ok(client) => return client,
            Err(err) => {
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "the daemon does not listen: {err}"
                );
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
    }
}

/// Starts a client and its first chat.
async fn start_chat(client: &Client) -> ChatId {
    let created = client
        .request(Request::StartChat(StartChat {
            command: CommandId::generate(),
            host: HostId::LOCAL,
            config: config(),
            message: Message::text("Say hello"),
        }))
        .await
        .unwrap();
    let Reply::Created {
        id: AnyId::Chat(chat),
        ..
    } = created
    else {
        panic!("a chat is created: {created:?}");
    };
    chat
}

/// The chat topic's current view.
async fn chat_view(client: &Client, chat: ChatId) -> ChatView {
    let mut sub = client.subscribe(Topic::Chat(chat));
    loop {
        if let SubscriptionEvent::Snapshot {
            body: TopicSnapshot::Chat(view),
            ..
        } = next(&mut sub).await
        {
            return view;
        }
    }
}

/// Waits for the next open needs-you item of `chat`.
async fn wait_item(client: &Client, chat: ChatId) -> NeedsYou {
    let mut sub = client.subscribe(Topic::Chat(chat));
    loop {
        match next(&mut sub).await {
            SubscriptionEvent::Snapshot {
                body: TopicSnapshot::Chat(view),
                ..
            } => {
                if let Some(item) = view.needs_you.into_iter().next() {
                    return item;
                }
            }
            SubscriptionEvent::Delta {
                body: TopicDelta::Chat(ChatDelta::NeedsYouOpened(item)),
                ..
            } => return item,
            _ => {}
        }
    }
}

/// Waits until the transcript subscription shows assistant text containing `wanted`,
/// whether it was already streaming when the subscription started (a snapshot) or arrives
/// as a delta.
async fn wait_streaming(sub: &mut Subscription, wanted: &str) {
    loop {
        match next(sub).await {
            SubscriptionEvent::Snapshot {
                body: TopicSnapshot::Transcript(view),
                ..
            } => {
                if view.items.iter().any(
                    |item| matches!(&item.body, ItemBody::Assistant { text } if text.contains(wanted)),
                ) {
                    return;
                }
            }
            SubscriptionEvent::Delta {
                body: TopicDelta::Transcript(delta),
                ..
            } => match delta {
                TranscriptDelta::ItemAppended(item) | TranscriptDelta::ItemUpdated(item) => {
                    if matches!(&item.body, ItemBody::Assistant { text } if text.contains(wanted)) {
                        return;
                    }
                }
                TranscriptDelta::TextDelta { text, .. } => {
                    if text.contains(wanted) {
                        return;
                    }
                }
                TranscriptDelta::ThinkingDelta { .. } => {}
            },
            _ => {}
        }
    }
}

/// Answers `item` and checks that it was accepted.
async fn answer(client: &Client, item: NeedsYouRef, answer: Answer) {
    let reply = client
        .request(Request::Answer(AnswerItem {
            command: CommandId::generate(),
            item,
            answer,
        }))
        .await
        .unwrap();
    assert!(matches!(reply, Reply::Accepted { .. }), "{reply:?}");
}

#[tokio::test]
async fn a_client_creates_a_chat_sends_a_message_and_watches_it_stream() {
    let dir = daemon_dir();
    let socket = dir.path().join("simmrd.sock");
    let options = ServeOptions {
        data_dir: Some(dir.path().join("data")),
    };
    let daemon = tokio::spawn(serve_with(
        options,
        Some(socket.clone()),
        Activation::default(),
        agents_with(script()),
        Some(dir.path().join("logs")),
        Some(EnvVars::new()),
    ));
    let client = connect(&socket).await;
    let chat = start_chat(&client).await;

    let mut chat_sub = client.subscribe(Topic::Chat(chat));
    let session = loop {
        match next(&mut chat_sub).await {
            SubscriptionEvent::Snapshot {
                body: TopicSnapshot::Chat(view),
                ..
            } if view.session.is_some() => break view.session.unwrap().session,
            SubscriptionEvent::Delta {
                body: TopicDelta::Chat(ChatDelta::SessionChanged(Some(session))),
                ..
            } => break session.session,
            _ => {}
        }
    };

    let mut transcript = client.subscribe(Topic::Transcript { session, tail: 100 });
    assert!(matches!(
        next(&mut transcript).await,
        SubscriptionEvent::Snapshot { .. }
    ));

    let sent = client
        .request(Request::SendMessage(SendMessage {
            command: CommandId::generate(),
            chat,
            message: Message::text("Stream it"),
        }))
        .await
        .unwrap();
    assert!(matches!(sent, Reply::Accepted { .. }));

    // The second turn streams: partial text arrives as live deltas, then the whole item.
    let mut streamed = String::new();
    let mut completed = None;
    while completed.is_none() {
        let SubscriptionEvent::Delta {
            body: TopicDelta::Transcript(delta),
            ..
        } = next(&mut transcript).await
        else {
            continue;
        };
        match delta {
            TranscriptDelta::ItemAppended(item) => {
                if let ItemBody::Assistant { text } = &item.body {
                    match item.state {
                        ItemState::Streaming => streamed.push_str(text),
                        ItemState::Complete if text == "Streamed" => {
                            completed = Some(text.clone());
                        }
                        _ => {}
                    }
                }
            }
            TranscriptDelta::TextDelta { text, .. } => streamed.push_str(&text),
            TranscriptDelta::ItemUpdated(item) => {
                if let ItemBody::Assistant { text } = &item.body
                    && text == "Streamed"
                {
                    completed = Some(text.clone());
                }
            }
            _ => {}
        }
    }
    assert_eq!(completed.as_deref(), Some("Streamed"));
    assert!(streamed.contains("Stre"), "the text streamed: {streamed:?}");

    client
        .request(Request::Shutdown(Shutdown { restart: false }))
        .await
        .unwrap();
    daemon.await.unwrap().unwrap();
}

/// A client answers a permission, a question and a plan, sends more, compacts, interrupts
/// and archives, and reads the Agents topic.
#[tokio::test]
async fn a_client_answers_a_permission_a_question_and_a_plan_then_compacts_and_archives() {
    let dir = daemon_dir();
    let socket = dir.path().join("simmrd.sock");
    let daemon = tokio::spawn(serve_with(
        ServeOptions {
            data_dir: Some(dir.path().join("data")),
        },
        Some(socket.clone()),
        Activation::default(),
        agents_with(full_script()),
        Some(dir.path().join("logs")),
        Some(EnvVars::new()),
    ));
    let client = connect(&socket).await;
    let chat = start_chat(&client).await;

    let item = wait_item(&client, chat).await;
    assert!(
        matches!(item.kind, NeedsYouKind::Permission { .. }),
        "{:?}",
        item.kind
    );
    answer(
        &client,
        item.id,
        Answer::Permission(PermissionDecision::AllowOnce),
    )
    .await;

    let item = wait_item(&client, chat).await;
    assert!(
        matches!(item.kind, NeedsYouKind::Question { .. }),
        "{:?}",
        item.kind
    );
    answer(
        &client,
        item.id,
        Answer::Question(vec![QuestionAnswer::Choices(vec![1])]),
    )
    .await;

    let item = wait_item(&client, chat).await;
    assert!(
        matches!(item.kind, NeedsYouKind::Plan { .. }),
        "{:?}",
        item.kind
    );
    answer(
        &client,
        item.id,
        Answer::Plan(PlanDecision {
            approve: true,
            then_mode: PermissionMode::AcceptEdits,
            note: None,
        }),
    )
    .await;
    assert_eq!(
        chat_view(&client, chat).await.config.mode,
        PermissionMode::AcceptEdits,
        "the approved plan's mode is shown"
    );

    client
        .request(Request::SendMessage(SendMessage {
            command: CommandId::generate(),
            chat,
            message: Message::text("Again"),
        }))
        .await
        .unwrap();
    let reply = client
        .request(Request::Compact(Compact {
            command: CommandId::generate(),
            target: Target::Chat(chat),
        }))
        .await
        .unwrap();
    assert!(matches!(reply, Reply::Accepted { .. }), "{reply:?}");

    // A third turn starts, streams, and is interrupted.
    let session = chat_view(&client, chat)
        .await
        .session
        .expect("the chat has a session")
        .session;
    let mut transcript = client.subscribe(Topic::Transcript { session, tail: 100 });
    client
        .request(Request::SendMessage(SendMessage {
            command: CommandId::generate(),
            chat,
            message: Message::text("Long one"),
        }))
        .await
        .unwrap();
    wait_streaming(&mut transcript, "Working").await;
    client
        .request(Request::Interrupt(Interrupt {
            command: CommandId::generate(),
            target: Target::Chat(chat),
        }))
        .await
        .unwrap();

    let mut agents = client.subscribe(Topic::Agents);
    loop {
        if let SubscriptionEvent::Snapshot {
            body: TopicSnapshot::Agents(view),
            ..
        } = next(&mut agents).await
        {
            assert_eq!(view.agents.len(), 1);
            assert_eq!(view.agents[0].agent, AgentKind::ClaudeCode);
            assert!(
                matches!(
                    view.agents[0].status,
                    simmr_proto::AgentStatus::Ready { .. }
                ),
                "{:?}",
                view.agents[0].status
            );
            assert!(!view.agents[0].modes.is_empty());
            break;
        }
    }

    client
        .request(Request::ArchiveChat(ArchiveChat {
            command: CommandId::generate(),
            chat,
        }))
        .await
        .unwrap();
    assert!(
        chat_view(&client, chat)
            .await
            .session
            .is_some_and(|s| { s.state == simmr_proto::SessionState::Ended })
    );

    client
        .request(Request::Shutdown(Shutdown { restart: false }))
        .await
        .unwrap();
    daemon.await.unwrap().unwrap();
}

/// Killing the daemon mid turn and restarting it recovers the chat, and the next message
/// resumes the same native session.
#[tokio::test]
async fn a_daemon_restart_mid_turn_then_the_next_message_continues_the_chat() {
    let dir = daemon_dir();
    let socket = dir.path().join("simmrd.sock");
    let data = dir.path().join("data");
    let logs = dir.path().join("logs");
    let first = FakeScript::from_steps(vec![
        expect_send(),
        emit(DriverEvent::TurnStarted {
            inputs: vec![input(1)],
        }),
        emit(DriverEvent::TextDelta {
            item: block("m1"),
            text: "Half".to_owned(),
            parent: None,
        }),
        ScriptStep::Expect(Expect::Interrupt),
    ]);
    let daemon = tokio::spawn(serve_with(
        ServeOptions {
            data_dir: Some(data.clone()),
        },
        Some(socket.clone()),
        Activation::default(),
        agents_with(first),
        Some(logs.clone()),
        Some(EnvVars::new()),
    ));
    let client = connect(&socket).await;
    let chat = start_chat(&client).await;
    let session = chat_view(&client, chat).await.session.unwrap().session;
    // The turn is running once its text streams.
    let mut transcript = client.subscribe(Topic::Transcript { session, tail: 10 });
    wait_streaming(&mut transcript, "Half").await;

    // A crash: the daemon's task is dropped mid turn, with no shutdown. Dropping it
    // drops the engine handle it held, so the engine task ends by itself once its input
    // channel closes - no shutdown, no session suspend, as after a real crash.
    daemon.abort();
    let _ = daemon.await;

    let second = FakeScript::from_steps(turn(1, "m2", &["Picking up."]));
    let daemon = tokio::spawn(serve_with(
        ServeOptions {
            data_dir: Some(data.clone()),
        },
        Some(socket.clone()),
        Activation::default(),
        agents_with(second),
        Some(logs),
        Some(EnvVars::new()),
    ));
    let client = connect(&socket).await;
    // Recovery journals the loss before the daemon is ready; the chat shows it.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    loop {
        let view = chat_view(&client, chat).await;
        let state = view.session.map(|s| s.state);
        if state == Some(simmr_proto::SessionState::Lost) {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "recovery did not run: {state:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let reader = Reader::open(&data.join("simmr.db")).unwrap();
    let before = reader.last_pos().unwrap();

    client
        .request(Request::SendMessage(SendMessage {
            command: CommandId::generate(),
            chat,
            message: Message::text("Go on"),
        }))
        .await
        .unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    loop {
        let ended = reader
            .events_after(before, 10_000)
            .unwrap()
            .iter()
            .any(|event| event.event.kind() == EventKind::TurnEnded);
        if ended {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the resumed turn never ended"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let view = chat_view(&client, chat).await;
    assert_eq!(view.session.unwrap().session, session, "the same session");
    assert_eq!(
        view.session.unwrap().state,
        simmr_proto::SessionState::Ready
    );
    let kinds: Vec<&str> = reader
        .events_after(before, 10_000)
        .unwrap()
        .iter()
        .map(|event| event.event.kind().name())
        .collect();
    assert!(
        kinds.contains(&"session.resumed"),
        "the session was resumed: {kinds:?}"
    );

    client
        .request(Request::Shutdown(Shutdown { restart: false }))
        .await
        .unwrap();
    daemon.await.unwrap().unwrap();
}
