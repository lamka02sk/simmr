//! A live check of the engine against the real `claude` binary: one turn that uses a
//! read-only tool (a web fetch), with a permission prompt the test answers.
//!
//! Ignored by default, and skipped unless `SIMMR_LIVE_CLAUDE` is set, because it needs
//! Claude Code installed and signed in and spends that account. It reads no credentials:
//! the agent authenticates itself, as it does under the daemon.
//!
//! ```sh
//! SIMMR_LIVE_CLAUDE=1 cargo test -p simmrd --test live_engine -- --ignored
//! ```

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "tests panic on failure by design"
)]

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use simmr_driver::{EnvVars, HostEnv};
use simmr_driver_claude::{ClaudeDriver, POLICY};
use simmr_engine::{
    AgentSetup, ChatCommand, Engine, EngineConfig, EngineHandle, EngineParts, NoHooks, Origin,
    SystemClock,
};
use simmr_proto::{
    AgentKind, Answer, AnswerItem, AnyId, CommandId, HostId, Message, ModelId, PermissionDecision,
    PermissionMode, Reply, SessionConfig, StartChat, Topic, TopicSnapshot,
};
use simmr_store::{Reader, Store};

/// How long the agent gets for its handshake, its prompt and its turn.
const WAIT: Duration = Duration::from_secs(100);

/// The session config of the live chat: a valid model alias, ask-first mode.
fn config() -> SessionConfig {
    SessionConfig {
        agent: AgentKind::ClaudeCode,
        model: ModelId("sonnet".to_owned()),
        effort: None,
        mode: PermissionMode::AskFirst,
    }
}

/// The `claude` binary on this process's `PATH`.
fn binary() -> PathBuf {
    let path = std::env::var_os("PATH").unwrap_or_default();
    std::env::split_paths(&path)
        .map(|dir| dir.join("claude"))
        .find(|candidate| candidate.is_file())
        .expect("claude is installed")
}

/// Polls `read` until it returns something, or fails the test after [`WAIT`].
async fn wait_until<T>(what: &str, mut read: impl FnMut() -> Option<T>) -> T {
    let deadline = tokio::time::Instant::now() + WAIT;
    loop {
        if let Some(value) = read() {
            return value;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for {what}"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// The first open needs-you item of `chat`, if any.
fn open_item(reader: &Reader, chat: simmr_proto::ChatId) -> Option<simmr_proto::NeedsYouRef> {
    let snapshot = reader.snapshot(&Topic::Chat(chat), None).ok()?.body;
    let TopicSnapshot::Chat(view) = snapshot else {
        return None;
    };
    view.needs_you.first().map(|item| item.id)
}

/// Waits for an open needs-you item, and on timeout says what the chat and its transcript
/// hold instead.
async fn wait_open_item(reader: &Reader, chat: simmr_proto::ChatId) -> simmr_proto::NeedsYouRef {
    let deadline = tokio::time::Instant::now() + WAIT;
    loop {
        if let Some(item) = open_item(reader, chat) {
            return item;
        }
        if tokio::time::Instant::now() >= deadline {
            let view = reader.snapshot(&Topic::Chat(chat), None).unwrap().body;
            let session = match &view {
                TopicSnapshot::Chat(view) => view.session.map(|s| s.session),
                _ => None,
            };
            let transcript = session.map(|session| {
                reader
                    .snapshot(&Topic::Transcript { session, tail: 100 }, None)
                    .unwrap()
                    .body
            });
            panic!("no permission request; chat: {view:?}; transcript: {transcript:?}");
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// Whether a turn ended after `from`.
fn turn_ended(reader: &Reader, from: simmr_proto::JournalPos) -> bool {
    reader
        .events_after(from, 10_000)
        .map(|events| {
            events
                .iter()
                .any(|event| event.event.kind() == simmr_store::EventKind::TurnEnded)
        })
        .unwrap_or(false)
}

#[tokio::test]
#[ignore = "live: runs the real claude binary and spends its account"]
async fn a_live_turn_asks_for_permission_and_continues() {
    if std::env::var_os("SIMMR_LIVE_CLAUDE").is_none() {
        eprintln!("set SIMMR_LIVE_CLAUDE=1 to run the live check");
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("simmr.db");
    let store = Store::open(&path).unwrap();
    let reader = Reader::open(&path).unwrap();
    let setup = AgentSetup {
        driver: Arc::new(ClaudeDriver::new()),
        env: HostEnv {
            binary: binary(),
            vars: std::env::vars_os().collect::<EnvVars>(),
        },
        policy: POLICY,
    };
    let (engine, handle): (Engine, EngineHandle) = Engine::new(EngineParts {
        store,
        agents: vec![setup],
        sink: Arc::new(simmr_engine::NullSink),
        config: EngineConfig::new("laptop", dir.path().join("chats")),
        hooks: Arc::new(NoHooks),
        clock: Arc::new(SystemClock),
    });
    let task = tokio::spawn(engine.run());
    handle.ready().await.unwrap();

    let reply = handle
        .execute(
            ChatCommand::Start(StartChat {
                command: CommandId::generate(),
                host: HostId::LOCAL,
                config: config(),
                message: Message::text(
                    "Fetch https://example.com with the WebFetch tool and tell me the page's \
                     title. Then stop.",
                ),
            }),
            Origin::Desktop,
        )
        .await
        .unwrap();
    let Reply::Created {
        id: AnyId::Chat(chat),
        ..
    } = reply
    else {
        panic!("the chat starts: {reply:?}");
    };
    let start = reader.last_pos().unwrap();

    // The agent asks before running the command; the test allows it once.
    let item = wait_open_item(&reader, chat).await;
    handle
        .execute(
            ChatCommand::Answer(AnswerItem {
                command: CommandId::generate(),
                item,
                answer: Answer::Permission(PermissionDecision::AllowOnce),
            }),
            Origin::Desktop,
        )
        .await
        .unwrap();

    wait_until("the turn's end", || {
        turn_ended(&reader, start).then_some(())
    })
    .await;
    handle.shutdown().await.unwrap();
    let store = task.await.unwrap().unwrap();
    drop(store);
    assert_eq!(
        reader
            .events_after(start, 10_000)
            .unwrap()
            .iter()
            .filter(|event| event.event.kind() == simmr_store::EventKind::NeedsYouRaised)
            .count(),
        1,
        "one prompt, answered once"
    );
}
