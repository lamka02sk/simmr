//! A chat driven through the daemon's own `serve`, with a fake agent and the real client:
//! create a chat, send a message, watch the transcript stream.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "tests panic on failure by design"
)]

use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use simmr_client::{Client, ClientConfig, Subscription, SubscriptionEvent};
use simmr_driver::fake::{Expect, FakeScript, ScriptStep};
use simmr_driver::{
    AgentVersion, BlockBody, DriverEvent, EnvVars, FakeDriver, HostEnv, InputId, ItemKey, TurnCost,
    TurnEnd, VersionPolicy,
};
use simmr_engine::AgentSetup;
use simmr_proto::{
    AgentKind, ClientRole, CommandId, HostId, ItemBody, ItemState, Message, ModelId,
    PermissionMode, Reply, Request, SendMessage, SessionConfig, Shutdown, StartChat, Topic,
    TopicDelta, TopicSnapshot, TranscriptDelta, Usage,
};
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

/// One turn that answers input `n` with `chunks` streamed and then completed.
fn turn(n: u128, message: &str, chunks: &[&str]) -> Vec<ScriptStep> {
    let mut steps = vec![
        ScriptStep::Expect(Expect::Send),
        ScriptStep::Emit {
            emit: DriverEvent::TurnStarted {
                inputs: vec![input(n)],
            },
            delay_ms: 0,
        },
    ];
    for chunk in chunks {
        steps.push(ScriptStep::Emit {
            emit: DriverEvent::TextDelta {
                item: block(message),
                text: (*chunk).to_owned(),
                parent: None,
            },
            delay_ms: 0,
        });
    }
    steps.push(ScriptStep::Emit {
        emit: DriverEvent::ItemCompleted {
            item: block(message),
            body: BlockBody::Text {
                text: chunks.concat(),
            },
            parent: None,
        },
        delay_ms: 0,
    });
    steps.push(ScriptStep::Emit {
        emit: DriverEvent::TurnEnded {
            inputs: vec![input(n)],
            reason: TurnEnd::Completed,
            usage: Usage::default(),
            cost: TurnCost::None,
            duration_ms: 10,
        },
        delay_ms: 0,
    });
    steps
}

fn script() -> FakeScript {
    let steps = turn(1, "m1", &["Hel", "lo"])
        .into_iter()
        .chain(turn(2, "m2", &["Stre", "amed"]))
        .collect::<Vec<_>>();
    FakeScript::from_steps(steps)
}

fn agents() -> AgentFactory {
    let fake = FakeDriver::new(script());
    Arc::new(move |_reaper| {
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

#[tokio::test]
async fn a_client_creates_a_chat_sends_a_message_and_watches_it_stream() {
    let dir = tempfile::tempdir().unwrap();
    // `serve` refuses a socket directory others can reach.
    std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    let socket = dir.path().join("simmrd.sock");
    let options = ServeOptions {
        data_dir: Some(dir.path().join("data")),
    };
    let daemon = tokio::spawn(serve_with(
        options,
        Some(socket.clone()),
        Activation::default(),
        agents(),
        Some(dir.path().join("logs")),
    ));
    for _ in 0..500 {
        if socket.exists() {
            break;
        }
        assert!(!daemon.is_finished(), "serve ended early");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    let client = Client::connect(&socket, ClientConfig::new(ClientRole::Desktop))
        .await
        .unwrap();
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
        id: simmr_proto::AnyId::Chat(chat),
        ..
    } = created
    else {
        panic!("a chat is created: {created:?}");
    };

    let mut chat_sub = client.subscribe(Topic::Chat(chat));
    let session = loop {
        match next(&mut chat_sub).await {
            SubscriptionEvent::Snapshot {
                body: TopicSnapshot::Chat(view),
                ..
            } if view.session.is_some() => break view.session.unwrap().session,
            SubscriptionEvent::Delta {
                body: TopicDelta::Chat(simmr_proto::ChatDelta::SessionChanged(Some(session))),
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
