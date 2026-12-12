//! The server's behaviour over a real unix socket, in process, with a memory source.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "tests panic on failure by design"
)]

mod common;

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use common::{Client, HandshakeRejected, TestServer, hello};
use simmr_proto::{
    ChatId, ClientMsg, ClientPresence, ClientRole, CommandId, Compact, EndReason, ErrorCode,
    ErrorDetail, ProtoVersion, Reply, Request, RequestId, Resume, ServerMsg, SidebarDelta,
    SidebarView, SubId, Target, Topic, TopicDelta, TopicSnapshot,
};
use simmrd::server::Limits;
use simmrd::source::{Delta, MemorySource, Snapshot, SourceError, SourceEvent, TopicSource};
use tokio::sync::broadcast;

fn row(title: &str) -> simmr_proto::ChatRow {
    simmr_proto::ChatRow {
        id: ChatId::generate(),
        title: title.to_owned(),
        last_activity: simmr_proto::Timestamp::new(1),
        activity: simmr_proto::ChatActivity::Idle,
        open_needs_you: 0,
    }
}

fn delta(title: &str) -> TopicDelta {
    TopicDelta::Sidebar(SidebarDelta::ChatUpserted(row(title)))
}

fn sidebar_source() -> Arc<MemorySource> {
    let source = Arc::new(MemorySource::new());
    source
        .set_view(
            Topic::Sidebar,
            TopicSnapshot::Sidebar(SidebarView { chats: Vec::new() }),
        )
        .unwrap();
    source
}

#[tokio::test]
async fn the_handshake_accepts_a_compatible_client() {
    let server = TestServer::start(sidebar_source(), Limits::default())
        .await
        .unwrap();
    let client = Client::connect(&server.socket).await.unwrap();
    assert_eq!(client.welcome.role, ClientRole::Desktop);
    assert_eq!(client.welcome.proto, ProtoVersion::CURRENT);
    assert_eq!(client.welcome.app_version, "0.0.0-test");
    server.stop().await.unwrap();
}

#[tokio::test]
async fn a_version_mismatch_is_rejected() {
    let server = TestServer::start(sidebar_source(), Limits::default())
        .await
        .unwrap();
    let result = Client::hello(
        &server.socket,
        hello(ClientRole::Desktop, ProtoVersion::new(0, 1)),
    )
    .await;
    let Err(err) = result else {
        panic!("a different version must be rejected");
    };
    assert!(err.to_string().contains("rejected"), "{err}");
    server.stop().await.unwrap();
}

#[tokio::test]
async fn a_role_the_peer_process_may_not_claim_is_rejected() {
    let server = TestServer::start(sidebar_source(), Limits::default())
        .await
        .unwrap();
    // The test process is not a descendant of the server's process, so it cannot be an agent.
    let result = Client::hello(
        &server.socket,
        hello(ClientRole::Mcp, ProtoVersion::CURRENT),
    )
    .await;
    let Err(err) = result else {
        panic!("the mcp role must be rejected");
    };
    assert!(err.to_string().contains("rejected"), "{err}");
    server.stop().await.unwrap();
}

/// Helper process: when the environment names a socket, it claims the desktop role there,
/// which a process inside the daemon's tree may not have. Exits 42 only if it is refused as
/// unauthorized, so the caller can tell a refusal from a helper that never ran.
#[tokio::test]
async fn descendant_helper() {
    let Ok(socket) = std::env::var("SIMMR_TEST_DESCENDANT_SOCKET") else {
        return;
    };
    let result = Client::hello(
        Path::new(&socket),
        hello(ClientRole::Desktop, ProtoVersion::CURRENT),
    )
    .await;
    std::process::exit(match result {
        Err(err)
            if err
                .downcast_ref::<common::HandshakeRejected>()
                .is_some_and(|rejected| rejected.0 == ErrorCode::Unauthorized) =>
        {
            42
        }
        _ => 1,
    });
}

// The server runs on this runtime while the test waits for the child, so it needs a second
// worker for the server's tasks.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_descendant_process_may_not_claim_desktop() {
    let server = TestServer::start(sidebar_source(), Limits::default())
        .await
        .unwrap();
    // The child runs the helper test above; being a child of this process, it is inside the
    // tree of the server, which lives here too.
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "descendant_helper", "--quiet"])
        .env("SIMMR_TEST_DESCENDANT_SOCKET", &server.socket)
        .status()
        .unwrap();
    assert_eq!(
        status.code(),
        Some(42),
        "the descendant's desktop claim was refused as unauthorized"
    );
    server.stop().await.unwrap();
}

#[tokio::test]
async fn requests_are_answered_and_unsupported_ones_get_typed_errors() {
    let server = TestServer::start(sidebar_source(), Limits::default())
        .await
        .unwrap();
    let mut client = Client::connect(&server.socket).await.unwrap();

    let answer = client
        .request(
            RequestId::new(7),
            Request::ClientPresence(ClientPresence {
                focused: true,
                view: None,
            }),
        )
        .await
        .unwrap();
    assert_eq!(
        answer,
        ServerMsg::Response {
            id: RequestId::new(7),
            result: Ok(Reply::Done)
        }
    );

    let answer = client
        .request(
            RequestId::new(8),
            Request::Compact(Compact {
                command: CommandId::generate(),
                target: Target::Chat(ChatId::generate()),
            }),
        )
        .await
        .unwrap();
    let ServerMsg::Response {
        result: Err(err), ..
    } = answer
    else {
        panic!("compact has no engine yet");
    };
    assert_eq!(err.code, ErrorCode::Unsupported);

    client.send(ClientMsg::Ping { nonce: 9 }).await.unwrap();
    assert_eq!(
        client.next().await.unwrap(),
        Some(ServerMsg::Pong { nonce: 9 })
    );
    server.stop().await.unwrap();
}

#[tokio::test]
async fn an_unknown_request_kind_is_answered_not_dropped() {
    let server = TestServer::start(sidebar_source(), Limits::default())
        .await
        .unwrap();
    let mut client = Client::connect(&server.socket).await.unwrap();
    client
        .send_value(&serde_json::json!({
            "Request": { "id": 11, "body": { "Teleport": { "to": "moon" } } }
        }))
        .await
        .unwrap();
    let answer = client.next().await.unwrap();
    let Some(ServerMsg::Response {
        id,
        result: Err(err),
    }) = answer
    else {
        panic!("an unknown request gets a typed error");
    };
    assert_eq!(id, RequestId::new(11));
    assert_eq!(err.code, ErrorCode::BadRequest);
    // The connection is still usable.
    client.send(ClientMsg::Ping { nonce: 3 }).await.unwrap();
    assert_eq!(
        client.next().await.unwrap(),
        Some(ServerMsg::Pong { nonce: 3 })
    );
    server.stop().await.unwrap();
}

#[tokio::test]
async fn a_malformed_request_body_is_answered_not_dropped() {
    let server = TestServer::start(sidebar_source(), Limits::default())
        .await
        .unwrap();
    let mut client = Client::connect(&server.socket).await.unwrap();
    client
        .send_value(&serde_json::json!({
            "Request": { "id": 12, "body": { "SendMessage": { "chat": 1 } } }
        }))
        .await
        .unwrap();
    let Some(ServerMsg::Response {
        id,
        result: Err(err),
    }) = client.next().await.unwrap()
    else {
        panic!("a malformed body gets a typed error");
    };
    assert_eq!(id, RequestId::new(12));
    assert_eq!(err.code, ErrorCode::BadRequest);
    server.stop().await.unwrap();
}

#[tokio::test]
async fn a_request_the_role_may_not_send_is_forbidden() {
    let server = TestServer::start(sidebar_source(), Limits::default())
        .await
        .unwrap();
    let mut client = Client::hello(
        &server.socket,
        hello(ClientRole::Ctl, ProtoVersion::CURRENT),
    )
    .await
    .unwrap();
    let answer = client
        .request(
            RequestId::new(1),
            Request::ClientPresence(ClientPresence {
                focused: false,
                view: None,
            }),
        )
        .await
        .unwrap();
    let ServerMsg::Response {
        result: Err(err), ..
    } = answer
    else {
        panic!("ctl may not report presence");
    };
    assert_eq!(err.code, ErrorCode::Forbidden);
    assert!(matches!(err.detail, Some(ErrorDetail::MissingRole { .. })));
    server.stop().await.unwrap();
}

#[tokio::test]
async fn two_clients_are_served_at_once() {
    let server = TestServer::start(sidebar_source(), Limits::default())
        .await
        .unwrap();
    let mut first = Client::connect(&server.socket).await.unwrap();
    let mut second = Client::connect(&server.socket).await.unwrap();
    first.send(ClientMsg::Ping { nonce: 1 }).await.unwrap();
    second.send(ClientMsg::Ping { nonce: 2 }).await.unwrap();
    assert_eq!(
        first.next().await.unwrap(),
        Some(ServerMsg::Pong { nonce: 1 })
    );
    assert_eq!(
        second.next().await.unwrap(),
        Some(ServerMsg::Pong { nonce: 2 })
    );
    server.stop().await.unwrap();
}

#[tokio::test]
async fn a_subscription_gets_a_snapshot_then_every_later_delta() {
    let source = sidebar_source();
    let server = TestServer::start(source.clone(), Limits::default())
        .await
        .unwrap();
    // This change is before the snapshot, so the snapshot holds it and it is not repeated.
    let before = source.publish(Topic::Sidebar, delta("before")).unwrap();

    let mut client = Client::connect(&server.socket).await.unwrap();
    client
        .send(ClientMsg::Subscribe {
            sub: SubId::new(3),
            topic: Topic::Sidebar,
            resume: None,
        })
        .await
        .unwrap();
    let Some(ServerMsg::Snapshot { seq, as_of, .. }) = client.next().await.unwrap() else {
        panic!("the first frame is the snapshot");
    };
    assert_eq!(seq, 0);
    assert_eq!(as_of, before);

    let mut positions = Vec::new();
    for title in ["one", "two", "three"] {
        positions.push(source.publish(Topic::Sidebar, delta(title)).unwrap());
    }
    for (index, position) in positions.iter().enumerate() {
        let Some(ServerMsg::Delta {
            sub,
            seq,
            as_of,
            body,
        }) = client.next().await.unwrap()
        else {
            panic!("expected a delta");
        };
        assert_eq!(sub, SubId::new(3));
        assert_eq!(seq, u64::try_from(index).unwrap() + 1);
        assert_eq!(as_of, *position, "no gap and no duplicate");
        assert!(matches!(
            body,
            TopicDelta::Sidebar(SidebarDelta::ChatUpserted(_))
        ));
    }
    server.stop().await.unwrap();
}

/// A source whose snapshot publishes a change while it is being read: the change lands
/// after the subscription started listening, so it is queued, and the snapshot already
/// holds it.
struct MidCallSource {
    inner: Arc<MemorySource>,
}

impl TopicSource for MidCallSource {
    fn snapshot(&self, topic: &Topic, resume: Option<Resume>) -> Result<Snapshot, SourceError> {
        self.inner
            .publish(Topic::Sidebar, delta("during snapshot"))?;
        self.inner.snapshot(topic, resume)
    }

    fn deltas(
        &self,
        topic: &Topic,
        event: &SourceEvent,
    ) -> Result<std::sync::Arc<[Delta]>, SourceError> {
        self.inner.deltas(topic, event)
    }

    fn subscribe(&self) -> broadcast::Receiver<SourceEvent> {
        self.inner.subscribe()
    }
}

#[tokio::test]
async fn a_change_inside_the_snapshot_is_not_sent_twice() {
    let inner = sidebar_source();
    let server = TestServer::start(
        Arc::new(MidCallSource {
            inner: Arc::clone(&inner),
        }),
        Limits::default(),
    )
    .await
    .unwrap();
    let mut client = Client::connect(&server.socket).await.unwrap();
    client
        .send(ClientMsg::Subscribe {
            sub: SubId::new(1),
            topic: Topic::Sidebar,
            resume: None,
        })
        .await
        .unwrap();
    let Some(ServerMsg::Snapshot { as_of, .. }) = client.next().await.unwrap() else {
        panic!("expected the snapshot");
    };
    assert_eq!(as_of, simmr_proto::JournalPos::new(1));

    // The queued change at position 1 is skipped; a ping is answered before anything else.
    client.send(ClientMsg::Ping { nonce: 1 }).await.unwrap();
    assert_eq!(
        client.next().await.unwrap(),
        Some(ServerMsg::Pong { nonce: 1 })
    );
    inner.publish(Topic::Sidebar, delta("after")).unwrap();
    let Some(ServerMsg::Delta { seq, as_of, .. }) = client.next().await.unwrap() else {
        panic!("expected the later delta");
    };
    assert_eq!(seq, 1);
    assert_eq!(as_of, simmr_proto::JournalPos::new(2));
    server.stop().await.unwrap();
}

#[tokio::test]
async fn a_slow_subscriber_lags_and_can_subscribe_again() {
    let source = sidebar_source();
    let server = TestServer::start(
        source.clone(),
        Limits {
            outbound_bytes: 4 * 1024,
            ..Limits::default()
        },
    )
    .await
    .unwrap();
    let mut client = Client::connect(&server.socket).await.unwrap();
    client
        .send(ClientMsg::Subscribe {
            sub: SubId::new(1),
            topic: Topic::Sidebar,
            resume: None,
        })
        .await
        .unwrap();
    assert!(matches!(
        client.next().await.unwrap(),
        Some(ServerMsg::Snapshot { .. })
    ));

    // Do not read while these pile up: the socket, then the bounded queue, fill.
    let title = "x".repeat(4 * 1024);
    for _ in 0..200 {
        source.publish(Topic::Sidebar, delta(&title)).unwrap();
    }

    let mut deltas = 0u64;
    loop {
        let next = tokio::time::timeout(Duration::from_secs(10), client.next())
            .await
            .expect("the subscription ends instead of hanging")
            .unwrap();
        match next {
            Some(ServerMsg::Delta { seq, .. }) => {
                assert_eq!(seq, deltas + 1);
                deltas += 1;
            }
            Some(ServerMsg::SubscriptionEnded { reason, .. }) => {
                assert_eq!(reason, EndReason::Lagging);
                break;
            }
            _other => panic!("unexpected frame"),
        }
    }
    assert!(deltas < 200, "deltas were dropped, not buffered: {deltas}");

    // The same id starts over with a fresh snapshot.
    client
        .send(ClientMsg::Subscribe {
            sub: SubId::new(1),
            topic: Topic::Sidebar,
            resume: None,
        })
        .await
        .unwrap();
    let Some(ServerMsg::Snapshot { sub, seq, .. }) = client.next().await.unwrap() else {
        panic!("a resubscribe starts with a snapshot");
    };
    assert_eq!(sub, SubId::new(1));
    assert_eq!(seq, 0);
    server.stop().await.unwrap();
}

#[tokio::test]
async fn subscriptions_are_capped_per_connection() {
    let server = TestServer::start(
        sidebar_source(),
        Limits {
            max_subscriptions: 2,
            ..Limits::default()
        },
    )
    .await
    .unwrap();
    let mut client = Client::connect(&server.socket).await.unwrap();
    for sub in 1..=2 {
        client
            .send(ClientMsg::Subscribe {
                sub: SubId::new(sub),
                topic: Topic::Sidebar,
                resume: None,
            })
            .await
            .unwrap();
        assert!(matches!(
            client.next().await.unwrap(),
            Some(ServerMsg::Snapshot { .. })
        ));
    }
    client
        .send(ClientMsg::Subscribe {
            sub: SubId::new(3),
            topic: Topic::Sidebar,
            resume: None,
        })
        .await
        .unwrap();
    assert_eq!(
        client.next().await.unwrap(),
        Some(ServerMsg::SubscriptionEnded {
            sub: SubId::new(3),
            reason: EndReason::Forbidden
        })
    );
    server.stop().await.unwrap();
}

#[tokio::test]
async fn a_snapshot_over_the_byte_budget_is_still_sent() {
    let source = Arc::new(MemorySource::new());
    source
        .set_view(
            Topic::Sidebar,
            TopicSnapshot::Sidebar(SidebarView {
                chats: vec![row(&"x".repeat(4 * 1024))],
            }),
        )
        .unwrap();
    let server = TestServer::start(
        source,
        Limits {
            outbound_bytes: 1024,
            ..Limits::default()
        },
    )
    .await
    .unwrap();
    let mut client = Client::connect(&server.socket).await.unwrap();
    client
        .send(ClientMsg::Subscribe {
            sub: SubId::new(1),
            topic: Topic::Sidebar,
            resume: None,
        })
        .await
        .unwrap();
    // The snapshot is larger than the whole budget, but an empty queue takes it: ending
    // the subscription instead would make the client resubscribe forever.
    assert!(matches!(
        client.next().await.unwrap(),
        Some(ServerMsg::Snapshot { seq: 0, .. })
    ));
    server.stop().await.unwrap();
}

#[tokio::test]
async fn connections_are_capped() {
    let server = TestServer::start(
        sidebar_source(),
        Limits {
            max_connections: 2,
            ..Limits::default()
        },
    )
    .await
    .unwrap();
    let first = Client::connect(&server.socket).await.unwrap();
    let _second = Client::connect(&server.socket).await.unwrap();
    let third = tokio::time::timeout(Duration::from_secs(2), Client::connect(&server.socket))
        .await
        .expect("the third connection is refused, not left hanging");
    let Err(third) = third else {
        panic!("the third connection is over the cap");
    };
    assert!(
        third
            .downcast_ref::<HandshakeRejected>()
            .is_some_and(|rejected| rejected.0 == ErrorCode::Busy),
        "the refusal is a typed Busy: {third}"
    );

    drop(first);
    // The slot is freed when the finished task is reaped; retry briefly.
    let mut reconnected = false;
    for _ in 0..50 {
        if Client::connect(&server.socket).await.is_ok() {
            reconnected = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(reconnected, "a freed slot is reused");
    server.stop().await.unwrap();
}

#[tokio::test]
async fn a_garbage_frame_gets_eof_promptly() {
    let server = TestServer::start(sidebar_source(), Limits::default())
        .await
        .unwrap();
    let mut client = Client::connect(&server.socket).await.unwrap();
    // A well-formed length header with a payload that is not a message.
    client.send_bytes(&[0, 0, 0, 1, 0xff]).await.unwrap();
    let next = tokio::time::timeout(Duration::from_secs(2), client.next())
        .await
        .expect("the daemon closes instead of leaking the connection")
        .unwrap();
    assert_eq!(next, None);
    server.stop().await.unwrap();
}

#[tokio::test]
async fn a_clean_close_is_prompt() {
    let server = TestServer::start(sidebar_source(), Limits::default())
        .await
        .unwrap();
    let client = Client::connect(&server.socket).await.unwrap();
    drop(client);
    let started = std::time::Instant::now();
    tokio::time::sleep(Duration::from_millis(50)).await;
    server.stop().await.unwrap();
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "no full write timeout on a clean close: {:?}",
        started.elapsed()
    );
}

#[tokio::test]
async fn shutdown_tells_open_connections_and_closes_them() {
    let server = TestServer::start(sidebar_source(), Limits::default())
        .await
        .unwrap();
    let mut client = Client::connect(&server.socket).await.unwrap();
    server.shutdown.trigger();
    assert_eq!(
        client.next().await.unwrap(),
        Some(ServerMsg::Notice(simmr_proto::Notice::ShuttingDown {
            restart: false
        }))
    );
    assert_eq!(client.next().await.unwrap(), None, "then the daemon closes");
    server.task.await.unwrap().unwrap();
}

#[tokio::test]
async fn an_unsubscribe_stops_the_deltas() {
    let source = sidebar_source();
    let server = TestServer::start(source.clone(), Limits::default())
        .await
        .unwrap();
    let mut client = Client::connect(&server.socket).await.unwrap();
    client
        .send(ClientMsg::Subscribe {
            sub: SubId::new(5),
            topic: Topic::Sidebar,
            resume: None,
        })
        .await
        .unwrap();
    assert!(matches!(
        client.next().await.unwrap(),
        Some(ServerMsg::Snapshot { .. })
    ));
    client
        .send(ClientMsg::Unsubscribe { sub: SubId::new(5) })
        .await
        .unwrap();
    // The ping is processed after the unsubscribe, so the subscription is gone when the
    // next delta is published.
    client.send(ClientMsg::Ping { nonce: 4 }).await.unwrap();
    assert_eq!(
        client.next().await.unwrap(),
        Some(ServerMsg::Pong { nonce: 4 })
    );
    source.publish(Topic::Sidebar, delta("ignored")).unwrap();
    client.send(ClientMsg::Ping { nonce: 5 }).await.unwrap();
    assert_eq!(
        client.next().await.unwrap(),
        Some(ServerMsg::Pong { nonce: 5 })
    );
    server.stop().await.unwrap();
}
