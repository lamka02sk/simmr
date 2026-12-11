//! The server's behaviour over a real unix socket, in process, with a memory source.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "tests panic on failure by design"
)]

mod common;

use std::sync::Arc;
use std::time::Duration;

use common::{Client, TestServer, hello};
use simmr_proto::{
    ChatId, ClientMsg, ClientPresence, ClientRole, CommandId, Compact, EndReason, ErrorCode,
    ErrorDetail, ProtoVersion, Reply, Request, RequestId, ServerMsg, SidebarDelta, SidebarView,
    SubId, Target, Topic, TopicDelta, TopicSnapshot,
};
use simmrd::server::Limits;
use simmrd::source::MemorySource;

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

#[tokio::test]
async fn a_slow_subscriber_lags_instead_of_growing_the_queue() {
    let source = sidebar_source();
    let server = TestServer::start(
        source.clone(),
        Limits {
            outbound_bytes: 4 * 1024,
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
    server.stop().await.unwrap();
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
