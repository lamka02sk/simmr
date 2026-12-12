//! The client against a hand-written server, for the frames a real daemon
//! does not produce on demand: gaps, lagging, lost answers.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "tests panic on failure by design"
)]

mod common;

use std::time::Duration;

use common::{
    config, delta, expect_subscribe, next, read_client, serve_handshake, wait_state, write_server,
};
use simmr_client::{
    Client, ConnectError, ConnectionState, DisconnectReason, Outcome, RequestError,
    SubscriptionEvent,
};
use simmr_proto::{
    ClientMsg, ClientPresence, ClientRole, CommandId, Compact, Delivery, EndReason, JournalPos,
    ProtoVersion, Reply, Request, ServerMsg, SidebarView, SubId, Target, Topic, TopicSnapshot,
};
use tokio::io::DuplexStream;
use tokio::net::UnixListener;
use tokio::sync::oneshot;

/// A sidebar snapshot frame.
fn snapshot(sub: SubId, seq: u64) -> ServerMsg {
    ServerMsg::Snapshot {
        sub,
        seq,
        as_of: JournalPos::new(0),
        body: Box::new(TopicSnapshot::Sidebar(SidebarView { chats: Vec::new() })),
    }
}

/// A sidebar delta frame.
fn delta_frame(sub: SubId, seq: u64) -> ServerMsg {
    ServerMsg::Delta {
        sub,
        seq,
        as_of: JournalPos::new(0),
        body: delta("row"),
    }
}

/// A pair of connected in-memory streams.
fn duplex() -> (DuplexStream, DuplexStream) {
    tokio::io::duplex(256 * 1024)
}

#[tokio::test]
async fn a_handshake_that_never_answers_times_out() {
    let (client_side, _server_side) = duplex();
    let mut config = config(ClientRole::Desktop);
    config.handshake_timeout = Duration::from_millis(100);
    let Err(err) = Client::connect_stream(client_side, config).await else {
        panic!("a silent daemon never completes the handshake");
    };
    assert!(matches!(err, ConnectError::Timeout), "{err:?}");
}

#[tokio::test]
async fn a_welcome_with_a_version_we_do_not_speak_is_a_mismatch() {
    let (client_side, mut server_side) = duplex();
    tokio::spawn(async move {
        let mut buffer = Vec::new();
        serve_handshake(&mut server_side, &mut buffer, ProtoVersion::new(0, 9)).await;
        tokio::time::sleep(Duration::from_secs(1)).await;
    });
    let Err(err) = Client::connect_stream(client_side, config(ClientRole::Desktop)).await else {
        panic!("a version we do not speak is refused");
    };
    assert!(
        matches!(err, ConnectError::VersionMismatch { theirs, .. } if theirs == ProtoVersion::new(0, 9)),
        "{err:?}"
    );
}

#[tokio::test]
async fn a_gap_starts_the_subscription_over_with_a_fresh_id() {
    let (client_side, mut server_side) = duplex();
    tokio::spawn(async move {
        let mut buffer = Vec::new();
        serve_handshake(&mut server_side, &mut buffer, ProtoVersion::CURRENT).await;
        let first = expect_subscribe(&mut server_side, &mut buffer).await;
        write_server(&mut server_side, &snapshot(first, 0)).await;
        write_server(&mut server_side, &delta_frame(first, 1)).await;
        // seq 2 is missing: the client must drop its state and subscribe again.
        write_server(&mut server_side, &delta_frame(first, 3)).await;
        let second = expect_subscribe(&mut server_side, &mut buffer).await;
        assert_ne!(first, second, "a fresh id, not the broken one");
        write_server(&mut server_side, &snapshot(second, 0)).await;
        // A frame for the old id is ignored.
        write_server(&mut server_side, &delta_frame(first, 4)).await;
        write_server(&mut server_side, &delta_frame(second, 1)).await;
        tokio::time::sleep(Duration::from_secs(1)).await;
    });

    let client = Client::connect_stream(client_side, config(ClientRole::Desktop))
        .await
        .unwrap();
    let mut sub = client.subscribe(Topic::Sidebar);
    let mut events = Vec::new();
    for _ in 0..4 {
        events.push(next(&mut sub).await);
    }
    assert!(matches!(
        events[0],
        SubscriptionEvent::Snapshot { seq: 0, .. }
    ));
    assert!(matches!(events[1], SubscriptionEvent::Delta { seq: 1, .. }));
    assert!(
        matches!(events[2], SubscriptionEvent::Snapshot { seq: 0, .. }),
        "the gap was recovered with a snapshot: {:?}",
        events[2]
    );
    assert!(matches!(events[3], SubscriptionEvent::Delta { seq: 1, .. }));
    client.close().await;
}

#[tokio::test]
async fn a_lagging_subscription_is_subscribed_again() {
    let (client_side, mut server_side) = duplex();
    tokio::spawn(async move {
        let mut buffer = Vec::new();
        serve_handshake(&mut server_side, &mut buffer, ProtoVersion::CURRENT).await;
        let first = expect_subscribe(&mut server_side, &mut buffer).await;
        write_server(&mut server_side, &snapshot(first, 0)).await;
        write_server(
            &mut server_side,
            &ServerMsg::SubscriptionEnded {
                sub: first,
                reason: EndReason::Lagging,
            },
        )
        .await;
        let second = expect_subscribe(&mut server_side, &mut buffer).await;
        assert_ne!(first, second);
        write_server(&mut server_side, &snapshot(second, 0)).await;
        tokio::time::sleep(Duration::from_secs(1)).await;
    });

    let client = Client::connect_stream(client_side, config(ClientRole::Desktop))
        .await
        .unwrap();
    let mut sub = client.subscribe(Topic::Sidebar);
    assert!(matches!(
        next(&mut sub).await,
        SubscriptionEvent::Snapshot { seq: 0, .. }
    ));
    assert!(
        matches!(
            next(&mut sub).await,
            SubscriptionEvent::Snapshot { seq: 0, .. }
        ),
        "lagging is not the end: it resubscribes"
    );
    client.close().await;
}

#[tokio::test]
async fn a_terminal_end_reason_is_surfaced() {
    let (client_side, mut server_side) = duplex();
    tokio::spawn(async move {
        let mut buffer = Vec::new();
        serve_handshake(&mut server_side, &mut buffer, ProtoVersion::CURRENT).await;
        let sub = expect_subscribe(&mut server_side, &mut buffer).await;
        write_server(
            &mut server_side,
            &ServerMsg::SubscriptionEnded {
                sub,
                reason: EndReason::Forbidden,
            },
        )
        .await;
        tokio::time::sleep(Duration::from_secs(1)).await;
    });

    let client = Client::connect_stream(client_side, config(ClientRole::Desktop))
        .await
        .unwrap();
    let mut sub = client.subscribe(Topic::Sidebar);
    assert_eq!(
        next(&mut sub).await,
        SubscriptionEvent::Ended {
            reason: EndReason::Forbidden
        }
    );
    assert_eq!(sub.next().await, None);
    client.close().await;
}

#[tokio::test]
async fn a_cancelled_request_does_not_take_the_next_answer() {
    let (client_side, mut server_side) = duplex();
    let (first_read, read_first) = oneshot::channel();
    let (go, wait_go) = oneshot::channel::<()>();
    tokio::spawn(async move {
        let mut buffer = Vec::new();
        serve_handshake(&mut server_side, &mut buffer, ProtoVersion::CURRENT).await;
        let Some(ClientMsg::Request { id: first, .. }) =
            read_client(&mut server_side, &mut buffer).await
        else {
            panic!("the first request");
        };
        let _ = first_read.send(());
        let _ = wait_go.await;
        // The caller stopped waiting for this one.
        write_server(
            &mut server_side,
            &ServerMsg::Response {
                id: first,
                result: Ok(Reply::Done),
            },
        )
        .await;
        let Some(ClientMsg::Request { id: second, .. }) =
            read_client(&mut server_side, &mut buffer).await
        else {
            panic!("the second request");
        };
        write_server(
            &mut server_side,
            &ServerMsg::Response {
                id: second,
                result: Ok(Reply::Accepted {
                    pos: JournalPos::new(3),
                    delivery: Delivery::Applied,
                }),
            },
        )
        .await;
    });

    let client = Client::connect_stream(client_side, config(ClientRole::Desktop))
        .await
        .unwrap();
    let presence = |focused| {
        Request::ClientPresence(ClientPresence {
            focused,
            view: None,
        })
    };
    let mut first = Box::pin(client.request(presence(true)));
    tokio::select! {
        _ = &mut first => panic!("the fake server has not answered yet"),
        _ = read_first => {}
    }
    drop(first);
    let _ = go.send(());
    let second = client.request(presence(false)).await.unwrap();
    assert_eq!(
        second,
        Reply::Accepted {
            pos: JournalPos::new(3),
            delivery: Delivery::Applied
        },
        "the second request got its own answer"
    );
    client.close().await;
}

#[tokio::test]
async fn a_command_retried_after_a_reconnect_keeps_its_id() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("fake.sock");
    let listener = UnixListener::bind(&path).unwrap();
    let server = tokio::spawn(async move {
        // The first connection is cut after the request, before any answer.
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut buffer = Vec::new();
        serve_handshake(&mut stream, &mut buffer, ProtoVersion::CURRENT).await;
        let Some(ClientMsg::Request { body, .. }) = read_client(&mut stream, &mut buffer).await
        else {
            panic!("the first request");
        };
        let first = body.command().expect("a command id");
        drop(stream);

        // The retry on the next connection carries the same request.
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut buffer = Vec::new();
        serve_handshake(&mut stream, &mut buffer, ProtoVersion::CURRENT).await;
        let Some(ClientMsg::Request { id, body }) = read_client(&mut stream, &mut buffer).await
        else {
            panic!("the retried request");
        };
        assert_eq!(body.command(), Some(first), "the command id is reused");
        write_server(
            &mut stream,
            &ServerMsg::Response {
                id,
                result: Ok(Reply::Done),
            },
        )
        .await;
        first
    });

    let client = Client::connect(&path, config(ClientRole::Desktop))
        .await
        .unwrap();
    let compact = Compact {
        command: CommandId::generate(),
        target: Target::Chat(simmr_proto::ChatId::generate()),
    };
    let first = client.request(Request::Compact(compact)).await;
    let RequestError::Disconnected { outcome } = first.unwrap_err() else {
        panic!("the lost answer is a disconnect");
    };
    assert_eq!(outcome, Outcome::Unknown, "the command may have run");

    let mut answer = Err(RequestError::Closed);
    for _ in 0..100 {
        match client.request(Request::Compact(compact)).await {
            Ok(reply) => {
                answer = Ok(reply);
                break;
            }
            Err(RequestError::Disconnected { .. }) => {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            Err(err) => panic!("unexpected: {err:?}"),
        }
    }
    assert_eq!(answer.unwrap(), Reply::Done);
    assert_eq!(server.await.unwrap(), compact.command);
    client.close().await;
}

#[tokio::test]
async fn a_stream_connection_ends_without_reconnecting() {
    let (client_side, mut server_side) = duplex();
    tokio::spawn(async move {
        let mut buffer = Vec::new();
        serve_handshake(&mut server_side, &mut buffer, ProtoVersion::CURRENT).await;
    });
    let client = Client::connect_stream(client_side, config(ClientRole::Desktop))
        .await
        .unwrap();
    wait_state(&client, |state| {
        matches!(state, ConnectionState::Disconnected { .. })
    })
    .await;
    assert_eq!(
        *client.state().borrow(),
        ConnectionState::Disconnected {
            reason: DisconnectReason::Closed
        },
        "a stream cannot be reopened, so it stops instead of retrying"
    );
}
