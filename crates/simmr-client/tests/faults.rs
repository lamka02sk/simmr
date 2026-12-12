//! The client against a hand-written server, for the frames a real daemon
//! does not produce on demand: gaps, lagging, lost answers.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "tests panic on failure by design"
)]

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use common::{
    close, config, delta, expect_subscribe, next, read_client, serve_handshake, wait_state,
    write_server,
};
use simmr_client::{
    Client, ConnectError, ConnectionState, DisconnectReason, Outcome, ReconnectPolicy,
    RequestError, SubscriptionEvent,
};
use simmr_proto::{
    ClientMsg, ClientPresence, ClientRole, CommandId, Compact, Delivery, EndReason, ErrorCode,
    JournalPos, Notice, ProtoVersion, Rejected, Reply, Request, ServerMsg, SidebarView, SubId,
    Target, Topic, TopicSnapshot, preamble,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream};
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
    close(client).await;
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
    close(client).await;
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
    close(client).await;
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
    close(client).await;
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
    close(client).await;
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

#[tokio::test]
async fn a_slow_consumer_is_resynced_and_the_old_subscription_ends() {
    let (client_side, mut server_side) = duplex();
    let server = tokio::spawn(async move {
        let mut buffer = Vec::new();
        serve_handshake(&mut server_side, &mut buffer, ProtoVersion::CURRENT).await;
        let first = expect_subscribe(&mut server_side, &mut buffer).await;
        write_server(&mut server_side, &snapshot(first, 0)).await;
        for seq in 1..=10 {
            write_server(&mut server_side, &delta_frame(first, seq)).await;
        }
        // The answer comes after every delta was written, so the consumer's
        // buffer has overflowed by the time the test reads.
        let Some(ClientMsg::Request { id, .. }) = read_client(&mut server_side, &mut buffer).await
        else {
            panic!("the presence request");
        };
        write_server(
            &mut server_side,
            &ServerMsg::Response {
                id,
                result: Ok(Reply::Done),
            },
        )
        .await;
        // The lagging consumer ends the old subscription before starting a new one.
        let Some(ClientMsg::Unsubscribe { sub }) = read_client(&mut server_side, &mut buffer).await
        else {
            panic!("the old subscription is ended");
        };
        assert_eq!(sub, first);
        let second = expect_subscribe(&mut server_side, &mut buffer).await;
        assert_ne!(first, second);
        write_server(&mut server_side, &snapshot(second, 0)).await;
        write_server(&mut server_side, &delta_frame(second, 1)).await;
    });

    let mut config = config(ClientRole::Desktop);
    config.subscription_capacity = 2;
    let client = Client::connect_stream(client_side, config).await.unwrap();
    let mut sub = client.subscribe(Topic::Sidebar);
    // Do not read while the deltas arrive; the request's answer is the gate
    // that says they are all in the buffer already.
    let presence = Request::ClientPresence(ClientPresence {
        focused: true,
        view: None,
    });
    assert_eq!(client.request(presence).await.unwrap(), Reply::Done);

    // Nothing from before the resync reaches the consumer: the first event is
    // the next snapshot, and the sequence is contiguous after it.
    let first_event = next(&mut sub).await;
    assert!(
        matches!(first_event, SubscriptionEvent::Snapshot { seq: 0, .. }),
        "{first_event:?}"
    );
    let event = next(&mut sub).await;
    assert!(
        matches!(event, SubscriptionEvent::Delta { seq: 1, .. }),
        "{event:?}"
    );
    server.await.unwrap();
    close(client).await;
}

#[tokio::test]
async fn a_duplicate_delta_starts_the_subscription_over() {
    let (client_side, mut server_side) = duplex();
    let server = tokio::spawn(async move {
        let mut buffer = Vec::new();
        serve_handshake(&mut server_side, &mut buffer, ProtoVersion::CURRENT).await;
        let first = expect_subscribe(&mut server_side, &mut buffer).await;
        write_server(&mut server_side, &snapshot(first, 0)).await;
        write_server(&mut server_side, &delta_frame(first, 1)).await;
        // The same seq twice: state was lost, so start over.
        write_server(&mut server_side, &delta_frame(first, 1)).await;
        let second = expect_subscribe(&mut server_side, &mut buffer).await;
        assert_ne!(first, second);
        write_server(&mut server_side, &snapshot(second, 0)).await;
    });

    let client = Client::connect_stream(client_side, config(ClientRole::Desktop))
        .await
        .unwrap();
    let mut sub = client.subscribe(Topic::Sidebar);
    assert!(matches!(
        next(&mut sub).await,
        SubscriptionEvent::Snapshot { seq: 0, .. }
    ));
    assert!(matches!(
        next(&mut sub).await,
        SubscriptionEvent::Delta { seq: 1, .. }
    ));
    assert!(
        matches!(
            next(&mut sub).await,
            SubscriptionEvent::Snapshot { seq: 0, .. }
        ),
        "a duplicate is recovered with a snapshot"
    );
    server.await.unwrap();
    close(client).await;
}

#[tokio::test]
async fn a_shutdown_notice_is_the_disconnect_reason() {
    let (client_side, mut server_side) = duplex();
    tokio::spawn(async move {
        let mut buffer = Vec::new();
        serve_handshake(&mut server_side, &mut buffer, ProtoVersion::CURRENT).await;
        write_server(
            &mut server_side,
            &ServerMsg::Notice(Notice::ShuttingDown { restart: false }),
        )
        .await;
    });
    let client = Client::connect_stream(client_side, config(ClientRole::Desktop))
        .await
        .unwrap();
    wait_state(&client, |state| {
        matches!(
            state,
            ConnectionState::Disconnected {
                reason: DisconnectReason::ShuttingDown { restart: false }
            }
        )
    })
    .await;
}

#[tokio::test]
async fn a_refusal_on_reconnect_is_final() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("fake.sock");
    let listener = UnixListener::bind(&path).unwrap();
    let accepted = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&accepted);
    tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                return;
            };
            let count = counter.fetch_add(1, Ordering::SeqCst) + 1;
            let mut buffer = Vec::new();
            if count == 1 {
                serve_handshake(&mut stream, &mut buffer, ProtoVersion::CURRENT).await;
            } else {
                let mut pre = [0u8; simmr_proto::PREAMBLE_LEN];
                stream.read_exact(&mut pre).await.unwrap();
                stream
                    .write_all(&preamble(ProtoVersion::CURRENT.major))
                    .await
                    .unwrap();
                let _ = read_client(&mut stream, &mut buffer).await;
                write_server(
                    &mut stream,
                    &ServerMsg::Rejected(Rejected {
                        code: ErrorCode::Unauthorized,
                        message: "not now".to_owned(),
                        detail: None,
                    }),
                )
                .await;
            }
            drop(stream);
        }
    });

    let client = Client::connect(&path, config(ClientRole::Desktop))
        .await
        .unwrap();
    wait_state(&client, |state| {
        matches!(
            state,
            ConnectionState::Disconnected {
                reason: DisconnectReason::Rejected(_)
            }
        )
    })
    .await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(
        accepted.load(Ordering::SeqCst),
        2,
        "a refusal is not retried"
    );
    assert!(matches!(
        *client.state().borrow(),
        ConnectionState::Disconnected { .. }
    ));
}

#[tokio::test]
async fn closing_during_a_reconnect_is_prompt() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("fake.sock");
    let listener = UnixListener::bind(&path).unwrap();
    let (second_accepted, accepted) = oneshot::channel();
    tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut buffer = Vec::new();
        serve_handshake(&mut stream, &mut buffer, ProtoVersion::CURRENT).await;
        drop(stream);
        let (stream, _) = listener.accept().await.unwrap();
        let _ = second_accepted.send(());
        // Hold the connection and never answer the handshake.
        let _stream = stream;
        std::future::pending::<()>().await;
    });

    let mut config = config(ClientRole::Desktop);
    config.handshake_timeout = Duration::from_secs(10);
    let client = Client::connect(&path, config).await.unwrap();
    accepted.await.unwrap();
    tokio::time::timeout(Duration::from_secs(1), client.close())
        .await
        .expect("close is served while a reconnect is in flight");
}

#[tokio::test(start_paused = true)]
async fn the_reconnect_schedule_doubles_and_is_seeded() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("fake.sock");
    let listener = UnixListener::bind(&path).unwrap();
    tokio::spawn(async move {
        let mut first = true;
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                return;
            };
            if first {
                first = false;
                let mut buffer = Vec::new();
                serve_handshake(&mut stream, &mut buffer, ProtoVersion::CURRENT).await;
            }
            drop(stream);
        }
    });

    let mut policy = ReconnectPolicy::default();
    policy.initial = Duration::from_millis(100);
    policy.max = Duration::from_millis(400);
    policy.jitter = 100;
    policy.seed = Some(7);
    let mut config = config(ClientRole::Desktop);
    config.reconnect = policy;
    let client = Client::connect(&path, config).await.unwrap();

    let mut states = client.state();
    let mut delays = Vec::new();
    while delays.len() < 4 {
        states.changed().await.unwrap();
        if let ConnectionState::Reconnecting { delay, .. } = *states.borrow_and_update() {
            delays.push(delay);
        }
    }
    let seed = policy.seed.unwrap();
    let expected: Vec<_> = (1..=4).map(|n| policy.delay(n, seed)).collect();
    assert_eq!(delays, expected, "100, 200, 400, then the 400 cap");
}

#[tokio::test]
async fn more_than_the_daemon_allows_in_flight_is_refused() {
    let (client_side, mut server_side) = duplex();
    tokio::spawn(async move {
        let mut buffer = Vec::new();
        serve_handshake(&mut server_side, &mut buffer, ProtoVersion::CURRENT).await;
        // Read requests and never answer them: the client fills its limit.
        while read_client(&mut server_side, &mut buffer).await.is_some() {}
    });

    let mut config = config(ClientRole::Desktop);
    config.request_timeout = Duration::from_millis(300);
    let client = Arc::new(Client::connect_stream(client_side, config).await.unwrap());
    let mut tasks = tokio::task::JoinSet::new();
    for _ in 0..36 {
        let client = Arc::clone(&client);
        tasks.spawn(async move {
            client
                .request(Request::ClientPresence(ClientPresence {
                    focused: true,
                    view: None,
                }))
                .await
        });
    }
    let mut busy = 0;
    let mut timed_out = 0;
    while let Some(result) = tasks.join_next().await {
        match result.unwrap() {
            Err(RequestError::Proto(err)) if err.code == ErrorCode::Busy => busy += 1,
            Err(RequestError::Timeout) => timed_out += 1,
            other => panic!("unexpected: {other:?}"),
        }
    }
    assert_eq!(busy, 4, "the daemon's limit of 32 is respected");
    assert_eq!(timed_out, 32);
}
