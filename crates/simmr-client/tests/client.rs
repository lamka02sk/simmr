//! The client against a real daemon in this process.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "tests panic on failure by design"
)]

mod common;

use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use common::{Daemon, config, delta, next, sidebar_source, wait_state};
use simmr_client::{Client, ConnectError, ConnectionState, RequestError, SubscriptionEvent};
use simmr_proto::{
    Answer, AnswerItem, ClientPresence, ClientRole, CommandId, Compact, EndReason, ErrorCode,
    HostId, NeedsYouId, NeedsYouRef, ProtoVersion, Reply, Request, SecretScope, SecretString,
    Target, Topic, VersionRange,
};
use simmrd::server::Limits;

#[tokio::test]
async fn connects_and_handshakes() {
    let mut daemon = Daemon::new(sidebar_source(), Limits::default());
    daemon.start().await;
    let client = Client::connect(daemon.socket(), config(ClientRole::Desktop))
        .await
        .unwrap();
    let welcome = client.welcome().expect("a welcome");
    assert_eq!(welcome.role, ClientRole::Desktop);
    assert_eq!(welcome.proto, ProtoVersion::CURRENT);
    assert_eq!(*client.state().borrow(), ConnectionState::Connected);
    client.close().await;
    daemon.stop().await;
}

#[tokio::test]
async fn a_version_mismatch_is_rejected() {
    let mut daemon = Daemon::new(sidebar_source(), Limits::default());
    daemon.start().await;
    let mut config = config(ClientRole::Desktop);
    config.proto = VersionRange::exactly(ProtoVersion::new(0, 1));
    let Err(err) = Client::connect(daemon.socket(), config).await else {
        panic!("a client speaking another version is refused");
    };
    let ConnectError::Rejected(rejected) = err else {
        panic!("the daemon's refusal is typed: {err:?}");
    };
    assert_eq!(rejected.code, ErrorCode::VersionMismatch);
    daemon.stop().await;
}

#[tokio::test]
async fn requests_are_correlated_and_typed_errors_pass_through() {
    let mut daemon = Daemon::new(sidebar_source(), Limits::default());
    daemon.start().await;
    let client = Client::connect(daemon.socket(), config(ClientRole::Desktop))
        .await
        .unwrap();

    let presence = Request::ClientPresence(ClientPresence {
        focused: true,
        view: None,
    });
    let compact = Request::Compact(Compact {
        command: CommandId::generate(),
        target: Target::Chat(simmr_proto::ChatId::generate()),
    });
    let (first, second) = tokio::join!(client.request(presence), client.request(compact));
    assert_eq!(first.unwrap(), Reply::Done);
    let err = second.unwrap_err();
    assert!(
        matches!(err, RequestError::Proto(ref proto) if proto.code == ErrorCode::Unsupported),
        "{err:?}"
    );
    client.close().await;
    daemon.stop().await;
}

#[tokio::test]
async fn a_subscription_is_a_snapshot_then_ordered_deltas() {
    let source = sidebar_source();
    let mut daemon = Daemon::new(source.clone(), Limits::default());
    daemon.start().await;
    let client = Client::connect(daemon.socket(), config(ClientRole::Desktop))
        .await
        .unwrap();
    let mut sub = client.subscribe(Topic::Sidebar);
    let SubscriptionEvent::Snapshot { seq, .. } = next(&mut sub).await else {
        panic!("the first event is the snapshot");
    };
    assert_eq!(seq, 0);
    for expected in 1..=3 {
        source
            .publish(Topic::Sidebar, delta(&format!("row {expected}")))
            .unwrap();
        let SubscriptionEvent::Delta { seq, .. } = next(&mut sub).await else {
            panic!("a delta follows the snapshot");
        };
        assert_eq!(seq, expected, "no gap and no duplicate");
    }
    drop(sub);
    client.close().await;
    daemon.stop().await;
}

#[tokio::test]
async fn a_slow_consumer_skips_ahead_to_a_fresh_snapshot() {
    let source = sidebar_source();
    let mut daemon = Daemon::new(source.clone(), Limits::default());
    daemon.start().await;
    let mut config = config(ClientRole::Desktop);
    config.subscription_capacity = 2;
    let client = Client::connect(daemon.socket(), config).await.unwrap();
    let mut sub = client.subscribe(Topic::Sidebar);
    assert!(matches!(
        next(&mut sub).await,
        SubscriptionEvent::Snapshot { .. }
    ));

    // Do not read while these pile up: the subscription's buffer overflows.
    for n in 0..20 {
        source
            .publish(Topic::Sidebar, delta(&format!("row {n}")))
            .unwrap();
    }
    tokio::time::sleep(Duration::from_millis(50)).await;

    // Without a resubscribe the stream would only hold stale deltas; with it, a
    // fresh snapshot arrives.
    let mut saw_snapshot = false;
    for _ in 0..16 {
        if matches!(next(&mut sub).await, SubscriptionEvent::Snapshot { .. }) {
            saw_snapshot = true;
            break;
        }
    }
    assert!(saw_snapshot, "the consumer was resynced");
    drop(sub);
    client.close().await;
    daemon.stop().await;
}

#[tokio::test]
async fn a_refused_topic_surfaces_its_end_reason() {
    // No view for agents is stored, so the daemon cannot serve the topic.
    let mut daemon = Daemon::new(sidebar_source(), Limits::default());
    daemon.start().await;
    let client = Client::connect(daemon.socket(), config(ClientRole::Desktop))
        .await
        .unwrap();
    let mut sub = client.subscribe(Topic::Agents);
    assert_eq!(
        next(&mut sub).await,
        SubscriptionEvent::Ended {
            reason: EndReason::NotFound
        }
    );
    assert_eq!(sub.next().await, None, "nothing follows the end");
    client.close().await;
    daemon.stop().await;
}

#[tokio::test]
async fn it_reconnects_after_the_daemon_restarts() {
    let source = sidebar_source();
    let mut daemon = Daemon::new(source.clone(), Limits::default());
    daemon.start().await;
    let client = Client::connect(daemon.socket(), config(ClientRole::Desktop))
        .await
        .unwrap();
    let mut sub = client.subscribe(Topic::Sidebar);
    assert!(matches!(
        next(&mut sub).await,
        SubscriptionEvent::Snapshot { .. }
    ));

    daemon.stop().await;
    wait_state(&client, |state| {
        !matches!(state, ConnectionState::Connected)
    })
    .await;
    daemon.start().await;
    wait_state(&client, |state| matches!(state, ConnectionState::Connected)).await;

    // Every live subscription is subscribed again, which starts with a snapshot.
    let mut saw_snapshot = false;
    for _ in 0..16 {
        if matches!(next(&mut sub).await, SubscriptionEvent::Snapshot { .. }) {
            saw_snapshot = true;
            break;
        }
    }
    assert!(saw_snapshot, "the subscription survived the reconnect");
    drop(sub);
    client.close().await;
    daemon.stop().await;
}

/// Waits until the runtime has no more tasks than `baseline`.
async fn wait_for_tasks(baseline: usize) {
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while tokio::runtime::Handle::current()
        .metrics()
        .num_alive_tasks()
        > baseline
        && std::time::Instant::now() < deadline
    {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(
        tokio::runtime::Handle::current()
            .metrics()
            .num_alive_tasks()
            <= baseline,
        "the client's tasks have all ended"
    );
}

#[tokio::test]
async fn closing_and_dropping_leave_no_tasks() {
    let mut daemon = Daemon::new(sidebar_source(), Limits::default());
    daemon.start().await;
    let baseline = tokio::runtime::Handle::current()
        .metrics()
        .num_alive_tasks();

    let client = Client::connect(daemon.socket(), config(ClientRole::Desktop))
        .await
        .unwrap();
    let mut sub = client.subscribe(Topic::Sidebar);
    assert!(matches!(
        next(&mut sub).await,
        SubscriptionEvent::Snapshot { .. }
    ));
    client.close().await;
    drop(sub);
    wait_for_tasks(baseline).await;

    // Dropping without closing does the same.
    let client = Client::connect(daemon.socket(), config(ClientRole::Desktop))
        .await
        .unwrap();
    let mut sub = client.subscribe(Topic::Sidebar);
    assert!(matches!(
        next(&mut sub).await,
        SubscriptionEvent::Snapshot { .. }
    ));
    drop(sub);
    drop(client);
    wait_for_tasks(baseline).await;
    daemon.stop().await;
}

#[derive(Clone)]
struct Logs(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Logs {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for Logs {
    type Writer = Self;

    fn make_writer(&'a self) -> Self::Writer {
        self.clone()
    }
}

/// The process-wide log buffer, with a debug subscriber installed once.
fn logs() -> Arc<Mutex<Vec<u8>>> {
    static LOGS: OnceLock<Arc<Mutex<Vec<u8>>>> = OnceLock::new();
    LOGS.get_or_init(|| {
        let buffer = Arc::new(Mutex::new(Vec::new()));
        let _ = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::DEBUG)
            .with_ansi(false)
            .with_writer(Logs(buffer.clone()))
            .try_init();
        buffer
    })
    .clone()
}

#[tokio::test]
async fn no_secret_reaches_the_logs() {
    let mut daemon = Daemon::new(sidebar_source(), Limits::default());
    daemon.start().await;
    let logs = logs();
    let client = Client::connect(daemon.socket(), config(ClientRole::Desktop))
        .await
        .unwrap();
    let canary = "canary-password-1f4d";
    let request = Request::Answer(AnswerItem {
        command: CommandId::generate(),
        item: NeedsYouRef::new(HostId::LOCAL, NeedsYouId::generate()),
        answer: Answer::Password {
            secret: SecretString::new(canary.to_owned()),
            scope: SecretScope::ThisCommand,
        },
    });
    let result = client.request(request).await;
    assert!(result.is_err(), "the headless daemon has no answer route");
    tokio::time::sleep(Duration::from_millis(50)).await;
    let text = String::from_utf8_lossy(&logs.lock().unwrap()).to_string();
    assert!(!text.is_empty(), "debug logging was captured");
    assert!(
        !text.contains(canary),
        "the password never reaches a log line"
    );
    client.close().await;
    daemon.stop().await;
}
