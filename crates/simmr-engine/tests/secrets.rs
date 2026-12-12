//! Scenario: a secret typed into an answer never reaches the journal, the published
//! changes or the logs.
//!
//! In its own test binary because it installs a global log subscriber that captures every
//! line the engine writes, at every level.

mod common;

use std::io::Write;
use std::sync::{Arc, Mutex, PoisonError};

use common::*;
use simmr_driver::TurnEnd;
use simmr_driver::fake::ReplyKind;
use simmr_engine::EngineError;
use simmr_proto::{Answer, ErrorCode, PermissionDecision, SecretScope, SecretString, ToolKind};
use simmr_store::EventKind;

const CANARY: &str = "canary-sudo-pw-Zq83Lx";

/// Every log line, as written.
#[derive(Clone, Default)]
struct Captured(Arc<Mutex<Vec<u8>>>);

impl Write for Captured {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn contains(haystack: &[u8], needle: &str) -> bool {
    haystack
        .windows(needle.len())
        .any(|window| window == needle.as_bytes())
}

#[tokio::test]
#[ignore = "the engine loop is not built yet"]
async fn a_secret_in_an_answer_never_reaches_the_journal_or_the_logs() {
    let logs = Captured::default();
    let writer = logs.clone();
    tracing_subscriber::fmt()
        .with_max_level(tracing::Level::TRACE)
        .with_writer(move || writer.clone())
        .with_ansi(false)
        .init();

    let script = Script::new()
        .expect_send()
        .turn_started(&[1])
        .tool_call("t1", ToolKind::Run, "Bash", "sudo make install")
        .permission("r1", "t1", "sudo make install")
        .expect_respond("r1", ReplyKind::Allow)
        .tool_finished("t1", simmr_proto::ToolOutcome::Ok, "installed")
        .turn_ended(&[1], TurnEnd::Completed);
    let h = Harness::start([script.build()]).await;
    let chat = h.start_chat("Install it").await;
    h.wait_for_count(EventKind::NeedsYouRaised, 1).await;
    let item = h.only_open_item(chat);

    // No item asks for a password yet: the answer is refused, and its value dropped.
    let refused = h
        .answer(
            item,
            Answer::Password {
                secret: SecretString::new(CANARY.to_owned()),
                scope: SecretScope::RestOfChatOrTask,
            },
        )
        .await
        .unwrap_err();
    assert!(matches!(refused, EngineError::Unsupported(_)));
    let proto = refused.to_proto();
    assert_eq!(proto.code, ErrorCode::Unsupported);
    assert!(!format!("{refused} {refused:?} {proto:?}").contains(CANARY));
    assert_eq!(h.open_items(chat).len(), 1, "the item stays open");

    h.answer(item, Answer::Permission(PermissionDecision::AllowOnce))
        .await
        .unwrap();
    h.wait_for_count(EventKind::TurnEnded, 1).await;
    let journal = format!("{:?}", h.journal());
    let published = format!("{:?} {:?}", h.sink.committed(), h.sink.live());
    h.driver.assert_finished();
    // Keep the directory until the files are read; dropping it deletes them.
    let kept = h.shutdown().await;
    let dir = kept.path().to_owned();

    assert!(!journal.contains(CANARY));
    assert!(!published.contains(CANARY));
    for entry in std::fs::read_dir(&dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_file() {
            let bytes = std::fs::read(&path).unwrap();
            assert!(
                !contains(&bytes, CANARY),
                "{} holds the secret",
                path.display()
            );
        }
    }
    let logged = logs
        .0
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone();
    assert!(!logged.is_empty(), "the capture works");
    assert!(!contains(&logged, CANARY), "a log line holds the secret");
}
