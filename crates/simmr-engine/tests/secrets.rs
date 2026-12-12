//! Scenarios: a secret typed into an answer, and what an agent writes to its stderr, never
//! reach the journal, the published changes, the replies or the logs.
//!
//! In their own test binary because they share a global log subscriber that captures every
//! line the engine writes, at every level. Each test looks for its own canary.

#![allow(
    clippy::unwrap_used,
    reason = "test helpers: a setup step that fails must fail the test"
)]

mod common;

use std::io::Write;
use std::path::Path;
use std::sync::{Arc, Mutex, OnceLock, PoisonError};

use common::*;
use simmr_driver::fake::ReplyKind;
use simmr_driver::{AgentError, AgentOutput, DriverError, ExitInfo, TurnEnd};
use simmr_engine::EngineError;
use simmr_proto::{
    Answer, CommandId, ErrorCode, PermissionDecision, SecretScope, SecretString, ToolKind,
};
use simmr_store::EventKind;

const CANARY: &str = "canary-sudo-pw-Zq83Lx";
const STDERR_CANARY: &str = "canary-stderr-token-Rk27Wd";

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

/// The log lines of this test binary, captured by a subscriber installed once.
fn logs() -> &'static Captured {
    static LOGS: OnceLock<Captured> = OnceLock::new();
    LOGS.get_or_init(|| {
        let logs = Captured::default();
        let writer = logs.clone();
        let _ = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::TRACE)
            .with_writer(move || writer.clone())
            .with_ansi(false)
            .try_init();
        logs
    })
}

fn logged() -> Vec<u8> {
    logs()
        .0
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone()
}

/// Fails the test when a file directly in `dir`, or anywhere below it, holds `canary`.
fn assert_no_file_holds(dir: &Path, canary: &str) {
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            assert_no_file_holds(&path, canary);
        } else if path.is_file() {
            let bytes = std::fs::read(&path).unwrap();
            assert!(
                !contains(&bytes, canary),
                "{} holds the canary",
                path.display()
            );
        }
    }
}

#[tokio::test]
async fn a_secret_in_an_answer_never_reaches_the_journal_or_the_logs() {
    let _ = logs();
    // The capture is shared by the binary's tests and this scenario logs nothing itself,
    // so it writes a marker of its own and checks that one.
    tracing::info!("the log capture is on");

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
    assert_no_file_holds(&dir, CANARY);
    let logged = logged();
    assert!(
        contains(&logged, "the log capture is on"),
        "the capture works"
    );
    assert!(!contains(&logged, CANARY), "a log line holds the secret");
}

fn start_failed() -> DriverError {
    DriverError::StartFailed {
        reason: "the agent exited during its handshake",
        stderr_tail: AgentOutput::new(format!("Error: bad token {STDERR_CANARY}")),
    }
}

/// Scenario: what the agent writes to stderr stays out of everything Simmr keeps or sends:
/// a start that fails with it, a process that exits mid-turn with it, a resume that fails
/// with it, and a provider error long enough to carry it past the 2 KiB cut.
#[tokio::test]
async fn the_agent_s_stderr_never_reaches_the_journal_replies_or_the_logs() {
    let _ = logs();
    let crashes = Script::new()
        .expect_send()
        .turn_started(&[1])
        .error(AgentError::Server(format!(
            "{}{STDERR_CANARY}",
            "x".repeat(simmr_engine::AGENT_TEXT_MAX)
        )))
        .error(AgentError::ProcessExited {
            exit: ExitInfo {
                code: Some(1),
                signal: None,
            },
            stderr_tail: format!("panic: {STDERR_CANARY}"),
        })
        .turn_ended(&[1], TurnEnd::Failed)
        .session_ended(ExitInfo {
            code: Some(1),
            signal: None,
        });
    let fresh = one_turn(("Back", " again"));
    let driver = SessionsDriver::planned([
        Plan::Fails(start_failed()),
        Plan::Run(crashes.build()),
        Plan::Fails(start_failed()),
        Plan::Run(fresh.build()),
    ]);
    let dir = tempfile::tempdir().unwrap();
    let h = Harness::on(dir, driver).await;

    // The start fails: a fixed text, nothing journaled.
    let refused = h
        .run(start_chat(CommandId::generate(), "Hello"))
        .await
        .unwrap_err();
    let proto = refused.to_proto();
    assert!(!format!("{refused} {refused:?} {proto:?}").contains(STDERR_CANARY));
    assert_eq!(h.journal().len(), 0, "a failed start journals nothing");

    // The process exits mid-turn: the error items name how, never what it printed.
    let chat = h.start_chat("Hello").await;
    h.wait_for_count(EventKind::SessionLost, 1).await;

    // The resume fails: the chat goes on in a fresh session with a fixed error item.
    h.send(chat, "Are you there?").await.unwrap();
    h.wait_for_count(EventKind::TurnEnded, 2).await;
    let transcript = format!("{:?}", h.transcript(h.session(chat)));
    assert!(transcript.contains(simmr_engine::RESUME_FAILED));

    let journal = format!("{:?}", h.journal());
    let published = format!("{:?}", h.sink.published());
    h.driver.assert_finished();
    let kept = h.shutdown().await;

    assert!(!journal.contains(STDERR_CANARY), "the journal holds stderr");
    assert!(
        !published.contains(STDERR_CANARY),
        "a published change holds stderr"
    );
    assert!(!transcript.contains(STDERR_CANARY));
    assert_no_file_holds(kept.path(), STDERR_CANARY);
    let logged = logged();
    assert!(!logged.is_empty(), "the capture works");
    assert!(!contains(&logged, STDERR_CANARY), "a log line holds stderr");
}
