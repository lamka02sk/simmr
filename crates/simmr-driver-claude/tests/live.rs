//! Live tests against the real Claude Code binary.
//!
//! Ignored by default, and skipped even when run unless `SIMMR_LIVE=1` is set. They use
//! the cheapest model, a trivial prompt and a fresh temporary directory, and every wait
//! has a hard timeout. `SIMMR_CLAUDE_BIN` picks another binary than `claude` on `PATH`.
//!
//! They spend the user's quota, so they never run in CI. Nothing they print is committed.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "test helpers panic on failure by design"
)]

use std::path::{Path, PathBuf};
use std::time::Duration;

use simmr_driver::{
    AgentReply, Driver, DriverEvent, EnvVars, HostEnv, InputId, InterruptCause, NativeSessionId,
    NativeStart, Session, SessionLabels, SessionSpec, Shutdown, ThinkingDisplay, TurnEnd,
    TurnInput,
};
use simmr_driver_claude::ClaudeDriver;
use simmr_proto::{MessagePart, ModelId, PermissionMode};

/// The model the live tests use: the cheapest one.
const MODEL: &str = "claude-haiku-5-5";

/// How long one wait may take.
const TIMEOUT: Duration = Duration::from_secs(90);

/// Whether the live tests were asked for.
fn enabled() -> bool {
    std::env::var("SIMMR_LIVE").is_ok_and(|value| value == "1")
}

/// The user's environment, which the agent signs itself in with.
fn env() -> HostEnv {
    HostEnv {
        binary: std::env::var_os("SIMMR_CLAUDE_BIN")
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from("claude")),
        vars: std::env::vars_os().collect(),
    }
}

fn spec(dir: &Path, native: NativeStart) -> SessionSpec {
    SessionSpec {
        env: env(),
        cwd: dir.to_path_buf(),
        extra_dirs: Vec::new(),
        native,
        model: Some(ModelId(MODEL.to_owned())),
        effort: None,
        mode: PermissionMode::AskFirst,
        thinking: ThinkingDisplay::Hidden,
        system_append: String::new(),
        mcp: Vec::new(),
        extra_env: EnvVars::new(),
        labels: SessionLabels::default(),
    }
}

fn input(text: &str) -> TurnInput {
    TurnInput {
        id: InputId::generate(),
        parts: vec![MessagePart::Text {
            text: text.to_owned(),
        }],
    }
}

/// Reads events until one matches `done`, with the hard timeout.
async fn until(
    session: &mut Session,
    mut done: impl FnMut(&DriverEvent) -> bool,
) -> Vec<DriverEvent> {
    let deadline = tokio::time::Instant::now() + TIMEOUT;
    let mut events = Vec::new();
    loop {
        let event = tokio::time::timeout_at(deadline, session.events.recv())
            .await
            .expect("an event before the timeout")
            .expect("the session still sends events");
        let finished = done(&event);
        events.push(event);
        if finished {
            return events;
        }
    }
}

/// One whole turn and its events.
async fn turn(session: &mut Session, text: &str) -> Vec<DriverEvent> {
    session.control.send(input(text)).await.unwrap();
    until(session, |event| {
        matches!(event, DriverEvent::TurnEnded { .. })
    })
    .await
}

/// The reason of the last turn end in `events`.
fn turn_end(events: &[DriverEvent]) -> TurnEnd {
    events
        .iter()
        .rev()
        .find_map(|event| match event {
            DriverEvent::TurnEnded { reason, .. } => Some(*reason),
            _ => None,
        })
        .expect("the turn ended")
}

#[tokio::test]
#[ignore = "live: runs the real claude binary"]
async fn one_plain_turn() {
    if !enabled() {
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let mut session = ClaudeDriver::new()
        .start(spec(
            dir.path(),
            NativeStart::New {
                id: NativeSessionId::new(uuid::Uuid::now_v7().to_string()),
            },
        ))
        .await
        .unwrap();
    let events = turn(&mut session, "Reply with exactly: live").await;
    assert_eq!(turn_end(&events), TurnEnd::Completed);
    assert!(
        events
            .iter()
            .any(|event| matches!(event, DriverEvent::TextDelta { .. })),
        "{events:?}"
    );
    session.control.shutdown(Shutdown::Graceful).await.unwrap();
}

#[tokio::test]
#[ignore = "live: runs the real claude binary"]
async fn a_tool_call_allowed_and_denied() {
    if !enabled() {
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let mut session = ClaudeDriver::new()
        .start(spec(
            dir.path(),
            NativeStart::New {
                id: NativeSessionId::new(uuid::Uuid::now_v7().to_string()),
            },
        ))
        .await
        .unwrap();

    session
        .control
        .send(input(
            "Create a file named live.txt with the text live, using Bash.",
        ))
        .await
        .unwrap();
    let events = until(&mut session, |event| {
        matches!(event, DriverEvent::PermissionRequested { .. })
    })
    .await;
    let req = events
        .iter()
        .rev()
        .find_map(|event| match event {
            DriverEvent::PermissionRequested { req, .. } => Some(req.clone()),
            _ => None,
        })
        .unwrap();
    session
        .control
        .respond(req, AgentReply::Allow)
        .await
        .unwrap();
    let events = until(&mut session, |event| {
        matches!(event, DriverEvent::TurnEnded { .. })
    })
    .await;
    assert_eq!(turn_end(&events), TurnEnd::Completed);

    session
        .control
        .send(input("Delete live.txt with Bash."))
        .await
        .unwrap();
    let events = until(&mut session, |event| {
        matches!(event, DriverEvent::PermissionRequested { .. })
    })
    .await;
    let req = events
        .iter()
        .rev()
        .find_map(|event| match event {
            DriverEvent::PermissionRequested { req, .. } => Some(req.clone()),
            _ => None,
        })
        .unwrap();
    session
        .control
        .respond(
            req,
            AgentReply::Deny {
                message: Some("the live test denies this".to_owned()),
            },
        )
        .await
        .unwrap();
    let events = until(&mut session, |event| {
        matches!(event, DriverEvent::TurnEnded { .. })
    })
    .await;
    assert_eq!(turn_end(&events), TurnEnd::Completed);
    assert!(
        events.iter().any(|event| matches!(
            event,
            DriverEvent::ToolCallFinished {
                outcome: simmr_proto::ToolOutcome::Denied,
                ..
            }
        )),
        "{events:?}"
    );
    session.control.shutdown(Shutdown::Graceful).await.unwrap();
}

#[tokio::test]
#[ignore = "live: runs the real claude binary"]
async fn an_interrupt_ends_the_turn() {
    if !enabled() {
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let mut session = ClaudeDriver::new()
        .start(spec(
            dir.path(),
            NativeStart::New {
                id: NativeSessionId::new(uuid::Uuid::now_v7().to_string()),
            },
        ))
        .await
        .unwrap();
    session
        .control
        .send(input("Count from 1 to 200, one number per line, slowly."))
        .await
        .unwrap();
    until(&mut session, |event| {
        matches!(event, DriverEvent::TextDelta { .. })
    })
    .await;
    session.control.interrupt().await.unwrap();
    let events = until(&mut session, |event| {
        matches!(event, DriverEvent::TurnEnded { .. })
    })
    .await;
    assert!(
        matches!(
            turn_end(&events),
            TurnEnd::Interrupted(InterruptCause::User | InterruptCause::Agent)
        ),
        "{events:?}"
    );
    session.control.shutdown(Shutdown::Graceful).await.unwrap();
}

#[tokio::test]
#[ignore = "live: runs the real claude binary"]
async fn a_resumed_session_remembers() {
    if !enabled() {
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let id = NativeSessionId::new(uuid::Uuid::now_v7().to_string());
    let mut session = ClaudeDriver::new()
        .start(spec(dir.path(), NativeStart::New { id: id.clone() }))
        .await
        .unwrap();
    let events = turn(
        &mut session,
        "Remember the code word PELICAN. Reply with exactly: noted",
    )
    .await;
    assert_eq!(turn_end(&events), TurnEnd::Completed);
    session.control.shutdown(Shutdown::Graceful).await.unwrap();

    let mut resumed = ClaudeDriver::new()
        .start(spec(dir.path(), NativeStart::Resume { id }))
        .await
        .unwrap();
    let events = turn(&mut resumed, "What was the code word? Reply with just it.").await;
    assert_eq!(turn_end(&events), TurnEnd::Completed);
    let text: String = events
        .iter()
        .filter_map(|event| match event {
            DriverEvent::TextDelta { text, .. } => Some(text.as_str()),
            _ => None,
        })
        .collect();
    assert!(text.contains("PELICAN"), "{text}");
    resumed.control.shutdown(Shutdown::Graceful).await.unwrap();
}
