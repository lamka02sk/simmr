//! Replays the golden event sequences of recorded Claude Code sessions through
//! [`FakeDriver`], using only the public [`Driver`] and [`SessionControl`] interface, as
//! the engine will.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "test helpers panic on failure by design"
)]

mod common;

use std::collections::HashMap;
use std::path::PathBuf;
use std::time::Duration;

use simmr_driver::fake::{Expect, ScriptStep};
use simmr_driver::{
    AgentReply, AgentRequestId, Driver, DriverError, DriverEvent, EnvVars, FakeDriver, FakeScript,
    HostEnv, InputId, InterruptCause, NativeSessionId, NativeStart, Session, SessionLabels,
    SessionSpec, ThinkingDisplay, TurnEnd, TurnInput,
};
use simmr_proto::{MessagePart, PermissionMode};
use uuid::Uuid;

fn spec() -> SessionSpec {
    SessionSpec {
        env: HostEnv {
            binary: PathBuf::from("claude"),
            vars: EnvVars::new(),
        },
        cwd: PathBuf::from("/tmp"),
        extra_dirs: Vec::new(),
        native: NativeStart::New {
            id: NativeSessionId::new("00000000-0000-4000-8000-000000000001"),
        },
        model: None,
        effort: None,
        mode: PermissionMode::AskFirst,
        thinking: ThinkingDisplay::Hidden,
        system_append: String::new(),
        mcp: Vec::new(),
        extra_env: EnvVars::new(),
        labels: SessionLabels::default(),
    }
}

/// The engine's own id for its n-th input, unlike any id in the golden files.
fn engine_input(n: usize) -> TurnInput {
    TurnInput {
        id: InputId::from_uuid(Uuid::from_u128(
            0xe0e0_0000_0000_4000_8000_0000_0000_0000 + n as u128,
        )),
        parts: vec![MessagePart::Text {
            text: format!("input {n}"),
        }],
    }
}

async fn start(script: FakeScript) -> Session {
    FakeDriver::new(script).start(spec()).await.unwrap()
}

async fn next(session: &mut Session) -> DriverEvent {
    tokio::time::timeout(Duration::from_secs(5), session.events.recv())
        .await
        .expect("an event within 5 s")
        .expect("the session still sends events")
}

/// Input ids of a golden sequence in order of first mention.
fn golden_inputs(events: &[DriverEvent]) -> Vec<InputId> {
    let mut ids = Vec::new();
    for event in events {
        let found: &[InputId] = match event {
            DriverEvent::TurnStarted { inputs } | DriverEvent::TurnEnded { inputs, .. } => inputs,
            DriverEvent::InputFolded { input } => std::slice::from_ref(input),
            _ => &[],
        };
        for id in found {
            if !ids.contains(id) {
                ids.push(*id);
            }
        }
    }
    ids
}

/// The golden sequence with its input ids replaced by the engine's.
fn with_engine_ids(events: &[DriverEvent]) -> Vec<DriverEvent> {
    let map: HashMap<InputId, InputId> = golden_inputs(events)
        .into_iter()
        .enumerate()
        .map(|(n, id)| (id, engine_input(n + 1).id))
        .collect();
    let swap = |id: &mut InputId| *id = map[id];
    events
        .iter()
        .cloned()
        .map(|mut event| {
            match &mut event {
                DriverEvent::TurnStarted { inputs } | DriverEvent::TurnEnded { inputs, .. } => {
                    inputs.iter_mut().for_each(swap);
                }
                DriverEvent::InputFolded { input } => swap(input),
                _ => {}
            }
            event
        })
        .collect()
}

/// Plays the engine's part of a script derived from a golden file: makes each expected
/// call in order, then collects every event until the session ends.
async fn play(name: &str) -> (Vec<DriverEvent>, Vec<DriverEvent>) {
    let golden = common::read_golden(name);
    let script = FakeScript::from_events(golden.clone());
    let calls: Vec<ScriptStep> = script.steps().cloned().collect();
    let driver = FakeDriver::new(script);
    let mut session = driver.start(spec()).await.unwrap();
    let mut sent = 0;
    for step in calls {
        let ScriptStep::Expect(expect) = step else {
            continue;
        };
        match expect {
            Expect::Send => {
                sent += 1;
                session.control.send(engine_input(sent)).await.unwrap();
            }
            Expect::Respond { req, .. } => {
                session
                    .control
                    .respond(req, AgentReply::Allow)
                    .await
                    .unwrap();
            }
            Expect::Interrupt => session.control.interrupt().await.unwrap(),
            other => panic!("{name}: no call for {other:?}"),
        }
    }
    let mut events = Vec::new();
    while let Some(event) = session.events.recv().await {
        let ended = matches!(event, DriverEvent::SessionEnded { .. });
        events.push(event);
        if ended {
            break;
        }
    }
    driver.assert_finished();
    (events, with_engine_ids(&golden))
}

#[tokio::test]
async fn every_golden_sequence_replays_in_order_through_the_driver_interface() {
    let names = common::jsonl_names(&common::golden_dir());
    assert!(!names.is_empty());
    for name in names {
        let (actual, expected) = play(&name).await;
        assert_eq!(actual.len(), expected.len(), "{name}: event count");
        for (n, (a, e)) in actual.iter().zip(&expected).enumerate() {
            assert_eq!(a, e, "{name}: event {}", n + 1);
        }
    }
}

#[tokio::test]
async fn answers_reach_the_requests_of_a_recorded_permission_flow() {
    let golden = common::read_golden("permissions_answers.jsonl");
    let requests: Vec<AgentRequestId> = golden
        .iter()
        .filter_map(|event| match event {
            DriverEvent::PermissionRequested { req, .. } => Some(req.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(
        requests.len(),
        3,
        "allow, deny and allow with changed input"
    );

    let mut session = start(FakeScript::from_events(golden)).await;
    session.control.send(engine_input(1)).await.unwrap();
    loop {
        if let DriverEvent::PermissionRequested { req, .. } = next(&mut session).await {
            assert_eq!(req, requests[0]);
            break;
        }
    }
    // The fake waits for the answer.
    let pending = tokio::time::timeout(Duration::from_millis(50), session.events.recv()).await;
    assert!(pending.is_err(), "nothing more before the answer");

    // A request that is not open yet cannot be answered.
    let early = session
        .control
        .respond(requests[1].clone(), AgentReply::Allow)
        .await
        .unwrap_err();
    assert!(matches!(early, DriverError::UnknownRequest(_)), "{early}");

    session
        .control
        .respond(requests[0].clone(), AgentReply::Allow)
        .await
        .unwrap();
    // Answered once, it is closed.
    let twice = session
        .control
        .respond(requests[0].clone(), AgentReply::Allow)
        .await
        .unwrap_err();
    assert!(matches!(twice, DriverError::UnknownRequest(_)), "{twice}");

    // The rest of the turn follows the answer.
    loop {
        if let DriverEvent::ToolCallFinished { .. } = next(&mut session).await {
            break;
        }
    }
}

#[tokio::test]
async fn an_interrupt_withdraws_the_open_request_and_ends_the_turn() {
    let golden = common::read_golden("permissions_answers.jsonl");
    let mut session = start(FakeScript::from_events(golden)).await;
    let first = engine_input(1);
    session.control.send(first.clone()).await.unwrap();
    let req = loop {
        if let DriverEvent::PermissionRequested { req, .. } = next(&mut session).await {
            break req;
        }
    };

    session.control.interrupt().await.unwrap();
    assert_eq!(
        next(&mut session).await,
        DriverEvent::RequestCancelled { req: req.clone() }
    );
    match next(&mut session).await {
        DriverEvent::TurnEnded { inputs, reason, .. } => {
            assert_eq!(inputs, [first.id]);
            assert_eq!(reason, TurnEnd::Interrupted(InterruptCause::User));
        }
        other => panic!("expected the turn to end, got {other:?}"),
    }
    let late = session
        .control
        .respond(req, AgentReply::Allow)
        .await
        .unwrap_err();
    assert!(matches!(late, DriverError::UnknownRequest(_)), "{late}");

    // The session stays usable: the next recorded turn starts on the next input.
    let second = engine_input(2);
    session.control.send(second.clone()).await.unwrap();
    assert_eq!(
        next(&mut session).await,
        DriverEvent::TurnStarted {
            inputs: vec![second.id]
        }
    );
}

#[tokio::test]
async fn a_recorded_interrupt_waits_for_the_engines_call() {
    let golden = common::read_golden("interrupt_tool.jsonl");
    let mut session = start(FakeScript::from_events(golden)).await;
    session.control.send(engine_input(1)).await.unwrap();
    loop {
        if let DriverEvent::ToolCallInput { .. } = next(&mut session).await {
            break;
        }
    }
    // The limits reading arrives, then the fake waits for the interrupt it expects.
    assert!(matches!(
        next(&mut session).await,
        DriverEvent::LimitsObserved { .. }
    ));
    let pending = tokio::time::timeout(Duration::from_millis(50), session.events.recv()).await;
    assert!(pending.is_err(), "nothing more before the interrupt");

    session.control.interrupt().await.unwrap();
    match next(&mut session).await {
        DriverEvent::ToolCallFinished { outcome, .. } => {
            assert_eq!(outcome, simmr_proto::ToolOutcome::StoppedDuringRun);
        }
        other => panic!("expected the stopped tool call, got {other:?}"),
    }
}
