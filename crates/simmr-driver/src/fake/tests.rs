use std::path::PathBuf;

use simmr_proto::{ContextUse, MessagePart, ToolKind, ToolOutcome, Usage};
use uuid::Uuid;

use super::*;
use crate::event::{ItemKey, ToolResult};
use crate::ids::NativeSessionId;
use crate::spec::{EnvVars, SessionLabels, ThinkingDisplay};

fn script_id(n: u128) -> InputId {
    InputId::from_uuid(Uuid::from_u128(n))
}

fn spec() -> SessionSpec {
    SessionSpec {
        env: HostEnv {
            binary: PathBuf::from("/usr/bin/fake-agent"),
            vars: EnvVars::new(),
        },
        cwd: PathBuf::from("/tmp"),
        extra_dirs: Vec::new(),
        native: NativeStart::New {
            id: NativeSessionId::new("s1"),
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

fn input(n: u128) -> TurnInput {
    TurnInput {
        id: InputId::from_uuid(Uuid::from_u128(0xe000 + n)),
        parts: vec![MessagePart::Text {
            text: format!("input {n}"),
        }],
    }
}

fn text(n: u32, s: &str) -> DriverEvent {
    DriverEvent::TextDelta {
        item: ItemKey::Block {
            message: "m".to_owned(),
            index: n,
        },
        text: s.to_owned(),
        parent: None,
    }
}

fn turn_ended(inputs: Vec<InputId>, reason: TurnEnd) -> DriverEvent {
    DriverEvent::TurnEnded {
        inputs,
        reason,
        usage: Usage::default(),
        cost: TurnCost::None,
        duration_ms: 5,
    }
}

fn permission(req: &str) -> DriverEvent {
    DriverEvent::PermissionRequested {
        req: AgentRequestId::new(req),
        item: ItemKey::Tool(format!("tool-{req}")),
        tool: ToolKind::Run,
        subject: "touch b.txt".to_owned(),
        reason: None,
        blocked_path: None,
    }
}

async fn start(script: FakeScript) -> Session {
    FakeDriver::new(script).start(spec()).await.unwrap()
}

async fn next(events: &mut mpsc::Receiver<DriverEvent>) -> DriverEvent {
    tokio::time::timeout(Duration::from_secs(5), events.recv())
        .await
        .expect("an event within 5 s")
        .expect("the channel is open")
}

#[test]
fn scripts_parse_from_json_lines_with_line_numbers() {
    let script = FakeScript::parse(
        r#"
# a comment
{"expect": "send"}
{"emit": "Compacting", "delay_ms": 3}
{"expect": "respond", "req": "r1", "reply": "allow", "branches": {"deny": [{"emit": "Compacting"}]}}
"#,
    )
    .unwrap();
    assert_eq!(script.len(), 3);
    assert_eq!(script.steps[0].line, 3);
    assert_eq!(
        script.steps[1].step,
        ScriptStep::Emit {
            emit: DriverEvent::Compacting,
            delay_ms: 3
        }
    );

    let err = FakeScript::parse("{\"expect\": \"send\"}\n{\"expect\": \"dance\"}").unwrap_err();
    assert!(matches!(err, DriverError::Script { line: 2, .. }), "{err}");
}

#[tokio::test]
async fn replays_in_order_and_binds_the_engines_input_ids() {
    let a = script_id(1);
    let script = FakeScript::from_steps([
        ScriptStep::Expect(Expect::Send),
        ScriptStep::Emit {
            emit: DriverEvent::TurnStarted { inputs: vec![a] },
            delay_ms: 0,
        },
        ScriptStep::Emit {
            emit: text(0, "one"),
            delay_ms: 1,
        },
        ScriptStep::Emit {
            emit: text(0, "two"),
            delay_ms: 0,
        },
        ScriptStep::Emit {
            emit: turn_ended(vec![a], TurnEnd::Completed),
            delay_ms: 0,
        },
    ]);
    let mut session = start(script).await;
    assert_eq!(session.info.native, Some(NativeSessionId::new("s1")));

    let sent = input(1);
    session.control.send(sent.clone()).await.unwrap();

    assert_eq!(
        next(&mut session.events).await,
        DriverEvent::TurnStarted {
            inputs: vec![sent.id]
        }
    );
    assert_eq!(next(&mut session.events).await, text(0, "one"));
    assert_eq!(next(&mut session.events).await, text(0, "two"));
    assert_eq!(
        next(&mut session.events).await,
        turn_ended(vec![sent.id], TurnEnd::Completed)
    );
}

#[tokio::test]
async fn an_unexpected_call_fails_with_the_script_line() {
    let script = FakeScript::parse("{\"expect\": \"send\"}\n{\"expect\": \"compact\"}").unwrap();
    let mut session = start(script).await;

    let err = session.control.compact().await.unwrap_err();
    assert!(
        matches!(&err, DriverError::Script { line: 1, message } if message.contains("expected send")),
        "{err}"
    );
    session.control.send(input(1)).await.unwrap();
    session.control.compact().await.unwrap();
    let err = session.control.compact().await.unwrap_err();
    assert!(matches!(err, DriverError::Script { line: 3, .. }), "{err}");
}

#[tokio::test]
async fn answers_follow_the_branch_of_the_answer_given() {
    let a = script_id(1);
    let branch = |label: &str| {
        vec![ScriptStep::Emit {
            emit: DriverEvent::ToolCallFinished {
                item: ItemKey::Tool("tool-r1".to_owned()),
                outcome: ToolOutcome::Ok,
                output: ToolResult {
                    text: label.to_owned(),
                    structured: None,
                },
            },
            delay_ms: 0,
        }]
    };
    let script = FakeScript::from_steps([
        ScriptStep::Expect(Expect::Send),
        ScriptStep::Emit {
            emit: DriverEvent::TurnStarted { inputs: vec![a] },
            delay_ms: 0,
        },
        ScriptStep::Emit {
            emit: permission("r1"),
            delay_ms: 0,
        },
        ScriptStep::Expect(Expect::Respond {
            req: AgentRequestId::new("r1"),
            reply: None,
            branches: BTreeMap::from([
                (ReplyKind::Allow, branch("ran")),
                (ReplyKind::Deny, branch("denied")),
            ]),
        }),
        ScriptStep::Emit {
            emit: turn_ended(vec![a], TurnEnd::Completed),
            delay_ms: 0,
        },
    ]);

    for (reply, expected) in [
        (AgentReply::Allow, "ran"),
        (AgentReply::Deny { message: None }, "denied"),
    ] {
        let mut session = start(script.clone()).await;
        session.control.send(input(1)).await.unwrap();
        assert!(matches!(
            next(&mut session.events).await,
            DriverEvent::TurnStarted { .. }
        ));
        assert_eq!(next(&mut session.events).await, permission("r1"));

        let unknown = session
            .control
            .respond(AgentRequestId::new("r9"), AgentReply::Allow)
            .await
            .unwrap_err();
        assert!(matches!(unknown, DriverError::UnknownRequest(_)));

        session
            .control
            .respond(AgentRequestId::new("r1"), reply)
            .await
            .unwrap();
        match next(&mut session.events).await {
            DriverEvent::ToolCallFinished { output, .. } => assert_eq!(output.text, expected),
            other => panic!("unexpected {other:?}"),
        }
        assert!(matches!(
            next(&mut session.events).await,
            DriverEvent::TurnEnded { .. }
        ));
        let again = session
            .control
            .respond(AgentRequestId::new("r1"), AgentReply::Allow)
            .await
            .unwrap_err();
        assert!(matches!(again, DriverError::UnknownRequest(_)));
    }
}

#[tokio::test]
async fn a_reply_of_the_wrong_kind_fails() {
    let script = FakeScript::from_steps([
        ScriptStep::Emit {
            emit: permission("r1"),
            delay_ms: 0,
        },
        ScriptStep::Expect(Expect::Respond {
            req: AgentRequestId::new("r1"),
            reply: Some(ReplyKind::Allow),
            branches: BTreeMap::new(),
        }),
    ]);
    let mut session = start(script).await;
    next(&mut session.events).await;
    let err = session
        .control
        .respond(
            AgentRequestId::new("r1"),
            AgentReply::Deny { message: None },
        )
        .await
        .unwrap_err();
    assert!(matches!(err, DriverError::Script { line: 2, .. }), "{err}");
}

#[tokio::test(start_paused = true)]
async fn an_unscripted_interrupt_ends_the_turn_and_withdraws_requests() {
    let a = script_id(1);
    let script = FakeScript::from_steps([
        ScriptStep::Expect(Expect::Send),
        ScriptStep::Emit {
            emit: DriverEvent::TurnStarted { inputs: vec![a] },
            delay_ms: 0,
        },
        ScriptStep::Emit {
            emit: permission("r1"),
            delay_ms: 0,
        },
        ScriptStep::Emit {
            emit: text(0, "never shown"),
            delay_ms: 60_000,
        },
        ScriptStep::Expect(Expect::Respond {
            req: AgentRequestId::new("r1"),
            reply: None,
            branches: BTreeMap::new(),
        }),
        ScriptStep::Emit {
            emit: turn_ended(vec![a], TurnEnd::Completed),
            delay_ms: 0,
        },
        ScriptStep::Expect(Expect::Send),
        ScriptStep::Emit {
            emit: DriverEvent::TurnStarted {
                inputs: vec![script_id(2)],
            },
            delay_ms: 0,
        },
    ]);
    let mut session = start(script).await;
    let first = input(1);
    session.control.send(first.clone()).await.unwrap();
    next(&mut session.events).await;
    assert_eq!(next(&mut session.events).await, permission("r1"));

    // The fake is inside the 60 s delay; the interrupt cuts it short.
    session.control.interrupt().await.unwrap();
    assert_eq!(
        next(&mut session.events).await,
        DriverEvent::RequestCancelled {
            req: AgentRequestId::new("r1")
        }
    );
    assert_eq!(
        next(&mut session.events).await,
        DriverEvent::TurnEnded {
            inputs: vec![first.id],
            reason: TurnEnd::Interrupted(InterruptCause::User),
            usage: Usage::default(),
            cost: TurnCost::None,
            duration_ms: 0,
        }
    );

    // The session stays usable and the script goes on after the turn.
    let second = input(2);
    session.control.send(second.clone()).await.unwrap();
    assert_eq!(
        next(&mut session.events).await,
        DriverEvent::TurnStarted {
            inputs: vec![second.id]
        }
    );
    let exit = session.control.shutdown(Shutdown::Graceful).await.unwrap();
    assert_eq!(exit.code, Some(0));
}

#[tokio::test]
async fn caps_without_interrupt_or_compaction_refuse_them() {
    let caps = Capabilities {
        interrupt: false,
        compact: false,
        input_while_busy: BusyInput::Reject,
        ..FakeDriver::full_caps()
    };
    let script = FakeScript::from_steps([
        ScriptStep::Expect(Expect::Send),
        ScriptStep::Emit {
            emit: DriverEvent::TurnStarted {
                inputs: vec![script_id(1)],
            },
            delay_ms: 0,
        },
        ScriptStep::Expect(Expect::Send),
    ]);
    let mut session = FakeDriver::new(script)
        .with_caps(caps)
        .start(spec())
        .await
        .unwrap();
    assert!(!session.info.caps.interrupt);
    session.control.send(input(1)).await.unwrap();
    next(&mut session.events).await;

    assert!(matches!(
        session.control.interrupt().await,
        Err(DriverError::Unsupported("interrupt"))
    ));
    assert!(matches!(
        session.control.compact().await,
        Err(DriverError::Unsupported(_))
    ));
    assert!(matches!(
        session.control.send(input(2)).await,
        Err(DriverError::WrongState(_))
    ));
}

#[tokio::test]
async fn queries_are_answered_from_the_script() {
    let reply = QueryReply::Context(ContextUse {
        used: 1200,
        window: 200_000,
    });
    let script = FakeScript::from_steps([ScriptStep::Expect(Expect::Query {
        query: Some(SessionQuery::Context),
        reply: reply.clone(),
    })]);
    let mut session = start(script).await;
    assert_eq!(
        session.control.query(SessionQuery::Context).await.unwrap(),
        reply
    );
}

#[tokio::test]
async fn a_killed_session_reports_the_lost_turn() {
    let script = FakeScript::from_steps([
        ScriptStep::Expect(Expect::Send),
        ScriptStep::Emit {
            emit: DriverEvent::TurnStarted {
                inputs: vec![script_id(1)],
            },
            delay_ms: 0,
        },
        ScriptStep::Expect(Expect::Interrupt),
    ]);
    let mut session = start(script).await;
    let sent = input(1);
    session.control.send(sent.clone()).await.unwrap();
    next(&mut session.events).await;
    let exit = session.control.shutdown(Shutdown::Kill).await.unwrap();
    assert_eq!(exit.signal, Some(9));
    assert!(matches!(
        next(&mut session.events).await,
        DriverEvent::Error(AgentError::ProcessExited { .. })
    ));
    assert_eq!(
        next(&mut session.events).await,
        DriverEvent::TurnEnded {
            inputs: vec![sent.id],
            reason: TurnEnd::Failed,
            usage: Usage::default(),
            cost: TurnCost::Lost,
            duration_ms: 0,
        }
    );
    assert_eq!(
        next(&mut session.events).await,
        DriverEvent::SessionEnded { exit }
    );
    assert!(session.events.recv().await.is_none());
}

#[test]
fn from_events_infers_the_calls() {
    let a = script_id(1);
    let events = vec![
        DriverEvent::TurnStarted { inputs: vec![a] },
        permission("r1"),
        permission("r2"),
        DriverEvent::RequestCancelled {
            req: AgentRequestId::new("r2"),
        },
        turn_ended(vec![a], TurnEnd::Interrupted(InterruptCause::User)),
    ];
    let script = FakeScript::from_events(events);
    let kinds: Vec<String> = script.steps().map(describe).collect();
    assert_eq!(
        kinds,
        [
            "send",
            "an event",
            "an event",
            "respond to r1",
            "an event",
            "interrupt",
            "an event",
            "an event"
        ]
    );
}

fn emit(event: DriverEvent) -> ScriptStep {
    ScriptStep::Emit {
        emit: event,
        delay_ms: 0,
    }
}

fn respond_with(req: &str, branches: Vec<(ReplyKind, Vec<ScriptStep>)>) -> ScriptStep {
    ScriptStep::Expect(Expect::Respond {
        req: AgentRequestId::new(req),
        reply: None,
        branches: branches.into_iter().collect(),
    })
}

#[tokio::test]
async fn inputs_bind_as_events_name_them_so_untaken_branches_bind_nothing() {
    let (a, x, y) = (script_id(1), script_id(2), script_id(3));
    let script = FakeScript::from_steps([
        ScriptStep::Expect(Expect::Send),
        emit(DriverEvent::TurnStarted { inputs: vec![a] }),
        emit(permission("r1")),
        respond_with(
            "r1",
            vec![(
                ReplyKind::Allow,
                vec![
                    emit(turn_ended(vec![a], TurnEnd::Completed)),
                    ScriptStep::Expect(Expect::Send),
                    emit(DriverEvent::TurnStarted { inputs: vec![x] }),
                ],
            )],
        ),
        emit(turn_ended(vec![a], TurnEnd::Completed)),
        ScriptStep::Expect(Expect::Send),
        emit(DriverEvent::TurnStarted { inputs: vec![y] }),
    ]);
    let driver = FakeDriver::new(script);
    let mut session = driver.start(spec()).await.unwrap();
    let (first, second) = (input(1), input(2));
    session.control.send(first.clone()).await.unwrap();
    next(&mut session.events).await;
    next(&mut session.events).await;
    session
        .control
        .respond(
            AgentRequestId::new("r1"),
            AgentReply::Deny { message: None },
        )
        .await
        .unwrap();
    assert_eq!(
        next(&mut session.events).await,
        turn_ended(vec![first.id], TurnEnd::Completed)
    );
    session.control.send(second.clone()).await.unwrap();
    assert_eq!(
        next(&mut session.events).await,
        DriverEvent::TurnStarted {
            inputs: vec![second.id]
        }
    );
    driver.assert_finished();
}

#[tokio::test]
async fn an_interrupt_finds_the_turn_end_inside_an_answer_branch() {
    let a = script_id(1);
    let script = FakeScript::from_steps([
        ScriptStep::Expect(Expect::Send),
        emit(DriverEvent::TurnStarted { inputs: vec![a] }),
        emit(permission("r1")),
        respond_with(
            "r1",
            vec![(
                ReplyKind::Allow,
                vec![emit(turn_ended(vec![a], TurnEnd::Completed))],
            )],
        ),
        ScriptStep::Expect(Expect::Send),
        emit(DriverEvent::TurnStarted {
            inputs: vec![script_id(2)],
        }),
        emit(turn_ended(vec![script_id(2)], TurnEnd::Completed)),
    ]);
    let driver = FakeDriver::new(script);
    let mut session = driver.start(spec()).await.unwrap();
    session.control.send(input(1)).await.unwrap();
    next(&mut session.events).await;
    next(&mut session.events).await;

    session.control.interrupt().await.unwrap();
    assert!(matches!(
        next(&mut session.events).await,
        DriverEvent::RequestCancelled { .. }
    ));
    assert!(matches!(
        next(&mut session.events).await,
        DriverEvent::TurnEnded {
            reason: TurnEnd::Interrupted(InterruptCause::User),
            ..
        }
    ));
    // The next turn was not dropped with the interrupted one.
    let second = input(2);
    session.control.send(second.clone()).await.unwrap();
    assert_eq!(
        next(&mut session.events).await,
        DriverEvent::TurnStarted {
            inputs: vec![second.id]
        }
    );
    next(&mut session.events).await;
    driver.assert_finished();
}

#[tokio::test]
async fn an_interrupt_that_would_skip_an_expected_call_fails() {
    let a = script_id(1);
    let reply = QueryReply::Context(ContextUse { used: 1, window: 2 });
    let script = FakeScript::from_steps([
        ScriptStep::Expect(Expect::Send),
        emit(DriverEvent::TurnStarted { inputs: vec![a] }),
        ScriptStep::Expect(Expect::Query {
            query: None,
            reply: reply.clone(),
        }),
        ScriptStep::Expect(Expect::Interrupt),
        emit(turn_ended(
            vec![a],
            TurnEnd::Interrupted(InterruptCause::User),
        )),
    ]);
    let driver = FakeDriver::new(script);
    let mut session = driver.start(spec()).await.unwrap();
    session.control.send(input(1)).await.unwrap();
    next(&mut session.events).await;

    let err = session.control.interrupt().await.unwrap_err();
    assert!(
        matches!(&err, DriverError::Script { line: 3, message } if message.contains("query")),
        "{err}"
    );
    // Nothing changed: the query is still expected, then the interrupt.
    assert_eq!(
        session.control.query(SessionQuery::Context).await.unwrap(),
        reply
    );
    session.control.interrupt().await.unwrap();
    assert!(matches!(
        next(&mut session.events).await,
        DriverEvent::TurnEnded { .. }
    ));
    assert_eq!(driver.problems().len(), 1, "{:?}", driver.problems());
}

#[tokio::test]
async fn an_unscripted_interrupt_may_not_skip_an_expected_send() {
    let a = script_id(1);
    let script = FakeScript::from_steps([
        ScriptStep::Expect(Expect::Send),
        emit(DriverEvent::TurnStarted { inputs: vec![a] }),
        emit(text(0, "partial")),
        ScriptStep::Expect(Expect::Send),
        emit(DriverEvent::InputFolded {
            input: script_id(2),
        }),
        emit(turn_ended(vec![a, script_id(2)], TurnEnd::Completed)),
    ]);
    let mut session = start(script).await;
    session.control.send(input(1)).await.unwrap();
    next(&mut session.events).await;
    next(&mut session.events).await;
    let err = session.control.interrupt().await.unwrap_err();
    assert!(matches!(err, DriverError::Script { line: 4, .. }), "{err}");
}

#[tokio::test]
async fn swallowed_errors_and_unmet_expectations_fail_the_check() {
    let script = FakeScript::from_steps([
        ScriptStep::Expect(Expect::Send),
        ScriptStep::Expect(Expect::Compact),
    ]);
    let driver = FakeDriver::new(script);
    let mut session = driver.start(spec()).await.unwrap();
    assert_eq!(
        driver.problems(),
        ["session 1: still expects send (line 1)"]
    );

    // The code under test ignores this error, but the fake remembers it.
    let _ = session.control.compact().await;
    session.control.send(input(1)).await.unwrap();
    let problems = driver.problems();
    assert_eq!(problems.len(), 2, "{problems:?}");
    assert!(problems[0].starts_with("session 1: compact: script line 1"));
    assert_eq!(problems[1], "session 1: still expects compact (line 2)");

    let check = std::panic::catch_unwind(|| driver.assert_finished());
    assert!(check.is_err());
}

#[tokio::test]
async fn a_session_that_went_as_scripted_passes_the_check() {
    let script = FakeScript::from_steps([
        ScriptStep::Expect(Expect::Send),
        emit(DriverEvent::TurnStarted {
            inputs: vec![script_id(1)],
        }),
        emit(turn_ended(vec![script_id(1)], TurnEnd::Completed)),
    ]);
    let driver = FakeDriver::new(script);
    let mut session = driver.start(spec()).await.unwrap();
    session.control.send(input(1)).await.unwrap();
    next(&mut session.events).await;
    next(&mut session.events).await;
    driver.assert_finished();
    session.control.shutdown(Shutdown::Graceful).await.unwrap();
    driver.assert_finished();
}

#[test]
fn capabilities_start_from_none() {
    let mut caps = Capabilities::none();
    assert!(!caps.interrupt && !caps.compact);
    assert_eq!(caps.input_while_busy, BusyInput::Reject);
    caps.interrupt = true;
    assert_ne!(caps, Capabilities::none());
}

#[tokio::test]
async fn an_interrupt_before_the_turn_starts_meets_the_expected_one() {
    let script = FakeScript::from_steps([
        ScriptStep::Expect(Expect::Send),
        ScriptStep::Expect(Expect::Interrupt),
        ScriptStep::Emit {
            emit: DriverEvent::TurnStarted {
                inputs: vec![script_id(1)],
            },
            delay_ms: 0,
        },
        ScriptStep::Emit {
            emit: turn_ended(
                vec![script_id(1)],
                TurnEnd::Interrupted(InterruptCause::User),
            ),
            delay_ms: 0,
        },
    ]);
    let fake = FakeDriver::new(script);
    let mut session = fake.start(spec()).await.unwrap();
    session.control.send(input(1)).await.unwrap();
    session.control.interrupt().await.unwrap();
    assert!(matches!(
        next(&mut session.events).await,
        DriverEvent::TurnStarted { .. }
    ));
    assert!(matches!(
        next(&mut session.events).await,
        DriverEvent::TurnEnded {
            reason: TurnEnd::Interrupted(InterruptCause::User),
            ..
        }
    ));
    fake.assert_finished();
}
