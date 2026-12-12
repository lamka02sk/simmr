//! The chat scenarios that define when the engine is done.
//!
//! Each test drives the engine through its handle against fake agents and checks the
//! journal it writes, the live deltas it publishes and the topic views a client would get.
//! They are ignored until the engine's loop is built; the implementation is done when they
//! all pass unchanged (helpers may grow).

mod common;

use common::*;
use simmr_driver::fake::ReplyKind;
use simmr_driver::{
    AgentError, DriverEvent, ExitInfo, FakeDriver, InterruptCause, NativeStart, SessionChange,
    TurnCost, TurnEnd,
};
use simmr_engine::{ArchiveChat, ChatCommand, EngineError, RenameChat, StaleState};
use simmr_proto::{
    AgentKind, Answer, Answerer, ChatActivity, ChatId, CommandId, ContextUse, Effort, HostId,
    ItemBody, ItemIdx, ItemState, Marker, Message, ModelId, NeedsYouKind, NeedsYouState,
    PermissionDecision, PermissionMode, PlanDecision, QuestionAnswer, RecordedAnswer, Reply,
    RuleMatcher, SessionConfig, SessionState, StartChat, ToolKind, ToolOutcome, TopicDelta,
    TranscriptDelta, TurnIdx, UsdMicros, VoidReason,
};
use simmr_store::event::Event;
use simmr_store::payload::{
    CostBasis, ItemContent, SessionOwner, TurnCost as JournalCost, TurnEndReason,
};
use simmr_store::{Actor, DeviceRef, EventKind};

const DESKTOP: Actor = Actor::User {
    device: DeviceRef::Desktop,
};

fn concat(parts: &[&[&'static str]]) -> Vec<&'static str> {
    parts.iter().flat_map(|part| part.iter().copied()).collect()
}

fn item_content(event: &Event) -> (&ItemIdx, &TurnIdx, &ItemContent) {
    match event {
        Event::ItemCompleted(item) => (&item.idx, &item.turn, &item.content),
        other => panic!("not an item: {other:?}"),
    }
}

/// Scenario: a new chat, its first turn streaming to a completed message.
#[tokio::test]
async fn a_new_chat_streams_its_first_turn_to_a_completed_message() {
    let h = Harness::start([one_turn(("Hel", "lo there")).build()]).await;

    let chat = h.start_chat("Say hello\nand nothing else").await;
    h.wait_for_count(EventKind::TurnEnded, 1).await;

    // Journal: the chat and its session in one commit, then the turn.
    assert_kinds(&h.kinds(), &concat(&[STARTED, SIMPLE_TURN]));
    let journal = h.journal();
    let Event::ChatCreated(created) = &journal[0].event else {
        panic!("chat.created first");
    };
    assert_eq!(created.title, "Say hello");
    assert_eq!(created.config, config());
    assert_eq!(created.host, HostId::LOCAL);
    assert_eq!(journal[0].envelope.actor, DESKTOP);
    let Event::MessageSent(sent) = &journal[1].event else {
        panic!("chat.message_sent second");
    };
    assert_eq!(sent.message, Message::text("Say hello\nand nothing else"));

    let specs = h.driver.specs();
    assert_eq!(specs.len(), 1);
    let NativeStart::New { id: native } = &specs[0].native else {
        panic!("a new chat starts a new session");
    };
    assert_eq!(
        specs[0].cwd,
        h.dir.path().join("chats").join(chat.to_string())
    );
    assert!(specs[0].cwd.is_dir(), "the chat's directory is created");
    assert_eq!(specs[0].model, Some(ModelId(MODEL.to_owned())));
    assert_eq!(specs[0].mode, PermissionMode::AskFirst);
    let Event::SessionStarted(started) = &journal[2].event else {
        panic!("session.started third");
    };
    assert_eq!(started.native_id.as_deref(), Some(native.as_str()));
    assert_eq!(started.owner, SessionOwner::Chat(chat));
    assert_eq!(journal[2].envelope.actor, Actor::Engine);

    let (idx, turn, content) = item_content(&journal[5].event);
    assert_eq!((idx.get(), turn.get()), (0, 0));
    assert_eq!(
        content,
        &ItemContent::User {
            message: Message::text("Say hello\nand nothing else"),
            whisper: false,
        }
    );
    let (idx, _, content) = item_content(&journal[6].event);
    assert_eq!(idx.get(), 1);
    assert_eq!(
        content,
        &ItemContent::Assistant {
            text: "Hello there".to_owned()
        }
    );
    assert!(matches!(journal[6].envelope.actor, Actor::Agent { .. }));
    let Event::UsageRecorded(usage) = &journal[7].event else {
        panic!("usage before the turn's end");
    };
    assert_eq!(usage.turn.get(), 0);
    assert_eq!(usage.usage, USAGE);
    assert_eq!(
        usage.cost,
        JournalCost::Reported {
            usd: UsdMicros::new(12_500),
            basis: CostBasis::ApiPrices
        }
    );
    assert_eq!(
        usage.context,
        Some(ContextUse {
            used: 42_000,
            window: 200_000
        })
    );
    let Event::TurnEnded(ended) = &journal[8].event else {
        panic!("turn end last");
    };
    assert_eq!(ended.reason, TurnEndReason::Completed);

    // Live: the user's message at once, then the text as it streamed; never journaled.
    let session = h.session(chat);
    let live = h
        .sink
        .live_on(&simmr_engine::live::transcript_topic(session));
    assert_eq!(live.len(), 3, "{live:?}");
    assert!(matches!(
        &live[0].delta,
        TopicDelta::Transcript(TranscriptDelta::ItemAppended(item))
            if item.idx.get() == 0 && item.state == ItemState::Streaming
    ));
    assert!(matches!(
        &live[1].delta,
        TopicDelta::Transcript(TranscriptDelta::ItemAppended(item))
            if item.idx.get() == 1 && body_text(item) == Some("Hel")
    ));
    assert_eq!(
        live[2].delta,
        TopicDelta::Transcript(TranscriptDelta::TextDelta {
            item: ItemIdx::new(1),
            text: "lo there".to_owned()
        })
    );
    assert!(live.windows(2).all(|w| w[0].live_seq < w[1].live_seq));

    // Every commit was announced, in journal order.
    let announced = h.sink.committed();
    assert!(announced.windows(2).all(|w| w[0].0 < w[1].0));
    assert_eq!(announced.last().map(|c| c.0), Some(h.last_pos()));

    // Views.
    let view = h.chat(chat);
    assert_eq!(view.header.title, "Say hello");
    assert_eq!(view.session.map(|s| s.state), Some(SessionState::Ready));
    assert_eq!(view.stats.turns, 1);
    assert_eq!(view.stats.usage, USAGE);
    assert_eq!(view.stats.cost, Some(UsdMicros::new(12_500)));
    assert!(view.needs_you.is_empty());
    let sidebar = h.sidebar();
    assert_eq!(sidebar.chats.len(), 1);
    assert_eq!(sidebar.chats[0].activity, ChatActivity::Idle);
    let transcript = h.transcript(session);
    let texts: Vec<_> = transcript.items.iter().map(body_text).collect();
    assert_eq!(
        texts,
        [Some("Say hello\nand nothing else"), Some("Hello there")]
    );
    assert!(
        transcript
            .items
            .iter()
            .all(|i| i.state == ItemState::Complete)
    );
    assert!(h.handle.live().transcript(session).items.is_empty());

    h.driver.assert_finished();
}

/// Scenario: two messages in a row, each its own turn of the same session.
#[tokio::test]
async fn two_messages_in_a_row_are_two_turns_of_one_session() {
    let script = one_turn(("Hi", "!"))
        .expect_send()
        .turn_started(&[2])
        .text("m2", &["Again", "."])
        .turn_ended(&[2], TurnEnd::Completed);
    let h = Harness::start([script.build()]).await;

    let chat = h.start_chat("Hello").await;
    h.wait_for_count(EventKind::TurnEnded, 1).await;
    let reply = h.send(chat, "Once more").await.unwrap();
    let Reply::Accepted { pos, .. } = reply else {
        panic!("a message is accepted");
    };
    h.wait_for_count(EventKind::TurnEnded, 2).await;

    assert_kinds(
        &h.kinds(),
        &concat(&[STARTED, SIMPLE_TURN, &["chat.message_sent"], SIMPLE_TURN]),
    );
    let journal = h.journal();
    assert_eq!(
        nth(&journal, EventKind::MessageSent, 1).envelope.pos,
        pos,
        "Accepted names the message's position"
    );
    let turns: Vec<_> = events_of(&journal, EventKind::TurnStarted)
        .iter()
        .map(|e| match &e.event {
            Event::TurnStarted(t) => t.turn.get(),
            _ => unreachable!(),
        })
        .collect();
    assert_eq!(turns, [0, 1]);
    let (idx, turn, _) = item_content(&nth(&journal, EventKind::ItemCompleted, 2).event);
    assert_eq!((idx.get(), turn.get()), (2, 1));
    assert_eq!(h.driver.specs().len(), 1, "one session for both turns");

    let view = h.chat(chat);
    assert_eq!(view.stats.turns, 2);
    assert_eq!(view.stats.cost, Some(UsdMicros::new(25_000)));
    assert_eq!(h.transcript(h.session(chat)).items.len(), 4);
    h.driver.assert_finished();
}

/// Scenario: a message sent while the agent works folds into the running turn; a client
/// that subscribes mid-stream sees the partial text.
#[tokio::test]
async fn a_message_sent_while_the_agent_works_joins_the_turn() {
    let script = Script::new()
        .expect_send()
        .turn_started(&[1])
        .text_deltas("m1", &["Working on"])
        .expect_send()
        .folded(2)
        .text_deltas("m1", &[" it"])
        .text_completed("m1", "Working on it")
        .turn_ended(&[1, 2], TurnEnd::Completed);
    let h = Harness::start([script.build()]).await;

    let chat = h.start_chat("Fix the rounding").await;
    let session = h.session(chat);
    h.wait_for_live_text(session, "Working on").await;

    // A late subscriber's snapshot holds the text so far.
    let snapshot = h.transcript(session);
    assert_eq!(snapshot.items.len(), 2);
    assert_eq!(snapshot.items[1].state, ItemState::Streaming);
    assert_eq!(body_text(&snapshot.items[1]), Some("Working on"));
    assert_eq!(h.sidebar().chats[0].activity, ChatActivity::Working);

    h.send(chat, "Per invoice, please").await.unwrap();
    h.wait_for_count(EventKind::TurnEnded, 1).await;

    assert_kinds(
        &h.kinds(),
        &[
            "chat.created",
            "chat.message_sent",
            "session.started",
            "chat.session_attached",
            "session.turn_started",
            "session.item_completed",
            "chat.message_sent",
            "session.item_completed",
            "session.item_completed",
            "session.usage_recorded",
            "session.turn_ended",
        ],
    );
    let journal = h.journal();
    let (idx, turn, content) = item_content(&nth(&journal, EventKind::ItemCompleted, 1).event);
    assert_eq!(
        (idx.get(), turn.get()),
        (2, 0),
        "the whisper keeps the index it got when sent"
    );
    assert_eq!(
        content,
        &ItemContent::User {
            message: Message::text("Per invoice, please"),
            whisper: true,
        }
    );
    let (idx, _, content) = item_content(&nth(&journal, EventKind::ItemCompleted, 2).event);
    assert_eq!(idx.get(), 1);
    assert_eq!(
        content,
        &ItemContent::Assistant {
            text: "Working on it".to_owned()
        }
    );
    assert_eq!(h.count(EventKind::TurnStarted), 1, "one turn answered both");
    let items = h.transcript(session).items;
    assert!(matches!(
        &items[2].body,
        ItemBody::User { whisper: true, .. }
    ));
    h.driver.assert_finished();
}

/// Scenario: a permission request allowed once.
#[tokio::test]
async fn a_permission_allowed_once() {
    let script = Script::new()
        .expect_send()
        .turn_started(&[1])
        .tool_call("t1", ToolKind::Run, "Bash", "cargo test")
        .permission("r1", "t1", "cargo test")
        .expect_respond("r1", ReplyKind::Allow)
        .tool_finished("t1", ToolOutcome::Ok, "test result: ok")
        .text("m1", &["Tests pass."])
        .turn_ended(&[1], TurnEnd::Completed);
    let h = Harness::start([script.build()]).await;

    let chat = h.start_chat("Run the tests").await;
    h.wait_for_count(EventKind::NeedsYouRaised, 1).await;

    // Waiting on the user: the chat, the sidebar and the transcript all say so.
    let view = h.chat(chat);
    assert_eq!(view.session.map(|s| s.state), Some(SessionState::Waiting));
    assert_eq!(view.needs_you.len(), 1);
    let open = &view.needs_you[0];
    assert_eq!(
        open.kind,
        NeedsYouKind::Permission {
            tool: ToolKind::Run,
            subject: "cargo test".to_owned(),
            reason: Some("Run it".to_owned()),
            host_name: "laptop".to_owned(),
        }
    );
    assert_eq!(open.asker, "Tofu");
    assert_eq!(open.state, NeedsYouState::Open);
    let row = &h.sidebar().chats[0];
    assert_eq!(
        (row.activity, row.open_needs_you),
        (ChatActivity::NeedsYou, 1)
    );
    let session = h.session(chat);
    assert!(
        h.transcript(session)
            .items
            .iter()
            .any(|item| matches!(&item.body, ItemBody::NeedsYou(n) if n.id == open.id))
    );

    let reply = h
        .answer(open.id, Answer::Permission(PermissionDecision::AllowOnce))
        .await
        .unwrap();
    assert!(matches!(reply, Reply::Accepted { .. }));
    h.wait_for_count(EventKind::TurnEnded, 1).await;

    assert_kinds(
        &h.kinds(),
        &concat(&[
            STARTED,
            &[
                "session.turn_started",
                "session.item_completed",
                "session.item_completed",
                "needs_you.raised",
                "needs_you.answered",
                "session.item_updated",
                "session.item_completed",
                "session.usage_recorded",
                "session.turn_ended",
            ],
        ]),
    );
    let journal = h.journal();
    let raised = nth(&journal, EventKind::NeedsYouRaised, 0);
    let Event::NeedsYouRaised(payload) = &raised.event else {
        unreachable!()
    };
    let place = payload.place.expect("raised in the session");
    assert_eq!((place.turn.get(), place.item.get()), (0, 2));
    let answered = nth(&journal, EventKind::NeedsYouAnswered, 0);
    assert_eq!(answered.envelope.actor, DESKTOP);
    let Event::NeedsYouAnswered(payload) = &answered.event else {
        unreachable!()
    };
    assert_eq!(payload.by, Answerer::Desktop);
    assert_eq!(
        payload.answer,
        RecordedAnswer::Permission(PermissionDecision::AllowOnce)
    );
    let Event::ItemUpdated(updated) = &nth(&journal, EventKind::ItemUpdated, 0).event else {
        unreachable!()
    };
    let ItemContent::ToolCall(call) = &updated.content else {
        panic!("the tool call is updated");
    };
    assert_eq!(updated.idx.get(), 1);
    assert_eq!(call.outcome, Some(ToolOutcome::Ok));
    assert_eq!(call.subject.as_deref(), Some("cargo test"));
    assert_eq!(h.sidebar().chats[0].activity, ChatActivity::Idle);
    assert!(h.open_items(chat).is_empty());
    h.driver.assert_finished();
}

/// Scenario: "always allow in this chat"; the second identical request is answered by the
/// rule, in the same commit that raises it.
#[tokio::test]
async fn a_permission_allowed_always_answers_the_next_identical_request() {
    let script = Script::new()
        .expect_send()
        .turn_started(&[1])
        .tool_call("t1", ToolKind::Run, "Bash", "cargo test")
        .permission("r1", "t1", "cargo test")
        .expect_respond("r1", ReplyKind::Allow)
        .tool_finished("t1", ToolOutcome::Error, "1 failed")
        .tool_call("t2", ToolKind::Run, "Bash", "cargo test")
        .permission("r2", "t2", "cargo test")
        .expect_respond("r2", ReplyKind::Allow)
        .tool_finished("t2", ToolOutcome::Ok, "ok")
        .text("m1", &["Fixed."])
        .turn_ended(&[1], TurnEnd::Completed);
    let h = Harness::start([script.build()]).await;

    let chat = h.start_chat("Make the tests pass").await;
    h.wait_for_count(EventKind::NeedsYouRaised, 1).await;
    let item = h.only_open_item(chat);
    h.answer(
        item,
        Answer::Permission(PermissionDecision::AllowAlways {
            matcher: RuleMatcher::ExactCommand("cargo test".to_owned()),
        }),
    )
    .await
    .unwrap();
    h.wait_for_count(EventKind::TurnEnded, 1).await;

    let journal = h.journal();
    let first_answer = nth(&journal, EventKind::NeedsYouAnswered, 0);
    let second_raised = nth(&journal, EventKind::NeedsYouRaised, 1);
    let second_answer = nth(&journal, EventKind::NeedsYouAnswered, 1);
    assert_eq!(
        second_answer.envelope.actor,
        Actor::Rule {
            created_by: first_answer.envelope.event_id
        },
        "the automatic answer names its rule"
    );
    let Event::NeedsYouAnswered(payload) = &second_answer.event else {
        unreachable!()
    };
    assert_eq!(payload.by, Answerer::Rule);
    assert_eq!(
        payload.answer,
        RecordedAnswer::Permission(PermissionDecision::AllowOnce)
    );
    assert_eq!(
        second_answer.envelope.pos.get(),
        second_raised.envelope.pos.get() + 1
    );
    assert!(
        !h.sink
            .committed()
            .iter()
            .any(|(pos, _)| *pos == second_raised.envelope.pos),
        "raised and answered by the rule in one commit, so the chat never shows it waiting"
    );
    assert_eq!(h.count(EventKind::NeedsYouRaised), 2);
    assert!(h.open_items(chat).is_empty());
    h.driver.assert_finished();
}

/// Scenario: a permission request denied; the agent continues its turn.
#[tokio::test]
async fn a_permission_denied() {
    let script = Script::new()
        .expect_send()
        .turn_started(&[1])
        .tool_call("t1", ToolKind::Run, "Bash", "rm -rf target")
        .permission("r1", "t1", "rm -rf target")
        .expect_respond("r1", ReplyKind::Deny)
        .tool_finished("t1", ToolOutcome::Denied, "The user denied this.")
        .text("m1", &["Leaving target alone."])
        .turn_ended(&[1], TurnEnd::Completed);
    let h = Harness::start([script.build()]).await;

    let chat = h.start_chat("Clean up").await;
    h.wait_for_count(EventKind::NeedsYouRaised, 1).await;
    let item = h.only_open_item(chat);
    h.answer(
        item,
        Answer::Permission(PermissionDecision::Deny { message: None }),
    )
    .await
    .unwrap();
    h.wait_for_count(EventKind::TurnEnded, 1).await;

    let journal = h.journal();
    let Event::NeedsYouAnswered(answered) = &nth(&journal, EventKind::NeedsYouAnswered, 0).event
    else {
        unreachable!()
    };
    assert_eq!(
        answered.answer,
        RecordedAnswer::Permission(PermissionDecision::Deny { message: None })
    );
    let Event::ItemUpdated(updated) = &nth(&journal, EventKind::ItemUpdated, 0).event else {
        unreachable!()
    };
    assert!(
        matches!(&updated.content, ItemContent::ToolCall(c) if c.outcome == Some(ToolOutcome::Denied))
    );
    let Event::TurnEnded(ended) = &nth(&journal, EventKind::TurnEnded, 0).event else {
        unreachable!()
    };
    assert_eq!(
        ended.reason,
        TurnEndReason::Completed,
        "a deny does not end the turn"
    );
    h.driver.assert_finished();
}

/// Scenario: a question answered; a malformed answer first is refused and journals nothing.
#[tokio::test]
async fn a_question_answered() {
    let script = Script::new()
        .expect_send()
        .turn_started(&[1])
        .question("r1", "t1")
        .expect_respond("r1", ReplyKind::Answers)
        .text("m1", &["Per invoice it is."])
        .turn_ended(&[1], TurnEnd::Completed);
    let h = Harness::start([script.build()]).await;

    let chat = h.start_chat("Fix the VAT rounding").await;
    h.wait_for_count(EventKind::NeedsYouRaised, 1).await;
    let item = h.only_open_item(chat);
    assert_eq!(
        h.open_items(chat)[0].kind,
        NeedsYouKind::Question {
            questions: vec![question()]
        }
    );

    let before = h.last_pos();
    let bad = h
        .answer(
            item,
            Answer::Question(vec![QuestionAnswer::Choices(vec![5])]),
        )
        .await
        .unwrap_err();
    assert!(matches!(bad, EngineError::AnswerMismatch(_)));
    assert_eq!(bad.to_proto().code, simmr_proto::ErrorCode::BadRequest);
    assert_eq!(h.last_pos(), before, "a refused answer journals nothing");

    h.answer(
        item,
        Answer::Question(vec![QuestionAnswer::Choices(vec![1])]),
    )
    .await
    .unwrap();
    h.wait_for_count(EventKind::TurnEnded, 1).await;

    assert_kinds(
        &h.kinds(),
        &concat(&[
            STARTED,
            &[
                "session.turn_started",
                "session.item_completed",
                "needs_you.raised",
                "needs_you.answered",
                "session.item_completed",
                "session.usage_recorded",
                "session.turn_ended",
            ],
        ]),
    );
    let journal = h.journal();
    let Event::NeedsYouAnswered(answered) = &nth(&journal, EventKind::NeedsYouAnswered, 0).event
    else {
        unreachable!()
    };
    assert_eq!(
        answered.answer,
        RecordedAnswer::Question(vec![QuestionAnswer::Choices(vec![1])])
    );
    h.driver.assert_finished();
}

fn plan_chat(command: CommandId) -> ChatCommand {
    ChatCommand::Start(StartChat {
        command,
        host: HostId::LOCAL,
        config: SessionConfig {
            mode: PermissionMode::PlanOnly,
            ..config()
        },
        message: Message::text("Plan the VAT fix"),
    })
}

const PLAN: &str = "1. Round per invoice.\n2. Add a test.";

/// Scenario: a plan approved with a change of mode.
#[tokio::test]
async fn a_plan_approved_into_another_mode() {
    let script = Script::new()
        .expect_send()
        .turn_started(&[1])
        .plan("r1", "t1", PLAN)
        .expect_respond("r1", ReplyKind::Approve)
        .config_changed(None, None, Some(PermissionMode::AcceptEdits))
        .text("m1", &["Done."])
        .turn_ended(&[1], TurnEnd::Completed);
    let h = Harness::start([script.build()]).await;

    let Reply::Created {
        id: simmr_proto::AnyId::Chat(chat),
        ..
    } = h.run(plan_chat(CommandId::generate())).await.unwrap()
    else {
        panic!("the chat starts");
    };
    assert_eq!(h.driver.specs()[0].mode, PermissionMode::PlanOnly);
    h.wait_for_count(EventKind::NeedsYouRaised, 1).await;
    let item = h.only_open_item(chat);
    assert_eq!(
        h.open_items(chat)[0].kind,
        NeedsYouKind::Plan {
            plan: PLAN.to_owned()
        }
    );
    h.answer(
        item,
        Answer::Plan(PlanDecision {
            approve: true,
            then_mode: PermissionMode::AcceptEdits,
            note: None,
        }),
    )
    .await
    .unwrap();
    h.wait_for_count(EventKind::TurnEnded, 1).await;

    assert_kinds(
        &h.kinds(),
        &concat(&[
            STARTED,
            &[
                "session.turn_started",
                "session.item_completed",
                "needs_you.raised",
                "needs_you.answered",
                "chat.config_set",
                "session.config_changed",
                "session.item_completed",
                "session.usage_recorded",
                "session.turn_ended",
            ],
        ]),
    );
    let journal = h.journal();
    let Event::ChatConfigSet(set) = &nth(&journal, EventKind::ChatConfigSet, 0).event else {
        unreachable!()
    };
    assert_eq!(set.config.mode, PermissionMode::AcceptEdits);
    let Event::SessionConfigChanged(changed) =
        &nth(&journal, EventKind::SessionConfigChanged, 0).event
    else {
        unreachable!()
    };
    assert_eq!(changed.config.mode, PermissionMode::AcceptEdits);
    assert_eq!(h.chat(chat).config.mode, PermissionMode::AcceptEdits);
    h.driver.assert_finished();
}

/// Scenario: a plan denied with a note; the mode stays.
#[tokio::test]
async fn a_plan_denied() {
    let script = Script::new()
        .expect_send()
        .turn_started(&[1])
        .plan("r1", "t1", PLAN)
        .expect_respond("r1", ReplyKind::Reject)
        .text("m1", &["I will make it smaller."])
        .turn_ended(&[1], TurnEnd::Completed);
    let h = Harness::start([script.build()]).await;

    let Reply::Created {
        id: simmr_proto::AnyId::Chat(chat),
        ..
    } = h.run(plan_chat(CommandId::generate())).await.unwrap()
    else {
        panic!("the chat starts");
    };
    h.wait_for_count(EventKind::NeedsYouRaised, 1).await;
    let item = h.only_open_item(chat);
    h.answer(
        item,
        Answer::Plan(PlanDecision {
            approve: false,
            then_mode: PermissionMode::AcceptEdits,
            note: Some("Smaller steps".to_owned()),
        }),
    )
    .await
    .unwrap();
    h.wait_for_count(EventKind::TurnEnded, 1).await;

    assert_eq!(h.count(EventKind::ChatConfigSet), 0);
    assert_eq!(h.count(EventKind::SessionConfigChanged), 0);
    assert_eq!(h.chat(chat).config.mode, PermissionMode::PlanOnly);
    let journal = h.journal();
    let Event::NeedsYouAnswered(answered) = &nth(&journal, EventKind::NeedsYouAnswered, 0).event
    else {
        unreachable!()
    };
    assert_eq!(
        answered.answer,
        RecordedAnswer::Plan(PlanDecision {
            approve: false,
            then_mode: PermissionMode::AcceptEdits,
            note: Some("Smaller steps".to_owned()),
        })
    );
    h.driver.assert_finished();
}

/// Scenario: interrupting a turn mid-stream with a request open. The agent withdraws the
/// request; a late answer is refused; the partial text is kept.
#[tokio::test]
async fn an_interrupt_mid_turn() {
    let script = Script::new()
        .expect_send()
        .turn_started(&[1])
        .text_deltas("m1", &["Let me"])
        .tool_call("t1", ToolKind::Run, "Bash", "sleep 100")
        .permission("r1", "t1", "sleep 100")
        .expect_interrupt()
        .cancelled("r1")
        .tool_finished("t1", ToolOutcome::StoppedBeforeRun, "")
        .turn_ended(&[1], TurnEnd::Interrupted(InterruptCause::User));
    let h = Harness::start([script.build()]).await;

    let chat = h.start_chat("Wait a bit").await;
    h.wait_for_count(EventKind::NeedsYouRaised, 1).await;
    let item = h.only_open_item(chat);
    let before = h.last_pos();
    let reply = h.interrupt(chat).await.unwrap();
    let Reply::Accepted { pos, .. } = reply else {
        panic!("the interrupt is accepted");
    };
    assert_eq!(
        pos.get(),
        before.get() + 1,
        "the marker is the interrupt's event"
    );
    h.wait_for_count(EventKind::TurnEnded, 1).await;

    assert_kinds(
        &h.kinds_after(before),
        &[
            "session.item_completed",
            "needs_you.voided",
            "session.item_updated",
            "session.item_completed",
            "session.usage_recorded",
            "session.turn_ended",
        ],
    );
    let journal = h.journal();
    let marker = journal.iter().find(|e| e.envelope.pos == pos).unwrap();
    assert_eq!(marker.envelope.actor, DESKTOP);
    let (idx, _, content) = item_content(&marker.event);
    assert_eq!(idx.get(), 4);
    assert_eq!(content, &ItemContent::Marker(Marker::Interrupted));
    let Event::NeedsYouVoided(voided) = &nth(&journal, EventKind::NeedsYouVoided, 0).event else {
        unreachable!()
    };
    assert_eq!(voided.reason, VoidReason::Withdrawn);
    let (idx, _, content) = item_content(&nth(&journal, EventKind::ItemCompleted, 3).event);
    assert_eq!(idx.get(), 1, "the partial text keeps its index");
    assert_eq!(
        content,
        &ItemContent::Assistant {
            text: "Let me".to_owned()
        }
    );
    let Event::TurnEnded(ended) = &nth(&journal, EventKind::TurnEnded, 0).event else {
        unreachable!()
    };
    assert_eq!(ended.reason, TurnEndReason::Interrupted);

    let late = h
        .answer(item, Answer::Permission(PermissionDecision::AllowOnce))
        .await
        .unwrap_err();
    assert!(matches!(
        late,
        EngineError::Stale {
            state: StaleState::Voided,
            ..
        }
    ));
    assert_eq!(h.count(EventKind::NeedsYouAnswered), 0);

    // Nothing runs now: another interrupt journals nothing.
    let quiet = h.last_pos();
    h.interrupt(chat).await.unwrap();
    assert_eq!(h.last_pos(), quiet);
    assert_eq!(h.sidebar().chats[0].activity, ChatActivity::Idle);
    h.driver.assert_finished();
}

/// Scenario: changing the model between turns; a change made during a turn waits for its
/// end.
#[tokio::test]
async fn configuring_the_model_between_turns() {
    let script = Script::new()
        .expect_send()
        .turn_started(&[1])
        .text_deltas("m1", &["Work"])
        .expect_send()
        .folded(2)
        .text_completed("m1", "Working.")
        .turn_ended(&[1, 2], TurnEnd::Completed)
        .expect_configure(SessionChange::Model(ModelId("claude-other".to_owned())))
        .expect_configure(SessionChange::Effort(Effort::High))
        .expect_send()
        .turn_started(&[3])
        .config_changed(Some("claude-other"), Some(Effort::High), None)
        .text("m2", &["Faster now."])
        .turn_ended(&[3], TurnEnd::Completed);
    let h = Harness::start([script.build()]).await;

    let chat = h.start_chat("Start").await;
    let session = h.session(chat);
    h.wait_for_live_text(session, "Work").await;

    // During the turn: journaled for the chat box at once, applied only after the turn.
    h.configure(chat, Some("claude-other"), Some(Effort::High), None)
        .await
        .unwrap();
    assert_eq!(
        h.chat(chat).config.model,
        ModelId("claude-other".to_owned())
    );
    assert_eq!(h.count(EventKind::SessionConfigChanged), 0);
    h.send(chat, "and this").await.unwrap();
    h.wait_for_count(EventKind::SessionConfigChanged, 1).await;

    h.send(chat, "Next").await.unwrap();
    h.wait_for_count(EventKind::TurnEnded, 2).await;

    let journal = h.journal();
    let Event::ChatConfigSet(set) = &nth(&journal, EventKind::ChatConfigSet, 0).event else {
        unreachable!()
    };
    assert_eq!(
        set.config,
        SessionConfig {
            model: ModelId("claude-other".to_owned()),
            effort: Some(Effort::High),
            ..config()
        }
    );
    assert!(
        nth(&journal, EventKind::SessionConfigChanged, 0)
            .envelope
            .pos
            > nth(&journal, EventKind::TurnEnded, 0).envelope.pos,
        "applied after the turn"
    );
    let markers: Vec<_> = events_of(&journal, EventKind::ItemCompleted)
        .into_iter()
        .filter(|e| matches!(&e.event, Event::ItemCompleted(i) if matches!(i.content, ItemContent::Marker(Marker::ConfigChanged(_)))))
        .collect();
    assert_eq!(markers.len(), 1);
    assert_eq!(
        h.count(EventKind::SessionConfigChanged),
        1,
        "the agent's report of the same config is not journaled twice"
    );

    // An unchanged configuration journals nothing.
    let quiet = h.last_pos();
    h.configure(chat, Some("claude-other"), None, None)
        .await
        .unwrap();
    assert_eq!(h.last_pos(), quiet);
    h.driver.assert_finished();
}

/// Scenario: the daemon dies mid-turn; the next start recovers, and the next message
/// resumes the same native session.
#[tokio::test]
async fn a_daemon_restart_mid_turn_then_the_chat_continues() {
    let first = Script::new()
        .expect_send()
        .turn_started(&[1])
        .text_deltas("m1", &["Half a"])
        .expect_interrupt();
    let h = Harness::start([first.build()]).await;
    let chat = h.start_chat("Do the long thing").await;
    let session = h.session(chat);
    h.wait_for_live_text(session, "Half a").await;
    let NativeStart::New { id: native } = h.driver.specs()[0].native.clone() else {
        panic!("a new session first");
    };
    let before = h.last_pos();
    let dir = h.crash().await;

    let second = Script::new()
        .expect_send()
        .turn_started(&[1])
        .text("m2", &["Picking up."])
        .turn_ended(&[1], TurnEnd::Completed);
    let h = Harness::on(dir, SessionsDriver::new([second.build()])).await;

    // Recovery: the turn interrupted with its cost lost, a marker, the session lost.
    assert_kinds(
        &h.kinds_after(before),
        &[
            "session.usage_recorded",
            "session.turn_ended",
            "session.item_completed",
            "session.lost",
        ],
    );
    let journal = h.journal();
    let Event::UsageRecorded(usage) = &nth(&journal, EventKind::UsageRecorded, 0).event else {
        unreachable!()
    };
    assert_eq!(usage.cost, JournalCost::Lost);
    let Event::TurnEnded(ended) = &nth(&journal, EventKind::TurnEnded, 0).event else {
        unreachable!()
    };
    assert_eq!(
        ended.reason,
        TurnEndReason::Interrupted,
        "the recovered turn is ended interrupted"
    );
    let (idx, turn, content) = item_content(&nth(&journal, EventKind::ItemCompleted, 1).event);
    assert_eq!(
        (idx.get(), turn.get()),
        (1, 0),
        "numbering continues after the last journaled item"
    );
    assert_eq!(content, &ItemContent::Marker(Marker::DaemonRestarted));
    assert!(
        journal
            .iter()
            .filter(|e| e.envelope.pos > before)
            .all(|e| e.envelope.actor == Actor::Engine)
    );
    assert_eq!(
        h.chat(chat).session.map(|s| s.state),
        Some(SessionState::Lost)
    );
    assert_eq!(h.sidebar().chats[0].activity, ChatActivity::Idle);
    assert!(h.driver.specs().is_empty(), "nothing resumes by itself");

    let recovered = h.last_pos();
    h.send(chat, "Go on").await.unwrap();
    h.wait_for_count(EventKind::TurnEnded, 2).await;

    let specs = h.driver.specs();
    assert_eq!(specs.len(), 1);
    assert_eq!(specs[0].native, NativeStart::Resume { id: native.clone() });
    assert_eq!(
        specs[0].cwd,
        h.dir.path().join("chats").join(chat.to_string())
    );
    assert_kinds(
        &h.kinds_after(recovered),
        &concat(&[&["chat.message_sent", "session.resumed"], SIMPLE_TURN]),
    );
    let journal = h.journal();
    let Event::TurnStarted(turn) = &nth(&journal, EventKind::TurnStarted, 1).event else {
        unreachable!()
    };
    assert_eq!(turn.turn.get(), 1);
    assert_eq!(h.session(chat), session, "the same session continues");
    assert_eq!(
        h.chat(chat).session.map(|s| s.state),
        Some(SessionState::Ready)
    );
    h.driver.assert_finished();
}

/// Scenario: the agent process exits mid-turn; the next message resumes it.
#[tokio::test]
async fn the_agent_exits_mid_turn() {
    let killed = ExitInfo {
        code: None,
        signal: Some(9),
    };
    let first = Script::new()
        .expect_send()
        .turn_started(&[1])
        .text_deltas("m1", &["Before the"])
        .error(AgentError::ProcessExited {
            exit: killed,
            stderr_tail: "stderr-canary-7Qp".to_owned(),
        })
        .emit(DriverEvent::TurnEnded {
            inputs: vec![input(1)],
            reason: TurnEnd::Failed,
            usage: simmr_proto::Usage::default(),
            cost: TurnCost::Lost,
            duration_ms: 400,
        })
        .session_ended(killed);
    let second = one_turn(("Back", " again"));
    let h = Harness::start([first.build(), second.build()]).await;

    let chat = h.start_chat("Crash, please").await;
    h.wait_for_count(EventKind::SessionLost, 1).await;

    assert_kinds(
        &h.kinds(),
        &concat(&[
            STARTED,
            &[
                "session.turn_started",
                "session.item_completed",
                "session.item_completed",
                "session.item_completed",
                "session.usage_recorded",
                "session.turn_ended",
                "session.lost",
            ],
        ]),
    );
    let journal = h.journal();
    let (idx, _, content) = item_content(&nth(&journal, EventKind::ItemCompleted, 1).event);
    assert_eq!(idx.get(), 2);
    let ItemContent::Error { message } = content else {
        panic!("an error item");
    };
    assert!(message.contains("signal 9"));
    assert!(
        !message.contains("stderr-canary-7Qp"),
        "stderr is never journaled"
    );
    let (idx, _, _) = item_content(&nth(&journal, EventKind::ItemCompleted, 2).event);
    assert_eq!(idx.get(), 1, "the partial text is kept at its index");
    let Event::TurnEnded(ended) = &nth(&journal, EventKind::TurnEnded, 0).event else {
        unreachable!()
    };
    assert_eq!(ended.reason, TurnEndReason::Failed);
    assert_eq!(
        h.chat(chat).session.map(|s| s.state),
        Some(SessionState::Lost)
    );

    h.send(chat, "Try again").await.unwrap();
    h.wait_for_count(EventKind::TurnEnded, 2).await;
    let specs = h.driver.specs();
    assert_eq!(specs.len(), 2);
    let NativeStart::New { id } = &specs[0].native else {
        panic!("new first");
    };
    assert_eq!(specs[1].native, NativeStart::Resume { id: id.clone() });
    assert_eq!(h.count(EventKind::SessionResumed), 1);
    h.driver.assert_finished();
}

/// Scenario: renaming and archiving a chat.
#[tokio::test]
async fn renaming_and_archiving_a_chat() {
    let h = Harness::start([one_turn(("Sure", ".")).build()]).await;
    let chat = h.start_chat("Hello").await;
    h.wait_for_count(EventKind::TurnEnded, 1).await;

    let rename = |title: &str| {
        ChatCommand::Rename(RenameChat {
            command: CommandId::generate(),
            chat,
            title: title.to_owned(),
        })
    };
    h.run(rename("  VAT rounding  ")).await.unwrap();
    assert_eq!(h.sidebar().chats[0].title, "VAT rounding");
    assert_eq!(h.chat(chat).header.title, "VAT rounding");
    let quiet = h.last_pos();
    h.run(rename("VAT rounding")).await.unwrap();
    assert_eq!(h.last_pos(), quiet, "an unchanged title journals nothing");
    assert!(matches!(
        h.run(rename("   ")).await,
        Err(EngineError::EmptyTitle)
    ));
    assert_eq!(h.last_pos(), quiet);

    let before = h.last_pos();
    let archive = ChatCommand::Archive(ArchiveChat {
        command: CommandId::generate(),
        chat,
    });
    h.run(archive).await.unwrap();
    assert_kinds(&h.kinds_after(before), &["chat.archived", "session.ended"]);
    assert!(h.sidebar().chats.is_empty());
    assert_eq!(
        h.chat(chat).session.map(|s| s.state),
        Some(SessionState::Ended)
    );

    let refused = h.send(chat, "Still there?").await.unwrap_err();
    assert!(matches!(refused, EngineError::ChatArchived(c) if c == chat));
    h.run(rename("Archived VAT")).await.unwrap();
    assert_eq!(h.chat(chat).header.title, "Archived VAT");
    let again = h.last_pos();
    h.run(ChatCommand::Archive(ArchiveChat {
        command: CommandId::generate(),
        chat,
    }))
    .await
    .unwrap();
    assert_eq!(h.last_pos(), again, "archiving twice journals nothing");
    h.driver.assert_finished();
}

/// Scenario: answers that come too late. A request the agent withdrew is never answered;
/// the first of two answers wins; an unknown item is not found.
#[tokio::test]
async fn a_stale_answer_after_the_request_was_cancelled() {
    let script = Script::new()
        .expect_send()
        .turn_started(&[1])
        .tool_call("t1", ToolKind::Run, "Bash", "make deploy")
        .permission("r1", "t1", "make deploy")
        .cancelled("r1")
        .tool_finished("t1", ToolOutcome::StoppedBeforeRun, "")
        .tool_call("t2", ToolKind::Run, "Bash", "make check")
        .permission("r2", "t2", "make check")
        .expect_respond("r2", ReplyKind::Allow)
        .tool_finished("t2", ToolOutcome::Ok, "ok")
        .text("m1", &["Checked instead."])
        .turn_ended(&[1], TurnEnd::Completed);
    let h = Harness::start([script.build()]).await;

    let chat = h.start_chat("Ship it").await;
    h.wait_for_count(EventKind::NeedsYouRaised, 2).await;
    let journal = h.journal();
    let withdrawn = nth(&journal, EventKind::NeedsYouVoided, 0);
    let simmr_store::Aggregate::NeedsYou(withdrawn_id) = withdrawn.envelope.aggregate else {
        panic!("a needs-you aggregate");
    };
    let withdrawn = simmr_proto::NeedsYouRef::new(HostId::LOCAL, withdrawn_id);

    let late = h
        .answer(withdrawn, Answer::Permission(PermissionDecision::AllowOnce))
        .await
        .unwrap_err();
    assert!(matches!(
        late,
        EngineError::Stale {
            state: StaleState::Voided,
            ..
        }
    ));
    assert_eq!(late.to_proto().code, simmr_proto::ErrorCode::Conflict);

    let open = h.only_open_item(chat);
    h.answer(open, Answer::Permission(PermissionDecision::AllowOnce))
        .await
        .unwrap();
    let second = h
        .answer(
            open,
            Answer::Permission(PermissionDecision::Deny { message: None }),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(
            second,
            EngineError::Stale {
                state: StaleState::Answered,
                ..
            }
        ),
        "{second:?}"
    );
    let unknown = h
        .answer(
            simmr_proto::NeedsYouRef::new(HostId::LOCAL, simmr_proto::NeedsYouId::generate()),
            Answer::Permission(PermissionDecision::AllowOnce),
        )
        .await
        .unwrap_err();
    assert!(matches!(unknown, EngineError::UnknownItem(_)));

    h.wait_for_count(EventKind::TurnEnded, 1).await;
    assert_eq!(h.count(EventKind::NeedsYouAnswered), 1);
    h.driver.assert_finished();
}

/// Scenario: a command retried with the same id is applied once and gets the same reply,
/// also after a daemon restart.
#[tokio::test]
async fn a_retried_command_is_applied_once() {
    let script = one_turn(("One", "."))
        .expect_send()
        .turn_started(&[2])
        .text("m2", &["Two", "."])
        .turn_ended(&[2], TurnEnd::Completed);
    let h = Harness::start([script.build()]).await;

    let start = CommandId::generate();
    let first = h.run(start_chat(start, "Count")).await.unwrap();
    let again = h.run(start_chat(start, "Count")).await.unwrap();
    assert_eq!(first, again);
    h.wait_for_count(EventKind::TurnEnded, 1).await;
    assert_eq!(h.count(EventKind::ChatCreated), 1);
    let Reply::Created {
        id: simmr_proto::AnyId::Chat(chat),
        pos,
    } = first
    else {
        panic!("created");
    };
    assert_eq!(
        pos,
        nth(&h.journal(), EventKind::ChatCreated, 0).envelope.pos
    );

    let send = ChatCommand::Send(simmr_proto::SendMessage {
        command: CommandId::generate(),
        chat,
        message: Message::text("And again"),
    });
    let first = h.run(send.clone()).await.unwrap();
    let again = h.run(send.clone()).await.unwrap();
    assert_eq!(first, again);
    h.wait_for_count(EventKind::TurnEnded, 2).await;
    assert_eq!(h.count(EventKind::MessageSent), 2, "the retry sent nothing");

    // After a restart the store's record answers, and nothing starts.
    let dir = h.shutdown().await;
    let h = Harness::on(dir, SessionsDriver::new(Vec::new())).await;
    let before = h.last_pos();
    let after_restart = h.run(send).await.unwrap();
    assert_eq!(after_restart, first);
    assert_eq!(h.last_pos(), before);
    assert!(h.driver.specs().is_empty());
}

/// The error cases of the request table that need no running session: each journals
/// nothing.
#[tokio::test]
async fn refused_commands_journal_nothing() {
    let mut caps = FakeDriver::full_caps();
    caps.modes = vec![PermissionMode::AskFirst, PermissionMode::AcceptEdits];
    let h = Harness::on(
        tempfile::tempdir().unwrap(),
        SessionsDriver::with_caps(Vec::new(), caps),
    )
    .await;

    let unknown = h
        .send(simmr_proto::ChatId::generate(), "Hi")
        .await
        .unwrap_err();
    assert_eq!(unknown.to_proto().code, simmr_proto::ErrorCode::NotFound);

    let empty = h
        .run(ChatCommand::Start(StartChat {
            command: CommandId::generate(),
            host: HostId::LOCAL,
            config: config(),
            message: Message { parts: Vec::new() },
        }))
        .await
        .unwrap_err();
    assert_eq!(empty.to_proto().code, simmr_proto::ErrorCode::BadRequest);

    let remote = h
        .run(ChatCommand::Start(StartChat {
            command: CommandId::generate(),
            host: HostId::new(1),
            config: config(),
            message: Message::text("Hi"),
        }))
        .await
        .unwrap_err();
    assert_eq!(remote.to_proto().code, simmr_proto::ErrorCode::Unsupported);

    let full = h
        .run(ChatCommand::Start(StartChat {
            command: CommandId::generate(),
            host: HostId::LOCAL,
            config: SessionConfig {
                mode: PermissionMode::FullAccess,
                ..config()
            },
            message: Message::text("Hi"),
        }))
        .await
        .unwrap_err();
    assert!(matches!(
        full,
        EngineError::ModeRefused {
            mode: PermissionMode::FullAccess
        }
    ));

    let codex = h
        .run(ChatCommand::Start(StartChat {
            command: CommandId::generate(),
            host: HostId::LOCAL,
            config: SessionConfig {
                agent: AgentKind::Codex,
                ..config()
            },
            message: Message::text("Hi"),
        }))
        .await
        .unwrap_err();
    assert_eq!(
        codex.to_proto().code,
        simmr_proto::ErrorCode::AgentUnavailable
    );

    // No scripted session is left, so the start itself fails: still nothing journaled.
    let failed = h
        .run(start_chat(CommandId::generate(), "Hi"))
        .await
        .unwrap_err();
    assert_eq!(failed.to_proto().code, simmr_proto::ErrorCode::Internal);

    assert!(h.kinds().is_empty(), "journal: {:?}", h.kinds());
}

/// A `Compact` command for `chat`.
fn compact(chat: simmr_proto::ChatId) -> ChatCommand {
    ChatCommand::Compact(simmr_proto::Compact {
        command: CommandId::generate(),
        target: simmr_proto::Target::Chat(chat),
    })
}

/// Scenario: a manual compaction runs as a turn of the agent; the journal records the
/// compaction, its marker and the turn's usage, and the command is accepted at once.
#[tokio::test]
async fn compacting_a_chat() {
    let script = one_turn(("Hi", "!"))
        .expect_compact()
        .emit(DriverEvent::TurnStarted { inputs: Vec::new() })
        .emit(DriverEvent::Compacting)
        .emit(DriverEvent::Compacted {
            trigger: simmr_driver::CompactTrigger::Manual,
            before: 120,
            after: 12,
        })
        .emit(DriverEvent::TurnEnded {
            inputs: Vec::new(),
            reason: TurnEnd::Completed,
            usage: simmr_proto::Usage::default(),
            cost: TurnCost::None,
            duration_ms: 5,
        });
    let h = Harness::start([script.build()]).await;
    let chat = h.start_chat("Hello").await;
    h.wait_for_count(EventKind::TurnEnded, 1).await;

    let before = h.last_pos();
    let reply = h.run(compact(chat)).await.unwrap();
    let Reply::Accepted { pos, .. } = reply else {
        panic!("a compaction is accepted");
    };
    assert_eq!(pos, before, "accepting a compaction journals nothing");
    h.wait_for_count(EventKind::TurnEnded, 2).await;

    assert_kinds(
        &h.kinds_after(before),
        &[
            "session.turn_started",
            "session.compacted",
            "session.item_completed",
            "session.usage_recorded",
            "session.turn_ended",
        ],
    );
    let journal = h.journal();
    let Event::SessionCompacted(compacted) = &nth(&journal, EventKind::SessionCompacted, 0).event
    else {
        unreachable!()
    };
    assert_eq!((compacted.before, compacted.after), (120, 12));
    let (idx, _, content) = item_content(&nth(&journal, EventKind::ItemCompleted, 2).event);
    assert_eq!(idx.get(), 2);
    assert_eq!(
        content,
        &ItemContent::Marker(Marker::Compacted {
            before: 120,
            after: 12
        })
    );
    assert_eq!(
        h.chat(chat).session.map(|s| s.state),
        Some(SessionState::Ready)
    );
    h.driver.assert_finished();
}

/// Scenario: the chat shows Working while a compaction runs, and a message sent meanwhile
/// joins its turn.
#[tokio::test]
async fn a_message_sent_while_a_compaction_runs_joins_its_turn() {
    let script = one_turn(("Hi", "!"))
        .expect_compact()
        .emit(DriverEvent::TurnStarted { inputs: Vec::new() })
        // The agent holds the turn open here until the message arrives.
        .expect_send()
        .folded(2)
        .emit(DriverEvent::Compacted {
            trigger: simmr_driver::CompactTrigger::Manual,
            before: 50,
            after: 5,
        })
        .turn_ended(&[2], TurnEnd::Completed);
    let h = Harness::start([script.build()]).await;
    let chat = h.start_chat("Hello").await;
    h.wait_for_count(EventKind::TurnEnded, 1).await;

    h.run(compact(chat)).await.unwrap();
    h.wait_for_count(EventKind::TurnStarted, 2).await;
    assert_eq!(h.sidebar().chats[0].activity, ChatActivity::Working);
    h.send(chat, "Keep this").await.unwrap();
    h.wait_for_count(EventKind::TurnEnded, 2).await;
    h.driver.assert_finished();
}

/// Scenario: a compaction is refused while a turn runs, and by an agent that cannot
/// compact.
#[tokio::test]
async fn a_compaction_needs_an_idle_chat_and_an_agent_that_can() {
    let script = Script::new()
        .expect_send()
        .turn_started(&[1])
        .expect_send()
        .folded(2)
        .turn_ended(&[1, 2], TurnEnd::Completed);
    let h = Harness::start([script.build()]).await;
    let chat = h.start_chat("Hello").await;
    h.wait_for_count(EventKind::TurnStarted, 1).await;
    let busy = h.run(compact(chat)).await.unwrap_err();
    assert!(matches!(busy, EngineError::NotIdle(c) if c == chat));
    h.send(chat, "Go on").await.unwrap();
    h.wait_for_count(EventKind::TurnEnded, 1).await;

    let mut caps = FakeDriver::full_caps();
    caps.compact = false;
    let h = Harness::on(
        tempfile::tempdir().unwrap(),
        SessionsDriver::with_caps([one_turn(("Hi", "!")).build()], caps),
    )
    .await;
    let chat = h.start_chat("Hello").await;
    h.wait_for_count(EventKind::TurnEnded, 1).await;
    let unsupported = h.run(compact(chat)).await.unwrap_err();
    assert!(matches!(unsupported, EngineError::Unsupported(_)));
    h.driver.assert_finished();
}

/// Scenario: compacting a chat whose session was lost resumes it first, and the reply
/// names the resume.
#[tokio::test]
async fn a_compaction_resumes_a_lost_session() {
    let killed = ExitInfo {
        code: None,
        signal: Some(9),
    };
    let first = Script::new()
        .expect_send()
        .turn_started(&[1])
        .text_deltas("m1", &["Half"])
        .error(AgentError::ProcessExited {
            exit: killed,
            stderr_tail: String::new(),
        })
        .emit(DriverEvent::TurnEnded {
            inputs: vec![input(1)],
            reason: TurnEnd::Failed,
            usage: simmr_proto::Usage::default(),
            cost: TurnCost::Lost,
            duration_ms: 10,
        })
        .session_ended(killed);
    let second = Script::new()
        .expect_compact()
        .emit(DriverEvent::TurnStarted { inputs: Vec::new() })
        .emit(DriverEvent::Compacted {
            trigger: simmr_driver::CompactTrigger::Manual,
            before: 10,
            after: 1,
        })
        .emit(DriverEvent::TurnEnded {
            inputs: Vec::new(),
            reason: TurnEnd::Completed,
            usage: simmr_proto::Usage::default(),
            cost: TurnCost::None,
            duration_ms: 5,
        });
    let h = Harness::start([first.build(), second.build()]).await;
    let chat = h.start_chat("Crash").await;
    h.wait_for_count(EventKind::SessionLost, 1).await;

    let before = h.last_pos();
    let reply = h.run(compact(chat)).await.unwrap();
    let Reply::Accepted { pos, .. } = reply else {
        panic!("a compaction is accepted");
    };
    assert_eq!(
        pos.get(),
        before.get() + 1,
        "the reply names session.resumed"
    );
    h.wait_for_count(EventKind::SessionCompacted, 1).await;
    assert_kinds(
        &h.kinds_after(before)[..2],
        &["session.resumed", "session.turn_started"],
    );
    let specs = h.driver.specs();
    assert_eq!(specs.len(), 2);
    let NativeStart::New { id } = &specs[0].native else {
        panic!("a new session first");
    };
    assert_eq!(specs[1].native, NativeStart::Resume { id: id.clone() });
    h.driver.assert_finished();
}

/// Starts a chat in plan mode.
async fn start_plan_chat(h: &Harness) -> ChatId {
    let reply = h.run(plan_chat(CommandId::generate())).await;
    let Ok(Reply::Created {
        id: simmr_proto::AnyId::Chat(chat),
        ..
    }) = reply
    else {
        panic!("the chat starts: {reply:?}");
    };
    chat
}

/// Approving a plan in the default way: continue in the mode it names.
fn approve() -> Answer {
    Answer::Plan(PlanDecision {
        approve: true,
        then_mode: PermissionMode::AcceptEdits,
        note: None,
    })
}

/// Waits until the fake has no script step or failure left to report, then checks it.
async fn finished(h: &Harness) {
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    while !h.driver.problems().is_empty() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "{:?}",
            h.driver.problems()
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    h.driver.assert_finished();
}

/// Scenario: a plan cannot be approved into full access, which needs a restart; nothing is
/// journaled.
#[tokio::test]
async fn a_plan_cannot_approve_full_access() {
    let script = Script::new()
        .expect_send()
        .turn_started(&[1])
        .plan("r1", "t1", PLAN);
    let h = Harness::start([script.build()]).await;
    let chat = start_plan_chat(&h).await;
    h.wait_for_count(EventKind::NeedsYouRaised, 1).await;
    let item = h.only_open_item(chat);

    let before = h.last_pos();
    let refused = h
        .answer(
            item,
            Answer::Plan(PlanDecision {
                approve: true,
                then_mode: PermissionMode::FullAccess,
                note: None,
            }),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(refused, EngineError::Unsupported(_)),
        "{refused:?}"
    );
    assert_eq!(h.last_pos(), before, "nothing is journaled");
    assert_eq!(h.chat(chat).config.mode, PermissionMode::PlanOnly);
    h.archive(chat).await.unwrap();
    h.driver.assert_finished();
}

/// Scenario: the agent refuses an answer it was sent. The answer is already journaled, so
/// the failure is journaled as an error item, and a mode the answer set is taken back.
#[tokio::test]
async fn an_answer_the_agent_does_not_take_is_journaled_as_an_error() {
    let script = Script::new()
        .expect_send()
        .turn_started(&[1])
        .plan("r1", "t1", PLAN)
        // The fake expects a denial and refuses the engine's approval.
        .expect_respond("r1", ReplyKind::Deny)
        .text("m1", &["Done."])
        .turn_ended(&[1], TurnEnd::Completed);
    let h = Harness::start([script.build()]).await;
    let chat = start_plan_chat(&h).await;
    h.wait_for_count(EventKind::NeedsYouRaised, 1).await;
    let item = h.only_open_item(chat);

    h.answer(item, approve()).await.unwrap();
    h.wait_for_count(EventKind::TurnEnded, 1).await;
    let journal = h.journal();
    let errors: Vec<String> = events_of(&journal, EventKind::ItemCompleted)
        .into_iter()
        .filter_map(|stored| match &stored.event {
            Event::ItemCompleted(item) => match &item.content {
                ItemContent::Error { message } => Some(message.clone()),
                _ => None,
            },
            _ => None,
        })
        .collect();
    assert_eq!(errors, [simmr_engine::ANSWER_FAILED.to_owned()]);
    assert_eq!(
        h.chat(chat).config.mode,
        PermissionMode::PlanOnly,
        "the mode the agent never entered is taken back"
    );
    assert_eq!(h.count(EventKind::NeedsYouAnswered), 1);
}

/// Scenario: a second compaction is refused until the first one's turn has started.
#[tokio::test]
async fn a_second_compaction_waits_for_the_first() {
    let script = one_turn(("Hi", "!"))
        .expect_compact()
        // No turn starts until the message below arrives.
        .expect_send()
        .emit(DriverEvent::TurnStarted {
            inputs: vec![input(2)],
        })
        .emit(DriverEvent::Compacted {
            trigger: simmr_driver::CompactTrigger::Manual,
            before: 5,
            after: 1,
        })
        .turn_ended(&[2], TurnEnd::Completed);
    let h = Harness::start([script.build()]).await;
    let chat = h.start_chat("Hello").await;
    h.wait_for_count(EventKind::TurnEnded, 1).await;

    h.run(compact(chat)).await.unwrap();
    let again = h.run(compact(chat)).await.unwrap_err();
    assert!(
        matches!(again, EngineError::NotIdle(c) if c == chat),
        "no second compaction before the first turn starts: {again:?}"
    );
    h.send(chat, "Keep this").await.unwrap();
    h.wait_for_count(EventKind::TurnEnded, 2).await;
    h.driver.assert_finished();
}

/// Scenario: a compaction the agent cannot run is journaled as an error, and the chat is
/// free again afterwards.
#[tokio::test]
async fn a_compaction_the_agent_refuses_is_journaled_as_an_error() {
    // The script has no compact step, so the fake refuses the call.
    let h = Harness::start([one_turn(("Hi", "!")).build()]).await;
    let chat = h.start_chat("Hello").await;
    h.wait_for_count(EventKind::TurnEnded, 1).await;

    h.run(compact(chat)).await.unwrap();
    h.wait_for_count(EventKind::ItemCompleted, 3).await;
    let journal = h.journal();
    let Event::ItemCompleted(error) = &nth(&journal, EventKind::ItemCompleted, 2).event else {
        unreachable!()
    };
    assert_eq!(
        error.content,
        ItemContent::Error {
            message: simmr_engine::COMPACT_FAILED.to_owned()
        }
    );
}

/// Scenario: a model change made during the turn waits for its end, and the mode a plan
/// approval chose is not put back to the old one afterwards.
#[tokio::test]
async fn a_plan_approval_keeps_its_mode_when_a_model_change_waits() {
    let script = Script::new()
        .expect_send()
        .turn_started(&[1])
        .plan("r1", "t1", PLAN)
        .expect_respond("r1", ReplyKind::Approve)
        .config_changed(None, None, Some(PermissionMode::AcceptEdits))
        .text("m1", &["Done."])
        .turn_ended(&[1], TurnEnd::Completed)
        // Only the model is configured after the turn; the mode is already in effect.
        .expect_configure(SessionChange::Model(ModelId("claude-other".to_owned())));
    let h = Harness::start([script.build()]).await;
    let chat = start_plan_chat(&h).await;
    h.wait_for_count(EventKind::NeedsYouRaised, 1).await;
    h.configure(chat, Some("claude-other"), None, None)
        .await
        .unwrap();
    let item = h.only_open_item(chat);
    h.answer(item, approve()).await.unwrap();
    h.wait_for_count(EventKind::TurnEnded, 1).await;

    assert_eq!(h.chat(chat).config.mode, PermissionMode::AcceptEdits);
    finished(&h).await;
}

/// Scenario: a model change made after a plan approval keeps the approved mode.
#[tokio::test]
async fn a_later_model_change_keeps_the_approved_mode() {
    let script = Script::new()
        .expect_send()
        .turn_started(&[1])
        .plan("r1", "t1", PLAN)
        .expect_respond("r1", ReplyKind::Approve)
        .config_changed(None, None, Some(PermissionMode::AcceptEdits))
        .text("m1", &["Done."])
        .turn_ended(&[1], TurnEnd::Completed)
        .expect_configure(SessionChange::Model(ModelId("claude-other".to_owned())));
    let h = Harness::start([script.build()]).await;
    let chat = start_plan_chat(&h).await;
    h.wait_for_count(EventKind::NeedsYouRaised, 1).await;
    let item = h.only_open_item(chat);
    h.answer(item, approve()).await.unwrap();
    h.wait_for_count(EventKind::TurnEnded, 1).await;
    h.configure(chat, Some("claude-other"), None, None)
        .await
        .unwrap();

    let journal = h.journal();
    let Event::ChatConfigSet(set) = &nth(&journal, EventKind::ChatConfigSet, 1).event else {
        unreachable!()
    };
    assert_eq!(
        set.config.mode,
        PermissionMode::AcceptEdits,
        "the approved mode is kept"
    );
    finished(&h).await;
}

/// Scenario: an answer whose commit fails changes nothing and sends nothing; the item is
/// still open in memory, so a retry reaches the store again.
#[tokio::test]
async fn an_answer_that_cannot_be_journaled_is_not_sent() {
    let script = Script::new()
        .expect_send()
        .turn_started(&[1])
        .question("r1", "t1")
        .expect_respond("r1", ReplyKind::Answers)
        .text("m1", &["Thanks."])
        .turn_ended(&[1], TurnEnd::Completed);
    let h = Harness::start([script.build()]).await;
    let chat = h.start_chat("Ask me").await;
    h.wait_for_count(EventKind::NeedsYouRaised, 1).await;
    let item = h.only_open_item(chat);
    plant_event(
        h.dir.path(),
        simmr_store::Aggregate::NeedsYou(item.id),
        Event::NeedsYouVoided(simmr_store::payload::NeedsYouVoided {
            reason: simmr_proto::VoidReason::Withdrawn,
        }),
    );
    let answer = Answer::Question(vec![QuestionAnswer::Choices(vec![1])]);
    let failed = h.answer(item, answer.clone()).await.unwrap_err();
    assert!(matches!(failed, EngineError::Store(_)), "{failed:?}");
    assert_eq!(
        h.count(EventKind::TurnEnded),
        0,
        "nothing reached the agent"
    );

    let retry = h.answer(item, answer).await.unwrap_err();
    assert!(
        matches!(retry, EngineError::Store(_)),
        "memory changed only after a successful commit: {retry:?}"
    );
}

/// Scenario: a plan answer whose commit fails leaves the mode alone and sends nothing; the
/// retry is accepted and reaches the agent once.
#[tokio::test]
async fn a_plan_answer_that_cannot_be_journaled() {
    let script = Script::new()
        .expect_send()
        .turn_started(&[1])
        .plan("r1", "t1", PLAN)
        .expect_respond("r1", ReplyKind::Approve)
        .config_changed(None, None, Some(PermissionMode::AcceptEdits))
        .text("m1", &["Done."])
        .turn_ended(&[1], TurnEnd::Completed);
    let h = Harness::start([script.build()]).await;
    let chat = start_plan_chat(&h).await;
    h.wait_for_count(EventKind::NeedsYouRaised, 1).await;
    let item = h.only_open_item(chat);
    plant_event(
        h.dir.path(),
        simmr_store::Aggregate::Chat(chat),
        Event::ChatRenamed(simmr_store::payload::ChatRenamed {
            title: "planted".to_owned(),
        }),
    );
    let failed = h.answer(item, approve()).await.unwrap_err();
    assert!(matches!(failed, EngineError::Store(_)), "{failed:?}");
    assert_eq!(h.count(EventKind::NeedsYouAnswered), 0);
    assert_eq!(h.chat(chat).config.mode, PermissionMode::PlanOnly);

    h.answer(item, approve()).await.unwrap();
    h.wait_for_count(EventKind::TurnEnded, 1).await;
    h.driver.assert_finished();
}

/// Scenario: a compaction waiting for a slow resume is answered (refused) when a message
/// takes the resume first.
#[tokio::test]
async fn a_compaction_overtaken_by_a_message_is_answered() {
    let killed = ExitInfo {
        code: None,
        signal: Some(9),
    };
    let first = Script::new()
        .expect_send()
        .turn_started(&[1])
        .error(AgentError::ProcessExited {
            exit: killed,
            stderr_tail: String::new(),
        })
        .emit(DriverEvent::TurnEnded {
            inputs: vec![input(1)],
            reason: TurnEnd::Failed,
            usage: simmr_proto::Usage::default(),
            cost: TurnCost::Lost,
            duration_ms: 1,
        })
        .session_ended(killed);
    let second = one_turn(("Ok", "."));
    let h = Harness::on(
        tempfile::tempdir().unwrap(),
        SessionsDriver::planned([
            Plan::Run(first.build()),
            Plan::Slow(second.build(), std::time::Duration::from_millis(300)),
        ]),
    )
    .await;
    let chat = h.start_chat("Crash").await;
    h.wait_for_count(EventKind::SessionLost, 1).await;

    let compact = h.submit(compact(chat));
    let send = h.submit(ChatCommand::Send(simmr_proto::SendMessage {
        command: CommandId::generate(),
        chat,
        message: Message::text("Go on"),
    }));
    let reply = tokio::time::timeout(std::time::Duration::from_secs(5), compact)
        .await
        .expect("the compaction is answered");
    assert!(matches!(reply, Err(EngineError::NotIdle(_))), "{reply:?}");
    send.await.unwrap();
    h.wait_for_count(EventKind::TurnEnded, 2).await;
}

/// Scenario: the resume for a compaction cannot be journaled; the resumed agent is stopped
/// rather than left running beside the next one.
#[tokio::test]
async fn a_compaction_resume_that_cannot_be_journaled_stops_its_agent() {
    use std::sync::atomic::{AtomicBool, Ordering};

    let killed = ExitInfo {
        code: None,
        signal: Some(9),
    };
    let first = Script::new()
        .expect_send()
        .turn_started(&[1])
        .error(AgentError::ProcessExited {
            exit: killed,
            stderr_tail: String::new(),
        })
        .emit(DriverEvent::TurnEnded {
            inputs: vec![input(1)],
            reason: TurnEnd::Failed,
            usage: simmr_proto::Usage::default(),
            cost: TurnCost::Lost,
            duration_ms: 1,
        })
        .session_ended(killed);
    let stopped = std::sync::Arc::new(AtomicBool::new(false));
    let h = Harness::on(
        tempfile::tempdir().unwrap(),
        SessionsDriver::planned([
            Plan::Run(first.build()),
            Plan::RecordsShutdown(Script::new().build(), std::sync::Arc::clone(&stopped)),
        ]),
    )
    .await;
    let chat = h.start_chat("Crash").await;
    h.wait_for_count(EventKind::SessionLost, 1).await;
    let session = h.session(chat);
    plant_event(
        h.dir.path(),
        simmr_store::Aggregate::Session(session.id),
        Event::LimitsObserved(simmr_store::payload::LimitsObserved {
            reading: simmr_store::payload::LimitsReading::Unknown,
        }),
    );

    let failed = h.run(compact(chat)).await.unwrap_err();
    assert!(matches!(failed, EngineError::Store(_)), "{failed:?}");
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    while !stopped.load(Ordering::SeqCst) {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the resumed agent is stopped"
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
}

/// Scenario: the resume a compaction waits for fails to start; the command gets the
/// driver's error, and no fresh session is started for it.
#[tokio::test]
async fn a_compaction_whose_resume_fails_answers_with_the_driver_error() {
    let killed = ExitInfo {
        code: None,
        signal: Some(9),
    };
    let first = Script::new()
        .expect_send()
        .turn_started(&[1])
        .error(AgentError::ProcessExited {
            exit: killed,
            stderr_tail: String::new(),
        })
        .emit(DriverEvent::TurnEnded {
            inputs: vec![input(1)],
            reason: TurnEnd::Failed,
            usage: simmr_proto::Usage::default(),
            cost: TurnCost::Lost,
            duration_ms: 1,
        })
        .session_ended(killed);
    let h = Harness::on(
        tempfile::tempdir().unwrap(),
        SessionsDriver::planned([
            Plan::Run(first.build()),
            Plan::Fails(simmr_driver::DriverError::Refused("nope".to_owned())),
        ]),
    )
    .await;
    let chat = h.start_chat("Crash").await;
    h.wait_for_count(EventKind::SessionLost, 1).await;

    let failed = h.run(compact(chat)).await.unwrap_err();
    assert!(
        matches!(failed, EngineError::Driver { .. }),
        "the driver's error reaches the command: {failed:?}"
    );
    assert_eq!(h.driver.specs().len(), 2, "no fresh session was started");
}
