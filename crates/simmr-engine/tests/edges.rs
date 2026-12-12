//! The scenarios at the edges: requests that race each other or the agent, sessions whose
//! actor or driver goes away, archiving and shutting down while work runs, and the rules
//! that keep live deltas in order.
//!
//! Ignored until the engine's loop is built, like the scenarios in `chat.rs`.

#![allow(
    clippy::unwrap_used,
    reason = "test helpers: a setup step that fails must fail the test"
)]

mod common;

use std::time::Duration;

use common::*;
use simmr_driver::fake::ReplyKind;
use simmr_driver::{
    DriverError, DriverEvent, ExitInfo, FakeScript, InterruptCause, NativeStart, TurnEnd,
};
use simmr_engine::live::transcript_topic;
use simmr_engine::{ChatCommand, EngineError, RenameChat, StaleState, TOOL_OUTPUT_INLINE};
use simmr_proto::{
    AgentKind, AgentStatus, Answer, AnswerItem, ChatActivity, CommandId, Effort, ErrorCode,
    ItemBody, ItemIdx, Marker, Message, ModelId, ModelInfo, PermissionDecision, Reply, Retry,
    SessionState, ToolKind, ToolOutcome, TopicDelta, TranscriptDelta, TurnIdx, VoidReason,
};
use simmr_store::event::Event;
use simmr_store::payload::{ItemContent, TurnCost as JournalCost, TurnEndReason};
use simmr_store::{Actor, Change, DeviceRef, EventKind};

const DESKTOP: Actor = Actor::User {
    device: DeviceRef::Desktop,
};

fn item_content(event: &Event) -> (&ItemIdx, &TurnIdx, &ItemContent) {
    match event {
        Event::ItemCompleted(item) => (&item.idx, &item.turn, &item.content),
        other => panic!("not an item: {other:?}"),
    }
}

fn turn_ended(journal: &[simmr_store::StoredEvent], n: usize) -> TurnEndReason {
    match &nth(journal, EventKind::TurnEnded, n).event {
        Event::TurnEnded(ended) => ended.reason,
        _ => unreachable!(),
    }
}

fn assistant_texts(journal: &[simmr_store::StoredEvent]) -> Vec<String> {
    events_of(journal, EventKind::ItemCompleted)
        .into_iter()
        .filter_map(|stored| match item_content(&stored.event).2 {
            ItemContent::Assistant { text } => Some(text.clone()),
            _ => None,
        })
        .collect()
}

/// A first turn that streams `text`, then pauses on a permission request `r1` until it is
/// answered, then ends.
fn paused_turn(text: &str) -> Script {
    Script::new()
        .expect_send()
        .turn_started(&[1])
        .text("m1", &[text, " one"])
        .tool_call("t1", ToolKind::Run, "Bash", "make")
        .permission("r1", "t1", "make")
        .expect_respond("r1", ReplyKind::Allow)
        .tool_finished("t1", ToolOutcome::Ok, "built")
        .text("m2", &[text, " two"])
        .turn_ended(&[1], TurnEnd::Completed)
}

/// Scenario: a message sent while a permission request is open joins the turn; the request
/// stays open until answered.
#[tokio::test]
async fn a_message_sent_while_a_permission_is_open() {
    let script = Script::new()
        .expect_send()
        .turn_started(&[1])
        .tool_call("t1", ToolKind::Run, "Bash", "make")
        .permission("r1", "t1", "make")
        .expect_send()
        .folded(2)
        .expect_respond("r1", ReplyKind::Allow)
        .tool_finished("t1", ToolOutcome::Ok, "built")
        .text("m1", &["Built", ", and noted"])
        .turn_ended(&[1, 2], TurnEnd::Completed);
    let h = Harness::start([script.build()]).await;
    let chat = h.start_chat("Build it").await;
    h.wait_for_count(EventKind::NeedsYouRaised, 1).await;
    let item = h.only_open_item(chat);

    h.send(chat, "Use the release profile").await.unwrap();
    h.wait_for_count(EventKind::ItemCompleted, 3).await;
    assert_eq!(h.only_open_item(chat), item, "the request is still open");
    assert_eq!(h.sidebar().chats[0].activity, ChatActivity::NeedsYou);
    let journal = h.journal();
    let (_, _, whisper) = item_content(&nth(&journal, EventKind::ItemCompleted, 2).event);
    assert!(matches!(whisper, ItemContent::User { whisper: true, .. }));

    h.answer(item, Answer::Permission(PermissionDecision::AllowOnce))
        .await
        .unwrap();
    h.wait_for_count(EventKind::TurnEnded, 1).await;
    let journal = h.journal();
    assert_eq!(h.count(EventKind::NeedsYouAnswered), 1);
    assert_eq!(h.count(EventKind::NeedsYouVoided), 0);
    assert_eq!(turn_ended(&journal, 0), TurnEndReason::Completed);
    assert_eq!(h.sidebar().chats[0].activity, ChatActivity::Idle);
    h.driver.assert_finished();
}

/// Scenario: two chats stream at the same time; each transcript gets only its own deltas,
/// and every live delta is numbered one past the last and already in the live view.
#[tokio::test]
async fn two_chats_at_once_keep_their_deltas_apart() {
    let h = Harness::start([paused_turn("alpha").build(), paused_turn("beta").build()]).await;
    let a = h.start_chat("First").await;
    h.wait_for_count(EventKind::NeedsYouRaised, 1).await;
    let b = h.start_chat("Second").await;
    h.wait_for_count(EventKind::NeedsYouRaised, 2).await;

    let allow = Answer::Permission(PermissionDecision::AllowOnce);
    h.answer(h.only_open_item(b), allow.clone()).await.unwrap();
    h.answer(h.only_open_item(a), allow).await.unwrap();
    h.wait_for_count(EventKind::TurnEnded, 2).await;

    for (chat, own, other) in [(a, "alpha", "beta"), (b, "beta", "alpha")] {
        let session = h.session(chat);
        let deltas = h.sink.live_on(&transcript_topic(session));
        assert!(!deltas.is_empty());
        let text = format!("{deltas:?}");
        assert!(text.contains(own));
        assert!(
            !text.contains(other),
            "{own}'s transcript got {other}'s delta"
        );
        let items = h.transcript(session).items;
        assert!(
            items
                .iter()
                .all(|item| !format!("{item:?}").contains(other))
        );
    }
    let numbers: Vec<u64> = h.sink.live().iter().map(|delta| delta.live_seq).collect();
    let expected: Vec<u64> = (1..=numbers.len() as u64).collect();
    assert_eq!(
        numbers, expected,
        "live numbers rise by one with every delta"
    );
    assert!(
        h.sink.stale().is_empty(),
        "a live delta was published before the live view held it"
    );
    h.driver.assert_finished();
}

/// Scenario: two answers to one request sent at the same time: the first one queued wins,
/// the second is stale, and the agent hears one answer.
#[tokio::test]
async fn a_duplicate_answer_sent_concurrently() {
    let h = Harness::start([paused_turn("alpha").build()]).await;
    let chat = h.start_chat("Build").await;
    h.wait_for_count(EventKind::NeedsYouRaised, 1).await;
    let item = h.only_open_item(chat);

    let answer = |decision| {
        ChatCommand::Answer(AnswerItem {
            command: CommandId::generate(),
            item,
            answer: Answer::Permission(decision),
        })
    };
    let first = h.submit(answer(PermissionDecision::AllowOnce));
    let second = h.submit(answer(PermissionDecision::Deny { message: None }));
    let (second, first) = (second.await, first.await);
    assert!(matches!(first, Ok(Reply::Accepted { .. })));
    assert!(matches!(
        second,
        Err(EngineError::Stale {
            state: StaleState::Answered,
            ..
        })
    ));
    h.wait_for_count(EventKind::TurnEnded, 1).await;
    assert_eq!(h.count(EventKind::NeedsYouAnswered), 1);
    h.driver.assert_finished();
}

/// Scenario: the same `StartChat` sent twice while the agent's handshake is slow, as a
/// client that lost its connection retries. Both get the one reply; one chat is created
/// and one session started.
#[tokio::test]
async fn a_duplicate_command_id_in_flight_gets_the_same_reply() {
    let driver = SessionsDriver::planned([Plan::Slow(
        one_turn(("Hi", "!")).build(),
        Duration::from_millis(300),
    )]);
    let h = Harness::on(tempfile::tempdir().unwrap(), driver).await;
    let id = CommandId::generate();
    let first = h.submit(start_chat(id, "Hello"));
    h.wait_for_starts(1).await;
    let second = h.submit(start_chat(id, "Hello"));
    let (second, first) = (second.await.unwrap(), first.await.unwrap());
    assert_eq!(first, second);
    assert!(matches!(first, Reply::Created { .. }));
    h.wait_for_count(EventKind::TurnEnded, 1).await;
    assert_eq!(h.count(EventKind::ChatCreated), 1);
    assert_eq!(h.driver.specs().len(), 1);

    // After it was applied, the same id gets the recorded reply.
    assert_eq!(h.run(start_chat(id, "Hello")).await.unwrap(), first);
    h.driver.assert_finished();
}

/// Scenario: the user interrupts as the agent finishes. The marker is journaled, the turn
/// keeps the reason the agent gave, and nothing fails.
#[tokio::test]
async fn an_interrupt_racing_the_turn_s_end() {
    let script = Script::new()
        .expect_send()
        .turn_started(&[1])
        .text("m1", &["Done", "."])
        .expect_interrupt()
        .turn_ended(&[1], TurnEnd::Completed);
    let h = Harness::start([script.build()]).await;
    let chat = h.start_chat("Quick one").await;
    h.wait_for_count(EventKind::ItemCompleted, 2).await;

    let before = h.last_pos();
    let Reply::Accepted { pos, .. } = h.interrupt(chat).await.unwrap() else {
        panic!("the interrupt is accepted");
    };
    assert_eq!(pos.get(), before.get() + 1);
    h.wait_for_count(EventKind::TurnEnded, 1).await;
    let journal = h.journal();
    let marker = journal.iter().find(|e| e.envelope.pos == pos).unwrap();
    assert_eq!(
        item_content(&marker.event).2,
        &ItemContent::Marker(Marker::Interrupted)
    );
    assert_eq!(turn_ended(&journal, 0), TurnEndReason::Completed);
    let Event::UsageRecorded(usage) = &nth(&journal, EventKind::UsageRecorded, 0).event else {
        unreachable!()
    };
    assert!(matches!(usage.cost, JournalCost::Reported { .. }));
    h.driver.assert_finished();
}

/// Scenario: an interrupt right after the message, before the agent started its turn. The
/// inputs were sent and not taken, so a turn counts as running: the marker is journaled
/// in the turn the input starts, and the agent is interrupted.
#[tokio::test]
async fn an_interrupt_before_the_turn_starts() {
    let script = Script::new()
        .expect_send()
        .expect_interrupt()
        .turn_started(&[1])
        .turn_ended(&[1], TurnEnd::Interrupted(InterruptCause::User));
    let h = Harness::start([script.build()]).await;
    let chat = h.start_chat("Never mind").await;
    let before = h.last_pos();
    let Reply::Accepted { pos, .. } = h.interrupt(chat).await.unwrap() else {
        panic!("the interrupt is accepted");
    };
    assert_eq!(
        pos.get(),
        before.get() + 1,
        "the marker is journaled at once"
    );
    h.wait_for_count(EventKind::TurnEnded, 1).await;

    let journal = h.journal();
    let marker = journal.iter().find(|e| e.envelope.pos == pos).unwrap();
    assert_eq!(marker.envelope.actor, DESKTOP);
    let (_, turn, content) = item_content(&marker.event);
    assert_eq!(content, &ItemContent::Marker(Marker::Interrupted));
    assert_eq!(
        turn.get(),
        0,
        "the marker belongs to the turn the input starts"
    );
    assert_eq!(turn_ended(&journal, 0), TurnEndReason::Interrupted);
    assert_eq!(h.sidebar().chats[0].activity, ChatActivity::Idle);
    h.driver.assert_finished();
}

/// Scenario: a tool's output over 16 KiB is cut at a character boundary, in the journal
/// and in the live view while it streams.
#[tokio::test]
async fn tool_output_over_16_kib_is_cut() {
    let big = "é".repeat(TOOL_OUTPUT_INLINE);
    let script = Script::new()
        .expect_send()
        .turn_started(&[1])
        .tool_call("t1", ToolKind::Run, "Bash", "cat big.log")
        .emit(DriverEvent::ToolOutputDelta {
            item: tool("t1"),
            text: big.clone(),
        })
        .tool_call("t2", ToolKind::Run, "Bash", "rm big.log")
        .permission("r2", "t2", "rm big.log")
        .expect_respond("r2", ReplyKind::Allow)
        .tool_finished("t1", ToolOutcome::Ok, &big)
        .tool_finished("t2", ToolOutcome::Ok, "")
        .turn_ended(&[1], TurnEnd::Completed);
    let h = Harness::start([script.build()]).await;
    let chat = h.start_chat("Show the log").await;
    h.wait_for_count(EventKind::NeedsYouRaised, 1).await;

    let session = h.session(chat);
    let live = h.handle.live().transcript(session);
    let streaming = live
        .items
        .iter()
        .find_map(|item| match &item.body {
            ItemBody::ToolCall(call) if call.name == "Bash" && call.output.is_some() => {
                call.output.clone()
            }
            _ => None,
        })
        .expect("the streaming output is in the live view");
    assert!(streaming.text.len() <= TOOL_OUTPUT_INLINE);

    h.answer(
        h.only_open_item(chat),
        Answer::Permission(PermissionDecision::AllowOnce),
    )
    .await
    .unwrap();
    h.wait_for_count(EventKind::TurnEnded, 1).await;
    let journal = h.journal();
    let Event::ItemUpdated(updated) = &nth(&journal, EventKind::ItemUpdated, 0).event else {
        unreachable!()
    };
    let ItemContent::ToolCall(call) = &updated.content else {
        panic!("a tool call");
    };
    let output = call.output.as_ref().expect("the output is journaled");
    assert!(output.truncated);
    assert!(output.text.len() <= TOOL_OUTPUT_INLINE);
    assert!(output.text.chars().all(|c| c == 'é'));
    h.driver.assert_finished();
}

/// Scenario: archiving a chat while its agent works: the turn is journaled interrupted,
/// its open items voided, the session ended, in the archive's commit; the session is shut
/// down and nothing it sends afterwards is journaled. The chat's directory stays.
#[tokio::test]
async fn archiving_a_chat_while_its_agent_works() {
    let script = Script::new()
        .expect_send()
        .turn_started(&[1])
        .text_deltas("m1", &["Working"])
        .tool_call("t1", ToolKind::Run, "Bash", "make")
        .permission("r1", "t1", "make");
    let h = Harness::start([script.build()]).await;
    let chat = h.start_chat("Build").await;
    h.wait_for_count(EventKind::NeedsYouRaised, 1).await;
    h.wait_for_live_text(h.session(chat), "Working").await;

    let before = h.last_pos();
    let Reply::Accepted { pos, .. } = h.archive(chat).await.unwrap() else {
        panic!("the archive is accepted");
    };
    assert_eq!(pos.get(), before.get() + 1, "chat.archived comes first");
    assert_kinds(
        &h.kinds_after(before),
        &[
            "chat.archived",
            "session.item_completed",
            "needs_you.voided",
            "session.usage_recorded",
            "session.turn_ended",
            "session.ended",
        ],
    );
    let journal = h.journal();
    assert_eq!(turn_ended(&journal, 0), TurnEndReason::Interrupted);
    let Event::NeedsYouVoided(voided) = &nth(&journal, EventKind::NeedsYouVoided, 0).event else {
        unreachable!()
    };
    assert_eq!(voided.reason, VoidReason::SessionLost);
    assert_eq!(assistant_texts(&journal), ["Working"]);
    assert!(h.sidebar().chats.is_empty());
    let chat_dir = h.dir.path().join("chats").join(chat.to_string());
    assert!(chat_dir.is_dir(), "archiving keeps the chat's directory");

    let dir = h.shutdown().await;
    let h = Harness::on(dir, SessionsDriver::new([])).await;
    assert_eq!(h.count(EventKind::SessionLost), 0);
    assert_eq!(h.count(EventKind::SessionEnded), 1);
    assert_eq!(h.count(EventKind::TurnEnded), 1);
    assert!(chat_dir.is_dir());
    h.shutdown().await;
}

/// The first session of a chat: one turn, then the process exits, so the session is lost.
fn turn_then_exit() -> Script {
    one_turn(("Hi", "!")).session_ended(ExitInfo {
        code: Some(0),
        signal: None,
    })
}

/// Scenario: archiving while the session resumes is refused with a retry; once the resume
/// is done, the archive goes through.
#[tokio::test]
async fn archiving_while_the_session_starts_is_refused() {
    let resumed = Script::new()
        .expect_send()
        .turn_started(&[1])
        .text("m1", &["Back", "."])
        .turn_ended(&[1], TurnEnd::Completed);
    let driver = SessionsDriver::planned([
        Plan::Run(turn_then_exit().build()),
        Plan::Slow(resumed.build(), Duration::from_millis(500)),
    ]);
    let h = Harness::on(tempfile::tempdir().unwrap(), driver).await;
    let chat = h.start_chat("Hello").await;
    h.wait_for_count(EventKind::SessionLost, 1).await;

    let sent = h.submit(ChatCommand::Send(simmr_proto::SendMessage {
        command: CommandId::generate(),
        chat,
        message: simmr_proto::Message::text("Again"),
    }));
    h.wait_for_starts(2).await;
    let before = h.last_pos();
    let refused = h.archive(chat).await.unwrap_err();
    assert!(matches!(refused, EngineError::NotIdle(c) if c == chat));
    let proto = refused.to_proto();
    assert_eq!(proto.code, ErrorCode::Conflict);
    assert_eq!(proto.retry, Retry::After { ms: 500 });
    assert_eq!(h.last_pos(), before, "a refused archive journals nothing");

    sent.await.unwrap();
    h.wait_for_count(EventKind::TurnEnded, 2).await;
    h.archive(chat).await.unwrap();
    assert_eq!(
        h.chat(chat).session.map(|s| s.state),
        Some(SessionState::Ended)
    );
    h.driver.assert_finished();
}

/// Scenario: the agent refuses to resume (its conversation is gone): the old session is
/// ended, a fresh one starts with a fixed error item, and the message goes to it.
#[tokio::test]
async fn a_resume_the_agent_refuses_starts_a_fresh_session() {
    let driver = SessionsDriver::planned([
        Plan::Run(turn_then_exit().build()),
        Plan::Fails(DriverError::Refused(
            "No conversation found with that id".to_owned(),
        )),
        Plan::Run(one_turn(("Fresh", " start")).build()),
    ]);
    let h = Harness::on(tempfile::tempdir().unwrap(), driver).await;
    let chat = h.start_chat("Hello").await;
    h.wait_for_count(EventKind::SessionLost, 1).await;
    let old = h.session(chat);

    h.send(chat, "Still there?").await.unwrap();
    h.wait_for_count(EventKind::TurnEnded, 2).await;

    let specs = h.driver.specs();
    assert!(matches!(specs[1].native, NativeStart::Resume { .. }));
    assert!(matches!(specs[2].native, NativeStart::New { .. }));
    let new = h.session(chat);
    assert_ne!(new, old, "the chat moved to a fresh session");
    assert_eq!(h.count(EventKind::SessionEnded), 1, "the old session ended");
    assert_eq!(h.count(EventKind::SessionStarted), 2);

    let items = h.transcript(new).items;
    let error = items
        .iter()
        .find_map(|item| match &item.body {
            ItemBody::Error { message, .. } => Some(message.clone()),
            _ => None,
        })
        .expect("the fresh session starts with an error item");
    assert_eq!(error, simmr_engine::RESUME_FAILED);
    assert!(!format!("{items:?}").contains("No conversation found"));
    assert_eq!(assistant_texts(&h.journal()).last().unwrap(), "Fresh start");
    h.driver.assert_finished();
}

/// Scenario: a chat's directory was replaced by a symbolic link while its session was
/// gone: the resume is refused, nothing starts and nothing is journaled.
#[cfg(unix)]
#[tokio::test]
async fn a_chat_directory_replaced_by_a_link_is_refused() {
    let h = Harness::start([turn_then_exit().build()]).await;
    let chat = h.start_chat("Hello").await;
    h.wait_for_count(EventKind::SessionLost, 1).await;

    let chat_dir = h.dir.path().join("chats").join(chat.to_string());
    let elsewhere = h.dir.path().join("elsewhere");
    std::fs::rename(&chat_dir, &elsewhere).unwrap();
    std::os::unix::fs::symlink(&elsewhere, &chat_dir).unwrap();

    let before = h.last_pos();
    let refused = h.send(chat, "Again").await.unwrap_err();
    assert!(matches!(refused, EngineError::ChatDirectory(_)));
    assert_eq!(refused.to_proto().code, ErrorCode::Internal);
    assert_eq!(h.last_pos(), before);
    assert_eq!(h.driver.specs().len(), 1, "no session was started");
    h.driver.assert_finished();
}

/// Scenario: a refused resume whose fresh start also fails leaves the chat usable: the
/// old session is still there to resume, and the next message answers.
#[tokio::test]
async fn a_failed_fresh_start_leaves_the_chat_usable() {
    let driver = SessionsDriver::planned([
        Plan::Run(turn_then_exit().build()),
        Plan::Fails(DriverError::Refused("gone".to_owned())),
        Plan::Fails(DriverError::Refused("still gone".to_owned())),
        Plan::Run(one_turn(("Back", " again")).build()),
    ]);
    let h = Harness::on(tempfile::tempdir().unwrap(), driver).await;
    let chat = h.start_chat("Hello").await;
    h.wait_for_count(EventKind::SessionLost, 1).await;

    let failed = h.send(chat, "Still there?").await.unwrap_err();
    assert!(matches!(failed, EngineError::Driver { .. }), "{failed:?}");

    let again = tokio::time::timeout(Duration::from_secs(5), h.send(chat, "Again"))
        .await
        .expect("the chat answers after the failed start");
    again.expect("the second message is accepted");
    h.wait_for_count(EventKind::TurnEnded, 2).await;
    let specs = h.driver.specs();
    let NativeStart::New { id: original } = &specs[0].native else {
        panic!("the chat's first session is new: {:?}", specs[0].native);
    };
    assert!(
        matches!(&specs[3].native, NativeStart::Resume { id } if id == original),
        "the next message resumes the chat's original session: {:?}",
        specs[3].native
    );
    h.archive(chat).await.expect("the chat can be archived");
}

/// Scenario: a command whose commit fails changes nothing in memory either: the next
/// attempt decides again and journals.
#[tokio::test]
async fn a_command_that_cannot_be_journaled_changes_nothing() {
    let h = Harness::start([FakeScript::default()]).await;
    let chat = h.start_chat("Hello").await;
    plant_event(
        h.dir.path(),
        simmr_store::Aggregate::Chat(chat),
        Event::ChatRenamed(simmr_store::payload::ChatRenamed {
            title: "planted".to_owned(),
        }),
    );
    let rename = |title: &str| {
        ChatCommand::Rename(RenameChat {
            command: CommandId::generate(),
            chat,
            title: title.to_owned(),
        })
    };
    let failed = h.run(rename("First try")).await.unwrap_err();
    assert!(matches!(failed, EngineError::Store(_)), "{failed:?}");
    assert_eq!(
        h.chat(chat).header.title,
        "planted",
        "the failed command journaled nothing"
    );

    h.run(rename("First try")).await.unwrap();
    assert_eq!(
        h.chat(chat).header.title,
        "First try",
        "the retry decides again from the journal, not from changed memory"
    );
}

/// Scenario: a driver event whose commit fails does not wedge its session: it is
/// journaled lost on the next commit that works, and the next message resumes it.
#[tokio::test]
async fn a_driver_event_that_cannot_be_journaled_loses_its_session() {
    let first = Script::new()
        .expect_send()
        .turn_started(&[1])
        .expect_send()
        .turn_ended(&[1, 2], TurnEnd::Completed);
    let second = Script::new()
        .expect_send()
        .turn_started(&[1])
        .text("m2", &["Back", "."])
        .turn_ended(&[1], TurnEnd::Completed);
    let driver = SessionsDriver::planned([Plan::Run(first.build()), Plan::Run(second.build())]);
    let h = Harness::on(tempfile::tempdir().unwrap(), driver).await;
    let chat = h.start_chat("Hello").await;
    h.wait_for_count(EventKind::TurnStarted, 1).await;
    let session = h.session(chat);
    plant_event(
        h.dir.path(),
        simmr_store::Aggregate::Session(session.id),
        Event::LimitsObserved(simmr_store::payload::LimitsObserved {
            reading: simmr_store::payload::LimitsReading::Unknown,
        }),
    );
    // The turn's end commit now conflicts with the planted event.
    h.send(chat, "Go on").await.unwrap();
    h.wait_for_count(EventKind::SessionLost, 1).await;

    h.send(chat, "Again").await.unwrap();
    h.wait_for_count(EventKind::TurnEnded, 2).await;
    h.driver.assert_finished();
}

/// Scenario: an actor that panics while its session starts: the start fails with an
/// error reply, nothing is journaled, and the engine keeps serving.
#[tokio::test]
async fn a_start_whose_actor_panics_replies_and_journals_nothing() {
    let driver = SessionsDriver::planned([
        Plan::PanicsOnStart,
        Plan::Run(one_turn(("Back", " again")).build()),
    ]);
    let h = Harness::on(tempfile::tempdir().unwrap(), driver).await;
    let failed = tokio::time::timeout(
        Duration::from_secs(5),
        h.run(start_chat(CommandId::generate(), "Hello")),
    )
    .await
    .expect("the start is answered")
    .unwrap_err();
    assert!(matches!(failed, EngineError::Driver { .. }), "{failed:?}");
    assert!(h.kinds().is_empty(), "journal: {:?}", h.kinds());

    let chat = h.start_chat("Again").await;
    h.wait_for_count(EventKind::TurnEnded, 1).await;
    h.archive(chat).await.unwrap();
}

/// Scenario: a message sent just before the agent dies is journaled, not left streaming
/// in the live view forever.
#[tokio::test]
async fn a_message_sent_before_the_session_dies_is_journaled() {
    let script = Script::new().expect_send().session_ended(ExitInfo {
        code: Some(0),
        signal: None,
    });
    let h = Harness::start([script.build()]).await;
    let chat = h.start_chat("Hello").await;
    h.wait_for_count(EventKind::SessionLost, 1).await;

    let session = h.session(chat);
    h.wait_for_empty_overlay(session).await;
    let items = h.transcript(session).items;
    assert!(
        items.iter().any(|item| body_text(item) == Some("Hello")),
        "the sent message is in the transcript: {items:?}"
    );
}

/// Scenario: a user message reaches the overlay only after its commit.
#[tokio::test]
async fn a_user_message_is_shown_only_after_it_is_journaled() {
    let script = one_turn(("Ok", ".")).expect_send();
    let h = Harness::start([script.build()]).await;
    let chat = h.start_chat("Hello").await;
    h.wait_for_count(EventKind::TurnEnded, 1).await;

    h.send(chat, "Second").await.unwrap();
    let session = h.session(chat);
    let sent = nth(&h.journal(), EventKind::MessageSent, 1).envelope.pos;
    let shown = h
        .sink
        .live_on(&transcript_topic(session))
        .into_iter()
        .rfind(|delta| {
            matches!(&delta.delta,
                TopicDelta::Transcript(TranscriptDelta::ItemAppended(item))
                    if matches!(&item.body, ItemBody::User { message, .. } if *message == Message::text("Second")))
        })
        .expect("the user message was shown live");
    assert!(
        shown.as_of >= sent,
        "the overlay came before its commit: {} < {sent}",
        shown.as_of
    );
}

/// Scenario: thinking deltas are coalesced like text ones.
#[tokio::test]
async fn thinking_deltas_are_coalesced() {
    let pieces: Vec<String> = (0..100).map(|n| format!("{} ", n % 10)).collect();
    let mut script = Script::new().expect_send().turn_started(&[1]);
    for piece in &pieces {
        script = script.emit(DriverEvent::ThinkingDelta {
            item: block("m1", 0),
            text: Some(piece.clone()),
            estimated_tokens: None,
            parent: None,
        });
    }
    let h = Harness::start([script.turn_ended(&[1], TurnEnd::Completed).build()]).await;
    let chat = h.start_chat("Think").await;
    h.wait_for_count(EventKind::TurnEnded, 1).await;

    let session = h.session(chat);
    let deltas: Vec<_> = h
        .sink
        .live_on(&transcript_topic(session))
        .into_iter()
        .filter(|delta| {
            matches!(
                delta.delta,
                TopicDelta::Transcript(TranscriptDelta::ThinkingDelta { .. })
            )
        })
        .collect();
    assert!(
        deltas.len() < pieces.len() - 1,
        "{} thinking deltas for {} pieces",
        deltas.len(),
        pieces.len()
    );
    // The first piece is the item's first appearance; the rest come as deltas.
    let mut joined = String::new();
    for delta in h.sink.live_on(&transcript_topic(session)) {
        match delta.delta {
            TopicDelta::Transcript(TranscriptDelta::ItemAppended(item)) => {
                if let ItemBody::Thinking { text: Some(text) } = item.body {
                    joined.push_str(&text);
                }
            }
            TopicDelta::Transcript(TranscriptDelta::ThinkingDelta {
                text: Some(text), ..
            }) => {
                joined.push_str(&text);
            }
            _ => {}
        }
    }
    assert_eq!(joined, pieces.concat());
}

/// Scenario: a session's actor panics. The engine handles it as the session's end with an
/// unknown exit, and the chat goes on with the next message.
#[tokio::test]
async fn a_session_s_actor_panics() {
    let stuck = Script::new()
        .expect_send()
        .turn_started(&[1])
        .text_deltas("m1", &["Half"])
        .tool_call("t1", ToolKind::Run, "Bash", "make")
        .permission("r1", "t1", "make");
    let resumed = Script::new()
        .expect_send()
        .turn_started(&[1])
        .text("m1", &["Back", "."])
        .turn_ended(&[1], TurnEnd::Completed);
    let driver = SessionsDriver::planned([
        Plan::PanicsOnInterrupt(stuck.build()),
        Plan::Run(resumed.build()),
    ]);
    let h = Harness::on(tempfile::tempdir().unwrap(), driver).await;
    let chat = h.start_chat("Build").await;
    h.wait_for_count(EventKind::NeedsYouRaised, 1).await;
    h.wait_for_live_text(h.session(chat), "Half").await;

    h.interrupt(chat).await.unwrap();
    h.wait_for_count(EventKind::SessionLost, 1).await;
    let journal = h.journal();
    assert_eq!(turn_ended(&journal, 0), TurnEndReason::Failed);
    let Event::NeedsYouVoided(voided) = &nth(&journal, EventKind::NeedsYouVoided, 0).event else {
        unreachable!()
    };
    assert_eq!(voided.reason, VoidReason::SessionLost);
    assert_eq!(assistant_texts(&journal), ["Half"]);
    h.wait_for_empty_overlay(h.session(chat)).await;

    h.send(chat, "Try again").await.unwrap();
    h.wait_for_count(EventKind::TurnEnded, 2).await;
    h.driver.assert_finished();
}

/// Scenario: the driver's event channel closes without `SessionEnded`. The engine handles
/// it as the session's end with an unknown exit and keeps the text it had.
#[tokio::test]
async fn the_driver_s_event_channel_closes_without_session_ended() {
    let script = Script::new()
        .expect_send()
        .turn_started(&[1])
        .text_deltas("m1", &["Par", "tial"])
        .text_completed("m1", "Partial and more")
        .turn_ended(&[1], TurnEnd::Completed);
    let driver = SessionsDriver::planned([Plan::ClosesAfter(script.build(), 3)]);
    let h = Harness::on(tempfile::tempdir().unwrap(), driver).await;
    let chat = h.start_chat("Talk").await;
    h.wait_for_count(EventKind::SessionLost, 1).await;

    let journal = h.journal();
    assert_eq!(turn_ended(&journal, 0), TurnEndReason::Failed);
    let Event::UsageRecorded(usage) = &nth(&journal, EventKind::UsageRecorded, 0).event else {
        unreachable!()
    };
    assert!(matches!(usage.cost, JournalCost::Lost));
    assert_eq!(assistant_texts(&journal), ["Partial"]);
    assert_eq!(h.sidebar().chats[0].activity, ChatActivity::Idle);
    assert_eq!(
        h.chat(chat).session.map(|s| s.state),
        Some(SessionState::Lost)
    );
    h.shutdown().await;
}

/// Scenario: an answer to an item whose session is gone but which the journal still shows
/// open (a commit that failed left it so). The engine voids it in a commit of its own,
/// actor engine and no applied command, then refuses the answer; a retry of the same
/// command is refused again rather than given a recorded reply.
#[tokio::test]
async fn an_answer_to_an_item_whose_session_is_gone() {
    let dir = tempfile::tempdir().unwrap();
    let item = seed_open_item_of_a_lost_session(dir.path());
    let h = Harness::on(dir, SessionsDriver::new([])).await;

    let before = h.last_pos();
    let command = CommandId::generate();
    let answer = || {
        ChatCommand::Answer(AnswerItem {
            command,
            item,
            answer: Answer::Permission(PermissionDecision::AllowOnce),
        })
    };
    let refused = h.run(answer()).await.unwrap_err();
    assert!(matches!(
        refused,
        EngineError::Stale {
            state: StaleState::Voided,
            ..
        }
    ));
    assert_kinds(&h.kinds_after(before), &["needs_you.voided"]);
    let journal = h.journal();
    let voided = journal.last().unwrap();
    assert_eq!(voided.envelope.actor, Actor::Engine);
    assert_eq!(voided.envelope.cause, None);
    let Event::NeedsYouVoided(payload) = &voided.event else {
        unreachable!()
    };
    assert_eq!(payload.reason, VoidReason::SessionLost);

    let again = h.last_pos();
    assert!(h.run(answer()).await.is_err());
    assert_eq!(h.last_pos(), again);
    assert_eq!(h.count(EventKind::NeedsYouAnswered), 0);
    h.shutdown().await;
}

/// Writes a journal with a chat whose session is lost and whose permission item was never
/// closed, and returns the item.
fn seed_open_item_of_a_lost_session(dir: &std::path::Path) -> simmr_proto::NeedsYouRef {
    use simmr_proto::{
        ChatId, EventId, HostId, NeedsYouId, NeedsYouKind, NeedsYouOwner, NeedsYouRef, SessionId,
        SessionRef, Timestamp,
    };
    use simmr_store::payload::{
        ChatCreated, ItemPlace, NeedsYouRaised, SessionAttached, SessionLost, SessionOwner,
        SessionStarted, TurnStarted,
    };
    use simmr_store::{AggSeq, Aggregate, Commit, NewEvent, Store};

    let chat = ChatId::generate();
    let session = SessionId::generate();
    let item = NeedsYouId::generate();
    let place = SessionRef::new(HostId::LOCAL, session);
    let mut store = Store::open(&db_path(dir)).unwrap();
    let mut seq = std::collections::HashMap::<Aggregate, u32>::new();
    let mut event = |aggregate: Aggregate, event: Event| {
        let next = seq.entry(aggregate).or_insert(0);
        *next += 1;
        NewEvent {
            event_id: EventId::generate(),
            at: Timestamp::new(1_765_000_000_000),
            aggregate,
            agg_seq: AggSeq::new(*next),
            actor: Actor::Engine,
            cause: None,
            event,
        }
    };
    let events = vec![
        event(
            Aggregate::Chat(chat),
            ChatCreated {
                title: "Old".to_owned(),
                host: HostId::LOCAL,
                config: config(),
            }
            .into(),
        ),
        event(
            Aggregate::Session(session),
            SessionStarted {
                owner: SessionOwner::Chat(chat),
                config: config(),
                native_id: Some("native-1".to_owned()),
            }
            .into(),
        ),
        event(
            Aggregate::Chat(chat),
            SessionAttached { session: place }.into(),
        ),
        event(
            Aggregate::Session(session),
            TurnStarted {
                turn: TurnIdx::new(0),
            }
            .into(),
        ),
        event(
            Aggregate::NeedsYou(item),
            NeedsYouRaised {
                place: Some(ItemPlace {
                    session: place,
                    turn: TurnIdx::new(0),
                    item: ItemIdx::new(0),
                }),
                owner: NeedsYouOwner::Chat(chat),
                asker: "Tofu".to_owned(),
                kind: NeedsYouKind::Permission {
                    tool: ToolKind::Run,
                    subject: "make".to_owned(),
                    reason: None,
                    host_name: "laptop".to_owned(),
                },
            }
            .into(),
        ),
        event(Aggregate::Session(session), SessionLost {}.into()),
    ];
    store
        .append(&Commit {
            events,
            applied: None,
        })
        .unwrap();
    NeedsYouRef::new(HostId::LOCAL, item)
}

/// Scenario: a command sent while the engine shuts down is refused; one sent after it
/// stopped finds it stopped.
#[tokio::test]
async fn commands_sent_during_a_shutdown_are_refused() {
    let script = Script::new()
        .expect_send()
        .turn_started(&[1])
        .text_deltas("m1", &["Long"])
        .expect_interrupt()
        .emit_after(
            300,
            DriverEvent::TurnEnded {
                inputs: vec![input(1)],
                reason: TurnEnd::Interrupted(InterruptCause::Shutdown),
                usage: USAGE,
                cost: COST,
                duration_ms: 900,
            },
        );
    let h = Harness::start([script.build()]).await;
    let chat = h.start_chat("Long task").await;
    h.wait_for_live_text(h.session(chat), "Long").await;

    let handle = h.handle.clone();
    let shutting = tokio::spawn(async move { handle.shutdown().await });
    // The spawned task queues the shutdown on its first poll.
    tokio::task::yield_now().await;
    let during = h.send(chat, "One more thing").await.unwrap_err();
    assert!(matches!(during, EngineError::ShuttingDown));
    assert_eq!(during.to_proto().code, ErrorCode::ShuttingDown);
    shutting.await.unwrap().unwrap();

    let after = h.send(chat, "Hello?").await.unwrap_err();
    assert!(matches!(after, EngineError::Stopped));
    let dir = h.join().await;
    let h = Harness::on(dir, SessionsDriver::new([])).await;
    assert_eq!(
        h.count(EventKind::MessageSent),
        1,
        "the refused message is not journaled"
    );
    assert_eq!(h.count(EventKind::SessionSuspended), 1);
    h.shutdown().await;
}

/// Scenario: a start still waiting for the agent's handshake when the engine shuts down:
/// the start is refused, nothing is journaled, and the session it was starting is
/// stopped.
#[tokio::test]
async fn a_start_pending_at_shutdown_is_refused_and_leaves_nothing() {
    let driver = SessionsDriver::planned([Plan::Slow(
        Script::new().build(),
        Duration::from_millis(500),
    )]);
    let h = Harness::on(tempfile::tempdir().unwrap(), driver).await;
    let pending = h.submit(start_chat(CommandId::generate(), "Hello"));
    h.wait_for_starts(1).await;

    let handle = h.handle.clone();
    let shutting = tokio::spawn(async move { handle.shutdown().await });
    let refused = pending.await.unwrap_err();
    assert!(matches!(refused, EngineError::ShuttingDown));
    shutting.await.unwrap().unwrap();
    let dir = h.join().await;
    let h = Harness::on(dir, SessionsDriver::new([])).await;
    assert_eq!(h.journal().len(), 0, "the pending start journaled nothing");
    h.shutdown().await;
}

/// Scenario: text streamed in many small pieces reaches subscribers merged, at most one
/// delta per item every 33 ms, and never after the commit that completes the item.
#[tokio::test]
async fn streaming_text_is_coalesced_and_flushed_before_its_commit() {
    let pieces: Vec<String> = (0..200).map(|n| format!("{} ", n % 10)).collect();
    let chunks: Vec<&str> = pieces.iter().map(String::as_str).collect();
    let script = Script::new()
        .expect_send()
        .turn_started(&[1])
        .text("m1", &chunks)
        .turn_ended(&[1], TurnEnd::Completed);
    let h = Harness::start([script.build()]).await;
    let chat = h.start_chat("Count").await;
    h.wait_for_count(EventKind::TurnEnded, 1).await;
    let session = h.session(chat);
    let topic = transcript_topic(session);

    // Everything that streamed adds up to the completed text.
    let mut streamed = String::new();
    let mut deltas = Vec::new();
    for (at, delta) in h.sink.live_timed() {
        if delta.topic != topic {
            continue;
        }
        match delta.delta {
            TopicDelta::Transcript(TranscriptDelta::ItemAppended(item)) => {
                if let ItemBody::Assistant { text } = item.body {
                    streamed.push_str(&text);
                }
            }
            TopicDelta::Transcript(TranscriptDelta::TextDelta { text, .. }) => {
                streamed.push_str(&text);
                deltas.push(at);
            }
            _ => {}
        }
    }
    assert_eq!(streamed, chunks.concat());
    assert!(deltas.len() < chunks.len() - 1, "the pieces were merged");
    // The last delta may be the flush before the commit; the others keep the interval.
    for pair in deltas[..deltas.len().saturating_sub(1)].windows(2) {
        assert!(
            pair[1] - pair[0] >= Duration::from_millis(30),
            "two deltas of one item {:?} apart",
            pair[1] - pair[0]
        );
    }

    // No delta of the item follows the commit that completes it.
    let published = h.sink.published();
    let completed = published
        .iter()
        .position(|p| {
            matches!(p, Published::Committed(_, changes)
                if changes.iter().any(|c| matches!(c,
                    Change::ItemAppended { session: s, idx } if *s == session && idx.get() == 1)))
        })
        .expect("the item's commit was published");
    assert!(published[completed..].iter().all(|p| !matches!(p,
        Published::Live(delta) if delta.topic == topic
            && matches!(delta.delta, TopicDelta::Transcript(TranscriptDelta::TextDelta { .. })))));
    h.driver.assert_finished();
}

/// Scenario: titles are normalised: control and bidirectional characters go, whitespace
/// collapses, and a rename is cut at 200 characters.
#[tokio::test]
async fn titles_are_normalised() {
    let h = Harness::start([one_turn(("Ok", ".")).build()]).await;
    let chat = h
        .start_chat("\u{202E}Fix\tthe\u{7}  VAT\nsecond line")
        .await;
    assert_eq!(h.chat(chat).header.title, "Fix the VAT");

    let rename = |title: String| {
        ChatCommand::Rename(RenameChat {
            command: CommandId::generate(),
            chat,
            title,
        })
    };
    h.run(rename("  Q3\u{2066} report\r\n ".to_owned()))
        .await
        .unwrap();
    assert_eq!(h.sidebar().chats[0].title, "Q3 report");
    h.run(rename("x".repeat(300))).await.unwrap();
    let title = h.chat(chat).header.title;
    assert_eq!(
        title.chars().count(),
        simmr_engine::lifecycle::RENAME_MAX_CHARS
    );
    assert!(title.ends_with('…'));
    assert!(matches!(
        h.run(rename("\u{202D}\u{0}".to_owned())).await,
        Err(EngineError::EmptyTitle)
    ));
    h.wait_for_count(EventKind::TurnEnded, 1).await;
    h.driver.assert_finished();
}

/// Scenario: the agent streams on while an archive is being committed. Its actor forwards
/// those events before it handles the shutdown the archive sends, so they reach the engine
/// after the session ended; none of them is journaled.
///
/// The archive's commit is made slow (its announcement blocks the engine's thread), so the
/// agent's events are queued behind the archive every time, not only when the race happens
/// to go that way.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn events_the_agent_sent_before_an_archive_stopped_it_are_dropped() {
    let mut script = Script::new()
        .expect_send()
        .turn_started(&[1])
        .emit_after(
            150,
            DriverEvent::TextDelta {
                item: block("m1", 0),
                text: "Late".to_owned(),
                parent: None,
            },
        )
        .text_completed("m1", "Late");
    for n in 2..50 {
        script = script.text(&format!("m{n}"), &["more"]);
    }
    let script = script.turn_ended(&[1], TurnEnd::Completed);
    let h = Harness::start([script.build()]).await;
    let chat = h.start_chat("Go").await;
    h.wait_for_count(EventKind::TurnStarted, 1).await;
    let session = h.session(chat).id;

    h.sink.stall_next_commit(Duration::from_millis(600));
    h.archive(chat).await.unwrap();
    // Whatever was queued behind the archive is handled by now.
    tokio::time::sleep(Duration::from_millis(300)).await;

    let journal = h.journal();
    let ended = journal
        .iter()
        .position(|e| matches!(e.event, Event::SessionEnded(_)))
        .expect("the archive ended the session");
    let after: Vec<&str> = journal[ended + 1..]
        .iter()
        .filter(|e| e.envelope.aggregate == simmr_store::Aggregate::Session(session))
        .map(|e| e.event.kind().name())
        .collect();
    assert!(after.is_empty(), "journaled after session.ended: {after:?}");
    assert!(assistant_texts(&journal).is_empty());
}

/// Scenario: an archive whose commit fails changes nothing: the chat stays open and its
/// session live, and the next archive journals the whole of it.
#[tokio::test]
async fn an_archive_that_cannot_be_journaled_leaves_the_chat_open() {
    let h = Harness::start([Script::new().expect_send().build()]).await;
    let chat = h.start_chat("Hello").await;
    plant_event(
        h.dir.path(),
        simmr_store::Aggregate::Chat(chat),
        Event::ChatRenamed(simmr_store::payload::ChatRenamed {
            title: "planted".to_owned(),
        }),
    );
    let failed = h.archive(chat).await.unwrap_err();
    assert!(matches!(failed, EngineError::Store(_)), "{failed:?}");
    assert_eq!(h.count(EventKind::ChatArchived), 0);
    assert_eq!(h.sidebar().chats.len(), 1, "the chat is still listed");

    h.archive(chat).await.unwrap();
    assert_eq!(
        h.count(EventKind::ChatArchived),
        1,
        "the retry archives the chat in the journal, not only in memory"
    );
    assert_eq!(h.count(EventKind::SessionEnded), 1);
    assert!(h.sidebar().chats.is_empty());
    h.driver.assert_finished();
}

/// Scenario: the agent exits and the commit that journals the session's loss fails. The
/// engine retries it, and the retry journals the loss with the turn it ended.
#[tokio::test]
async fn a_session_loss_that_cannot_be_journaled_is_journaled_by_the_retry() {
    let script = Script::new()
        .expect_send()
        .turn_started(&[1])
        .expect_send()
        .session_ended(ExitInfo {
            code: Some(1),
            signal: None,
        });
    let h = Harness::start([script.build()]).await;
    let chat = h.start_chat("Hello").await;
    h.wait_for_count(EventKind::TurnStarted, 1).await;
    let session = h.session(chat);
    // The session's next commit, its loss, now conflicts with the planted event.
    plant_event(
        h.dir.path(),
        simmr_store::Aggregate::Session(session.id),
        Event::LimitsObserved(simmr_store::payload::LimitsObserved {
            reading: simmr_store::payload::LimitsReading::Unknown,
        }),
    );
    h.send(chat, "Bye").await.unwrap();
    h.wait_for_count(EventKind::SessionLost, 1).await;

    let journal = h.journal();
    assert_eq!(h.count(EventKind::SessionLost), 1);
    assert_eq!(turn_ended(&journal, 0), TurnEndReason::Failed);
    assert_eq!(
        h.chat(chat).session.map(|s| s.state),
        Some(SessionState::Lost)
    );
    let session_view = h.transcript(session);
    assert!(
        session_view
            .items
            .iter()
            .any(|item| body_text(item) == Some("Bye")),
        "the message the agent never answered is journaled with the loss"
    );
    h.driver.assert_finished();
}

/// The plans of a chat whose session exits after one turn and whose resume the agent
/// refuses, so the next message starts a fresh session with `fresh`.
fn refused_resume_then(fresh: Plan) -> SessionsDriver {
    SessionsDriver::planned([
        Plan::Run(turn_then_exit().build()),
        Plan::Fails(DriverError::Refused("gone".to_owned())),
        fresh,
    ])
}

/// Sends `text` to `chat` without waiting for the reply.
fn send_later(h: &Harness, chat: simmr_proto::ChatId, text: &str) -> simmr_engine::PendingReply {
    h.submit(ChatCommand::Send(simmr_proto::SendMessage {
        command: CommandId::generate(),
        chat,
        message: Message::text(text),
    }))
}

/// Scenario: while a fresh session starts for a chat, a second message waits for that
/// start and goes to the new session, and an archive is refused with a retry.
#[tokio::test]
async fn a_message_and_an_archive_while_a_fresh_session_starts() {
    let fresh = Script::new()
        .expect_send()
        .expect_send()
        .turn_started(&[1, 2])
        .text("m1", &["Both", "."])
        .turn_ended(&[1, 2], TurnEnd::Completed);
    let driver = refused_resume_then(Plan::Slow(fresh.build(), Duration::from_millis(500)));
    let h = Harness::on(tempfile::tempdir().unwrap(), driver).await;
    let chat = h.start_chat("Hello").await;
    h.wait_for_count(EventKind::SessionLost, 1).await;
    let old = h.session(chat);

    let first = send_later(&h, chat, "One");
    h.wait_for_starts(3).await;
    let refused = h.archive(chat).await.unwrap_err();
    assert!(
        matches!(refused, EngineError::NotIdle(c) if c == chat),
        "{refused:?}"
    );
    let second = send_later(&h, chat, "Two");

    first.await.expect("the first message is accepted");
    second
        .await
        .expect("the second message waited for the start");
    h.wait_for_count(EventKind::TurnEnded, 2).await;
    assert_ne!(h.session(chat), old, "both went to the fresh session");
    assert_eq!(h.driver.specs().len(), 3, "no other session was started");
    assert_eq!(h.count(EventKind::ChatArchived), 0);
    h.driver.assert_finished();
}

/// Scenario: two messages wait for a fresh start that fails: both get the error.
#[tokio::test]
async fn every_message_waiting_for_a_failed_start_gets_its_error() {
    let driver = refused_resume_then(Plan::SlowFails(
        DriverError::Refused("still gone".to_owned()),
        Duration::from_millis(300),
    ));
    let h = Harness::on(tempfile::tempdir().unwrap(), driver).await;
    let chat = h.start_chat("Hello").await;
    h.wait_for_count(EventKind::SessionLost, 1).await;

    let first = send_later(&h, chat, "One");
    h.wait_for_starts(3).await;
    let second = send_later(&h, chat, "Two");
    for reply in [first, second] {
        let failed = tokio::time::timeout(Duration::from_secs(5), reply)
            .await
            .expect("the message is answered")
            .unwrap_err();
        assert!(matches!(failed, EngineError::Driver { .. }), "{failed:?}");
    }
    h.driver.assert_finished();
}

/// Scenario: a fresh start whose commit fails leaves the chat as it was: the next message
/// resumes the old session again instead of waiting for the start that failed.
#[tokio::test]
async fn a_fresh_start_whose_commit_fails_leaves_the_chat_usable() {
    let driver = SessionsDriver::planned([
        Plan::Run(turn_then_exit().build()),
        Plan::Fails(DriverError::Refused("gone".to_owned())),
        Plan::Run(Script::new().build()),
        Plan::Fails(DriverError::Refused("still gone".to_owned())),
        Plan::Run(one_turn(("Back", " again")).build()),
    ]);
    let h = Harness::on(tempfile::tempdir().unwrap(), driver).await;
    let chat = h.start_chat("Hello").await;
    h.wait_for_count(EventKind::SessionLost, 1).await;
    // The fresh start's commit writes the chat, so it conflicts with the planted event.
    plant_event(
        h.dir.path(),
        simmr_store::Aggregate::Chat(chat),
        Event::ChatRenamed(simmr_store::payload::ChatRenamed {
            title: "planted".to_owned(),
        }),
    );
    let failed = h.send(chat, "Still there?").await.unwrap_err();
    assert!(matches!(failed, EngineError::Store(_)), "{failed:?}");

    tokio::time::timeout(Duration::from_secs(5), h.send(chat, "Again"))
        .await
        .expect("the message is answered, not left waiting for the failed start")
        .expect("the message is accepted");
    h.wait_for_count(EventKind::TurnEnded, 2).await;
    let specs = h.driver.specs();
    assert!(matches!(specs[3].native, NativeStart::Resume { .. }));
    assert!(matches!(specs[4].native, NativeStart::New { .. }));
    h.driver.assert_finished();
}

/// Scenario: a permission request open when the agent exits is voided with the session;
/// a late answer to it is told it went stale.
#[tokio::test]
async fn an_answer_to_an_item_voided_when_its_session_ended_is_stale() {
    let script = Script::new()
        .expect_send()
        .turn_started(&[1])
        .tool_call("t1", ToolKind::Run, "Bash", "make")
        .permission("r1", "t1", "make")
        .expect_send()
        .session_ended(ExitInfo {
            code: Some(0),
            signal: None,
        });
    let h = Harness::start([script.build()]).await;
    let chat = h.start_chat("Build").await;
    h.wait_for_count(EventKind::NeedsYouRaised, 1).await;
    let item = h.only_open_item(chat);
    h.send(chat, "Never mind").await.unwrap();
    h.wait_for_count(EventKind::SessionLost, 1).await;

    let late = h
        .answer(item, Answer::Permission(PermissionDecision::AllowOnce))
        .await
        .unwrap_err();
    assert!(
        matches!(
            late,
            EngineError::Stale {
                state: StaleState::Voided,
                ..
            }
        ),
        "{late:?}"
    );
    assert_eq!(h.count(EventKind::NeedsYouVoided), 1);
    h.driver.assert_finished();
}

/// Scenario: an archived chat's closed items are forgotten with it, those the archive
/// itself voided included: a late answer is an unknown item.
#[tokio::test]
async fn an_archived_chat_keeps_no_closed_items() {
    let script = Script::new()
        .expect_send()
        .turn_started(&[1])
        .tool_call("t1", ToolKind::Run, "Bash", "make")
        .permission("r1", "t1", "make");
    let h = Harness::start([script.build()]).await;
    let chat = h.start_chat("Build").await;
    h.wait_for_count(EventKind::NeedsYouRaised, 1).await;
    let item = h.only_open_item(chat);
    h.archive(chat).await.unwrap();

    let late = h
        .answer(item, Answer::Permission(PermissionDecision::AllowOnce))
        .await
        .unwrap_err();
    assert!(matches!(late, EngineError::UnknownItem(_)), "{late:?}");
}

/// Scenario: the void an answer to an item of a gone session needs cannot be journaled:
/// the answer gets the journal's error, not a stale reply the journal does not back.
#[tokio::test]
async fn a_void_that_cannot_be_journaled_refuses_the_answer_with_its_error() {
    let dir = tempfile::tempdir().unwrap();
    let item = seed_open_item_of_a_lost_session(dir.path());
    let h = Harness::on(dir, SessionsDriver::new([])).await;
    plant_event(
        h.dir.path(),
        simmr_store::Aggregate::NeedsYou(item.id),
        Event::NeedsYouVoided(simmr_store::payload::NeedsYouVoided {
            reason: VoidReason::SessionLost,
        }),
    );
    let before = h.last_pos();
    let failed = h
        .answer(item, Answer::Permission(PermissionDecision::AllowOnce))
        .await
        .unwrap_err();
    assert!(matches!(failed, EngineError::Store(_)), "{failed:?}");
    assert_eq!(h.last_pos(), before, "the engine journaled nothing");
    h.shutdown().await;
}

/// Scenario: an agent that rejects input while it works: a message sent mid-turn is held
/// in the engine. The user interrupts; the held message is journaled with the interrupted
/// turn and never sent to the agent.
#[tokio::test]
async fn a_message_held_for_a_busy_agent_is_journaled_on_interrupt_and_not_sent() {
    let mut caps = simmr_driver::FakeDriver::full_caps();
    caps.input_while_busy = simmr_driver::BusyInput::Reject;
    let script = Script::new()
        .expect_send()
        .turn_started(&[1])
        .text_deltas("m1", &["Working"])
        .expect_interrupt()
        .turn_ended(&[1], TurnEnd::Interrupted(InterruptCause::User))
        // Calls reach the agent in order: a held message sent after the turn would come
        // before this, and the agent would refuse it.
        .expect_configure(simmr_driver::SessionChange::Model(simmr_proto::ModelId(
            "other-model".to_owned(),
        )));
    let h = Harness::on(
        tempfile::tempdir().unwrap(),
        SessionsDriver::with_caps([script.build()], caps),
    )
    .await;
    let chat = h.start_chat("Go").await;
    h.wait_for_live_text(h.session(chat), "Working").await;

    h.send(chat, "Also this").await.unwrap();
    h.interrupt(chat).await.unwrap();
    h.wait_for_count(EventKind::TurnEnded, 1).await;

    let journal = h.journal();
    let held = events_of(&journal, EventKind::ItemCompleted)
        .into_iter()
        .find(|e| {
            matches!(item_content(&e.event).2,
                ItemContent::User { message, .. } if message == &Message::text("Also this"))
        })
        .expect("the held message is journaled");
    let (_, turn, content) = item_content(&held.event);
    assert_eq!(turn.get(), 0, "with the interrupted turn");
    assert!(matches!(content, ItemContent::User { whisper: true, .. }));
    let ended = nth(&journal, EventKind::TurnEnded, 0);
    assert!(held.envelope.pos < ended.envelope.pos);
    assert_eq!(turn_ended(&journal, 0), TurnEndReason::Interrupted);

    h.configure(chat, Some("other-model"), None, None)
        .await
        .unwrap();
    h.wait_for_count(EventKind::SessionConfigChanged, 1).await;
    h.driver.assert_finished();
}

/// Scenario: the agent uses a tool call id again in a later turn; it is a new item there,
/// not the earlier turn's item again.
#[tokio::test]
async fn a_tool_call_id_used_again_in_a_later_turn_is_a_new_item() {
    let script = Script::new()
        .expect_send()
        .turn_started(&[1])
        .tool_call("t1", ToolKind::Run, "Bash", "make")
        .tool_finished("t1", ToolOutcome::Ok, "built")
        .turn_ended(&[1], TurnEnd::Completed)
        .expect_send()
        .turn_started(&[2])
        .tool_call("t1", ToolKind::Run, "Bash", "make test")
        .tool_finished("t1", ToolOutcome::Ok, "passed")
        .turn_ended(&[2], TurnEnd::Completed);
    let h = Harness::start([script.build()]).await;
    let chat = h.start_chat("Build").await;
    h.wait_for_count(EventKind::TurnEnded, 1).await;
    h.send(chat, "Test").await.unwrap();
    h.wait_for_count(EventKind::TurnEnded, 2).await;

    let journal = h.journal();
    let calls: Vec<(u32, u32, Option<String>)> = events_of(&journal, EventKind::ItemCompleted)
        .into_iter()
        .filter_map(|e| match item_content(&e.event) {
            (idx, turn, ItemContent::ToolCall(call)) => {
                Some((idx.get(), turn.get(), call.subject.clone()))
            }
            _ => None,
        })
        .collect();
    assert_eq!(
        calls,
        [
            (1, 0, Some("make".to_owned())),
            (3, 1, Some("make test".to_owned()))
        ],
        "each turn's call has its own index"
    );
    h.driver.assert_finished();
}

/// Scenario: a chat started while the agent is still being probed waits for the probe,
/// whose capabilities decide whether its mode is allowed.
#[tokio::test]
async fn a_start_while_the_agent_is_probed_waits_for_the_probe() {
    let driver = SessionsDriver::new([one_turn(("Hi", "!")).build()])
        .with_probe_delay(Duration::from_millis(300));
    let h = Harness::on(tempfile::tempdir().unwrap(), driver).await;
    let chat = h.start_chat("Hello").await;
    h.wait_for_count(EventKind::TurnEnded, 1).await;
    assert_eq!(h.chat(chat).header.title, "Hello");
    h.driver.assert_finished();
}

/// Scenario: "look again": a refresh of the agents is answered once their probes are in.
#[tokio::test]
async fn a_refresh_of_the_agents_is_answered() {
    let driver = SessionsDriver::new([]).with_probe_delay(Duration::from_millis(100));
    let h = Harness::on(tempfile::tempdir().unwrap(), driver).await;
    for _ in 0..2 {
        tokio::time::timeout(Duration::from_secs(5), h.handle.refresh_agents())
            .await
            .expect("the refresh is answered")
            .expect("the refresh succeeds");
    }
    h.shutdown().await;
}

/// Scenario: an agent whose probe panics is reported unavailable, not left probing: a start
/// is refused instead of waiting forever, and a refresh is answered.
#[tokio::test]
async fn an_agent_whose_probe_panics_is_unavailable() {
    let driver = SessionsDriver::new([]).with_panicking_probe();
    let h = Harness::on(tempfile::tempdir().unwrap(), driver).await;
    let refused = tokio::time::timeout(
        Duration::from_secs(5),
        h.run(start_chat(CommandId::generate(), "Hello")),
    )
    .await
    .expect("the start is answered")
    .unwrap_err();
    assert!(
        matches!(refused, EngineError::AgentUnavailable { .. }),
        "{refused:?}"
    );
    tokio::time::timeout(Duration::from_secs(5), h.handle.refresh_agents())
        .await
        .expect("the refresh is answered")
        .expect("the refresh succeeds");
    h.shutdown().await;
}

/// Scenario: a daemon restart with a permission open. The item is voided, the turn ended
/// interrupted, a marker added and the session lost; a late answer is stale, and the next
/// message resumes the same native session.
#[tokio::test]
async fn a_daemon_restart_voids_an_open_permission() {
    let first = Script::new()
        .expect_send()
        .turn_started(&[1])
        .tool_call("t1", ToolKind::Run, "Bash", "make deploy")
        .permission("r1", "t1", "make deploy");
    let h = Harness::start([first.build()]).await;
    let chat = h.start_chat("Deploy").await;
    h.wait_for_count(EventKind::NeedsYouRaised, 1).await;
    let item = h.only_open_item(chat);
    let before = h.last_pos();
    let dir = h.crash().await;

    let h = Harness::on(dir, SessionsDriver::new([one_turn(("Done", ".")).build()])).await;
    assert_kinds(
        &h.kinds_after(before),
        &[
            "session.item_updated",
            "needs_you.voided",
            "session.usage_recorded",
            "session.turn_ended",
            "session.item_completed",
            "session.lost",
        ],
    );
    let journal = h.journal();
    let Event::ItemUpdated(updated) = &nth(&journal, EventKind::ItemUpdated, 0).event else {
        unreachable!()
    };
    assert!(
        matches!(&updated.content, ItemContent::ToolCall(call) if call.outcome == Some(ToolOutcome::StoppedDuringRun)),
        "a tool call the journal left running is closed by recovery"
    );
    let Event::NeedsYouVoided(voided) = &nth(&journal, EventKind::NeedsYouVoided, 0).event else {
        unreachable!()
    };
    assert_eq!(voided.reason, VoidReason::SessionLost);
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
    assert_eq!(
        h.chat(chat).session.map(|s| s.state),
        Some(SessionState::Lost)
    );
    assert_eq!(h.sidebar().chats[0].activity, ChatActivity::Idle);

    h.send(chat, "Go on").await.unwrap();
    h.wait_for_count(EventKind::TurnEnded, 2).await;
    assert_eq!(h.count(EventKind::NeedsYouAnswered), 0);
    h.driver.assert_finished();
}

/// Scenario: a daemon restart with an idle session: only the restart marker and the loss
/// are journaled, and nothing else.
#[tokio::test]
async fn a_daemon_restart_with_an_idle_session_marks_it_lost() {
    let h = Harness::start([one_turn(("Hi", "!")).build()]).await;
    let chat = h.start_chat("Hello").await;
    h.wait_for_count(EventKind::TurnEnded, 1).await;
    let before = h.last_pos();
    let dir = h.crash().await;

    let h = Harness::on(dir, SessionsDriver::new(Vec::new())).await;
    assert_kinds(
        &h.kinds_after(before),
        &["session.item_completed", "session.lost"],
    );
    let journal = h.journal();
    let (idx, _, content) = item_content(&nth(&journal, EventKind::ItemCompleted, 2).event);
    assert_eq!(idx.get(), 2, "numbering continues after the last item");
    assert_eq!(content, &ItemContent::Marker(Marker::DaemonRestarted));
    assert_eq!(
        h.chat(chat).session.map(|s| s.state),
        Some(SessionState::Lost)
    );
    assert!(h.driver.specs().is_empty(), "nothing starts at boot");
}

/// Scenario: the Agents topic carries what the chat box needs: the agent's availability
/// and version, and its models with their effort levels, the default first.
#[tokio::test]
async fn the_agents_topic_lists_models_efforts_and_the_default() {
    let models = vec![
        ModelInfo {
            id: ModelId("claude-default".to_owned()),
            display_name: "Default".to_owned(),
            efforts: vec![Effort::Low, Effort::High],
            context_window: Some(200_000),
        },
        ModelInfo {
            id: ModelId("claude-small".to_owned()),
            display_name: "Small".to_owned(),
            efforts: vec![Effort::Low],
            context_window: Some(100_000),
        },
    ];
    let driver = SessionsDriver::new([]).with_probe_models(models.clone());
    let h = Harness::on(tempfile::tempdir().unwrap(), driver).await;
    h.handle.refresh_agents().await.unwrap();

    let agents = h.handle.live().agents().view;
    assert_eq!(agents.agents.len(), 1);
    let entry = &agents.agents[0];
    assert_eq!(entry.agent, AgentKind::ClaudeCode);
    assert!(
        matches!(&entry.status, AgentStatus::Ready { version, .. } if !version.is_empty()),
        "{:?}",
        entry.status
    );
    assert_eq!(entry.models, models);
    assert_eq!(
        entry.models[0].efforts,
        [Effort::Low, Effort::High],
        "the effort levels of each model"
    );
    assert_eq!(
        entry.models[0].id,
        ModelId("claude-default".to_owned()),
        "the default model comes first"
    );
    h.shutdown().await;
}
