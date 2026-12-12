//! Checks of the test harness itself, which run while the engine's scenarios are ignored.

mod common;

use common::*;
use simmr_driver::TurnEnd;
use simmr_engine::EngineError;
use simmr_proto::CommandId;
use simmr_store::EventKind;

#[tokio::test]
async fn the_harness_runs_an_engine_on_a_temporary_journal_and_restarts_it() {
    let h = Harness::start([one_turn(("a", "b")).build()]).await;
    assert!(h.kinds().is_empty());
    assert!(db_path(h.dir.path()).exists());

    // The unfinished engine refuses commands; scenarios replace this check.
    let refused = h.run(start_chat(CommandId::generate(), "Hi")).await;
    assert!(matches!(
        refused,
        Err(EngineError::NotImplemented("StartChat"))
    ));
    assert_eq!(h.count(EventKind::ChatCreated), 0);
    assert!(h.sink.committed().is_empty());
    assert!(h.driver.specs().is_empty());

    let dir = h.shutdown().await;
    let h = Harness::on(dir, SessionsDriver::new(Vec::new())).await;
    assert!(h.kinds().is_empty());
    let _ = h.crash().await;
}

#[test]
fn scripts_are_built_step_by_step() {
    let script = one_turn(("Hel", "lo")).build();
    // send, turn start, two deltas, completion, context, turn end.
    assert_eq!(script.len(), 7);
    let longer = Script::new()
        .expect_send()
        .turn_started(&[1])
        .permission("r1", "t1", "ls")
        .expect_respond("r1", simmr_driver::fake::ReplyKind::Allow)
        .turn_ended(&[1], TurnEnd::Completed)
        .build();
    assert_eq!(longer.len(), 5);
}
