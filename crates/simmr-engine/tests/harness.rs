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

fn spec() -> simmr_driver::SessionSpec {
    simmr_driver::SessionSpec {
        env: simmr_driver::HostEnv {
            binary: std::path::PathBuf::from("/usr/bin/fake-agent"),
            vars: simmr_driver::EnvVars::new(),
        },
        cwd: nowhere(),
        extra_dirs: Vec::new(),
        native: simmr_driver::NativeStart::New {
            id: simmr_driver::NativeSessionId::new("s1"),
        },
        model: None,
        effort: None,
        mode: simmr_proto::PermissionMode::AskFirst,
        thinking: simmr_driver::ThinkingDisplay::Hidden,
        system_append: String::new(),
        mcp: Vec::new(),
        extra_env: simmr_driver::EnvVars::new(),
        labels: simmr_driver::SessionLabels::default(),
    }
}

#[tokio::test]
async fn start_plans_fail_close_and_panic_as_scripted() {
    use simmr_driver::{Driver, DriverError, DriverEvent};

    let driver = SessionsDriver::planned([
        Plan::Fails(DriverError::Unsupported("starting")),
        Plan::ClosesAfter(
            Script::new().turn_started(&[1]).turn_started(&[2]).build(),
            1,
        ),
        Plan::PanicsOnInterrupt(Script::new().build()),
        Plan::Slow(Script::new().build(), std::time::Duration::from_millis(20)),
    ]);
    assert!(matches!(
        driver.start(spec()).await,
        Err(DriverError::Unsupported("starting"))
    ));

    let mut closing = driver.start(spec()).await.unwrap();
    assert!(matches!(
        closing.events.recv().await,
        Some(DriverEvent::TurnStarted { .. })
    ));
    assert!(
        closing.events.recv().await.is_none(),
        "the channel closes without SessionEnded"
    );

    let mut panicking = driver.start(spec()).await.unwrap();
    let panicked = tokio::spawn(async move {
        let _ = panicking.control.interrupt().await;
    })
    .await;
    assert!(panicked.unwrap_err().is_panic());

    let before = std::time::Instant::now();
    let _slow = driver.start(spec()).await.unwrap();
    assert!(before.elapsed() >= std::time::Duration::from_millis(20));
    assert_eq!(driver.specs().len(), 4);
}
