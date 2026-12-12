//! The child reaper against real processes: the signal loop and an agent started through
//! the reaper's process spawner.
//!
//! Reaping is process-wide and becoming a subreaper is a process-wide setting, so the tests
//! in this file take turns on one lock.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "tests panic on failure by design"
)]

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use simmr_driver::{
    DirectSpawner, Driver, DriverEvent, EnvVars, HostEnv, InputId, NativeSessionId, NativeStart,
    ProcessSpawner, SessionLabels, SessionSpec, ThinkingDisplay, TurnInput,
};
use simmr_driver_claude::ClaudeDriver;
use simmr_proto::{MessagePart, PermissionMode};
use simmrd::reaper::{ChildReaper, ReaperSpawner};

/// The fake agent's native session id.
const SESSION: &str = "11111111-1111-4111-8111-111111111111";

/// Reaping is process-wide, so the tests that call it take turns.
static REAP: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

async fn only_one_reaper_test() -> tokio::sync::MutexGuard<'static, ()> {
    REAP.lock().await
}

/// Writes a fake `claude` that answers the handshake, ends one turn and exits with code 7.
fn fake_agent(dir: &Path) -> PathBuf {
    use std::os::unix::fs::PermissionsExt as _;

    let path = dir.join("claude");
    std::fs::write(
        &path,
        format!(
            r#"#!/bin/sh
read -r first
printf '%s\n' '{{"type":"control_response","response":{{"subtype":"success","request_id":"simmr-1","response":{{"claude_code_version":"2.1.345","models":[],"account":null}}}}}}'
read -r second
printf '%s\n' '{{"type":"system","subtype":"init","session_id":"{SESSION}","model":"claude-haiku-5-5","permissionMode":"default"}}'
printf '%s\n' '{{"type":"result","subtype":"success","is_error":false,"terminal_reason":"completed","num_turns":1,"usage":{{}},"model_usage_since_last_result":{{}},"duration_ms":5}}'
exit 7
"#
        ),
    )
    .expect("the fake agent is written");
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755))
        .expect("the fake agent is executable");
    path
}

/// A session spec for the fake agent in `dir`.
fn spec(binary: &Path, dir: &Path) -> SessionSpec {
    let env: EnvVars = [
        ("PATH", "/usr/bin:/bin"),
        ("HOME", dir.to_string_lossy().as_ref()),
    ]
    .into_iter()
    .collect();
    SessionSpec {
        env: HostEnv {
            binary: binary.to_path_buf(),
            vars: env,
        },
        cwd: dir.to_path_buf(),
        extra_dirs: Vec::new(),
        native: NativeStart::New {
            id: NativeSessionId::new(SESSION),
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

/// One input for the fake agent.
fn input() -> TurnInput {
    TurnInput {
        id: InputId::from_uuid(uuid::Uuid::from_u128(5)),
        parts: vec![MessagePart::Text {
            text: "go".to_owned(),
        }],
    }
}

/// Collects events up to and including the session's end.
async fn until_session_end(
    events: &mut tokio::sync::mpsc::Receiver<DriverEvent>,
) -> Vec<DriverEvent> {
    let mut seen = Vec::new();
    loop {
        let event = tokio::time::timeout(Duration::from_secs(10), events.recv())
            .await
            .expect("an event within 10 s")
            .expect("the session still sends events");
        let ended = matches!(event, DriverEvent::SessionEnded { .. });
        seen.push(event);
        if ended {
            return seen;
        }
    }
}

/// The exit the session's end reported.
fn session_exit(events: &[DriverEvent]) -> simmr_driver::ExitInfo {
    events
        .iter()
        .find_map(|event| match event {
            DriverEvent::SessionEnded { exit } => Some(*exit),
            _ => None,
        })
        .expect("a SessionEnded event")
}

/// Runs the fake agent through `spawner` and returns the exit it reported.
async fn run_fake(spawner: Arc<dyn ProcessSpawner>, dir: &Path) -> simmr_driver::ExitInfo {
    let driver = ClaudeDriver::new().with_spawner(spawner);
    let mut session = driver
        .start(spec(&fake_agent(dir), dir))
        .await
        .expect("the agent starts");
    session
        .control
        .send(input())
        .await
        .expect("the agent takes input");
    let events = until_session_end(&mut session.events).await;
    session_exit(&events)
}

/// This process's live children whose command line starts with `prefix`.
fn children_matching(prefix: &str) -> Vec<u32> {
    let me = std::process::id();
    let mut found = Vec::new();
    let Ok(entries) = std::fs::read_dir("/proc") else {
        return found;
    };
    for entry in entries.flatten() {
        let Some(pid) = entry
            .file_name()
            .to_str()
            .and_then(|name| name.parse::<u32>().ok())
        else {
            continue;
        };
        let Ok(stat) = std::fs::read_to_string(format!("/proc/{pid}/stat")) else {
            continue;
        };
        let Some((_, rest)) = stat.rsplit_once(')') else {
            continue;
        };
        if rest
            .split_whitespace()
            .nth(1)
            .and_then(|ppid| ppid.parse().ok())
            != Some(me)
        {
            continue;
        }
        let Ok(cmdline) = std::fs::read(format!("/proc/{pid}/cmdline")) else {
            continue;
        };
        let first = cmdline.split(|byte| *byte == 0).next().unwrap_or_default();
        if first.starts_with(prefix.as_bytes()) {
            found.push(pid);
        }
    }
    found
}

#[tokio::test]
async fn the_signal_loop_reaps_an_orphaned_grandchild() {
    let _only = only_one_reaper_test().await;
    // Only zero/nonzero matters to the kernel; rustix takes the argument as a pid.
    rustix::process::set_child_subreaper(Some(rustix::process::getpid()))
        .expect("the test process becomes a subreaper");
    let reaper = Arc::new(ChildReaper::new());
    let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
    let watcher =
        simmrd::reaper::watch(Arc::clone(&reaper), stop_rx).expect("the signal loop starts");

    // The shell forks `sleep` and exits, so the grandchild reparents to this process and
    // becomes a zombie when it exits. Nothing here calls reap(). The shell itself goes
    // through the reaper, so the signal loop leaves it to tokio.
    let mut shell = reaper
        .spawn_tracked(|| {
            tokio::process::Command::new("sh")
                .args(["-c", "sleep 1 & exit 0"])
                .spawn()
        })
        .expect("the shell starts");
    shell.wait().await.expect("tokio reaps the shell");

    let deadline = Instant::now() + Duration::from_secs(5);
    let pid = loop {
        if let Some(pid) = children_matching("sleep").into_iter().next() {
            break pid;
        }
        assert!(
            Instant::now() < deadline,
            "the grandchild was never reparented"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    while std::fs::metadata(format!("/proc/{pid}")).is_ok() {
        assert!(
            Instant::now() < deadline,
            "the signal loop did not reap the orphan"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    let _ = stop_tx.send(true);
    watcher.await.expect("the signal loop ends");
}

#[tokio::test]
async fn the_fake_agent_runs_with_the_direct_spawner() {
    let _only = only_one_reaper_test().await;
    let dir = tempfile::tempdir().unwrap();
    let spawner: Arc<dyn ProcessSpawner> = Arc::new(DirectSpawner);
    let exit = run_fake(spawner, dir.path()).await;
    assert_eq!(exit.code, Some(7), "{exit:?}");
}

/// Writes a fake `claude` that ends one turn, writes its pid, and exits with code 7 once
/// `go` exists in `dir`.
fn gated_agent(dir: &Path) -> PathBuf {
    use std::os::unix::fs::PermissionsExt as _;

    let path = dir.join("claude");
    std::fs::write(
        &path,
        format!(
            r#"#!/bin/sh
read -r first
printf '%s\n' '{{"type":"control_response","response":{{"subtype":"success","request_id":"simmr-1","response":{{"claude_code_version":"2.1.345","models":[],"account":null}}}}}}'
read -r second
printf '%s\n' '{{"type":"system","subtype":"init","session_id":"{SESSION}","model":"claude-haiku-5-5","permissionMode":"default"}}'
printf '%s\n' '{{"type":"result","subtype":"success","is_error":false,"terminal_reason":"completed","num_turns":1,"usage":{{}},"model_usage_since_last_result":{{}},"duration_ms":5}}'
echo $$ > '{dir}/pid'
while [ ! -e '{dir}/go' ]; do sleep 0.01; done
exit 7
"#,
            dir = dir.display()
        ),
    )
    .expect("the gated agent is written");
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755))
        .expect("the gated agent is executable");
    path
}

#[tokio::test(flavor = "current_thread")]
async fn a_reap_after_the_agent_exited_leaves_its_status_to_the_driver() {
    let _only = only_one_reaper_test().await;
    let reaper = Arc::new(ChildReaper::new());
    let spawner: Arc<dyn ProcessSpawner> = Arc::new(ReaperSpawner::new(Arc::clone(&reaper)));
    let driver = ClaudeDriver::new().with_spawner(spawner);
    let exit = exit_after_a_reap(&driver, &reaper).await;
    assert_eq!(exit.code, Some(7), "the agent's own exit status: {exit:?}");
}

/// The daemon's own agents spawn through the reaper they are given: a reap after the
/// agent exited leaves its status to the driver.
#[tokio::test(flavor = "current_thread")]
async fn the_daemon_s_agents_spawn_through_its_reaper() {
    let _only = only_one_reaper_test().await;
    let reaper = Arc::new(ChildReaper::new());
    let agents = simmrd::daemon::default_agents(Arc::clone(&reaper), EnvVars::new());
    let [agent] = agents.as_slice() else {
        panic!("one agent: {agents:?}");
    };
    let exit = exit_after_a_reap(&*agent.driver, &reaper).await;
    assert_eq!(exit.code, Some(7), "the agent's own exit status: {exit:?}");
}

/// Starts the gated fake agent with `driver`, lets it exit, reaps with `reaper` while the
/// driver has not collected it yet, and returns the exit the driver reported.
///
/// Must run on a current-thread runtime: while this thread blocks, the driver cannot
/// collect the agent, so the reap always runs first.
async fn exit_after_a_reap(driver: &dyn Driver, reaper: &ChildReaper) -> simmr_driver::ExitInfo {
    let dir = tempfile::tempdir().unwrap();
    let mut session = driver
        .start(spec(&gated_agent(dir.path()), dir.path()))
        .await
        .expect("the agent starts");
    session
        .control
        .send(input())
        .await
        .expect("the agent takes input");
    let pid_file = dir.path().join("pid");
    let deadline = Instant::now() + Duration::from_secs(10);
    let pid: u32 = loop {
        if let Ok(text) = std::fs::read_to_string(&pid_file)
            && let Ok(pid) = text.trim().parse()
        {
            break pid;
        }
        assert!(Instant::now() < deadline, "the agent never wrote its pid");
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    std::fs::write(dir.path().join("go"), "").unwrap();
    // This thread is the runtime's only one: while it blocks, the driver cannot collect
    // the agent, so the reap below always runs first.
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).unwrap_or_default();
        let state = stat
            .rsplit_once(')')
            .and_then(|(_, rest)| rest.split_whitespace().next());
        if state == Some("Z") {
            break;
        }
        assert!(Instant::now() < deadline, "the agent never exited");
        std::thread::sleep(Duration::from_millis(5));
    }
    reaper.reap();
    let events = until_session_end(&mut session.events).await;
    session_exit(&events)
}
