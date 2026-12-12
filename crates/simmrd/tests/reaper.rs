//! The child reaper's signal loop against a real orphaned grandchild.
//!
//! This file holds one test on purpose: becoming a subreaper is a process-wide setting, and
//! a test binary is its own process.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "tests panic on failure by design"
)]

use std::sync::Arc;
use std::time::{Duration, Instant};

use simmrd::reaper::ChildReaper;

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
