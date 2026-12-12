//! The child reaper against a real orphaned grandchild.
//!
//! This file holds one test on purpose: becoming a subreaper is a process-wide setting, and
//! a test binary is its own process.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "tests panic on failure by design"
)]

use std::process::Command;
use std::time::{Duration, Instant};

use simmrd::reaper::ChildReaper;

/// The zombie children of this process, from `/proc`.
fn zombie_children() -> Vec<u32> {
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
        let mut fields = rest.split_whitespace();
        if fields.next() == Some("Z")
            && fields.next().and_then(|ppid| ppid.parse().ok()) == Some(me)
        {
            found.push(pid);
        }
    }
    found
}

#[test]
fn an_orphaned_grandchild_is_reaped() {
    // Only zero/nonzero matters to the kernel; rustix takes the argument as a pid.
    rustix::process::set_child_subreaper(Some(rustix::process::getpid()))
        .expect("the test process becomes a subreaper");
    let reaper = ChildReaper::new();
    // The shell forks `sleep` and exits, so the grandchild reparents to this process. It
    // exits a moment later and becomes a zombie nobody waits on.
    let mut shell = Command::new("sh")
        .args(["-c", "sleep 0.3 & exit 0"])
        .spawn()
        .expect("the shell starts");
    shell.wait().expect("the shell exits");

    let deadline = Instant::now() + Duration::from_secs(5);
    while zombie_children().is_empty() {
        assert!(
            Instant::now() < deadline,
            "the grandchild never became a zombie"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    assert!(reaper.reap() >= 1, "the orphan is reaped");
    assert!(zombie_children().is_empty(), "no zombie is left behind");
}
