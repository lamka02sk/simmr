//! Reaping of orphaned descendants.
//!
//! The daemon is a child subreaper, so grandchildren of agents that lose their parent
//! reparent to it instead of init. Tokio only reaps the children it spawned itself, so
//! without this module every such orphan would stay a zombie for the daemon's lifetime.
//!
//! The engine registers each child it spawns through [`ChildReaper::track`]. The reaper
//! leaves tracked pids to tokio and reaps only the orphans, so the two never race for the
//! same exit status.

use std::collections::HashSet;
use std::sync::Mutex;

use rustix::process::{Pid, WaitId, WaitIdOptions, WaitOptions};

/// The pids tokio owns, and the orphans it does not.
#[derive(Debug, Default)]
pub struct ChildReaper {
    tracked: Mutex<HashSet<u32>>,
}

impl ChildReaper {
    /// Creates a reaper with nothing tracked.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers a child tokio spawned. The reaper skips it until the guard is dropped.
    ///
    /// Call it immediately after `spawn` returns: a pid that is not registered yet could be
    /// reaped here instead of by tokio, which then sees its child disappear.
    pub fn track(&self, pid: u32) -> TrackedChild<'_> {
        if let Ok(mut tracked) = self.tracked.lock() {
            tracked.insert(pid);
        }
        TrackedChild { reaper: self, pid }
    }

    /// Reaps every zombie child that is not tracked, and returns how many.
    ///
    /// A pid is first peeked at with `waitid(WNOWAIT)`, so only a real, still-waitable child
    /// is reaped; one that exited between the scan and the peek is left alone.
    pub fn reap(&self) -> usize {
        let Ok(tracked) = self.tracked.lock() else {
            return 0;
        };
        let mut reaped = 0;
        for pid in zombie_children(std::process::id()) {
            if tracked.contains(&pid) {
                continue;
            }
            let Some(pid) = i32::try_from(pid).ok().and_then(Pid::from_raw) else {
                continue;
            };
            let peek = WaitIdOptions::EXITED | WaitIdOptions::NOHANG | WaitIdOptions::NOWAIT;
            if matches!(rustix::process::waitid(WaitId::Pid(pid), peek), Ok(Some(_)))
                && matches!(
                    rustix::process::waitpid(Some(pid), WaitOptions::NOHANG),
                    Ok(Some(_))
                )
            {
                reaped += 1;
            }
        }
        reaped
    }
}

/// A tracked child, untracked when dropped. Drop it when the child is waited on or gone.
#[derive(Debug)]
pub struct TrackedChild<'a> {
    reaper: &'a ChildReaper,
    pid: u32,
}

impl Drop for TrackedChild<'_> {
    fn drop(&mut self) {
        if let Ok(mut tracked) = self.reaper.tracked.lock() {
            tracked.remove(&self.pid);
        }
    }
}

/// The zombie children of `parent`, from `/proc`.
fn zombie_children(parent: u32) -> Vec<u32> {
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
        if state_and_parent(pid) == Some((b'Z', parent)) {
            found.push(pid);
        }
    }
    found
}

/// A process's state and parent, from `/proc/<pid>/stat`.
fn state_and_parent(pid: u32) -> Option<(u8, u32)> {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    // The command name is parenthesised and may hold spaces or parentheses, so the fields
    // after it are read from the last ')'.
    let (_, rest) = stat.rsplit_once(')')?;
    let mut fields = rest.split_whitespace();
    let state = fields.next()?.bytes().next()?;
    let parent = fields.next()?.parse().ok()?;
    Some((state, parent))
}
