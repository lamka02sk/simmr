//! Reaping of orphaned descendants.
//!
//! The daemon is a child subreaper, so grandchildren of agents that lose their parent
//! reparent to it instead of init. Tokio only reaps the children it spawned itself, so
//! without this module every such orphan would stay a zombie for the daemon's lifetime.
//!
//! The engine spawns its children through [`ChildReaper::spawn_tracked`]. The reaper leaves
//! tracked pids to tokio and reaps only the orphans, so the two never race for the same exit
//! status.
//!
//! # What the reaper must become for the drivers
//!
//! Drivers spawn agents through `simmr_driver::ProcessSpawner`, and keep the child in a
//! long-lived task, which cannot hold a [`TrackedChild`] that borrows the reaper. Before the
//! engine runs real agents:
//!
//! - `TrackedChild` owns an `Arc<ChildReaper>` instead of borrowing it;
//! - `impl ProcessSpawner for Arc<ChildReaper>` spawns through `spawn_tracked` and returns a
//!   `SpawnedChild` whose `ChildRegistration` removes the pid from the tracked set when
//!   `unregister` is called (never on drop), and records and forgets the process in the
//!   store's `processes` table for orphan reaping after a crash;
//! - the daemon builds each driver with that spawner (`ClaudeDriver::with_spawner`).
//!
//! ```ignore
//! let spawner: Arc<dyn ProcessSpawner> = Arc::new(Arc::clone(&reaper));
//! let claude = ClaudeDriver::new().with_spawner(spawner);
//! ```

use std::collections::HashSet;
use std::io;
use std::sync::{Mutex, Once, PoisonError};

use rustix::process::{Pid, WaitId, WaitIdOptions, WaitOptions};
use tokio::process::Child;
use tokio::signal::unix::{SignalKind, signal};
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tracing::{debug, warn};

/// The pids tokio owns, and the orphans it does not.
#[derive(Debug, Default)]
pub struct ChildReaper {
    tracked: Mutex<HashSet<u32>>,
    /// Set after the first poisoned lock, so the warning is written once.
    poison_logged: Once,
}

impl ChildReaper {
    /// Creates a reaper with nothing tracked.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Spawns a child and registers its pid before the reaper can collect it.
    ///
    /// The tracked set stays locked across the spawn and the insert, and [`Self::reap`]
    /// holds it for its whole scan: a `SIGCHLD` that arrives between fork and insert waits
    /// until the pid is known, so it can never reap a child tokio is about to wait on.
    ///
    /// # Errors
    ///
    /// The spawn's error, or one when the child has no pid.
    pub fn spawn_tracked<F>(&self, spawn: F) -> io::Result<TrackedChild<'_>>
    where
        F: FnOnce() -> io::Result<Child>,
    {
        let mut tracked = self.tracked.lock().unwrap_or_else(PoisonError::into_inner);
        let child = spawn()?;
        let pid = child
            .id()
            .ok_or_else(|| io::Error::other("the spawned child has no pid"))?;
        tracked.insert(pid);
        Ok(TrackedChild {
            reaper: self,
            child: Some(child),
            pid,
        })
    }

    /// Reaps every zombie child that is not tracked, and returns how many.
    ///
    /// A pid is first peeked at with `waitid(WNOWAIT)`, so only a real, still-waitable child
    /// is reaped; one that exited between the scan and the peek is left alone.
    pub fn reap(&self) -> usize {
        let tracked = match self.tracked.lock() {
            Ok(guard) => guard,
            Err(poisoned) => {
                self.poison_logged.call_once(|| {
                    warn!("the reaper's tracked set was poisoned; using what it holds")
                });
                poisoned.into_inner()
            }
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

/// Reaps whenever a child changes state, until `stop` fires.
///
/// The scan runs on a blocking thread: it reads `/proc` and holds the tracked set while it
/// does, so it must not occupy an async worker. Coalesced `SIGCHLD`s are fine, since every
/// call scans for all waitable children.
///
/// # Errors
///
/// The signal handler's error.
pub fn watch(
    reaper: std::sync::Arc<ChildReaper>,
    mut stop: watch::Receiver<bool>,
) -> io::Result<JoinHandle<()>> {
    let mut child = signal(SignalKind::child())?;
    Ok(tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = child.recv() => {
                    let reaper = std::sync::Arc::clone(&reaper);
                    match tokio::task::spawn_blocking(move || reaper.reap()).await {
                        Ok(reaped) if reaped > 0 => debug!(reaped, "reaped orphaned descendants"),
                        _ => {}
                    }
                }
                _ = wait_stop(&mut stop) => break,
            }
        }
    }))
}

/// Waits until the watch value is true or its sender is gone.
async fn wait_stop(stop: &mut watch::Receiver<bool>) {
    loop {
        if *stop.borrow_and_update() {
            return;
        }
        if stop.changed().await.is_err() {
            return;
        }
    }
}

/// A child tokio owns, kept registered until it is waited on.
///
/// Dropping it without waiting leaves the pid tracked: the reaper must not collect a status
/// tokio's orphan queue also waits for, and a later child that reuses the pid releases it.
#[must_use = "the child stays tracked until it is waited on"]
#[derive(Debug)]
pub struct TrackedChild<'a> {
    reaper: &'a ChildReaper,
    child: Option<Child>,
    pid: u32,
}

impl TrackedChild<'_> {
    /// The child's pid.
    #[must_use]
    pub fn id(&self) -> u32 {
        self.pid
    }

    /// Asks the child to die, without waiting.
    ///
    /// # Errors
    ///
    /// The process error when the signal cannot be sent.
    pub fn start_kill(&mut self) -> io::Result<()> {
        match self.child.as_mut() {
            Some(child) => child.start_kill(),
            None => Ok(()),
        }
    }

    /// Waits for the child and then stops tracking it.
    ///
    /// # Errors
    ///
    /// The wait error, or one when the child was already waited on.
    pub async fn wait(&mut self) -> io::Result<std::process::ExitStatus> {
        let Some(child) = self.child.as_mut() else {
            return Err(io::Error::other("the child was already waited on"));
        };
        let status = child.wait().await?;
        self.child = None;
        self.untrack();
        Ok(status)
    }

    fn untrack(&self) {
        if let Ok(mut tracked) = self.reaper.tracked.lock() {
            tracked.remove(&self.pid);
        }
    }
}

impl Drop for TrackedChild<'_> {
    fn drop(&mut self) {
        // Only a child whose exit tokio already collected may be untracked. One that still
        // runs stays tracked, because tokio's orphan queue will collect it and its pid must
        // not be reaped here first.
        if let Some(child) = self.child.as_mut()
            && matches!(child.try_wait(), Ok(Some(_)))
        {
            self.untrack();
        }
    }
}

/// The zombie children of `parent`.
fn zombie_children(parent: u32) -> Vec<u32> {
    let candidates = child_pids().unwrap_or_else(all_pids);
    candidates
        .into_iter()
        .filter(|pid| state_and_parent(*pid) == Some((b'Z', parent)))
        .collect()
}

/// The pids of this process's children, from `/proc/self/task/*/children`.
///
/// `None` when the kernel does not provide the file, so the caller falls back to a full scan.
fn child_pids() -> Option<Vec<u32>> {
    let tasks = std::fs::read_dir("/proc/self/task").ok()?;
    let mut pids = Vec::new();
    for task in tasks.flatten() {
        let children = std::fs::read_to_string(task.path().join("children")).ok()?;
        pids.extend(
            children
                .split_whitespace()
                .filter_map(|pid| pid.parse::<u32>().ok()),
        );
    }
    Some(pids)
}

/// Every pid in `/proc`, the fallback when the children files are unavailable.
fn all_pids() -> Vec<u32> {
    let mut found = Vec::new();
    let Ok(entries) = std::fs::read_dir("/proc") else {
        return found;
    };
    for entry in entries.flatten() {
        if let Some(pid) = entry
            .file_name()
            .to_str()
            .and_then(|name| name.parse::<u32>().ok())
        {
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

#[cfg(test)]
mod tests {
    use std::process::Command;
    use std::time::{Duration, Instant};

    use super::*;

    /// Reaping is process-wide, so the tests that call it take turns.
    static REAP: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    async fn only_one_reaper_test() -> tokio::sync::MutexGuard<'static, ()> {
        REAP.lock().await
    }

    /// Polls until `pid` is a zombie child of this process.
    fn wait_for_zombie(pid: u32) {
        let deadline = Instant::now() + Duration::from_secs(5);
        while state_and_parent(pid).map(|(state, _)| state) != Some(b'Z') {
            assert!(Instant::now() < deadline, "the child never became a zombie");
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    #[tokio::test]
    async fn reap_reaps_an_untracked_child() {
        let _only = only_one_reaper_test().await;
        let reaper = ChildReaper::new();
        let child = Command::new("sh")
            .args(["-c", "exit 0"])
            .spawn()
            .expect("the child starts");
        let pid = child.id();
        wait_for_zombie(pid);
        assert!(reaper.reap() >= 1);
        assert_ne!(
            state_and_parent(pid).map(|(state, _)| state),
            Some(b'Z'),
            "the zombie is gone"
        );
        // The reaper collected it, so std's handle must not wait again.
        std::mem::forget(child);
    }

    #[tokio::test]
    async fn reap_skips_a_tracked_child_until_it_is_waited() {
        let _only = only_one_reaper_test().await;
        let reaper = ChildReaper::new();
        let mut tracked = reaper
            .spawn_tracked(|| tokio::process::Command::new("sleep").arg("30").spawn())
            .expect("the child starts");
        let pid = tracked.id();
        tracked.start_kill().expect("the child is signalled");
        wait_for_zombie(pid);
        assert_eq!(reaper.reap(), 0, "a tracked zombie is left to tokio");
        assert!(
            tracked
                .wait()
                .await
                .expect("tokio reaps it")
                .code()
                .is_none()
        );
        assert_eq!(reaper.reap(), 0, "nothing is left");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_signal_during_spawn_cannot_steal_the_child() {
        let _only = only_one_reaper_test().await;
        let reaper = ChildReaper::new();
        let (pid_tx, pid_rx) = std::sync::mpsc::channel();
        let (scan_tx, scan_rx) = std::sync::mpsc::channel();
        let (reaped_tx, reaped_rx) = std::sync::mpsc::channel();
        let mut tracked = std::thread::scope(|scope| {
            let reaper_ref = &reaper;
            scope.spawn(move || {
                let pid = pid_rx.recv().expect("the child is announced");
                // Only reap once there is a zombie, so the outcome does not depend on
                // whether the child happened to exit yet.
                let deadline = Instant::now() + Duration::from_secs(5);
                while state_and_parent(pid).map(|(state, _)| state) != Some(b'Z') {
                    assert!(Instant::now() < deadline, "the child never exited");
                    std::thread::sleep(Duration::from_millis(10));
                }
                scan_tx.send(()).expect("the spawner keeps running");
                let _ = reaped_tx.send(reaper_ref.reap());
            });
            reaper
                .spawn_tracked(|| {
                    let child = tokio::process::Command::new("sh")
                        .args(["-c", "exit 0"])
                        .spawn()?;
                    pid_tx
                        .send(child.id().expect("a fresh child has a pid"))
                        .expect("the test listens");
                    scan_rx.recv().expect("the reaper is about to scan");
                    // The zombie is there and the reaper waits for the set: a spawn that
                    // had not taken it yet would let the reap below steal the child.
                    std::thread::sleep(Duration::from_millis(100));
                    Ok(child)
                })
                .expect("the child is tracked")
        });
        assert_eq!(reaped_rx.recv().expect("the reaper ran"), 0);
        tracked.wait().await.expect("tokio still owns the child");
    }

    #[tokio::test]
    async fn a_dropped_tracked_child_stays_tracked() {
        let _only = only_one_reaper_test().await;
        let reaper = ChildReaper::new();
        let tracked = reaper
            .spawn_tracked(|| tokio::process::Command::new("sleep").arg("30").spawn())
            .expect("the child starts");
        let pid = tracked.id();
        // The child still runs, so dropping the guard must not release its pid.
        drop(tracked);
        assert!(
            reaper
                .tracked
                .lock()
                .expect("the set is usable")
                .contains(&pid),
            "its pid stays registered"
        );
        assert_eq!(reaper.reap(), 0, "the reaper does not collect it");
        // Clean up: tokio's orphan queue reaps it after the kill.
        // Clean up: the pid stays tracked, so reap it directly once it exits.
        Command::new("kill")
            .args(["-9", &pid.to_string()])
            .status()
            .expect("kill runs");
        let deadline = Instant::now() + Duration::from_secs(5);
        while let Some((state, _)) = state_and_parent(pid) {
            if state == b'Z'
                && let Some(pid) = i32::try_from(pid).ok().and_then(Pid::from_raw)
            {
                let _ = rustix::process::waitpid(Some(pid), WaitOptions::NOHANG);
            }
            assert!(Instant::now() < deadline, "the orphan was never reaped");
            std::thread::sleep(Duration::from_millis(10));
        }
    }
}
