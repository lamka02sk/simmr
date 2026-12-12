//! Reaping of orphaned descendants.
//!
//! The daemon is a child subreaper, so grandchildren of agents that lose their parent
//! reparent to it instead of init. Tokio only reaps the children it spawned itself, so
//! without this module every such orphan would stay a zombie for the daemon's lifetime.
//!
//! Children are spawned through [`ChildReaper::spawn_tracked`], which registers the pid
//! before the reaper can see the child exit. The reaper leaves tracked pids to tokio and
//! reaps only the orphans, so the two never race for the same exit status.
//!
//! Drivers start agents through [`ReaperSpawner`], the [`ProcessSpawner`] this module
//! implements on top of the reaper. It hands the driver a [`SpawnedChild`] whose
//! registration keeps the pid tracked until the child has been waited on, so a driver's
//! long-lived task can hold the child and the reaper still never collects it.
//!
//! ```
//! use std::sync::Arc;
//!
//! use simmrd::reaper::{ChildReaper, ReaperSpawner};
//!
//! let reaper = Arc::new(ChildReaper::new());
//! let spawner: Arc<dyn simmr_driver::ProcessSpawner> =
//!     Arc::new(ReaperSpawner::new(Arc::clone(&reaper)));
//! ```

use std::collections::HashMap;
use std::io;
use std::process::ExitStatus;
use std::sync::{Arc, Mutex, Once, PoisonError};

use rustix::process::{Pid, WaitId, WaitIdOptions, WaitOptions};
use simmr_driver::{ChildRegistration, ProcessSpawner, SessionLabels, SpawnedChild};
use tokio::process::{Child, Command};
use tokio::signal::unix::{SignalKind, signal};
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tracing::{debug, warn};

/// The pids tokio owns, with the start time each had when it was tracked, and the
/// orphans it does not.
///
/// The start time tells a tracked pid apart from a later process the system gave the same
/// pid: a mismatch means the tracked child is gone, so the entry can be released.
#[derive(Debug, Default)]
pub struct ChildReaper {
    tracked: Mutex<HashMap<u32, Option<u64>>>,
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
    pub fn spawn_tracked<F>(self: &Arc<Self>, spawn: F) -> io::Result<TrackedChild>
    where
        F: FnOnce() -> io::Result<Child>,
    {
        let mut tracked = self.tracked.lock().unwrap_or_else(PoisonError::into_inner);
        let child = spawn()?;
        let pid = child
            .id()
            .ok_or_else(|| io::Error::other("the spawned child has no pid"))?;
        // Read under the lock, so no later process can take the pid unnoticed.
        tracked.insert(pid, start_time(pid));
        Ok(TrackedChild {
            reaper: Arc::clone(self),
            child: Some(child),
            pid,
        })
    }

    /// Forgets a pid whose child has been waited on.
    fn untrack(&self, pid: u32) {
        self.tracked
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&pid);
    }

    /// Reaps every zombie child that is not tracked, and returns how many.
    ///
    /// Tracked entries whose process is gone, or whose pid now belongs to another process,
    /// are released first and their pids treated as orphans: the child they named can no
    /// longer be collected by this reaper, so keeping the pid would only block a later one.
    ///
    /// A pid is first peeked at with `waitid(WNOWAIT)`, so only a real, still-waitable child
    /// is reaped; one that exited between the scan and the peek is left alone.
    pub fn reap(&self) -> usize {
        let mut tracked = match self.tracked.lock() {
            Ok(guard) => guard,
            Err(poisoned) => {
                self.poison_logged.call_once(|| {
                    warn!("the reaper's tracked set was poisoned; using what it holds")
                });
                poisoned.into_inner()
            }
        };
        // An entry is kept only while /proc still shows the same process. One that was
        // dropped without a wait is released here once tokio's orphan queue collected it,
        // or once its pid was given to someone else.
        tracked.retain(|pid, start| match (start, start_time(*pid)) {
            (Some(start), Some(current)) => *start == current,
            (None, Some(_)) => true,
            (_, None) => false,
        });
        let mut reaped = 0;
        for pid in zombie_children(std::process::id()) {
            if tracked.contains_key(&pid) {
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
/// Dropping it without waiting leaves the pid tracked until the next reap finds the
/// process gone, or its pid given to another process: the reaper must not collect a status
/// tokio's orphan queue also waits for.
/// It owns an `Arc` of the reaper, so a long-lived task can keep it.
#[must_use = "the child stays tracked until it is waited on"]
#[derive(Debug)]
pub struct TrackedChild {
    reaper: Arc<ChildReaper>,
    child: Option<Child>,
    pid: u32,
}

impl TrackedChild {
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
    pub async fn wait(&mut self) -> io::Result<ExitStatus> {
        let Some(child) = self.child.as_mut() else {
            return Err(io::Error::other("the child was already waited on"));
        };
        let status = child.wait().await?;
        self.child = None;
        self.reaper.untrack(self.pid);
        Ok(status)
    }

    /// Hands the child to a [`SpawnedChild`], whose registration keeps the pid tracked
    /// until it is waited on. The tracked child holds nothing afterwards.
    ///
    /// # Errors
    ///
    /// When the child was already waited on.
    pub fn into_spawned(mut self) -> io::Result<SpawnedChild> {
        let Some(child) = self.child.take() else {
            return Err(io::Error::other("the child was already waited on"));
        };
        let registration = ReaperRegistration {
            reaper: Arc::clone(&self.reaper),
            pid: self.pid,
        };
        // The pid was checked at spawn, so the child has one.
        SpawnedChild::new(child, Box::new(registration))
    }
}

impl Drop for TrackedChild {
    fn drop(&mut self) {
        // Only a child whose exit tokio already collected may be untracked. One that still
        // runs stays tracked, because tokio's orphan queue will collect it and its pid must
        // not be reaped here first.
        if let Some(child) = self.child.as_mut()
            && matches!(child.try_wait(), Ok(Some(_)))
        {
            self.reaper.untrack(self.pid);
        }
    }
}

/// The child reaper as a [`ProcessSpawner`]: every process a driver starts is registered
/// with the reaper before it can be reaped, and released only once it has been waited on.
#[derive(Clone, Debug)]
pub struct ReaperSpawner {
    reaper: Arc<ChildReaper>,
}

impl ReaperSpawner {
    /// A spawner over `reaper`.
    #[must_use]
    pub fn new(reaper: Arc<ChildReaper>) -> Self {
        Self { reaper }
    }
}

impl ProcessSpawner for ReaperSpawner {
    fn spawn(&self, command: &mut Command, _label: &SessionLabels) -> io::Result<SpawnedChild> {
        self.reaper
            .spawn_tracked(|| command.spawn())?
            .into_spawned()
    }
}

/// The registration of a child the reaper tracks.
///
/// It removes the pid only when the child has been waited on. A child dropped while it
/// still runs keeps its registration dropped with it, and its pid tracked: tokio's orphan
/// queue collects it, and the reaper must never have.
#[derive(Debug)]
struct ReaperRegistration {
    reaper: Arc<ChildReaper>,
    pid: u32,
}

impl ChildRegistration for ReaperRegistration {
    fn unregister(self: Box<Self>) {
        self.reaper.untrack(self.pid);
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

/// A process's start time, field 22 of `/proc/<pid>/stat`, in clock ticks since boot.
///
/// `None` when the process is gone or `/proc` cannot be read.
fn start_time(pid: u32) -> Option<u64> {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    // The command name is parenthesised, so the fields after it are read from the last ')'.
    // They start with field 3 (state), which puts field 22 at index 19.
    let (_, rest) = stat.rsplit_once(')')?;
    rest.split_whitespace().nth(19)?.parse().ok()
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
        let reaper = Arc::new(ChildReaper::new());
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
        let reaper = Arc::new(ChildReaper::new());
        let mut child = reaper
            .spawn_tracked(|| tokio::process::Command::new("sleep").arg("30").spawn())
            .expect("the child starts");
        let pid = child.id();
        child.start_kill().expect("the child is signalled");
        wait_for_zombie(pid);
        assert_eq!(reaper.reap(), 0, "a tracked zombie is left to tokio");
        assert!(child.wait().await.expect("tokio reaps it").code().is_none());
        assert!(!tracked(&reaper, pid), "the wait released the pid");
        assert_eq!(reaper.reap(), 0, "nothing is left");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_reap_during_a_pending_wait_leaves_the_child_to_tokio() {
        let _only = only_one_reaper_test().await;
        let reaper = Arc::new(ChildReaper::new());
        let spawner = ReaperSpawner::new(Arc::clone(&reaper));
        let mut command = tokio::process::Command::new("sh");
        command
            .args(["-c", "read -r _; exit 7"])
            .stdin(std::process::Stdio::piped());
        let mut child = spawner
            .spawn(&mut command, &SessionLabels::default())
            .expect("the child starts");
        let pid = child.id();
        let stdin = child.take_stdin();
        let mut wait = std::pin::pin!(child.wait());
        // The wait is in progress: polled once, pending while the child blocks on stdin.
        let first = std::future::poll_fn(|cx| {
            std::task::Poll::Ready(std::future::Future::poll(wait.as_mut(), cx))
        })
        .await;
        assert!(first.is_pending(), "the child is still running");
        drop(stdin);
        // This thread is the runtime's only one, so tokio cannot collect the child while it
        // blocks here: the reap below is the only waiter that can run.
        wait_for_zombie(pid);
        assert_eq!(reaper.reap(), 0, "a child being waited on is left to tokio");
        let status = wait.await.expect("tokio still owns the child");
        assert_eq!(status.code(), Some(7), "{status:?}");
        assert!(!tracked(&reaper, pid), "the wait released the pid");
    }

    #[tokio::test]
    async fn a_wait_for_a_child_collected_elsewhere_releases_its_registration() {
        let _only = only_one_reaper_test().await;
        let reaper = Arc::new(ChildReaper::new());
        let spawner = ReaperSpawner::new(Arc::clone(&reaper));
        let mut command = tokio::process::Command::new("sh");
        command.args(["-c", "exit 3"]);
        let mut child = spawner
            .spawn(&mut command, &SessionLabels::default())
            .expect("the child starts");
        let pid = child.id();
        wait_for_zombie(pid);
        // Another waiter collects it first, as a reaper that ignored the tracking would.
        let raw = i32::try_from(pid)
            .ok()
            .and_then(Pid::from_raw)
            .expect("a valid pid");
        assert!(
            matches!(
                rustix::process::waitpid(Some(raw), WaitOptions::NOHANG),
                Ok(Some(_))
            ),
            "the test collects the zombie"
        );
        // The wait reports that no child is left, and the registration is released anyway.
        assert!(child.wait().await.is_err());
        assert!(!tracked(&reaper, pid), "the gone child's pid is released");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_signal_during_spawn_cannot_steal_the_child() {
        let _only = only_one_reaper_test().await;
        let reaper = Arc::new(ChildReaper::new());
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

    /// Whether `pid` is in the reaper's tracked set.
    fn tracked(reaper: &ChildReaper, pid: u32) -> bool {
        reaper
            .tracked
            .lock()
            .expect("the set is usable")
            .contains_key(&pid)
    }

    /// Kills a child the reaper will not collect, and waits for it directly.
    fn kill_and_collect(pid: u32) {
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

    #[tokio::test]
    async fn the_spawner_keeps_a_child_tracked_until_it_is_waited_on() {
        let _only = only_one_reaper_test().await;
        let reaper = Arc::new(ChildReaper::new());
        let spawner = ReaperSpawner::new(Arc::clone(&reaper));
        let mut command = tokio::process::Command::new("sleep");
        command.arg("30");
        let mut child = spawner
            .spawn(&mut command, &SessionLabels::default())
            .expect("the child starts");
        let pid = child.id();
        assert!(tracked(&reaper, pid), "the spawner registered it");
        assert_eq!(reaper.reap(), 0, "a tracked child is left to tokio");
        child.start_kill().expect("the child is signalled");
        assert!(!child.wait().await.expect("tokio reaps it").success());
        assert!(!tracked(&reaper, pid), "the pid is released after the wait");
    }

    #[tokio::test]
    async fn a_child_dropped_while_running_stays_tracked_through_the_spawner() {
        let _only = only_one_reaper_test().await;
        let reaper = Arc::new(ChildReaper::new());
        let spawner = ReaperSpawner::new(Arc::clone(&reaper));
        let mut command = tokio::process::Command::new("sleep");
        command.arg("30");
        let child = spawner
            .spawn(&mut command, &SessionLabels::default())
            .expect("the child starts");
        let pid = child.id();
        drop(child);
        assert!(tracked(&reaper, pid), "its pid stays registered");
        assert_eq!(reaper.reap(), 0, "the reaper does not collect it");
        kill_and_collect(pid);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_spawned_agent_keeps_its_exit_status_in_a_reap_storm() {
        let _only = only_one_reaper_test().await;
        let reaper = Arc::new(ChildReaper::new());
        let spawner = ReaperSpawner::new(Arc::clone(&reaper));
        let mut command = tokio::process::Command::new("sh");
        command.args(["-c", "sleep 0.2; exit 7"]);
        let mut child = spawner
            .spawn(&mut command, &SessionLabels::default())
            .expect("the child starts");
        let pid = child.id();
        // Untracked children that become zombies, so every reap has something to collect
        // while the tracked child is still running and after it exited.
        let orphans: Vec<std::process::Child> = (0..8)
            .map(|_| {
                Command::new("sh")
                    .args(["-c", "exit 0"])
                    .spawn()
                    .expect("the orphan starts")
            })
            .collect();
        let orphan_pids: Vec<u32> = orphans.iter().map(std::process::Child::id).collect();
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            reaper.reap();
            let agent_exited = state_and_parent(pid).map(|(state, _)| state) == Some(b'Z');
            let orphans_gone = orphan_pids
                .iter()
                .all(|pid| state_and_parent(*pid).is_none());
            if agent_exited && orphans_gone {
                break;
            }
            assert!(Instant::now() < deadline, "the children never exited");
            std::thread::sleep(Duration::from_millis(5));
        }
        // The reaper had every chance to take it, but it was tracked the whole time.
        let status = child.wait().await.expect("tokio still owns the child");
        assert_eq!(status.code(), Some(7), "its real exit status: {status:?}");
        for orphan in orphans {
            std::mem::forget(orphan);
        }
    }

    #[tokio::test]
    async fn a_dropped_tracked_child_stays_tracked() {
        let _only = only_one_reaper_test().await;
        let reaper = Arc::new(ChildReaper::new());
        let tracked_child = reaper
            .spawn_tracked(|| tokio::process::Command::new("sleep").arg("30").spawn())
            .expect("the child starts");
        let pid = tracked_child.id();
        // The child still runs, so dropping the guard must not release its pid.
        drop(tracked_child);
        assert!(tracked(&reaper, pid), "its pid stays registered");
        assert_eq!(reaper.reap(), 0, "the reaper does not collect it");
        kill_and_collect(pid);
    }
}
