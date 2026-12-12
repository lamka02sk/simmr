//! How a driver starts agent processes, so the daemon can track every child it owns.
//!
//! The daemon is a child subreaper: orphaned descendants of agents reparent to it, and its
//! reaper collects every child nobody else waits for. A child a driver waits on itself must
//! therefore be registered with the reaper before the reaper can see it exit, or the two
//! race for the same exit status. Drivers never call `Command::spawn` directly; they call
//! a [`ProcessSpawner`] the daemon hands them, which spawns and registers in one step.
//!
//! The registration is also where the daemon records the process (pid, start time, process
//! group, session label) for killing orphans after a crash, and forgets it once the child
//! has been waited on.
//!
//! [`DirectSpawner`] registers nothing, for tests and tools that run outside the daemon.

use std::fmt;
use std::io;
use std::process::ExitStatus;

use tokio::process::{Child, ChildStderr, ChildStdin, ChildStdout, Command};

use crate::spec::SessionLabels;

/// Starts agent processes for a driver and keeps them registered while they run.
///
/// The daemon implements it on its child reaper; [`DirectSpawner`] is the untracked
/// version.
pub trait ProcessSpawner: Send + Sync + 'static {
    /// Spawns `command` and registers the child before anything can reap it.
    ///
    /// `label` names the session the process belongs to, for the daemon's process records
    /// and log lines; it is empty for a probe.
    ///
    /// # Errors
    ///
    /// The spawn's error, or one when the child has no pid.
    fn spawn(&self, command: &mut Command, label: &SessionLabels) -> io::Result<SpawnedChild>;
}

/// The registration of one spawned child with whoever tracks it.
///
/// Implementations must not unregister on drop: a child dropped while it still runs is
/// collected by Tokio's orphan queue later, and its pid must stay known until then.
pub trait ChildRegistration: Send {
    /// The child has been waited on and its pid may be forgotten.
    fn unregister(self: Box<Self>);
}

/// A spawned agent process and its registration.
pub struct SpawnedChild {
    child: Child,
    pid: u32,
    registration: Option<Box<dyn ChildRegistration>>,
}

impl fmt::Debug for SpawnedChild {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SpawnedChild")
            .field("pid", &self.pid)
            .field("registered", &self.registration.is_some())
            .finish()
    }
}

impl SpawnedChild {
    /// A child with its registration.
    ///
    /// # Errors
    ///
    /// When the child has no pid, which happens only if it was already waited on.
    pub fn new(child: Child, registration: Box<dyn ChildRegistration>) -> io::Result<Self> {
        let pid = child
            .id()
            .ok_or_else(|| io::Error::other("the spawned child has no pid"))?;
        Ok(Self {
            child,
            pid,
            registration: Some(registration),
        })
    }

    /// A child nobody tracks.
    ///
    /// # Errors
    ///
    /// When the child has no pid.
    pub fn untracked(child: Child) -> io::Result<Self> {
        let pid = child
            .id()
            .ok_or_else(|| io::Error::other("the spawned child has no pid"))?;
        Ok(Self {
            child,
            pid,
            registration: None,
        })
    }

    /// The child's pid.
    #[must_use]
    pub const fn id(&self) -> u32 {
        self.pid
    }

    /// Takes the child's stdin, if it was piped and not taken yet.
    pub fn take_stdin(&mut self) -> Option<ChildStdin> {
        self.child.stdin.take()
    }

    /// Takes the child's stdout, if it was piped and not taken yet.
    pub fn take_stdout(&mut self) -> Option<ChildStdout> {
        self.child.stdout.take()
    }

    /// Takes the child's stderr, if it was piped and not taken yet.
    pub fn take_stderr(&mut self) -> Option<ChildStderr> {
        self.child.stderr.take()
    }

    /// Asks the child to die, without waiting.
    ///
    /// # Errors
    ///
    /// The process error when the signal cannot be sent.
    pub fn start_kill(&mut self) -> io::Result<()> {
        self.child.start_kill()
    }

    /// Waits for the child to exit, then unregisters it.
    ///
    /// The registration is released after a successful wait, and also when the wait
    /// reports that no child is left (`ECHILD`, because another waiter already collected
    /// it): the pid is provably gone then and must not stay tracked. Any other error keeps
    /// it registered.
    ///
    /// # Errors
    ///
    /// The wait's error.
    pub async fn wait(&mut self) -> io::Result<ExitStatus> {
        let result = self.child.wait().await;
        if result.is_ok() || no_child_left(&result) {
            self.unregister();
        }
        result
    }

    /// Whether the child has exited, without waiting; unregisters it when it has.
    ///
    /// # Errors
    ///
    /// The wait's error.
    pub fn try_wait(&mut self) -> io::Result<Option<ExitStatus>> {
        let status = self.child.try_wait()?;
        if status.is_some() {
            self.unregister();
        }
        Ok(status)
    }

    fn unregister(&mut self) {
        if let Some(registration) = self.registration.take() {
            registration.unregister();
        }
    }
}

/// `ECHILD`, the error of waiting when no child is left: another waiter already collected
/// it. POSIX leaves the number to each system, and every Unix this runs on uses 10.
const ECHILD: i32 = 10;

/// Whether a wait failed because there was no child left to wait for.
fn no_child_left(result: &io::Result<ExitStatus>) -> bool {
    matches!(result, Err(err) if err.raw_os_error() == Some(ECHILD))
}

/// A spawner that registers nothing: for tests, and for tools that run outside the daemon.
#[derive(Clone, Copy, Debug, Default)]
pub struct DirectSpawner;

impl ProcessSpawner for DirectSpawner {
    fn spawn(&self, command: &mut Command, _label: &SessionLabels) -> io::Result<SpawnedChild> {
        SpawnedChild::untracked(command.spawn()?)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    /// Counts registrations and unregistrations.
    #[derive(Clone, Default)]
    struct Counting {
        registered: Arc<AtomicUsize>,
        unregistered: Arc<AtomicUsize>,
    }

    struct Registration(Arc<AtomicUsize>);

    impl ChildRegistration for Registration {
        fn unregister(self: Box<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    impl ProcessSpawner for Counting {
        fn spawn(&self, command: &mut Command, _label: &SessionLabels) -> io::Result<SpawnedChild> {
            let child = command.spawn()?;
            self.registered.fetch_add(1, Ordering::SeqCst);
            SpawnedChild::new(
                child,
                Box::new(Registration(Arc::clone(&self.unregistered))),
            )
        }
    }

    #[test]
    fn spawners_are_shareable_trait_objects() {
        fn shared(_: &Arc<dyn ProcessSpawner>) {}
        shared(&(Arc::new(DirectSpawner) as Arc<dyn ProcessSpawner>));
    }

    #[test]
    fn only_the_no_child_left_error_counts_as_gone() {
        assert!(no_child_left(&Err(io::Error::from_raw_os_error(ECHILD))));
        assert!(!no_child_left(&Err(io::Error::other("still here"))));
        assert!(!no_child_left(&Err(io::Error::from_raw_os_error(1))));
    }

    #[tokio::test]
    async fn a_child_is_unregistered_after_it_was_waited_on() {
        let spawner = Counting::default();
        let mut child = spawner
            .spawn(&mut Command::new("true"), &SessionLabels::default())
            .unwrap();
        assert!(child.id() > 0);
        assert!(child.wait().await.unwrap().success());
        assert_eq!(spawner.registered.load(Ordering::SeqCst), 1);
        assert_eq!(spawner.unregistered.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn a_child_dropped_while_running_stays_registered() {
        let spawner = Counting::default();
        let mut command = Command::new("sleep");
        command.arg("30").kill_on_drop(true);
        let child = spawner
            .spawn(&mut command, &SessionLabels::default())
            .unwrap();
        drop(child);
        assert_eq!(spawner.unregistered.load(Ordering::SeqCst), 0);

        let mut command = Command::new("sleep");
        command.arg("30");
        let mut child = spawner
            .spawn(&mut command, &SessionLabels::default())
            .unwrap();
        child.start_kill().unwrap();
        assert!(!child.wait().await.unwrap().success());
        assert_eq!(spawner.unregistered.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn the_direct_spawner_hands_out_pipes() {
        let mut command = Command::new("true");
        command.stdout(std::process::Stdio::piped());
        let mut child = DirectSpawner
            .spawn(&mut command, &SessionLabels::default())
            .unwrap();
        assert!(child.take_stdout().is_some());
        assert!(child.take_stdout().is_none());
        assert!(child.take_stdin().is_none());
        child.wait().await.unwrap();
        assert!(child.try_wait().unwrap().is_some());
        assert!(format!("{child:?}").contains("registered: false"));
    }
}
