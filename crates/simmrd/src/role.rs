//! Which client roles a connecting process may claim.
//!
//! Every process an agent starts runs as the same user as the daemon, so the uid check alone
//! cannot tell them apart. The daemon reads the peer's pid from the socket credentials and
//! walks its ancestry through `/proc` before it reads a single byte: a process in the
//! daemon's tree is an agent or a tool it ran, and may only be [`Mcp`](ClientRole::Mcp) or
//! [`Askpass`](ClientRole::Askpass).
//!
//! The guarantee is best effort and holds only at handshake time. `systemd-run`, `cron`,
//! `ssh localhost`, or an agent driving `tmux` or D-Bus can put a process outside the tree,
//! and it then looks like an ordinary client. This is defence in depth, not a boundary.
//!
//! The `Peer` and `Askpass` roles are accepted without verifying anything beyond that;
//! harmless today, because `Askpass` can only ping and the peer bridge only subscribes.
//! Session tokens for `Mcp` and the peer's identity check come with the engine.

use simmr_proto::{ClientAuth, ClientRole};

/// How deep an ancestry walk goes before it gives up. A process tree this deep is not one
/// of ours.
const MAX_DEPTH: usize = 64;

/// What the peer's ancestry says about it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Ancestry {
    /// It descends from this daemon: an agent, a tool it ran, or an orphan reparented to us.
    Descendant,
    /// It does not descend from this daemon: a terminal, the desktop, a bridge.
    Outside,
    /// It could not be told: it exited, `/proc` was unreadable, its pid is 0, or its pid was
    /// reused during the walk.
    Unknown,
}

/// Classifies the process `peer_pid` against `daemon_pid`.
///
/// Reads the peer's start time before and after the walk, so a pid reused in between is
/// [`Ancestry::Unknown`] rather than the old process's answer.
#[must_use]
pub fn ancestry(peer_pid: u32, daemon_pid: u32) -> Ancestry {
    if peer_pid == 0 {
        return Ancestry::Unknown;
    }
    let Some(before) = start_time(peer_pid) else {
        return Ancestry::Unknown;
    };
    let result = walk(peer_pid, daemon_pid);
    match start_time(peer_pid) {
        Some(after) if after == before => result,
        _ => Ancestry::Unknown,
    }
}

/// One process's parent and start time, as `/proc` reports them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct ProcStat {
    parent: u32,
    start: u64,
}

fn walk(peer_pid: u32, daemon_pid: u32) -> Ancestry {
    walk_with(proc_stat, peer_pid, daemon_pid)
}

/// The ancestry walk over a source of process facts, so a test can fake pid reuse.
///
/// A parent always starts at or before its child. If an ancestor exited during the walk and
/// an unrelated process took its pid, that process started later than the child, and the walk
/// refuses instead of calling the descendant outside the tree.
fn walk_with(
    mut stat: impl FnMut(u32) -> Option<ProcStat>,
    peer_pid: u32,
    daemon_pid: u32,
) -> Ancestry {
    if peer_pid == daemon_pid {
        // A process is not its own descendant; tests run the client in the daemon's process.
        return Ancestry::Outside;
    }
    let Some(mut current) = stat(peer_pid) else {
        return Ancestry::Unknown;
    };
    let mut current_pid = peer_pid;
    for _ in 0..MAX_DEPTH {
        let parent = current.parent;
        if parent == daemon_pid {
            return Ancestry::Descendant;
        }
        if parent == 0 {
            return Ancestry::Outside;
        }
        if parent == current_pid {
            return Ancestry::Unknown;
        }
        let Some(parent_stat) = stat(parent) else {
            return Ancestry::Unknown;
        };
        // The parent cannot have started after its child; if it did, the pid was reused.
        if parent_stat.start > current.start {
            return Ancestry::Unknown;
        }
        current_pid = parent;
        current = parent_stat;
    }
    Ancestry::Unknown
}

/// The parent and start time of a process, from one read of `/proc/<pid>/stat`.
fn proc_stat(pid: u32) -> Option<ProcStat> {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    let (_, rest) = stat.rsplit_once(')')?;
    let fields: Vec<&str> = rest.split_whitespace().collect();
    Some(ProcStat {
        // Field 4 (parent) and field 22 (start time); the state is field 3, at index 0.
        parent: fields.get(1)?.parse().ok()?,
        start: fields.get(19)?.parse().ok()?,
    })
}

/// Why a role is refused, or `None` when it is allowed.
#[must_use]
pub fn role_rejection(
    role: ClientRole,
    auth: &ClientAuth,
    ancestry: Ancestry,
) -> Option<&'static str> {
    match role {
        ClientRole::Mcp => match (ancestry, auth) {
            (Ancestry::Descendant, ClientAuth::McpToken { .. }) => {
                Some("no agent session is running")
            }
            (Ancestry::Descendant, _) => Some("the mcp role needs a session token"),
            _ => Some("only a process started by this daemon may connect as mcp"),
        },
        ClientRole::Phone => Some("phones connect over the phone link, not the local socket"),
        ClientRole::Unknown => Some("unknown client role"),
        _ => match ancestry {
            Ancestry::Unknown => Some("the connecting process could not be identified"),
            Ancestry::Descendant => match role {
                ClientRole::Askpass => None,
                _ => Some("a process started by an agent may not connect as a client"),
            },
            Ancestry::Outside => match role {
                ClientRole::Desktop | ClientRole::Ctl => None,
                ClientRole::Peer if matches!(auth, ClientAuth::Peer { .. }) => None,
                ClientRole::Peer => Some("the peer role needs a home daemon identity"),
                _ => Some("this role is not accepted on the local socket"),
            },
        },
    }
}

/// The process's start time in clock ticks, `/proc/<pid>/stat` field 22, which identifies
/// one process even when its pid is reused.
fn start_time(pid: u32) -> Option<u64> {
    stat_field(pid, 22)
}

/// One numeric field of `/proc/<pid>/stat`, by its 1-based field number.
fn stat_field(pid: u32, number: usize) -> Option<u64> {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    // The command name is in parentheses and may hold spaces or parentheses itself, so the
    // fields after it are read from the last ')'.
    let (_, rest) = stat.rsplit_once(')')?;
    // The field after the command name is number 3 (the state).
    rest.split_whitespace()
        .nth(number.checked_sub(3)?)?
        .parse()
        .ok()
}

/// The uid of the daemon itself.
#[must_use]
pub fn process_uid() -> Option<u32> {
    Some(rustix::process::geteuid().as_raw())
}

#[cfg(test)]
mod tests {
    use std::process::{Child, Command};
    use std::time::{Duration, Instant};

    use super::*;

    /// A child killed when the test ends.
    struct Guard(Child);

    impl Drop for Guard {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }

    fn me() -> u32 {
        std::process::id()
    }

    #[test]
    fn a_live_child_is_a_descendant() {
        let child = Guard(Command::new("sleep").arg("30").spawn().unwrap());
        assert_eq!(ancestry(child.0.id(), me()), Ancestry::Descendant);
    }

    #[test]
    fn a_grandchild_is_a_descendant() {
        let mut shell = Guard(
            Command::new("sh")
                .args(["-c", "sleep 30 & wait"])
                .spawn()
                .unwrap(),
        );
        let grandchild = wait_for_child(shell.0.id());
        assert_eq!(ancestry(grandchild, me()), Ancestry::Descendant);
        let _ = shell.0.kill();
    }

    #[test]
    fn a_dead_pid_and_pid_zero_are_unknown() {
        assert_eq!(ancestry(u32::MAX, me()), Ancestry::Unknown);
        assert_eq!(ancestry(0, me()), Ancestry::Unknown);
    }

    /// A fake `/proc`: pid -> (parent, start time).
    fn fake(entries: &[(u32, u32, u64)]) -> impl FnMut(u32) -> Option<ProcStat> {
        let entries: Vec<_> = entries.to_vec();
        move |pid| {
            entries
                .iter()
                .find(|(candidate, _, _)| *candidate == pid)
                .map(|(_, parent, start)| ProcStat {
                    parent: *parent,
                    start: *start,
                })
        }
    }

    #[test]
    fn a_chain_is_a_descendant_and_a_reused_pid_is_unknown() {
        // 100 (start 10) -> 200 (start 5) -> 300 (the daemon, start 1).
        let real = [(100, 200, 10), (200, 300, 5), (300, 0, 1)];
        assert_eq!(walk_with(fake(&real), 100, 300), Ancestry::Descendant);
        // 200 exited and an unrelated process with start 20 took its pid.
        let reused = [(100, 200, 10), (200, 300, 20), (300, 0, 1)];
        assert_eq!(walk_with(fake(&reused), 100, 300), Ancestry::Unknown);
    }

    #[test]
    fn a_parent_started_before_its_child_may_share_its_tick() {
        let same_tick = [(100, 200, 10), (200, 300, 10), (300, 0, 1)];
        assert_eq!(walk_with(fake(&same_tick), 100, 300), Ancestry::Descendant);
    }

    #[test]
    fn a_descendant_may_not_claim_desktop() {
        assert!(
            role_rejection(ClientRole::Desktop, &ClientAuth::None, Ancestry::Descendant).is_some()
        );
        assert!(
            role_rejection(ClientRole::Desktop, &ClientAuth::None, Ancestry::Unknown).is_some()
        );
        assert!(
            role_rejection(ClientRole::Desktop, &ClientAuth::None, Ancestry::Outside).is_none()
        );
        assert!(
            role_rejection(ClientRole::Askpass, &ClientAuth::None, Ancestry::Descendant).is_none()
        );
    }

    /// Polls `/proc` for a child of `parent` (the shell forks `sleep`).
    fn wait_for_child(parent: u32) -> u32 {
        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline {
            if let Ok(entries) = std::fs::read_dir("/proc") {
                for entry in entries.flatten() {
                    let Ok(pid) = entry.file_name().to_string_lossy().parse::<u32>() else {
                        continue;
                    };
                    if proc_stat(pid).is_some_and(|stat| stat.parent == parent) {
                        return pid;
                    }
                }
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        panic!("the shell did not fork a child");
    }
}
