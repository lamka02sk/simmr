//! Which client roles a connecting process may claim.
//!
//! Every process an agent starts runs as the same user as the daemon, so the uid check alone
//! cannot tell them apart. The daemon reads the peer's pid from the socket credentials and
//! walks its ancestry through `/proc`: a process that descends from the daemon is an agent
//! or a tool it ran, and may only be [`Mcp`](ClientRole::Mcp) or [`Askpass`](ClientRole::Askpass).
//! Everything else may be the desktop, `ctl` or a peer bridge. This is defence in depth, not
//! a boundary.

use simmr_proto::{ClientAuth, ClientRole};

/// How deep an ancestry walk goes before it gives up. A process tree this deep is not one
/// of ours.
const MAX_DEPTH: usize = 64;

/// Why a role is refused, or `None` when it is allowed.
#[must_use]
pub fn role_rejection(
    role: ClientRole,
    auth: &ClientAuth,
    peer_pid: u32,
    daemon_pid: u32,
) -> Option<&'static str> {
    role_rejection_of(role, auth, is_descendant(peer_pid, daemon_pid))
}

fn role_rejection_of(
    role: ClientRole,
    auth: &ClientAuth,
    descendant: bool,
) -> Option<&'static str> {
    match role {
        ClientRole::Desktop | ClientRole::Ctl => {
            descendant.then_some("a process started by an agent may not connect as a client")
        }
        ClientRole::Peer => {
            if descendant {
                Some("a process started by an agent may not connect as a peer")
            } else if matches!(auth, ClientAuth::Peer { .. }) {
                None
            } else {
                Some("the peer role needs a home daemon identity")
            }
        }
        ClientRole::Mcp => {
            if !descendant {
                Some("only a process started by this daemon may connect as mcp")
            } else if matches!(auth, ClientAuth::McpToken { .. }) {
                Some("no agent session is running")
            } else {
                Some("the mcp role needs a session token")
            }
        }
        ClientRole::Askpass => {
            (!descendant).then_some("only a process started by this daemon may connect as askpass")
        }
        ClientRole::Phone => Some("phones connect over the phone link, not the local socket"),
        ClientRole::Unknown => Some("unknown client role"),
    }
}

/// Whether `pid` descends from `root`.
///
/// A process is not its own descendant, so a client running in the daemon's own process
/// (as tests do) counts as an outsider.
#[must_use]
pub fn is_descendant(pid: u32, root: u32) -> bool {
    if pid == root {
        return false;
    }
    let mut current = pid;
    for _ in 0..MAX_DEPTH {
        let Some(parent) = parent_pid(current) else {
            return false;
        };
        if parent == root {
            return true;
        }
        if parent == 0 || parent == current {
            return false;
        }
        current = parent;
    }
    false
}

/// The parent of a process, from `/proc/<pid>/stat`.
fn parent_pid(pid: u32) -> Option<u32> {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    // The command name is in parentheses and may hold spaces or parentheses itself, so the
    // fields after it are read from the last ')'.
    let (_, rest) = stat.rsplit_once(')')?;
    // rest starts with the state, then the parent pid.
    rest.split_whitespace().nth(1)?.parse().ok()
}

/// The uid of the daemon itself, from the owner of its `/proc` entry.
#[must_use]
pub fn process_uid() -> Option<u32> {
    use std::os::unix::fs::MetadataExt;
    std::fs::metadata("/proc/self").ok().map(|meta| meta.uid())
}
