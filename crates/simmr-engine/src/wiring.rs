//! How `simmrd` builds the engine, connects it to its server and hub, and stops it.
//!
//! The engine does not depend on `simmrd`; `simmrd` depends on the engine. The seams are
//! [`EngineHandle`](crate::EngineHandle) for requests, [`ChangeSink`](crate::ChangeSink)
//! and [`LiveView`](crate::LiveView) for subscriptions, and the drivers' process spawner
//! for the child reaper.
//!
//! # Start
//!
//! In `simmrd serve`, after the single-instance lock and the process settings it already
//! makes:
//!
//! 1. **Open the store** (`Store::open`: migrations, projection rebuild) and a reader for
//!    the topic source.
//! 2. **Reap orphans** from the `processes` table: for each row whose
//!    `/proc/<pid>/stat` start time still matches, kill its process group. Needs a small
//!    store API (`record_process`, `forget_process`, `processes`); not built yet.
//! 3. **Capture the login environment** (`$SHELL -l -i -c 'env -0'`, 10 s timeout), in
//!    memory only, and remove the daemon's own `NOTIFY_SOCKET`, `WATCHDOG_*` and
//!    `LISTEN_*` from it: the shell inherits them from the daemon, and an agent must never
//!    see them.
//! 4. **Build the agents**: for each driver, resolve its binary on the captured `PATH` and
//!    make an [`AgentSetup`](crate::AgentSetup). The Claude Code driver gets the daemon's
//!    process spawner (below). Debug builds add the
//!    [`FakeDriver`](simmr_driver::FakeDriver) when `SIMMR_FAKE_AGENTS` is set.
//! 5. **Build the source and the sink**: the `StoreSource` as today, wrapped so snapshots
//!    merge the [`LiveView`](crate::LiveView) (below), and a [`ChangeSink`](crate::ChangeSink)
//!    that forwards to it.
//! 6. **Build and spawn the engine**: [`Engine::new`](crate::Engine::new) with the store,
//!    the agents, the sink, an [`EngineConfig`](crate::EngineConfig) whose `chats_root` is
//!    `<data dir>/chats` (created `0700`), [`NoHooks`](crate::NoHooks) and the
//!    [`SystemClock`](crate::SystemClock); spawn [`Engine::run`](crate::Engine::run).
//! 7. **Wait for [`EngineHandle::ready`](crate::EngineHandle::ready)**: recovery is done.
//! 8. **Build the server** with the wrapped source and an `EngineRouter` holding the
//!    handle, then `notify::ready()` and run it.
//!
//! The socket may already accept during 1–7 under socket activation; clients then wait for
//! their `Welcome`, as for a projection rebuild.
//!
//! # Requests
//!
//! `simmrd`'s `RequestRouter::route` is asynchronous and takes the request by value with
//! the caller's role (changed with this crate). `EngineRouter` turns the role into an
//! [`Origin`] with [`origin_for_role`], hands the requests the engine serves
//! to [`EngineHandle::execute`](crate::EngineHandle::execute) through
//! [`ChatCommand::from_request`](crate::ChatCommand::from_request), and serves the rest
//! itself ([`requests`](crate::requests): `ReadTranscript`, `ReadBlob`,
//! `ClientPresence`; `Shutdown` never reaches a router).
//!
//! Still to change in `simmrd`: a connection handles one request at a time, and a
//! `StartChat` waits for the agent's handshake. Requests should run in their own tasks,
//! at most 32 in flight per connection (`Busy` beyond), so one slow start does not hold
//! the connection's other requests and pings.
//!
//! # Subscriptions
//!
//! The sink forwards [`ChangeSink::committed`](crate::ChangeSink::committed) to
//! `StoreSource::publish`, and [`ChangeSink::live`](crate::ChangeSink::live) to a new
//! `SourceEvent::Live` that carries the delta's `live_seq`. The hub then needs two
//! changes:
//!
//! - **Snapshots carry the live number.** A transcript snapshot is the store's items merged
//!   with [`LiveView::transcript`](crate::LiveView::transcript) by
//!   [`merge_transcript`](crate::live::merge_transcript), and records that read's
//!   `live_seq`. The Agents topic, which the store does not hold, is
//!   [`LiveView::agents`](crate::LiveView::agents).
//! - **Live deltas are skipped by their own number.** Before the first delta, skip a
//!   committed change whose position is at or below the snapshot's `as_of` (as today) and
//!   a live delta whose `live_seq` is at or below the snapshot's `live_seq`. Skipping live
//!   deltas by position, as the hub does now, would drop text streamed right after a
//!   snapshot.
//!
//! # Processes and the child reaper
//!
//! Drivers spawn agent processes; the engine never does. The proposed injection point is
//! a spawner the daemon hands to each driver when it builds it:
//!
//! ```text
//! // simmr-driver
//! pub trait Spawner: Send + Sync {
//!     /// Spawns the command and keeps its pid registered until the child is waited on.
//!     fn spawn(&self, command: tokio::process::Command) -> io::Result<SpawnedChild>;
//! }
//! // simmr-driver-claude
//! ClaudeDriver::with_spawner(Arc<dyn Spawner>)
//! // simmrd: implemented by Arc<ChildReaper> through spawn_tracked
//! ```
//!
//! `ChildReaper::spawn_tracked` returns a child that borrows the reaper, which a driver's
//! long-lived task cannot hold; the spawner needs an owning form (`TrackedChild` holding
//! an `Arc<ChildReaper>`). The spawner is also where the daemon records the process in
//! the `processes` table (pid, start time, process group, session label) for orphan
//! reaping after a crash, and forgets it when the child is waited on.
//!
//! # Stop
//!
//! On `SIGTERM`, `SIGINT` or `Request::Shutdown`:
//!
//! 1. The server stops accepting and sends `Notice::ShuttingDown` (as today).
//! 2. [`EngineHandle::shutdown`](crate::EngineHandle::shutdown): the engine refuses new
//!    commands, interrupts turns, waits up to 15 s, journals what did not end, suspends
//!    and stops its sessions ([`lifecycle`](crate::lifecycle)). Requests in flight get
//!    `ShuttingDown`.
//! 3. The server drains its connections; the engine task returns the store.
//! 4. Drop the store (checkpoints the write-ahead log), write `meta.clean_shutdown`
//!    (store API not built yet), remove the socket, exit.

use simmr_proto::ClientRole;

use crate::command::Origin;

/// The origin of a command sent on a connection with `role`, or `None` when that role may
/// not command the engine.
///
/// Phones are refused until pairing gives the connection a device id; agent-side roles
/// never command the engine (the protocol's access rules refuse them first).
#[must_use]
pub const fn origin_for_role(role: ClientRole) -> Option<Origin> {
    match role {
        ClientRole::Desktop => Some(Origin::Desktop),
        ClientRole::Ctl => Some(Origin::Ctl),
        ClientRole::Phone
        | ClientRole::Mcp
        | ClientRole::Askpass
        | ClientRole::Peer
        | ClientRole::Unknown => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_user_s_own_clients_command_the_engine() {
        assert_eq!(origin_for_role(ClientRole::Desktop), Some(Origin::Desktop));
        assert_eq!(origin_for_role(ClientRole::Ctl), Some(Origin::Ctl));
        for role in [
            ClientRole::Phone,
            ClientRole::Mcp,
            ClientRole::Askpass,
            ClientRole::Peer,
        ] {
            assert_eq!(origin_for_role(role), None);
        }
    }
}
