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
//!    that forwards to it. The sink and the source need each other's product - the source
//!    takes the engine's live view, the engine takes the sink - so `simmrd` builds the sink
//!    first, the engine with it, then the source with the engine's live view, and connects
//!    the sink to the source.
//! 6. **Build and spawn the engine**: [`Engine::new`](crate::Engine::new) with the store,
//!    the agents, the sink, an [`EngineConfig`](crate::EngineConfig) whose `chats_root` is
//!    `<data dir>/chats` (created `0700`), [`NoHooks`](crate::NoHooks) and the
//!    [`SystemClock`](crate::SystemClock); spawn [`Engine::run`](crate::Engine::run) and
//!    keep its `JoinHandle`. `serve` selects on it next to the server: when the engine
//!    task ends before a shutdown was asked for (it panicked, or recovery failed), the
//!    daemon logs it, shuts the server down and exits with an error, so systemd restarts
//!    it and recovery runs.
//! 7. **Wait for [`EngineHandle::ready`](crate::EngineHandle::ready)**: recovery is done.
//! 8. **Build the server** with the source and an `EngineRouter` holding the handle, then
//!    `notify::ready()` and run it.
//!
//! The agents come from an `AgentFactory`, which is given the daemon's child reaper:
//! `serve` builds the real Claude Code driver with `ClaudeDriver::with_spawner` and a
//! `ReaperSpawner` over that reaper, and `serve_with` lets a test inject a fake one.
//!
//! The socket may already accept during 1–7 under socket activation; clients then wait for
//! their `Welcome`, as for a projection rebuild.
//!
//! # Requests
//!
//! `simmrd`'s `RequestRouter::route` takes the request by value with the caller (its role
//! and, once pairing exists, its device) and returns a future of the reply. The call
//! itself orders the request: whatever the router must do in order happens before it
//! returns the future, so two requests routed one after the other keep that order however
//! their futures are polled. `EngineRouter` turns the caller into an [`Origin`] with
//! [`origin_for`], and for the requests the engine serves calls
//! [`EngineHandle::submit`](crate::EngineHandle::submit) (through
//! [`ChatCommand::from_request`](crate::ChatCommand::from_request)) before it returns,
//! then awaits the [`PendingReply`](crate::PendingReply) in the future. It serves the rest
//! itself ([`requests`](crate::requests): `ReadTranscript`, `ReadBlob`,
//! `ClientPresence`; `Shutdown` never reaches a router).
//!
//! Left to the implementation: a connection handles one request at a time, and a
//! `StartChat` waits for the agent's handshake. Requests will run in their own tasks, at
//! most 32 in flight per connection (`Busy` beyond), so one slow start does not hold the
//! connection's other requests and pings. Because `route` orders the request before its
//! future runs, spawning the futures keeps the order.
//!
//! # Subscriptions
//!
//! The sink forwards [`ChangeSink::committed`](crate::ChangeSink::committed) to
//! `StoreSource::publish`, and [`ChangeSink::live`](crate::ChangeSink::live) to
//! `StoreSource::publish_live`, whose `SourceEvent::Live` carries the delta's `live_seq`.
//! Built in `simmrd` with this crate:
//!
//! - **Snapshots carry the live number.** `StoreSource::with_live(reader, view)` takes the
//!   engine's [`LiveView`](crate::LiveView). A transcript snapshot reads the store first,
//!   then [`LiveView::transcript`](crate::LiveView::transcript), merges them with
//!   [`merge_transcript`](crate::live::merge_transcript) (the store wins) and records that
//!   read's `live_seq`; other topics record 0. The Agents topic, which the store does not
//!   hold, is [`LiveView::agents`](crate::LiveView::agents).
//! - **Each kind of event is skipped by its own counter.** The hub skips, for the whole
//!   subscription, a committed change whose position is at or below the snapshot's
//!   `as_of` and a live delta whose `live_seq` is at or below the snapshot's `live_seq`.
//!   There is no "started" latch: a live delta that passed must not let an older
//!   committed change through, nor the reverse.
//! - **The engine's half**: it changes the view through its
//!   [`LiveWriter`](crate::LiveWriter) before it calls the sink with the number it got,
//!   and removes an item from the overlay only after the commit that holds it returned.
//!
//! # Processes and the child reaper
//!
//! Drivers spawn agent processes; the engine never does. The daemon hands each driver a
//! [`ProcessSpawner`](simmr_driver::ProcessSpawner) when it builds it, and the driver
//! spawns every process through it, its version probe included. The spawner returns a
//! [`SpawnedChild`](simmr_driver::SpawnedChild) that stays registered with the daemon's
//! child reaper until it has been waited on, so the reaper never takes its exit status.
//! In `simmrd` that spawner is `ReaperSpawner`: it registers the pid with the reaper
//! before the reaper can see the child exit, and its registration releases the pid once
//! the child was waited on. The spawner is also where the daemon will record the process
//! in the `processes` table (pid, start time, process group, session label) for orphan
//! reaping after a crash, and forget it when the child is waited on; that table is not
//! built yet.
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

use simmr_proto::{ClientRole, DeviceId};

use crate::command::Origin;

/// The origin of a command sent on a connection with `role` by `device`, or `None` when
/// that caller may not command the engine.
///
/// A phone needs the device id pairing gives its connection; until pairing exists no
/// connection has one, so phones are refused. Agent-side roles never command the engine
/// (the protocol's access rules refuse them first).
#[must_use]
pub const fn origin_for(role: ClientRole, device: Option<DeviceId>) -> Option<Origin> {
    match (role, device) {
        (ClientRole::Desktop, _) => Some(Origin::Desktop),
        (ClientRole::Ctl, _) => Some(Origin::Ctl),
        (ClientRole::Phone, Some(device)) => Some(Origin::Phone(device)),
        (
            ClientRole::Phone
            | ClientRole::Mcp
            | ClientRole::Askpass
            | ClientRole::Peer
            | ClientRole::Unknown,
            _,
        ) => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_user_s_own_clients_command_the_engine() {
        assert_eq!(origin_for(ClientRole::Desktop, None), Some(Origin::Desktop));
        assert_eq!(origin_for(ClientRole::Ctl, None), Some(Origin::Ctl));
        for role in [
            ClientRole::Phone,
            ClientRole::Mcp,
            ClientRole::Askpass,
            ClientRole::Peer,
        ] {
            assert_eq!(origin_for(role, None), None);
        }
        let device = DeviceId::from_uuid(uuid::Uuid::nil());
        assert_eq!(
            origin_for(ClientRole::Phone, Some(device)),
            Some(Origin::Phone(device))
        );
        assert_eq!(origin_for(ClientRole::Mcp, Some(device)), None);
    }
}
