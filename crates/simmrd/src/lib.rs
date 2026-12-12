//! The Simmr daemon: a unix socket server speaking [`simmr_proto`], the subscription hub
//! that feeds clients snapshot then deltas, and the lifecycle that systemd manages.
//!
//! # Running
//!
//! `simmrd serve` runs the daemon, `simmrd ctl …` talks to a running one, and
//! `simmrd --version` prints the version. Paths follow XDG: the socket is
//! `$XDG_RUNTIME_DIR/simmr/simmrd.sock` (or under `$XDG_STATE_HOME` when there is no runtime
//! directory), the database and identity live in `$XDG_DATA_HOME/simmr`, and logs in
//! `$XDG_STATE_HOME/simmr/logs`. `--socket` and `--data-dir` override them, for tests and for
//! running several daemons side by side.
//!
//! # Subscriptions
//!
//! A client subscribes to a [`Topic`](simmr_proto::Topic) and receives one snapshot with
//! `seq` 0, then deltas numbered from 1. [`TopicSource`] is where views and changes come
//! from: [`StoreSource`] reads the database through [`simmr_store::Reader`], and
//! [`MemorySource`] serves tests and the daemon's live buffer. A subscription always takes
//! its snapshot after it started listening for changes, and skips changes already in the
//! snapshot, so there is no gap between the two. A delta may repeat a row an earlier delta
//! already carried; [`hub`] states the exact guarantee and why a repeat is harmless.
//!
//! A subscription id may be reused. Frames of the old subscription can still arrive after
//! a new `Subscribe` for the same id, so a client ignores them until it sees the new
//! snapshot with `seq` 0, or simply uses a fresh id for every subscription.
//!
//! # Logging
//!
//! Logs are structured and never carry message bodies, answers or secrets: only ids, kinds
//! and counts. The default level is `info`; `RUST_LOG` filters it. The log file is private
//! (`0600`), rotates at midnight and keeps seven days.
//!
//! The daemon refuses a runtime, data or log directory that is not private to its user. An
//! existing data directory with mode `0755` therefore stops it with `InsecureDir`; that is
//! intended, because the database holds every message.
//!
//! # What the engine must keep out of agent environments
//!
//! The daemon's own environment holds `NOTIFY_SOCKET`, `WATCHDOG_*` and `LISTEN_*` while it
//! runs under systemd. Agents started by the engine must not inherit them, or a child could
//! pose as the daemon to systemd or read the activation socket.

#![warn(missing_docs)]

pub mod cli;
pub mod client;
pub mod daemon;
pub mod engine;
pub mod error;
pub mod hub;
pub mod identity;
pub mod install;
pub mod logging;
pub mod notify;
pub mod outbound;
pub mod paths;
pub mod reaper;
pub mod role;
pub mod server;
pub mod shutdown;
pub mod source;

pub use error::{CtlError, DaemonError, RunError};
pub use server::{Caller, HeadlessRouter, Identity, Limits, RequestRouter, RouteFuture, Server};

use cli::{Cli, Command};

/// Runs the command the command line asked for.
///
/// # Errors
///
/// [`RunError`] from the daemon or the debug client.
pub async fn run(cli: Cli, activation: daemon::Activation) -> Result<(), RunError> {
    match cli.command {
        Command::Serve(options) => daemon::serve(options, cli.socket, activation).await?,
        Command::Ctl(command) => client::run(command, cli.socket).await?,
        Command::Version | Command::Help => {}
    }
    Ok(())
}
