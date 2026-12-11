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
//! snapshot, so there is no gap and no duplicate between the two.
//!
//! # Logging
//!
//! Logs are structured and never carry message bodies, answers or secrets: only ids, kinds
//! and counts. The default level is `info`; `RUST_LOG` filters it.

#![warn(missing_docs)]

pub mod cli;
pub mod client;
pub mod daemon;
pub mod error;
pub mod hub;
pub mod identity;
pub mod install;
pub mod logging;
pub mod notify;
pub mod outbound;
pub mod paths;
pub mod role;
pub mod server;
pub mod shutdown;
pub mod source;

pub use error::{CtlError, DaemonError, RunError};
pub use server::{HeadlessRouter, Identity, Limits, RequestRouter, Server};

use cli::{Cli, Command};

/// Runs the command the command line asked for.
///
/// # Errors
///
/// [`RunError`] from the daemon or the debug client.
pub async fn run(cli: Cli) -> Result<(), RunError> {
    match cli.command {
        Command::Serve(options) => daemon::serve(options, cli.socket).await?,
        Command::Ctl(command) => client::run(command, cli.socket).await?,
        Command::Version | Command::Help => {}
    }
    Ok(())
}
