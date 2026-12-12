//! The Claude Code driver.
//!
//! Claude Code runs as `claude -p` with stream-json on stdin and stdout: one JSON object
//! per line in each direction, plus control requests both ways for permissions,
//! interrupts and settings. This crate translates that protocol into the normalised model
//! of [`simmr_driver`].
//!
//! - [`version`]: the oldest supported and newest tested CLI versions, and reading the
//!   version from `claude --version`.
//! - [`env`](mod@env): the child environment, which is the user's own minus the variables
//!   a parent Claude Code session sets for its children.
//! - [`parse`]: the stream parser, which turns the agent's output into
//!   [`DriverEvent`](simmr_driver::DriverEvent)s. Its contract is its documented rules and
//!   the golden files of recorded sessions (`tests/fixtures/`, `tests/golden/`).
//! - [`launch`] and [`wire`]: the command line and the lines Simmr writes.
//! - [`driver`]: the [`Driver`](simmr_driver::Driver) itself, which probes the binary,
//!   runs the process, performs the handshake and controls the session.
//!
//! Simmr never reads, stores or forwards Claude Code's credentials. The driver runs the
//! user's own `claude` binary, which signs itself in.
//!
//! # Process spawner (required before the daemon runs this driver)
//!
//! The driver still calls `Command::spawn` itself, in `start` and in the probe's
//! `claude --version`. Inside the daemon every child must go through the daemon's
//! [`ProcessSpawner`](simmr_driver::ProcessSpawner), so its reaper never collects an exit
//! status the driver waits for, and so the process is recorded for orphan reaping. The
//! driver gains a constructor taking the spawner and uses it for both spawns, keeping the
//! [`SpawnedChild`](simmr_driver::SpawnedChild) instead of a bare `Child`:
//!
//! ```ignore
//! let driver = ClaudeDriver::new().with_spawner(Arc::clone(&spawner) as Arc<dyn ProcessSpawner>);
//! // start(): spawner.spawn(&mut command, &spec.labels)
//! // version_of(): spawner.spawn(&mut command, &SessionLabels::default())
//! ```
//!
//! [`ClaudeDriver::new`] keeps [`DirectSpawner`](simmr_driver::DirectSpawner) behaviour for
//! tests and tools.

#![warn(missing_docs)]

pub mod driver;
pub mod env;
pub mod launch;
pub mod parse;
pub mod version;
pub mod wire;

pub use driver::ClaudeDriver;
pub use env::{NESTING_VARS, SESSION_STATE_EVENTS_VAR, child_env};
pub use parse::StreamParser;
pub use version::{FLOOR, HIGHEST_TESTED, POLICY, parse_version_output};
