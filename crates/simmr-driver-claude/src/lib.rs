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
