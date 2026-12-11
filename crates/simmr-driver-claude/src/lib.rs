//! The Claude Code driver.
//!
//! Claude Code runs as `claude -p` with stream-json on stdin and stdout: one JSON object
//! per line in each direction, plus control requests both ways for permissions,
//! interrupts and settings. This crate translates that protocol into the normalised model
//! of [`simmr_driver`].
//!
//! What is fixed so far:
//!
//! - [`version`]: the oldest supported and newest tested CLI versions, and reading the
//!   version from `claude --version`.
//! - [`env`](mod@env): the child environment, which is the user's own minus the variables
//!   a parent Claude Code session sets for its children.
//! - [`parse`]: the contract of the stream parser, as documented rules and golden files of
//!   recorded sessions (`tests/fixtures/`, `tests/golden/`). The parser itself returns
//!   [`DriverError::NotImplemented`](simmr_driver::DriverError::NotImplemented) for now.
//! - [`launch`], [`wire`] and [`driver`]: the command line, the lines Simmr writes, and the
//!   [`Driver`](simmr_driver::Driver) itself, with the same placeholder errors.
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
