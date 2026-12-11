//! The `claude` command line for a session.
//!
//! Every session runs
//!
//! ```text
//! claude -p --input-format stream-json --output-format stream-json --verbose
//!        --include-partial-messages --permission-prompt-tool stdio --replay-user-messages
//!        [--model <model>] --permission-mode <default|acceptEdits|plan|bypassPermissions>
//!        [--effort <level>] [--thinking-display summarized]
//!        --append-system-prompt <prompt> [--mcp-config <json>]
//!        --session-id <id> | --resume <id> | --resume <id> --fork-session
//!        [--allow-dangerously-skip-permissions] [--add-dir <dir> ...]
//! ```
//!
//! `--allow-dangerously-skip-permissions` is passed only when (re)starting into Full
//! access. `--bare`, `--setting-sources` and `--strict-mcp-config` are never passed: the
//! user's own settings and sign-in belong in the session.

use std::ffi::OsString;

use simmr_driver::{DriverError, DriverResult, SessionSpec};

/// The arguments after the binary for `spec`.
///
/// # Errors
///
/// [`DriverError::NotImplemented`] until the driver is written.
pub fn args(spec: &SessionSpec) -> DriverResult<Vec<OsString>> {
    let _ = spec;
    Err(DriverError::NotImplemented {
        what: "the Claude Code command line",
    })
}
