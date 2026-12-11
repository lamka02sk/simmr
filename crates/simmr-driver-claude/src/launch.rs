//! The `claude` command line for a session.
//!
//! Every session runs
//!
//! ```text
//! claude -p --input-format stream-json --output-format stream-json --verbose
//!        --include-partial-messages --permission-prompt-tool stdio --replay-user-messages
//!        [--model <model>] --permission-mode <default|acceptEdits|plan|bypassPermissions>
//!        [--effort <level>] [--thinking-display summarized]
//!        --append-system-prompt <prompt> [--mcp-config <file>]
//!        --session-id <id> | --resume <id> | --resume <id> --fork-session
//!        [--allow-dangerously-skip-permissions] [--add-dir <dir> ...]
//! ```
//!
//! `--allow-dangerously-skip-permissions` is passed only when (re)starting into Full
//! access. `--bare`, `--setting-sources` and `--strict-mcp-config` are never passed: the
//! user's own settings and sign-in belong in the session.
//!
//! The MCP servers go in a file, never inline: their environment can hold a token scoped to
//! the session, and every user of the host can read a process's arguments in
//! `/proc/<pid>/cmdline`. The driver writes [`mcp_config`] to a file it creates with mode
//! 0600 in the user's runtime directory, passes its path, and removes it when the session
//! ends.

use std::ffi::OsString;
use std::path::Path;

use simmr_driver::{DriverError, DriverResult, SessionSpec};

/// The arguments after the binary for `spec`. `mcp_config` is the path of the 0600 file
/// holding [`mcp_config`]'s output, when the session has MCP servers.
///
/// # Errors
///
/// [`DriverError::NotImplemented`] until the driver is written.
pub fn args(spec: &SessionSpec, mcp_config: Option<&Path>) -> DriverResult<Vec<OsString>> {
    let _ = (spec, mcp_config);
    Err(not_implemented())
}

/// The content of the MCP configuration file for `spec`, `{"mcpServers": {...}}`, or
/// `None` when the session has no MCP servers. Holds the servers' environments, so it is
/// written only to a file with mode 0600 and never logged.
///
/// # Errors
///
/// [`DriverError::NotImplemented`] until the driver is written.
pub fn mcp_config(spec: &SessionSpec) -> DriverResult<Option<serde_json::Value>> {
    let _ = spec;
    Err(not_implemented())
}

const fn not_implemented() -> DriverError {
    DriverError::NotImplemented {
        what: "the Claude Code command line",
    }
}
