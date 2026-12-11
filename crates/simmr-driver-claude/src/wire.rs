//! The lines Simmr writes to Claude Code's stdin.
//!
//! One invalid line on stdin ends the Claude Code process, so the driver writes only
//! lines it serialised itself from these functions; user text never becomes a raw line.
//!
//! - Input: a `user` line whose `content` is an array of blocks in part order, with
//!   `uuid` set to the [`InputId`](simmr_driver::InputId).
//! - Allow: `{"behavior": "allow", "updatedInput": <input as received>}`. Never
//!   `updatedPermissions`: rules stay Simmr's own.
//! - Deny: `{"behavior": "deny", "message": <non-empty>}`, with
//!   [`DEFAULT_DENY_MESSAGE`](simmr_driver::DEFAULT_DENY_MESSAGE) when none was given.
//! - Answers to a question: allow, with the original input plus `answers` mapping each
//!   question's text to the chosen label (labels of a multi-select question joined with
//!   `, `).
//! - Plan: allow to approve, then `set_permission_mode` with the reply's `then_mode`, if
//!   any, before the agent asks its next request (it leaves plan mode for `default` on
//!   its own); deny with the user's note to reject.
//! - An unknown request from the CLI gets an error `control_response`, so it never waits.

use simmr_driver::{AgentReply, DriverError, DriverResult, TurnInput};

/// The `user` line for `input`.
///
/// # Errors
///
/// [`DriverError::NotImplemented`] until the driver is written.
pub fn user_line(input: &TurnInput) -> DriverResult<serde_json::Value> {
    let _ = input;
    Err(not_implemented())
}

/// The `control_response` line answering the CLI's request `request_id`, whose tool input
/// was `input`, with `reply`.
///
/// # Errors
///
/// [`DriverError::NotImplemented`] until the driver is written.
pub fn reply_line(
    request_id: &str,
    input: &serde_json::Value,
    reply: &AgentReply,
) -> DriverResult<serde_json::Value> {
    let _ = (request_id, input, reply);
    Err(not_implemented())
}

const fn not_implemented() -> DriverError {
    DriverError::NotImplemented {
        what: "the Claude Code input lines",
    }
}
