//! Translates Claude Code's stream-json output into [`DriverEvent`]s.
//!
//! [`StreamParser`] sees both directions of one process: the lines Simmr wrote
//! ([`StreamParser::sent`]), so it knows the inputs, its own control requests and its
//! answers, and the lines Claude Code wrote ([`StreamParser::received`]). The driver also
//! tells it when it signals the process ([`StreamParser::signalled`]). When stdout ends,
//! [`StreamParser::exited`] closes what is still open.
//!
//! The contract is the golden files in `tests/golden/`: for each recorded session in
//! `tests/fixtures/`, the exact events the parser must emit. The rules below are how those
//! files were made; where a rule and a golden file disagree, the golden file wins.
//!
//! # Turns and inputs
//!
//! - A `user` line Simmr sends is an input; its `uuid` is the [`InputId`](simmr_driver::InputId).
//! - A turn starts at the first `system/init`, or `system/status` with `status:
//!   "compacting"`, after inputs were sent while no turn ran: `TurnStarted` lists those
//!   inputs in send order.
//! - An input sent during a turn joins it when Claude Code confirms it: an `isReplay`
//!   echo of its `uuid`, or its `uuid` in `system/status.user_message_uuids`. Then
//!   `InputFolded`, and the input is listed in that turn's `TurnEnded`. An input never
//!   confirmed during the turn starts the next one.
//! - `result` ends the turn. Its `inputs` are the turn's, folded ones included.
//!
//! # Session and settings
//!
//! - The first `system/init` emits `NativeSessionAssigned` when its `session_id` differs
//!   from the id given to [`StreamParser::new`] (none for forks), before `TurnStarted`.
//! - The parser tracks model, effort and mode. `ConfigChanged` carries only the fields
//!   whose value changed, and comes after `TurnStarted` when both come from one line.
//!   Sources: `system/init` (`model`, `permissionMode`); `system/status` with a
//!   `permissionMode`; success responses to Simmr's `set_model` (`model`),
//!   `set_permission_mode` (`mode`) and `get_settings` (`applied.model`,
//!   `applied.effort`).
//! - Modes: `default` and `manual` are `AskFirst`, `acceptEdits` `AcceptEdits`, `plan`
//!   `PlanOnly`, `bypassPermissions` `FullAccess`. Other modes (`dontAsk`, `auto`) are
//!   not reported. Efforts: `low`, `medium`, `high`, `xhigh`, `max`.
//! - The model is reported as the agent sends it, even when it does not exist: with an
//!   invalid model, `system/init` names it, so `ConfigChanged` reports it as in effect
//!   before the turn fails with `InvalidModel` (`error_invalid_model`).
//!
//! # Content
//!
//! - Text and thinking blocks are keyed `Block { message: api_message_id, index }`. The
//!   index is the stream's content block index, or without partial messages the
//!   block's position among the `assistant` lines of its message.
//! - `TextDelta`, `ThinkingDelta` and `ItemCompleted` carry `parent`, the line's
//!   `parent_tool_use_id` as `Tool(id)`, which is set for a subagent's output. For
//!   `system/thinking_tokens`, which has none, it is the parent of the open thinking
//!   block.
//! - `text_delta` → `TextDelta`. A `thinking_delta` with text → `ThinkingDelta` with that
//!   text and no estimate; `system/thinking_tokens` → `ThinkingDelta` for the open
//!   thinking block with no text and `estimated_tokens` (the running total). Empty
//!   `thinking_delta`s and `signature_delta`s emit nothing.
//! - Each `assistant` line holds one block. Text → `ItemCompleted` `Text`; thinking →
//!   `ItemCompleted` `Thinking`, with `None` for empty text; `tool_use` →
//!   `ToolCallStarted` if not yet started, then `ToolCallInput`.
//! - An `assistant` line with `error` emits only `Error`: `authentication_failed` →
//!   `NotSignedIn`, `billing_error` → `Billing`, `rate_limit` → `RateLimited`,
//!   `overloaded` → `Overloaded`, `model_not_found` → `InvalidModel` with the model in
//!   effect, `invalid_request` → `InvalidRequest` and `server_error` → `Server` with the
//!   line's text, `max_output_tokens` → `MaxOutputTokens`, others → `Other`, not
//!   retryable.
//!
//! # Tool calls
//!
//! - `content_block_start` of a `tool_use` → `ToolCallStarted`, keyed `Tool(id)`, with
//!   `parent` from `parent_tool_use_id`.
//! - Kinds: `Read`; `Edit`, `MultiEdit`, `NotebookEdit` → `Edit`; `Write`; `Bash` →
//!   `Run`; `Glob`, `Grep` → `Search`; `WebFetch`, `WebSearch` → `Fetch`; `Task`,
//!   `Agent` → `Subagent`; `AskUserQuestion` → `Ask`; `ExitPlanMode` → `Plan`;
//!   `mcp__<server>__<tool>` → `Mcp` (and `mcp_server`); anything else `Other(name)`.
//! - Subject: the input's `command` (Bash), `file_path` (Read, Write, Edit, MultiEdit),
//!   `notebook_path`, `pattern` (Glob, Grep), `url` (WebFetch) or `query` (WebSearch,
//!   ToolSearch); for MCP tools the input as compact JSON with sorted keys; otherwise
//!   none. Title: the input's non-empty `description`, else the subject, else the name.
//! - `user` lines with `tool_result` blocks → `ToolCallFinished`, one per block. Output
//!   text is the block's string content, or its text blocks joined with `\n`;
//!   `structured` is the line's `tool_use_result`. Outcome, first match:
//!   `tool_result_meta[].call_ended` `stopped_during_run` / `stopped_before_run`; then,
//!   where `call_ended` is missing (2.1.337) and `non_execution_kind` is
//!   `user-rejected`, `StoppedBeforeRun` if the call's request was withdrawn; then for
//!   `is_error` results `Denied` if `permission_decision.decision` is `reject` or Simmr
//!   denied the request, `StoppedDuringRun` if Simmr had sent an interrupt or a signal in
//!   this turn (a Bash call killed by `SIGTERM` reports `Exit code 137`), else `Error`;
//!   else `Ok`.
//! - `tool_progress` → `ToolCallProgress` for `parent_tool_use_id` (the line's own
//!   `tool_use_id` is a heartbeat id), `elapsed_ms` from `elapsed_time_seconds`.
//! - `system/permission_denied` → `PermissionAutoDenied` with `tool_name` and `message`.
//!
//! # Requests
//!
//! - `control_request` `can_use_tool` → `QuestionAsked` for `AskUserQuestion` (questions
//!   from `input.questions`), `PlanReady` for `ExitPlanMode` (`input.plan`), otherwise
//!   `PermissionRequested` with the subject above (compact JSON of the input when there
//!   is none), `reason` from `description` or `decision_reason`, and `blocked_path`.
//! - Simmr's `control_response` closes the request. `control_cancel_request` for an open
//!   request → `RequestCancelled`. Other requests from the CLI are answered by the driver
//!   and emit nothing.
//!
//! # Numbers and turn end
//!
//! - `rate_limit_event` → `LimitsObserved` `Windows`, one per `unifiedWindows` entry
//!   (`five_hour` → `Session`, `seven_day` → `Week`, others `Other`), with utilisation
//!   times 100, `resetsAt` in milliseconds and the status.
//! - `system/status` `compacting` → `Compacting`; `system/compact_boundary` → `Compacted`
//!   from `compact_metadata`.
//! - At `result`, in this order:
//!   1. `ContextUpdated`, if the turn saw usage: input + cache read + cache creation of
//!      the turn's last `message_start` (or `assistant`) usage, with the window of that
//!      message's model from `modelUsage[model].contextWindow`. Only when it differs
//!      from the last one emitted.
//!   2. `Error` `Other` with the result text, when the turn failed without an `Error`
//!      already.
//!   3. `TurnEnded`: usage from `usage` (reasoning 0: Claude Code counts it in output);
//!      cost from `model_usage_since_last_result`, the sum of `costUSD` rounded to whole
//!      micro-dollars, at `ListPrice` when every entry's `costBasis` is `list`;
//!      `duration_ms`. Reason: `Completed` when `is_error` is false, `Compaction` if
//!      also `num_turns` is 0 and the turn compacted; `Interrupted(User)` when
//!      `terminal_reason` starts with `aborted_` and Simmr sent an interrupt in the turn,
//!      `Interrupted(Agent)` without one; `MaxTurns` for `error_max_turns`; otherwise
//!      `Failed`.
//! - [`StreamParser::exited`] with a turn open: `RequestCancelled` for open requests,
//!   `ToolCallFinished` with empty output for started calls without a result
//!   (`StoppedBeforeRun` if their request was withdrawn, else `StoppedDuringRun`),
//!   `Error(ProcessExited)` with the stderr tail, and `TurnEnded` `Failed` with zero
//!   usage and `TurnCost::Lost`. Then, always, `SessionEnded`.
//!
//! # Ignored
//!
//! The `initialize` response (read by the driver at start), responses to other control
//! requests, `system/status` `requesting` (except its `user_message_uuids`),
//! `system/session_state_changed`, `command_lifecycle`, `system/task_*`,
//! `message_delta`, `message_stop`, `input_json_delta`, synthetic `user` lines
//! (interrupted markers, continuation nudges, compaction summaries, local command
//! output), and every unknown type and field. Credential-adjacent fields such as
//! `credential_expires_at` and account details are dropped and never logged.

use simmr_driver::{DriverError, DriverEvent, DriverResult, ExitInfo, NativeSessionId};

/// Turns one Claude Code process's stream into [`DriverEvent`]s, following the rules of
/// the [module documentation](self).
#[derive(Debug)]
pub struct StreamParser {
    /// The session id Simmr already knows: the one it chose for a new session, or the one
    /// it resumes. `None` for a fork.
    expected: Option<NativeSessionId>,
}

impl StreamParser {
    /// A parser for a process expected to report `expected` as its session id.
    #[must_use]
    pub const fn new(expected: Option<NativeSessionId>) -> Self {
        Self { expected }
    }

    /// The session id the parser expects.
    #[must_use]
    pub const fn expected(&self) -> Option<&NativeSessionId> {
        self.expected.as_ref()
    }

    /// Records a line Simmr wrote to the agent's stdin.
    ///
    /// # Errors
    ///
    /// [`DriverError::NotImplemented`] until the parser is written.
    pub fn sent(&mut self, line: &serde_json::Value) -> DriverResult<()> {
        let _ = line;
        Err(not_implemented())
    }

    /// Parses one line the agent wrote to stdout, returning the events it means.
    ///
    /// # Errors
    ///
    /// [`DriverError::NotImplemented`] until the parser is written.
    pub fn received(&mut self, line: &str) -> DriverResult<Vec<DriverEvent>> {
        let _ = line;
        Err(not_implemented())
    }

    /// Records that the driver sent the process a signal, such as `SIGTERM` while
    /// stopping it. Tool results that fail after it count as stopped, not failed.
    ///
    /// # Errors
    ///
    /// [`DriverError::NotImplemented`] until the parser is written.
    pub fn signalled(&mut self, signal: i32) -> DriverResult<()> {
        let _ = signal;
        Err(not_implemented())
    }

    /// Closes the stream when the process has ended: `exit` is how it ended and
    /// `stderr_tail` the end of what it wrote to stderr.
    ///
    /// # Errors
    ///
    /// [`DriverError::NotImplemented`] until the parser is written.
    pub fn exited(&mut self, exit: ExitInfo, stderr_tail: &str) -> DriverResult<Vec<DriverEvent>> {
        let _ = (exit, stderr_tail);
        Err(not_implemented())
    }
}

const fn not_implemented() -> DriverError {
    DriverError::NotImplemented {
        what: "the Claude Code stream parser",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_placeholder_reports_a_typed_error() {
        let mut parser = StreamParser::new(Some(NativeSessionId::new("s")));
        assert_eq!(parser.expected(), Some(&NativeSessionId::new("s")));
        assert!(matches!(
            parser.received("{}"),
            Err(DriverError::NotImplemented { .. })
        ));
        assert!(matches!(
            parser.sent(&serde_json::json!({})),
            Err(DriverError::NotImplemented { .. })
        ));
        assert!(matches!(
            parser.signalled(15),
            Err(DriverError::NotImplemented { .. })
        ));
        assert!(matches!(
            parser.exited(ExitInfo::default(), ""),
            Err(DriverError::NotImplemented { .. })
        ));
    }
}
