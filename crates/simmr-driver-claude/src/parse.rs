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
//!   inputs in send order. An interrupt Simmr sent after those inputs but before the turn
//!   started counts as sent in that turn.
//! - [`StreamParser::busy`] is true while a turn runs or inputs wait for one;
//!   [`StreamParser::turns_ended`] counts the turns that have ended.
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
//!   else `Ok`. A result for a call that never started, or a second result for a call,
//!   emits nothing.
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
//! - Of Simmr's own control requests, only `set_model`, `set_permission_mode` and
//!   `get_settings` are remembered until their answer, which the driver forgets when it
//!   stops waiting ([`StreamParser::forget_request`]) and the exit drops.
//!
//! # Numbers and turn end
//!
//! - `rate_limit_event` → `LimitsObserved` `Windows`, one per `unifiedWindows` entry
//!   (`five_hour` → `Session`, `seven_day` → `Week`, others `Other`), with utilisation
//!   times 100, `resetsAt` in milliseconds and the status.
//! - `system/status` `compacting` → `Compacting`; `system/compact_boundary` → `Compacted`
//!   from `compact_metadata`.
//! - At `result`, in this order:
//!   1. What the turn left open: `RequestCancelled` for requests still open, then
//!      `ToolCallFinished` with empty output for started calls without a result,
//!      `StoppedBeforeRun` if their request was withdrawn, `StoppedDuringRun` if Simmr
//!      interrupted or signalled the turn, else `Error` (their result was lost, for
//!      example in a line too long to read).
//!   2. `ContextUpdated`, if the turn saw usage: input + cache read + cache creation of
//!      the turn's last `message_start` (or `assistant`) usage, with the window of that
//!      message's model from `modelUsage[model].contextWindow`. Only when it differs
//!      from the last one emitted.
//!   3. `Error` `Other` with the result text, when the turn failed without an `Error`
//!      already.
//!   4. `TurnEnded`: usage from `usage` (reasoning 0: Claude Code counts it in output);
//!      cost from `model_usage_since_last_result`, the sum of `costUSD` rounded to whole
//!      micro-dollars, at `ListPrice` when every entry's `costBasis` is `list`, and
//!      `TurnCost::None` when the field is missing;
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

use std::collections::{HashMap, VecDeque};
use std::path::PathBuf;

use serde_json::Value;
use simmr_driver::{
    AgentError, AgentRequestId, BlockBody, CompactTrigger, CostBasis, DriverError, DriverEvent,
    DriverResult, ExitInfo, InputId, InterruptCause, ItemKey, LimitStatus, LimitWindow,
    LimitsReading, NativeSessionId, ToolResult, TurnCost, TurnEnd, WindowKind,
};
use simmr_proto::{
    ContextUse, Effort, ModelId, PermissionMode, Question, QuestionOption, Timestamp, ToolKind,
    ToolOutcome, Usage, UsdMicros,
};

/// Turns one Claude Code process's stream into [`DriverEvent`]s, following the rules of
/// the [module documentation](self).
#[derive(Debug)]
pub struct StreamParser {
    /// The session id Simmr already knows: the one it chose for a new session, or the one
    /// it resumes. `None` for a fork.
    expected: Option<NativeSessionId>,
    /// Whether the first `system/init` has been handled.
    first_init: bool,
    /// The model, effort and permission mode last reported in effect.
    model: Option<ModelId>,
    effort: Option<Effort>,
    mode: Option<PermissionMode>,
    /// Inputs sent while no turn ran, waiting for the next turn to start.
    pending: Vec<InputId>,
    /// Inputs sent while a turn ran, not yet confirmed as folded into it.
    unconfirmed: Vec<InputId>,
    /// The turn in progress.
    turn: Option<Turn>,
    /// Tool calls by the agent's id.
    tools: HashMap<String, ToolState>,
    /// Tool ids in the order they were first seen, for deterministic output.
    tool_order: Vec<String>,
    /// Requests from the CLI waiting on Simmr, in the order they arrived.
    open_requests: Vec<OpenRequest>,
    /// Control requests Simmr sent, by request id, awaiting the CLI's response.
    our_requests: HashMap<String, OurRequest>,
    /// Content block indexes per message id, from the stream events.
    blocks: HashMap<String, BlockIndexes>,
    /// The thinking block that is open, and its parent, for `system/thinking_tokens`.
    open_thinking: Option<(ItemKey, Option<ItemKey>)>,
    /// The last context reading emitted, to not repeat it.
    last_context: Option<ContextUse>,
    /// Whether the process has ended.
    ended: bool,
    /// How many turns have ended, so a waiter can tell one turn's end from the next.
    turns_ended: u64,
    /// Simmr sent an interrupt after inputs that no turn had started for yet: the turn
    /// they start counts as interrupted by the user.
    interrupt_queued: bool,
}

/// The state of one turn.
#[derive(Debug, Default)]
struct Turn {
    /// Every input the turn answers: the ones that started it, then folded ones.
    inputs: Vec<InputId>,
    /// Simmr sent an interrupt during the turn.
    interrupt_sent: bool,
    /// Simmr signalled the process during the turn.
    signal_sent: bool,
    /// The context was compacted during the turn.
    compacted: bool,
    /// An `Error` was already emitted for the turn.
    error_reported: bool,
    /// The last usage seen in the turn, from `message_start` or an `assistant` line.
    last_usage: Option<LastUsage>,
}

/// Token counts of one message, with the model that produced it.
#[derive(Debug)]
struct LastUsage {
    input: u64,
    cache_read: u64,
    cache_write: u64,
    model: Option<ModelId>,
}

/// What the parser remembers about one tool call.
#[derive(Debug, Default)]
struct ToolState {
    /// `ToolCallStarted` was emitted.
    started: bool,
    /// The request for it was withdrawn by the CLI.
    withdrawn: bool,
    /// Simmr denied its request.
    denied: bool,
    /// A tool result was seen.
    finished: bool,
}

/// What an open request asks for, which decides the replies that fit it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RequestKind {
    /// A tool call to allow or deny.
    Permission,
    /// Questions to answer.
    Question,
    /// A plan to approve or reject.
    Plan,
}

/// A request from the CLI an answer is still expected for.
#[derive(Debug)]
struct OpenRequest {
    id: AgentRequestId,
    tool_use_id: String,
    /// The input the agent proposed, which an allow echoes back.
    input: Value,
    /// What it asks for.
    kind: RequestKind,
}

/// A control request Simmr sent.
#[derive(Debug)]
struct OurRequest {
    subtype: String,
}

/// Block indexes of one message: the stream's indexes in arrival order and how many
/// assistant lines were already seen.
#[derive(Debug, Default)]
struct BlockIndexes {
    indexes: VecDeque<u32>,
    seen: u32,
}

impl StreamParser {
    /// A parser for a process expected to report `expected` as its session id.
    #[must_use]
    pub fn new(expected: Option<NativeSessionId>) -> Self {
        Self {
            expected,
            first_init: false,
            model: None,
            effort: None,
            mode: None,
            pending: Vec::new(),
            unconfirmed: Vec::new(),
            turn: None,
            tools: HashMap::new(),
            tool_order: Vec::new(),
            open_requests: Vec::new(),
            our_requests: HashMap::new(),
            blocks: HashMap::new(),
            open_thinking: None,
            last_context: None,
            ended: false,
            turns_ended: 0,
            interrupt_queued: false,
        }
    }

    /// How many turns have ended so far. It only grows, so a waiter that read it when it
    /// interrupted knows the turn ended once it is larger, even if another turn has
    /// started since.
    #[must_use]
    pub const fn turns_ended(&self) -> u64 {
        self.turns_ended
    }

    /// Forgets a control request Simmr sent that will get no answer any more, such as
    /// one the driver stopped waiting for.
    pub fn forget_request(&mut self, request_id: &str) {
        self.our_requests.remove(request_id);
    }

    /// The session id the parser expects.
    #[must_use]
    pub const fn expected(&self) -> Option<&NativeSessionId> {
        self.expected.as_ref()
    }

    /// The input the agent proposed for an open request, which an allow echoes back.
    #[must_use]
    pub fn open_request_input(&self, req: &AgentRequestId) -> Option<&Value> {
        self.open_requests
            .iter()
            .find(|open| &open.id == req)
            .map(|open| &open.input)
    }

    /// What an open request asks for, which decides the replies that fit it.
    #[must_use]
    pub(crate) fn open_request_kind(&self, req: &AgentRequestId) -> Option<RequestKind> {
        self.open_requests
            .iter()
            .find(|open| &open.id == req)
            .map(|open| open.kind)
    }

    /// Whether a turn is in progress, counting inputs sent before the agent's
    /// `system/init` has started it.
    #[must_use]
    pub fn busy(&self) -> bool {
        self.turn.is_some() || !self.pending.is_empty()
    }

    /// How many of Simmr's control requests still wait for an answer the parser reads.
    #[cfg(test)]
    pub(crate) fn awaited_answers(&self) -> usize {
        self.our_requests.len()
    }

    /// Records a line Simmr wrote to the agent's stdin.
    pub fn sent(&mut self, line: &Value) {
        match line.get("type").and_then(Value::as_str) {
            Some("user") => {
                let Some(id) = line.get("uuid").and_then(Value::as_str).and_then(input_id) else {
                    return;
                };
                if self.turn.is_some() {
                    self.unconfirmed.push(id);
                } else {
                    self.pending.push(id);
                }
            }
            Some("control_request") => {
                let Some(request_id) = line.get("request_id").and_then(Value::as_str) else {
                    return;
                };
                let Some(request) = line.get("request") else {
                    return;
                };
                let subtype = request
                    .get("subtype")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_owned();
                if subtype == "interrupt" {
                    if let Some(turn) = &mut self.turn {
                        turn.interrupt_sent = true;
                    } else if !self.pending.is_empty() {
                        self.interrupt_queued = true;
                    }
                }
                // Only answers that change what the parser reports are kept for; any
                // other answer is dropped when it arrives.
                if ANSWERS_READ.contains(&subtype.as_str()) {
                    self.our_requests
                        .insert(request_id.to_owned(), OurRequest { subtype });
                }
            }
            Some("control_response") => {
                let Some(response) = line.get("response") else {
                    return;
                };
                let Some(request_id) = response.get("request_id").and_then(Value::as_str) else {
                    return;
                };
                let Some(position) = self
                    .open_requests
                    .iter()
                    .position(|open| open.id.as_str() == request_id)
                else {
                    return;
                };
                let open = self.open_requests.remove(position);
                let success = response.get("subtype").and_then(Value::as_str) == Some("success");
                let behavior = response
                    .get("response")
                    .and_then(|payload| payload.get("behavior"))
                    .and_then(Value::as_str);
                if (!success || behavior == Some("deny"))
                    && let Some(tool) = self.tools.get_mut(&open.tool_use_id)
                {
                    tool.denied = true;
                }
            }
            _ => {}
        }
    }

    /// Parses one line the agent wrote to stdout, returning the events it means.
    ///
    /// # Errors
    ///
    /// [`DriverError::Protocol`] when the line is not JSON. Unknown message types and
    /// fields are not an error: they are skipped.
    pub fn received(&mut self, line: &str) -> DriverResult<Vec<DriverEvent>> {
        let value: Value = serde_json::from_str(line.trim()).map_err(|err| {
            DriverError::Protocol(format!("unreadable line from the agent: {err}"))
        })?;
        Ok(self.received_value(&value))
    }

    /// Parses one already-decoded line the agent wrote to stdout, returning the events it
    /// means. Unknown message types and fields are skipped.
    pub fn received_value(&mut self, value: &Value) -> Vec<DriverEvent> {
        let mut out = Vec::new();
        match value.get("type").and_then(Value::as_str) {
            Some("system") => self.system(value, &mut out),
            Some("assistant") => self.assistant(value, &mut out),
            Some("user") => self.user(value, &mut out),
            Some("stream_event") => self.stream_event(value, &mut out),
            Some("result") => self.result(value, &mut out),
            Some("rate_limit_event") => self.rate_limit(value, &mut out),
            Some("control_response") => self.control_response(value, &mut out),
            Some("control_request") => self.control_request(value, &mut out),
            Some("control_cancel_request") => self.cancel_request(value, &mut out),
            Some("tool_progress") => self.tool_progress(value, &mut out),
            _ => {}
        }
        out
    }

    /// Records that the driver sent the process a signal, such as `SIGTERM` while
    /// stopping it. Tool results that fail after it count as stopped, not failed.
    pub fn signalled(&mut self, signal: i32) {
        let _ = signal;
        if let Some(turn) = &mut self.turn {
            turn.signal_sent = true;
        }
    }

    /// Closes the stream when the process has ended: `exit` is how it ended and
    /// `stderr_tail` the end of what it wrote to stderr.
    pub fn exited(&mut self, exit: ExitInfo, stderr_tail: &str) -> Vec<DriverEvent> {
        let mut out = Vec::new();
        if let Some(turn) = self.turn.take() {
            self.close_open(true, &mut out);
            out.push(DriverEvent::Error(AgentError::ProcessExited {
                exit,
                stderr_tail: stderr_tail.to_owned(),
            }));
            out.push(DriverEvent::TurnEnded {
                inputs: turn.inputs,
                reason: TurnEnd::Failed,
                usage: Usage::default(),
                cost: TurnCost::Lost,
                duration_ms: 0,
            });
            self.turns_ended = self.turns_ended.saturating_add(1);
            self.pending = std::mem::take(&mut self.unconfirmed);
        }
        self.our_requests.clear();
        out.push(DriverEvent::SessionEnded { exit });
        self.ended = true;
        out
    }

    /// Closes what a turn that is ending left open: `RequestCancelled` for requests still
    /// open, then `ToolCallFinished` with empty output for started calls whose result
    /// never arrived. Such a call is `StoppedBeforeRun` if its request was withdrawn,
    /// `StoppedDuringRun` if `stopped` (the process ended, or Simmr interrupted or
    /// signalled it), else `Error`: its result was lost, for example in a line the driver
    /// had to skip.
    fn close_open(&mut self, stopped: bool, out: &mut Vec<DriverEvent>) {
        for request in std::mem::take(&mut self.open_requests) {
            if let Some(tool) = self.tools.get_mut(&request.tool_use_id) {
                tool.withdrawn = true;
            }
            out.push(DriverEvent::RequestCancelled { req: request.id });
        }
        for tool_id in &self.tool_order {
            let Some(tool) = self.tools.get_mut(tool_id) else {
                continue;
            };
            if !tool.started || tool.finished {
                continue;
            }
            tool.finished = true;
            let outcome = if tool.withdrawn {
                ToolOutcome::StoppedBeforeRun
            } else if stopped {
                ToolOutcome::StoppedDuringRun
            } else {
                ToolOutcome::Error
            };
            out.push(DriverEvent::ToolCallFinished {
                item: ItemKey::Tool(tool_id.clone()),
                outcome,
                output: ToolResult {
                    text: String::new(),
                    structured: None,
                },
            });
        }
    }

    /// Starts a turn from the inputs waiting for one, if any.
    fn start_turn(&mut self, out: &mut Vec<DriverEvent>) {
        if self.turn.is_some() || self.pending.is_empty() {
            return;
        }
        let inputs = std::mem::take(&mut self.pending);
        self.turn = Some(Turn {
            inputs: inputs.clone(),
            interrupt_sent: std::mem::take(&mut self.interrupt_queued),
            ..Turn::default()
        });
        out.push(DriverEvent::TurnStarted { inputs });
    }

    /// Marks an input sent during a turn as folded into it.
    fn confirm_fold(&mut self, id: InputId, out: &mut Vec<DriverEvent>) {
        if self.turn.is_none() {
            return;
        }
        let Some(position) = self
            .unconfirmed
            .iter()
            .position(|candidate| *candidate == id)
        else {
            return;
        };
        self.unconfirmed.remove(position);
        if let Some(turn) = &mut self.turn {
            turn.inputs.push(id);
        }
        out.push(DriverEvent::InputFolded { input: id });
    }

    /// Reports a settings change for the fields that changed.
    fn config(
        &mut self,
        model: Option<&str>,
        effort: Option<&str>,
        mode: Option<&str>,
        out: &mut Vec<DriverEvent>,
    ) {
        let mut changed_model = None;
        if let Some(model) = model {
            let model = ModelId(model.to_owned());
            if self.model.as_ref() != Some(&model) {
                self.model = Some(model.clone());
                changed_model = Some(model);
            }
        }
        let mut changed_effort = None;
        if let Some(effort) = effort.and_then(effort_of)
            && self.effort != Some(effort)
        {
            self.effort = Some(effort);
            changed_effort = Some(effort);
        }
        let mut changed_mode = None;
        if let Some(mode) = mode.and_then(mode_of)
            && self.mode != Some(mode)
        {
            self.mode = Some(mode);
            changed_mode = Some(mode);
        }
        if changed_model.is_some() || changed_effort.is_some() || changed_mode.is_some() {
            out.push(DriverEvent::ConfigChanged {
                model: changed_model,
                effort: changed_effort,
                mode: changed_mode,
            });
        }
    }

    /// The index of the next assistant block of message `id`.
    fn block_index(&mut self, id: &str) -> u32 {
        let entry = self.blocks.entry(id.to_owned()).or_default();
        let index = entry.indexes.pop_front().unwrap_or(entry.seen);
        entry.seen = entry.seen.saturating_add(1);
        index
    }

    /// Notes the usage of a message, for the context reading at the end of the turn.
    fn note_usage(&mut self, message: &Value) {
        let Some(turn) = &mut self.turn else {
            return;
        };
        let Some(usage) = message.get("usage") else {
            return;
        };
        turn.last_usage = Some(LastUsage {
            input: number(usage, "input_tokens"),
            cache_read: number(usage, "cache_read_input_tokens"),
            cache_write: number(usage, "cache_creation_input_tokens"),
            model: message
                .get("model")
                .and_then(Value::as_str)
                .map(|model| ModelId(model.to_owned())),
        });
    }

    /// Emits `ToolCallStarted` for a call if it was not reported yet.
    fn ensure_started(
        &mut self,
        tool_id: &str,
        name: &str,
        parent: Option<ItemKey>,
        out: &mut Vec<DriverEvent>,
    ) {
        {
            let state = self.tools.entry(tool_id.to_owned()).or_default();
            if state.started {
                return;
            }
            state.started = true;
        }
        self.tool_order.push(tool_id.to_owned());
        let tool = tool_kind(name);
        let mcp_server = match &tool {
            ToolKind::Mcp { server, .. } => Some(server.clone()),
            _ => None,
        };
        out.push(DriverEvent::ToolCallStarted {
            item: ItemKey::Tool(tool_id.to_owned()),
            tool,
            name: name.to_owned(),
            mcp_server,
            parent,
        });
    }

    fn system(&mut self, line: &Value, out: &mut Vec<DriverEvent>) {
        match line.get("subtype").and_then(Value::as_str) {
            Some("init") => {
                if !self.first_init {
                    self.first_init = true;
                    if let Some(id) = line.get("session_id").and_then(Value::as_str) {
                        let native = NativeSessionId::new(id);
                        if self.expected.as_ref() != Some(&native) {
                            out.push(DriverEvent::NativeSessionAssigned { native });
                        }
                    }
                }
                if self.turn.is_none() {
                    self.start_turn(out);
                }
                self.config(
                    line.get("model").and_then(Value::as_str),
                    None,
                    line.get("permissionMode").and_then(Value::as_str),
                    out,
                );
            }
            Some("status") => {
                if line.get("status").and_then(Value::as_str) == Some("compacting") {
                    if self.turn.is_none() {
                        self.start_turn(out);
                    }
                    out.push(DriverEvent::Compacting);
                }
                if let Some(mode) = line.get("permissionMode").and_then(Value::as_str) {
                    self.config(None, None, Some(mode), out);
                }
                if let Some(uuids) = line.get("user_message_uuids").and_then(Value::as_array) {
                    for id in uuids.iter().filter_map(Value::as_str).filter_map(input_id) {
                        self.confirm_fold(id, out);
                    }
                }
            }
            Some("thinking_tokens") => {
                if self.turn.is_none() {
                    return;
                }
                let Some((item, parent)) = &self.open_thinking else {
                    return;
                };
                let estimated = line
                    .get("estimated_tokens")
                    .and_then(Value::as_u64)
                    .and_then(|tokens| u32::try_from(tokens).ok());
                out.push(DriverEvent::ThinkingDelta {
                    item: item.clone(),
                    text: None,
                    estimated_tokens: estimated,
                    parent: parent.clone(),
                });
            }
            Some("compact_boundary") => {
                let metadata = line.get("compact_metadata");
                let trigger = match metadata
                    .and_then(|meta| meta.get("trigger"))
                    .and_then(Value::as_str)
                {
                    Some("auto") => CompactTrigger::Auto,
                    _ => CompactTrigger::Manual,
                };
                let before = metadata
                    .and_then(|meta| meta.get("pre_tokens"))
                    .and_then(Value::as_u64)
                    .unwrap_or(0);
                let after = metadata
                    .and_then(|meta| meta.get("post_tokens"))
                    .and_then(Value::as_u64)
                    .unwrap_or(0);
                if let Some(turn) = &mut self.turn {
                    turn.compacted = true;
                }
                out.push(DriverEvent::Compacted {
                    trigger,
                    before,
                    after,
                });
            }
            Some("permission_denied") => {
                let Some(tool_use_id) = line.get("tool_use_id").and_then(Value::as_str) else {
                    return;
                };
                let tool = line
                    .get("tool_name")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_owned();
                let reason = line
                    .get("message")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_owned();
                out.push(DriverEvent::PermissionAutoDenied {
                    item: ItemKey::Tool(tool_use_id.to_owned()),
                    tool,
                    reason,
                });
            }
            _ => {}
        }
    }

    fn assistant(&mut self, line: &Value, out: &mut Vec<DriverEvent>) {
        let Some(message) = line.get("message") else {
            return;
        };
        let id = message
            .get("id")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned();
        let parent = parent_of(line);
        let error = line
            .get("error")
            .or_else(|| message.get("error"))
            .and_then(Value::as_str);
        if let Some(code) = error {
            if let Some(turn) = &mut self.turn {
                turn.error_reported = true;
            }
            out.push(DriverEvent::Error(self.agent_error(code, message)));
            return;
        }
        self.note_usage(message);
        let Some(blocks) = message.get("content").and_then(Value::as_array) else {
            return;
        };
        for block in blocks {
            let index = self.block_index(&id);
            match block.get("type").and_then(Value::as_str) {
                Some("text") => {
                    let text = block
                        .get("text")
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                        .to_owned();
                    out.push(DriverEvent::ItemCompleted {
                        item: ItemKey::Block {
                            message: id.clone(),
                            index,
                        },
                        body: BlockBody::Text { text },
                        parent: parent.clone(),
                    });
                }
                Some("thinking") => {
                    let text = block
                        .get("thinking")
                        .and_then(Value::as_str)
                        .unwrap_or_default();
                    let text = if text.is_empty() {
                        None
                    } else {
                        Some(text.to_owned())
                    };
                    out.push(DriverEvent::ItemCompleted {
                        item: ItemKey::Block {
                            message: id.clone(),
                            index,
                        },
                        body: BlockBody::Thinking { text },
                        parent: parent.clone(),
                    });
                }
                Some("tool_use") => {
                    let (Some(tool_id), Some(name)) = (
                        block.get("id").and_then(Value::as_str),
                        block.get("name").and_then(Value::as_str),
                    ) else {
                        continue;
                    };
                    self.ensure_started(tool_id, name, parent.clone(), out);
                    let input = block.get("input").cloned().unwrap_or(Value::Null);
                    let subject = subject(name, &input);
                    let title = title(name, &input, subject.as_deref());
                    out.push(DriverEvent::ToolCallInput {
                        item: ItemKey::Tool(tool_id.to_owned()),
                        input,
                        title,
                        subject,
                    });
                }
                _ => {}
            }
        }
    }

    fn user(&mut self, line: &Value, out: &mut Vec<DriverEvent>) {
        let Some(message) = line.get("message") else {
            return;
        };
        if line.get("isReplay").and_then(Value::as_bool) == Some(true)
            && let Some(id) = line.get("uuid").and_then(Value::as_str).and_then(input_id)
        {
            self.confirm_fold(id, out);
        }
        let Some(Value::Array(blocks)) = message.get("content") else {
            return;
        };
        for block in blocks {
            if block.get("type").and_then(Value::as_str) == Some("tool_result") {
                self.tool_result(block, line, out);
            }
        }
    }

    fn tool_result(&mut self, block: &Value, line: &Value, out: &mut Vec<DriverEvent>) {
        let Some(tool_id) = block.get("tool_use_id").and_then(Value::as_str) else {
            return;
        };
        let text = match block.get("content") {
            Some(Value::String(text)) => text.clone(),
            Some(Value::Array(parts)) => parts
                .iter()
                .filter_map(|part| part.get("text").and_then(Value::as_str))
                .collect::<Vec<_>>()
                .join("\n"),
            _ => String::new(),
        };
        let is_error = block
            .get("is_error")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let meta = line
            .get("tool_result_meta")
            .and_then(Value::as_array)
            .and_then(|entries| {
                entries
                    .iter()
                    .find(|entry| entry.get("id").and_then(Value::as_str) == Some(tool_id))
            });
        let call_ended = meta
            .and_then(|meta| meta.get("call_ended"))
            .and_then(Value::as_str);
        let withdrawn = self
            .tools
            .get(tool_id)
            .map(|tool| tool.withdrawn)
            .unwrap_or(false);
        let denied = self
            .tools
            .get(tool_id)
            .map(|tool| tool.denied)
            .unwrap_or(false);
        let interrupted = self
            .turn
            .as_ref()
            .map(|turn| turn.interrupt_sent || turn.signal_sent)
            .unwrap_or(false);
        let outcome = match call_ended {
            Some("stopped_during_run") => ToolOutcome::StoppedDuringRun,
            Some("stopped_before_run") => ToolOutcome::StoppedBeforeRun,
            _ => {
                let user_rejected = meta
                    .and_then(|meta| meta.get("non_execution_kind"))
                    .and_then(Value::as_str)
                    == Some("user-rejected");
                let rejected_by_rule = meta
                    .and_then(|meta| meta.get("permission_decision"))
                    .and_then(|decision| decision.get("decision"))
                    .and_then(Value::as_str)
                    == Some("reject");
                if user_rejected && withdrawn {
                    ToolOutcome::StoppedBeforeRun
                } else if is_error {
                    if rejected_by_rule || denied {
                        ToolOutcome::Denied
                    } else if interrupted {
                        ToolOutcome::StoppedDuringRun
                    } else {
                        ToolOutcome::Error
                    }
                } else {
                    ToolOutcome::Ok
                }
            }
        };
        {
            // A result for a call that never started, or a second result for one, is
            // not reported: the engine has no item for the first, and closed the second.
            // Only a started call has an entry: `ensure_started` creates them.
            let Some(tool) = self.tools.get_mut(tool_id) else {
                return;
            };
            if tool.finished {
                return;
            }
            tool.finished = true;
        }
        out.push(DriverEvent::ToolCallFinished {
            item: ItemKey::Tool(tool_id.to_owned()),
            outcome,
            output: ToolResult {
                text,
                structured: line.get("tool_use_result").cloned(),
            },
        });
    }

    fn stream_event(&mut self, line: &Value, out: &mut Vec<DriverEvent>) {
        let Some(event) = line.get("event") else {
            return;
        };
        let message = line
            .get("api_message_id")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned();
        let parent = parent_of(line);
        match event.get("type").and_then(Value::as_str) {
            Some("message_start") => {
                if let Some(message) = event.get("message") {
                    self.note_usage(message);
                }
            }
            Some("content_block_start") => {
                let index = index_of(event);
                self.blocks
                    .entry(message.clone())
                    .or_default()
                    .indexes
                    .push_back(index);
                let Some(block) = event.get("content_block") else {
                    return;
                };
                match block.get("type").and_then(Value::as_str) {
                    Some("thinking") => {
                        self.open_thinking = Some((ItemKey::Block { message, index }, parent));
                    }
                    Some("tool_use") => {
                        let (Some(tool_id), Some(name)) = (
                            block.get("id").and_then(Value::as_str),
                            block.get("name").and_then(Value::as_str),
                        ) else {
                            return;
                        };
                        self.ensure_started(tool_id, name, parent, out);
                    }
                    _ => {}
                }
            }
            Some("content_block_delta") => {
                let index = index_of(event);
                let Some(delta) = event.get("delta") else {
                    return;
                };
                match delta.get("type").and_then(Value::as_str) {
                    Some("text_delta") => {
                        let Some(text) = delta.get("text").and_then(Value::as_str) else {
                            return;
                        };
                        out.push(DriverEvent::TextDelta {
                            item: ItemKey::Block { message, index },
                            text: text.to_owned(),
                            parent,
                        });
                    }
                    Some("thinking_delta") => {
                        let Some(text) = delta
                            .get("thinking")
                            .and_then(Value::as_str)
                            .filter(|text| !text.is_empty())
                        else {
                            return;
                        };
                        out.push(DriverEvent::ThinkingDelta {
                            item: ItemKey::Block { message, index },
                            text: Some(text.to_owned()),
                            estimated_tokens: None,
                            parent,
                        });
                    }
                    _ => {}
                }
            }
            Some("content_block_stop") => {
                let index = index_of(event);
                if matches!(
                    &self.open_thinking,
                    Some((ItemKey::Block { message: open, index: open_index }, _))
                        if open == &message && *open_index == index
                ) {
                    self.open_thinking = None;
                }
            }
            _ => {}
        }
    }

    fn result(&mut self, line: &Value, out: &mut Vec<DriverEvent>) {
        let Some(turn) = self.turn.take() else {
            return;
        };
        self.close_open(turn.interrupt_sent || turn.signal_sent, out);
        if let Some(last) = &turn.last_usage {
            let used = last
                .input
                .saturating_add(last.cache_read)
                .saturating_add(last.cache_write);
            let window = last.model.as_ref().and_then(|model| {
                line.get("modelUsage")
                    .and_then(|usage| usage.get(&model.0))
                    .and_then(|entry| entry.get("contextWindow"))
                    .and_then(Value::as_u64)
            });
            if let Some(window) = window {
                let context = ContextUse { used, window };
                if self.last_context != Some(context) {
                    self.last_context = Some(context);
                    out.push(DriverEvent::ContextUpdated { context });
                }
            }
        }
        let is_error = line
            .get("is_error")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let terminal = line
            .get("terminal_reason")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let subtype = line
            .get("subtype")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let num_turns = line.get("num_turns").and_then(Value::as_u64);
        let reason = if !is_error {
            if num_turns == Some(0) && turn.compacted {
                TurnEnd::Compaction
            } else {
                TurnEnd::Completed
            }
        } else if terminal.starts_with("aborted_") {
            if turn.interrupt_sent {
                TurnEnd::Interrupted(InterruptCause::User)
            } else {
                TurnEnd::Interrupted(InterruptCause::Agent)
            }
        } else if subtype == "error_max_turns" {
            TurnEnd::MaxTurns
        } else {
            TurnEnd::Failed
        };
        if reason == TurnEnd::Failed && !turn.error_reported {
            let text = line
                .get("result")
                .and_then(Value::as_str)
                .filter(|text| !text.is_empty())
                .unwrap_or(terminal);
            out.push(DriverEvent::Error(AgentError::Other {
                message: text.to_owned(),
                retryable: false,
            }));
        }
        out.push(DriverEvent::TurnEnded {
            inputs: turn.inputs,
            reason,
            usage: usage_of(line.get("usage")),
            cost: cost_of(line.get("model_usage_since_last_result")),
            duration_ms: line.get("duration_ms").and_then(Value::as_u64).unwrap_or(0),
        });
        self.turns_ended = self.turns_ended.saturating_add(1);
        // Everything keyed by the turn is done now; keeping it would grow without limit
        // over a long session.
        self.tools.clear();
        self.tool_order.clear();
        self.blocks.clear();
        self.open_thinking = None;
        self.pending = std::mem::take(&mut self.unconfirmed);
    }

    fn rate_limit(&mut self, line: &Value, out: &mut Vec<DriverEvent>) {
        let Some(windows) = line
            .get("rate_limit_info")
            .and_then(|info| info.get("unifiedWindows"))
            .and_then(Value::as_object)
        else {
            return;
        };
        let reading = windows
            .iter()
            .map(|(name, window)| LimitWindow {
                kind: match name.as_str() {
                    "five_hour" => WindowKind::Session,
                    "seven_day" => WindowKind::Week,
                    other => WindowKind::Other(other.to_owned()),
                },
                used_pct: window
                    .get("utilization")
                    .and_then(Value::as_f64)
                    .map(|fraction| (fraction * 100.0) as f32),
                resets_at: window
                    .get("resetsAt")
                    .and_then(Value::as_i64)
                    .map(|seconds| Timestamp::new(seconds.saturating_mul(1000))),
                status: match window.get("status").and_then(Value::as_str) {
                    Some("allowed") => LimitStatus::Allowed,
                    Some("allowed_warning") => LimitStatus::Warning,
                    Some("rejected") => LimitStatus::Rejected,
                    _ => LimitStatus::Unknown,
                },
            })
            .collect();
        out.push(DriverEvent::LimitsObserved {
            limits: LimitsReading::Windows(reading),
        });
    }

    fn control_response(&mut self, line: &Value, out: &mut Vec<DriverEvent>) {
        let Some(response) = line.get("response") else {
            return;
        };
        let Some(request_id) = response.get("request_id").and_then(Value::as_str) else {
            return;
        };
        let Some(our) = self.our_requests.remove(request_id) else {
            return;
        };
        if response.get("subtype").and_then(Value::as_str) != Some("success") {
            return;
        }
        let payload = response.get("response");
        match our.subtype.as_str() {
            "set_model" => self.config(
                payload
                    .and_then(|payload| payload.get("model"))
                    .and_then(Value::as_str),
                None,
                None,
                out,
            ),
            "set_permission_mode" => self.config(
                None,
                None,
                payload
                    .and_then(|payload| payload.get("mode"))
                    .and_then(Value::as_str),
                out,
            ),
            "get_settings" => {
                let applied = payload.and_then(|payload| payload.get("applied"));
                self.config(
                    applied
                        .and_then(|applied| applied.get("model"))
                        .and_then(Value::as_str),
                    applied
                        .and_then(|applied| applied.get("effort"))
                        .and_then(Value::as_str),
                    None,
                    out,
                );
            }
            _ => {}
        }
    }

    fn control_request(&mut self, line: &Value, out: &mut Vec<DriverEvent>) {
        let Some(request) = line.get("request") else {
            return;
        };
        if request.get("subtype").and_then(Value::as_str) != Some("can_use_tool") {
            return;
        }
        let request_id = line
            .get("request_id")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let tool_name = request
            .get("tool_name")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let tool_use_id = request
            .get("tool_use_id")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let input = request.get("input").cloned().unwrap_or(Value::Null);
        let req = AgentRequestId::new(request_id);
        let item = ItemKey::Tool(tool_use_id.to_owned());
        let kind = match tool_name {
            "AskUserQuestion" => RequestKind::Question,
            "ExitPlanMode" => RequestKind::Plan,
            _ => RequestKind::Permission,
        };
        self.open_requests.push(OpenRequest {
            id: req.clone(),
            tool_use_id: tool_use_id.to_owned(),
            input: input.clone(),
            kind,
        });
        match tool_name {
            "AskUserQuestion" => out.push(DriverEvent::QuestionAsked {
                req,
                item,
                questions: questions_of(&input),
            }),
            "ExitPlanMode" => out.push(DriverEvent::PlanReady {
                req,
                item,
                plan: input
                    .get("plan")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_owned(),
            }),
            _ => {
                let subject = subject(tool_name, &input).unwrap_or_else(|| compact(&input));
                let reason = request
                    .get("description")
                    .or_else(|| request.get("decision_reason"))
                    .and_then(Value::as_str)
                    .map(str::to_owned);
                let blocked_path = request
                    .get("blocked_path")
                    .and_then(Value::as_str)
                    .map(PathBuf::from);
                out.push(DriverEvent::PermissionRequested {
                    req,
                    item,
                    tool: tool_kind(tool_name),
                    subject,
                    reason,
                    blocked_path,
                });
            }
        }
    }

    fn cancel_request(&mut self, line: &Value, out: &mut Vec<DriverEvent>) {
        let Some(request_id) = line.get("request_id").and_then(Value::as_str) else {
            return;
        };
        let Some(position) = self
            .open_requests
            .iter()
            .position(|open| open.id.as_str() == request_id)
        else {
            return;
        };
        let open = self.open_requests.remove(position);
        if let Some(tool) = self.tools.get_mut(&open.tool_use_id) {
            tool.withdrawn = true;
        }
        out.push(DriverEvent::RequestCancelled { req: open.id });
    }

    fn tool_progress(&mut self, line: &Value, out: &mut Vec<DriverEvent>) {
        let Some(tool_id) = line.get("parent_tool_use_id").and_then(Value::as_str) else {
            return;
        };
        let elapsed_ms = line
            .get("elapsed_time_seconds")
            .and_then(Value::as_f64)
            .map(|seconds| (seconds.max(0.0) * 1000.0) as u64)
            .unwrap_or(0);
        out.push(DriverEvent::ToolCallProgress {
            item: ItemKey::Tool(tool_id.to_owned()),
            elapsed_ms,
        });
    }

    fn agent_error(&self, code: &str, message: &Value) -> AgentError {
        match code {
            "authentication_failed" => AgentError::NotSignedIn,
            "billing_error" => AgentError::Billing,
            "rate_limit" => AgentError::RateLimited { resets_at: None },
            "overloaded" => AgentError::Overloaded,
            "model_not_found" => AgentError::InvalidModel(
                self.model
                    .as_ref()
                    .map(|model| model.0.clone())
                    .unwrap_or_default(),
            ),
            "invalid_request" => AgentError::InvalidRequest(text_of(message)),
            "server_error" => AgentError::Server(text_of(message)),
            "max_output_tokens" => AgentError::MaxOutputTokens,
            other => AgentError::Other {
                message: other.to_owned(),
                retryable: false,
            },
        }
    }
}

/// The control requests whose answers the parser reads: they report settings in effect.
const ANSWERS_READ: &[&str] = &["set_model", "set_permission_mode", "get_settings"];

/// Reads an input id from the text of a UUID.
fn input_id(text: &str) -> Option<InputId> {
    serde_json::from_value(Value::String(text.to_owned())).ok()
}

/// Reads a non-negative number field.
fn number(value: &Value, field: &str) -> u64 {
    value.get(field).and_then(Value::as_u64).unwrap_or(0)
}

/// The `index` of a stream event.
fn index_of(event: &Value) -> u32 {
    event
        .get("index")
        .and_then(Value::as_u64)
        .and_then(|index| u32::try_from(index).ok())
        .unwrap_or(0)
}

/// The line's `parent_tool_use_id` as an item key.
fn parent_of(line: &Value) -> Option<ItemKey> {
    line.get("parent_tool_use_id")
        .and_then(Value::as_str)
        .map(|id| ItemKey::Tool(id.to_owned()))
}

/// The permission mode a Claude Code name means, if Simmr has one for it.
pub(crate) fn mode_of(name: &str) -> Option<PermissionMode> {
    match name {
        "default" | "manual" => Some(PermissionMode::AskFirst),
        "acceptEdits" => Some(PermissionMode::AcceptEdits),
        "plan" => Some(PermissionMode::PlanOnly),
        "bypassPermissions" => Some(PermissionMode::FullAccess),
        _ => None,
    }
}

/// The effort a Claude Code name means.
pub(crate) fn effort_of(name: &str) -> Option<Effort> {
    match name {
        "minimal" => Some(Effort::Minimal),
        "low" => Some(Effort::Low),
        "medium" => Some(Effort::Medium),
        "high" => Some(Effort::High),
        "xhigh" => Some(Effort::XHigh),
        "max" => Some(Effort::Max),
        _ => None,
    }
}

/// The normalised kind of a Claude Code tool.
fn tool_kind(name: &str) -> ToolKind {
    match name {
        "Read" => ToolKind::Read,
        "Edit" | "MultiEdit" | "NotebookEdit" => ToolKind::Edit,
        "Write" => ToolKind::Write,
        "Bash" => ToolKind::Run,
        "Glob" | "Grep" => ToolKind::Search,
        "WebFetch" | "WebSearch" => ToolKind::Fetch,
        "Task" | "Agent" => ToolKind::Subagent,
        "AskUserQuestion" => ToolKind::Ask,
        "ExitPlanMode" => ToolKind::Plan,
        _ => match mcp_name(name) {
            Some((server, tool)) => ToolKind::Mcp { server, tool },
            None => ToolKind::Other(name.to_owned()),
        },
    }
}

/// Splits an `mcp__<server>__<tool>` name.
fn mcp_name(name: &str) -> Option<(String, String)> {
    let rest = name.strip_prefix("mcp__")?;
    let (server, tool) = rest.split_once("__")?;
    Some((server.to_owned(), tool.to_owned()))
}

/// The exact command, path, address or pattern a call acts on, when it has one.
fn subject(name: &str, input: &Value) -> Option<String> {
    let field = match name {
        "Bash" => "command",
        "Read" | "Write" | "Edit" | "MultiEdit" => "file_path",
        "NotebookEdit" => "notebook_path",
        "Glob" | "Grep" => "pattern",
        "WebFetch" => "url",
        "WebSearch" | "ToolSearch" => "query",
        _ => {
            return if mcp_name(name).is_some() {
                Some(compact(input))
            } else {
                None
            };
        }
    };
    input.get(field).and_then(Value::as_str).map(str::to_owned)
}

/// One line describing a call: its description, else its subject, else its name.
fn title(name: &str, input: &Value, subject: Option<&str>) -> String {
    input
        .get("description")
        .and_then(Value::as_str)
        .filter(|description| !description.is_empty())
        .map(str::to_owned)
        .or_else(|| subject.map(str::to_owned))
        .unwrap_or_else(|| name.to_owned())
}

/// The input as compact JSON, with sorted keys.
fn compact(input: &Value) -> String {
    serde_json::to_string(input).unwrap_or_default()
}

/// The text of an assistant message's text blocks.
fn text_of(message: &Value) -> String {
    message
        .get("content")
        .and_then(Value::as_array)
        .map(|blocks| {
            blocks
                .iter()
                .filter_map(|block| block.get("text").and_then(Value::as_str))
                .collect::<Vec<_>>()
                .join("\n")
        })
        .unwrap_or_default()
}

/// The questions of an `AskUserQuestion` input.
fn questions_of(input: &Value) -> Vec<Question> {
    input
        .get("questions")
        .and_then(Value::as_array)
        .map(|questions| {
            questions
                .iter()
                .map(|question| Question {
                    header: question
                        .get("header")
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                        .to_owned(),
                    text: question
                        .get("question")
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                        .to_owned(),
                    options: question
                        .get("options")
                        .and_then(Value::as_array)
                        .map(|options| {
                            options
                                .iter()
                                .map(|option| QuestionOption {
                                    label: option
                                        .get("label")
                                        .and_then(Value::as_str)
                                        .unwrap_or_default()
                                        .to_owned(),
                                    description: option
                                        .get("description")
                                        .and_then(Value::as_str)
                                        .map(str::to_owned),
                                })
                                .collect()
                        })
                        .unwrap_or_default(),
                    multi_select: question
                        .get("multiSelect")
                        .and_then(Value::as_bool)
                        .unwrap_or(false),
                })
                .collect()
        })
        .unwrap_or_default()
}

/// The token counts of a usage object.
fn usage_of(usage: Option<&Value>) -> Usage {
    let Some(usage) = usage else {
        return Usage::default();
    };
    Usage {
        input: number(usage, "input_tokens"),
        output: number(usage, "output_tokens"),
        cache_read: number(usage, "cache_read_input_tokens"),
        cache_write: number(usage, "cache_creation_input_tokens"),
        reasoning: 0,
    }
}

/// The cost of a turn from `model_usage_since_last_result`.
fn cost_of(model_usage: Option<&Value>) -> TurnCost {
    let Some(entries) = model_usage.and_then(Value::as_object) else {
        // Nothing was reported: not a zero cost, but an unknown one.
        return TurnCost::None;
    };
    let mut total = 0.0_f64;
    let mut list_price = true;
    for entry in entries.values() {
        total += entry.get("costUSD").and_then(Value::as_f64).unwrap_or(0.0);
        match entry.get("costBasis").and_then(Value::as_str) {
            None | Some("list") => {}
            Some(_) => list_price = false,
        }
    }
    let basis = if list_price {
        CostBasis::ListPrice
    } else {
        CostBasis::Billed
    };
    // Halves go to the even micro-dollar: the agent prints cost as a decimal dollar
    // figure, and a figure that lands exactly on half a micro-dollar should not drift
    // upward on every turn.
    TurnCost::Reported {
        usd: UsdMicros::new((total * 1_000_000.0).round_ties_even() as i64),
        basis,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unknown_messages_and_fields_are_skipped() {
        let mut parser = StreamParser::new(None);
        for line in [
            "{}",
            "null",
            "[]",
            r#"{"type": "something_new", "field": {"nested": [1, 2]}}"#,
            r#"{"type": "system", "subtype": "a_new_one"}"#,
            r#"{"type": "stream_event", "event": {"type": "a_new_event"}}"#,
            r#"{"type": "assistant", "message": "not an object"}"#,
            r#"{"type": "user", "message": {"content": 7}}"#,
            r#"{"type": "result", "usage": "not an object"}"#,
        ] {
            assert!(parser.received(line).is_ok(), "{line}");
        }
    }

    #[test]
    fn a_broken_line_is_a_protocol_error_not_a_panic() {
        let mut parser = StreamParser::new(None);
        assert!(matches!(
            parser.received("this is not json"),
            Err(DriverError::Protocol(_))
        ));
    }

    #[test]
    fn a_canary_in_a_permission_answer_never_reaches_an_event() {
        const CANARY: &str = "canary-secret-2Xq";
        let mut parser = StreamParser::new(None);
        let ask = serde_json::json!({
            "type": "control_request",
            "request_id": "ask-1",
            "request": {
                "subtype": "can_use_tool",
                "tool_name": "Bash",
                "tool_use_id": "toolu_1",
                "input": {"command": "touch x"},
                "description": "make x"
            }
        });
        let mut events = parser.received(&ask.to_string()).unwrap();
        let answer = serde_json::json!({
            "type": "control_response",
            "response": {
                "subtype": "success",
                "request_id": "ask-1",
                "response": {"behavior": "deny", "message": CANARY}
            }
        });
        parser.sent(&answer);
        let result = serde_json::json!({
            "type": "user",
            "message": {"content": [{"type": "tool_result", "tool_use_id": "toolu_1", "content": "denied", "is_error": true}]},
            "tool_result_meta": [{"id": "toolu_1", "permission_decision": {"decision": "reject"}}],
            "tool_use_result": "Error: denied"
        });
        events.extend(parser.received(&result.to_string()).unwrap());
        events.extend(parser.exited(ExitInfo::default(), ""));
        for event in &events {
            let json = serde_json::to_string(event).unwrap();
            assert!(!json.contains(CANARY), "{json}");
            assert!(!format!("{event:?}").contains(CANARY));
        }
    }

    #[test]
    fn answers_only_reach_events_through_the_agents_own_echo() {
        // The driver adds nothing: an answer appears in the events only where Claude
        // Code itself echoes it in its tool result, never from the answer Simmr sent.
        let mut parser = StreamParser::new(None);
        let mut events = Vec::new();
        for entry in read_fixture("ask_user_question.jsonl") {
            match entry["dir"].as_str() {
                Some("send") => {
                    if let Some(line) = entry.get("line") {
                        parser.sent(line);
                    }
                }
                Some("recv") => {
                    let text = serde_json::to_string(&entry["line"]).unwrap();
                    events.extend(parser.received(&text).unwrap());
                }
                Some("meta") if entry["event"] == "exit" => {
                    events.extend(parser.exited(ExitInfo::default(), ""));
                }
                _ => {}
            }
        }
        // The recorded answer is "Blue"; only the agent's own echo may carry the
        // answers map. (The label can also appear in the question text the agent sent,
        // so that alone proves nothing: what the driver must never add is an answer of
        // its own.)
        let carrying: Vec<&DriverEvent> = events
            .iter()
            .filter(|event| {
                serde_json::to_string(event)
                    .unwrap()
                    .contains("\"answers\"")
            })
            .collect();
        assert!(!carrying.is_empty(), "the fixture echoes the answer");
        for event in carrying {
            assert!(
                matches!(event, DriverEvent::ToolCallFinished { .. }),
                "only the agent's own echo may carry an answer: {event:?}"
            );
        }
    }

    /// The recorded sessions.
    fn read_fixture(name: &str) -> Vec<Value> {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures")
            .join(name);
        std::fs::read_to_string(path)
            .unwrap()
            .lines()
            .filter(|line| !line.trim().is_empty())
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    }

    fn init() -> Value {
        serde_json::json!({"type": "system", "subtype": "init", "session_id": "s"})
    }

    fn user(n: u128) -> Value {
        serde_json::json!({
            "type": "user",
            "uuid": uuid_text(n),
            "message": {"role": "user", "content": "go"}
        })
    }

    fn uuid_text(n: u128) -> String {
        format!("00000000-0000-0000-0000-{n:012x}")
    }

    fn tool_use(id: &str) -> Value {
        serde_json::json!({
            "type": "assistant",
            "message": {"id": "msg_1", "content": [
                {"type": "tool_use", "id": id, "name": "Bash", "input": {"command": "true"}}
            ]}
        })
    }

    fn tool_result(id: &str) -> Value {
        serde_json::json!({
            "type": "user",
            "message": {"content": [{"type": "tool_result", "tool_use_id": id, "content": "ok"}]}
        })
    }

    fn ask(request_id: &str, tool_id: &str) -> Value {
        serde_json::json!({
            "type": "control_request",
            "request_id": request_id,
            "request": {
                "subtype": "can_use_tool",
                "tool_name": "Bash",
                "tool_use_id": tool_id,
                "input": {"command": "true"}
            }
        })
    }

    fn result(is_error: bool, terminal: &str) -> Value {
        serde_json::json!({
            "type": "result",
            "subtype": if is_error { "error_during_execution" } else { "success" },
            "is_error": is_error,
            "terminal_reason": terminal,
            "usage": {},
            "model_usage_since_last_result": {}
        })
    }

    /// A parser with a turn running for input 1.
    fn running() -> StreamParser {
        let mut parser = StreamParser::new(None);
        parser.sent(&user(1));
        parser.received_value(&init());
        assert!(parser.turn.is_some());
        parser
    }

    fn finished(events: &[DriverEvent]) -> Vec<(ItemKey, ToolOutcome)> {
        events
            .iter()
            .filter_map(|event| match event {
                DriverEvent::ToolCallFinished { item, outcome, .. } => {
                    Some((item.clone(), *outcome))
                }
                _ => None,
            })
            .collect()
    }

    #[test]
    fn a_result_for_a_call_that_never_started_is_not_reported() {
        let mut parser = running();
        let events = parser.received_value(&tool_result("toolu_unknown"));
        assert!(finished(&events).is_empty(), "{events:?}");
        assert!(parser.tools.is_empty(), "no state is created for it");
    }

    #[test]
    fn a_second_result_for_a_call_is_not_reported() {
        let mut parser = running();
        parser.received_value(&tool_use("toolu_1"));
        let first = parser.received_value(&tool_result("toolu_1"));
        assert_eq!(
            finished(&first),
            vec![(ItemKey::Tool("toolu_1".to_owned()), ToolOutcome::Ok)]
        );
        let second = parser.received_value(&tool_result("toolu_1"));
        assert!(finished(&second).is_empty(), "{second:?}");
    }

    #[test]
    fn busy_counts_inputs_no_turn_has_started_for() {
        let mut parser = StreamParser::new(None);
        assert!(!parser.busy());
        parser.sent(&user(1));
        assert!(parser.busy(), "an input waits for its turn");
        parser.received_value(&init());
        assert!(parser.busy());
        parser.received_value(&result(false, "completed"));
        assert!(!parser.busy());
    }

    #[test]
    fn an_interrupt_sent_before_the_turn_started_counts_for_it() {
        let mut parser = StreamParser::new(None);
        parser.sent(&user(1));
        parser.sent(&serde_json::json!({
            "type": "control_request", "request_id": "simmr-2",
            "request": {"subtype": "interrupt"}
        }));
        parser.received_value(&init());
        let events = parser.received_value(&result(true, "aborted_streaming"));
        assert!(
            events.iter().any(|event| matches!(
                event,
                DriverEvent::TurnEnded {
                    reason: TurnEnd::Interrupted(InterruptCause::User),
                    ..
                }
            )),
            "{events:?}"
        );
    }

    #[test]
    fn the_turn_count_grows_at_each_turn_end() {
        let mut parser = running();
        assert_eq!(parser.turns_ended(), 0);
        // An input sent during the turn and never folded starts the next turn.
        parser.sent(&user(2));
        parser.received_value(&result(true, "aborted_streaming"));
        assert_eq!(parser.turns_ended(), 1);
        assert!(parser.busy(), "the queued input keeps the parser busy");
        parser.received_value(&init());
        assert_eq!(parser.turns_ended(), 1, "a new turn does not count");
        parser.exited(ExitInfo::default(), "");
        assert_eq!(parser.turns_ended(), 2, "a turn the exit ends counts");
    }

    #[test]
    fn the_turns_state_is_dropped_at_its_end() {
        let mut parser = running();
        parser.received_value(&serde_json::json!({
            "type": "stream_event", "api_message_id": "msg_1",
            "event": {"type": "content_block_start", "index": 0,
                      "content_block": {"type": "thinking", "thinking": ""}}
        }));
        parser.received_value(&tool_use("toolu_1"));
        parser.received_value(&ask("ask-1", "toolu_1"));
        assert!(!parser.tools.is_empty());
        assert!(!parser.tool_order.is_empty());
        assert!(!parser.blocks.is_empty());
        assert!(!parser.open_requests.is_empty());
        assert!(parser.open_thinking.is_some());
        parser.received_value(&result(false, "completed"));
        assert!(parser.tools.is_empty());
        assert!(parser.tool_order.is_empty());
        assert!(parser.blocks.is_empty());
        assert!(parser.open_requests.is_empty());
        assert!(parser.open_thinking.is_none());
    }

    #[test]
    fn the_turns_end_withdraws_open_requests_and_closes_open_calls() {
        let mut parser = running();
        parser.received_value(&tool_use("toolu_1"));
        parser.received_value(&ask("ask-1", "toolu_1"));
        parser.received_value(&tool_use("toolu_2"));
        let events = parser.received_value(&result(false, "completed"));
        let cancelled: Vec<&AgentRequestId> = events
            .iter()
            .filter_map(|event| match event {
                DriverEvent::RequestCancelled { req } => Some(req),
                _ => None,
            })
            .collect();
        assert_eq!(cancelled, vec![&AgentRequestId::new("ask-1")], "{events:?}");
        assert_eq!(
            finished(&events),
            vec![
                (
                    ItemKey::Tool("toolu_1".to_owned()),
                    ToolOutcome::StoppedBeforeRun
                ),
                (ItemKey::Tool("toolu_2".to_owned()), ToolOutcome::Error),
            ],
            "a call whose result was lost is not left open"
        );
        assert!(
            matches!(events.last(), Some(DriverEvent::TurnEnded { .. })),
            "{events:?}"
        );
    }

    #[test]
    fn an_interrupted_turns_open_calls_end_stopped() {
        let mut parser = running();
        parser.received_value(&tool_use("toolu_1"));
        parser.sent(&serde_json::json!({
            "type": "control_request", "request_id": "simmr-2",
            "request": {"subtype": "interrupt"}
        }));
        let events = parser.received_value(&result(true, "aborted_tools"));
        assert_eq!(
            finished(&events),
            vec![(
                ItemKey::Tool("toolu_1".to_owned()),
                ToolOutcome::StoppedDuringRun
            )]
        );
    }

    #[test]
    fn only_answers_the_parser_reads_are_awaited() {
        let mut parser = StreamParser::new(None);
        for (id, subtype) in [
            ("simmr-2", "interrupt"),
            ("simmr-3", "get_context_usage"),
            ("simmr-4", "set_model"),
        ] {
            parser.sent(&serde_json::json!({
                "type": "control_request", "request_id": id,
                "request": {"subtype": subtype}
            }));
        }
        assert_eq!(parser.awaited_answers(), 1, "only set_model is awaited");
        parser.forget_request("simmr-4");
        assert_eq!(parser.awaited_answers(), 0);
        parser.sent(&serde_json::json!({
            "type": "control_request", "request_id": "simmr-5",
            "request": {"subtype": "get_settings"}
        }));
        parser.exited(ExitInfo::default(), "");
        assert_eq!(
            parser.awaited_answers(),
            0,
            "the exit drops what is awaited"
        );
    }

    #[test]
    fn a_turn_without_reported_cost_has_no_cost() {
        assert_eq!(cost_of(None), TurnCost::None);
        assert_eq!(cost_of(Some(&Value::Null)), TurnCost::None);
        let mut parser = running();
        let events = parser.received_value(&serde_json::json!({
            "type": "result", "subtype": "success", "is_error": false
        }));
        assert!(
            events.iter().any(|event| matches!(
                event,
                DriverEvent::TurnEnded {
                    cost: TurnCost::None,
                    ..
                }
            )),
            "{events:?}"
        );
    }

    use proptest::prelude::*;

    /// The recorded sessions the property test draws from.
    const PROPERTY_FIXTURES: &[&str] = &[
        "ask_user_question.jsonl",
        "interrupt_tool.jsonl",
        "multi_turn.jsonl",
        "permission_cancelled_by_interrupt.jsonl",
        "plain_turn.jsonl",
    ];

    /// One line of a recorded session for the property test: sent, received or the exit.
    #[derive(Clone, Debug)]
    enum Step {
        Sent(Value),
        Received(String),
        Exited,
    }

    fn steps(name: &str) -> Vec<Step> {
        read_fixture(name)
            .into_iter()
            .filter_map(|entry| match entry["dir"].as_str() {
                Some("send") => entry.get("line").cloned().map(Step::Sent),
                Some("recv") => serde_json::to_string(&entry["line"])
                    .ok()
                    .map(Step::Received),
                Some("meta") if entry["event"] == "exit" => Some(Step::Exited),
                _ => None,
            })
            .collect()
    }

    /// Feeds steps to one parser, then ends it; checks what must hold for any input.
    fn feed(steps: &[Step]) -> Result<(), TestCaseError> {
        let mut parser = StreamParser::new(None);
        for step in steps {
            match step {
                Step::Sent(line) => parser.sent(line),
                Step::Received(line) => {
                    // Each step is one whole line: well-formed lines must parse.
                    prop_assert!(parser.received(line).is_ok(), "{line}");
                }
                Step::Exited => {
                    parser.exited(ExitInfo::default(), "");
                }
            }
        }
        let last = parser.exited(ExitInfo::default(), "");
        let ended = matches!(last.last(), Some(DriverEvent::SessionEnded { .. }));
        prop_assert!(ended, "the exit ends with SessionEnded");
        prop_assert!(parser.turn.is_none(), "the exit leaves no turn open");
        Ok(())
    }

    proptest! {
        /// One parser fed a recorded session in shuffled order, with lines repeated as
        /// separate lines: it never panics, every line parses and the exit ends it.
        #[test]
        fn shuffled_and_duplicated_lines_never_panic(
            (name, order) in prop::sample::select(PROPERTY_FIXTURES).prop_flat_map(|name| {
                let count = steps(name).len();
                (Just(name), Just((0..count).collect::<Vec<_>>()).prop_shuffle())
            }),
            repeats in proptest::collection::vec(0u8..3, 0..80),
        ) {
            let all = steps(name);
            let mut fed = Vec::new();
            for (n, index) in order.iter().enumerate() {
                for _ in 0..=repeats.get(n).copied().unwrap_or(0) {
                    fed.push(all[*index].clone());
                }
            }
            feed(&fed)?;
        }

        /// One parser fed a recorded session cut short at any line, in order, as when the
        /// process dies mid-stream.
        #[test]
        fn a_session_cut_short_at_any_line_never_panics(
            (name, cut) in prop::sample::select(PROPERTY_FIXTURES).prop_flat_map(|name| {
                let count = steps(name).len();
                (Just(name), 0..=count)
            }),
        ) {
            let all = steps(name);
            feed(&all[..cut])?;
        }
    }
}
