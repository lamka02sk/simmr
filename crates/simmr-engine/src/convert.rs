//! Conversions from the driver's normalised model to journal payloads.
//!
//! Pure functions the [`events`](crate::events) table names, kept apart so they are
//! tested on their own.

use simmr_driver::{
    AgentError, BlockBody, CostBasis, LimitStatus, LimitsReading, ToolResult, TurnCost, TurnEnd,
    WindowKind,
};
use simmr_proto::ToolOutput;
use simmr_store::payload::{self, ItemContent, TurnEndReason};

/// How much of a tool's output a transcript item holds inline, in bytes.
///
/// Longer output is cut at a character boundary and marked truncated. Keeping the whole
/// output in a blob is for when blobs are written; until then the rest is not kept.
pub const TOOL_OUTPUT_INLINE: usize = simmr_store::INLINE_LIMIT;

/// The journal's reason for a turn's end.
///
/// Every interruption is `Interrupted`, whoever caused it: the transcript's marker items
/// say whether it was the user, a shutdown or a restart.
#[must_use]
pub const fn turn_end_reason(end: TurnEnd) -> TurnEndReason {
    match end {
        TurnEnd::Completed => TurnEndReason::Completed,
        TurnEnd::Interrupted(_) => TurnEndReason::Interrupted,
        TurnEnd::Compaction => TurnEndReason::Compaction,
        TurnEnd::MaxTurns => TurnEndReason::MaxTurns,
        TurnEnd::Failed => TurnEndReason::Failed,
    }
}

/// The journal's form of a turn's cost.
///
/// A list-price figure is recorded as [`payload::CostBasis::ApiPrices`], so the UI can say
/// "at API prices" when the user pays a subscription.
#[must_use]
pub const fn cost_of(cost: TurnCost) -> payload::TurnCost {
    match cost {
        TurnCost::Reported { usd, basis } => payload::TurnCost::Reported {
            usd,
            basis: match basis {
                CostBasis::ListPrice => payload::CostBasis::ApiPrices,
                CostBasis::Billed => payload::CostBasis::Billed,
            },
        },
        TurnCost::Lost => payload::TurnCost::Lost,
        TurnCost::None => payload::TurnCost::NotReported,
    }
}

/// The journal's form of a limits reading.
///
/// Percentages are rounded and clamped to `0..=100`. A status the driver did not
/// recognise is recorded as `Allowed`: an unknown reading must never hold work back, and
/// a real refusal arrives as an [`AgentError::RateLimited`] anyway.
#[must_use]
pub fn limits_of(reading: &LimitsReading) -> payload::LimitsReading {
    match reading {
        LimitsReading::Windows(windows) => payload::LimitsReading::Windows(
            windows
                .iter()
                .map(|window| payload::LimitWindow {
                    kind: match &window.kind {
                        WindowKind::Session => payload::LimitWindowKind::Session,
                        WindowKind::Week => payload::LimitWindowKind::Week,
                        WindowKind::Other(name) => payload::LimitWindowKind::Other(name.clone()),
                    },
                    used_pct: window.used_pct.map(percent),
                    resets_at: window.resets_at,
                    status: match window.status {
                        LimitStatus::Allowed | LimitStatus::Unknown => {
                            payload::LimitStatus::Allowed
                        }
                        LimitStatus::Warning => payload::LimitStatus::Warning,
                        LimitStatus::Rejected => payload::LimitStatus::Rejected,
                    },
                })
                .collect(),
        ),
        LimitsReading::Spend { total } => payload::LimitsReading::Spend { total: *total },
        LimitsReading::Unknown => payload::LimitsReading::Unknown,
    }
}

/// A share in percent as a whole number from 0 to 100; not-a-number reads as 0.
fn percent(value: f32) -> u8 {
    let clamped = if value.is_nan() {
        0.0
    } else {
        value.clamp(0.0, 100.0)
    };
    // The value is clamped to 0..=100 above, so the cast cannot truncate.
    #[expect(
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        reason = "clamped to 0..=100 first"
    )]
    let whole = clamped.round() as u8;
    whole
}

/// The transcript content of a completed text or reasoning block.
#[must_use]
pub fn block_content(body: BlockBody) -> ItemContent {
    match body {
        BlockBody::Text { text } => ItemContent::Assistant { text },
        BlockBody::Thinking { text } => ItemContent::Thinking { text },
    }
}

/// The transcript form of a tool's result: its text, cut to [`TOOL_OUTPUT_INLINE`] bytes.
///
/// The agent's structured form of the result is not journaled: it is tool-specific, not
/// a stable contract, and can be large.
#[must_use]
pub fn tool_output(result: &ToolResult) -> ToolOutput {
    if result.text.len() <= TOOL_OUTPUT_INLINE {
        return ToolOutput {
            text: result.text.clone(),
            truncated: false,
            full: None,
        };
    }
    ToolOutput {
        text: cut(&result.text, TOOL_OUTPUT_INLINE).to_owned(),
        truncated: true,
        full: None,
    }
}

/// The most bytes of text the agent wrote that an error item keeps: the explanation in
/// [`AgentError::Other`], [`AgentError::Server`] and [`AgentError::InvalidRequest`].
pub const AGENT_TEXT_MAX: usize = 2 * 1024;

/// The error item a failed start leaves when a message was waiting for it. Fixed text:
/// the driver's error is logged by its variant name only.
pub const START_FAILED: &str = "The agent could not be started.";

/// The error item a refused resume leaves in the fresh session that replaces it.
pub const RESUME_FAILED: &str =
    "The earlier conversation could not be continued, so a new one was started.";

/// The error item an answer the agent did not take leaves: the answer is journaled, but
/// the agent never acted on it. Fixed text: the driver's error is logged by its variant
/// name only.
pub const ANSWER_FAILED: &str = "The agent did not take the answer.";

/// The error item a compaction the agent could not run leaves. Fixed text, as
/// [`ANSWER_FAILED`].
pub const COMPACT_FAILED: &str = "The agent could not compact the conversation.";

/// The longest prefix of `text` that fits in `max` bytes and ends on a char boundary.
fn cut(text: &str, max: usize) -> &str {
    if text.len() <= max {
        return text;
    }
    let mut end = max;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    &text[..end]
}

/// What the transcript's error item says about an agent error.
///
/// For [`AgentError::ProcessExited`] it names how the process ended and leaves out the
/// stderr tail: stderr is the agent's own and may print anything, so it is never
/// journaled. Text the agent wrote ([`AgentError::Other`], [`AgentError::Server`],
/// [`AgentError::InvalidRequest`]) is cut to [`AGENT_TEXT_MAX`] bytes before the message
/// is built, so one error cannot fill the journal.
#[must_use]
pub fn safe_error_message(error: &AgentError) -> String {
    match error {
        AgentError::Other { message, .. } => cut(message, AGENT_TEXT_MAX).to_owned(),
        AgentError::Server(text) => {
            AgentError::Server(cut(text, AGENT_TEXT_MAX).to_owned()).to_string()
        }
        AgentError::InvalidRequest(text) => {
            AgentError::InvalidRequest(cut(text, AGENT_TEXT_MAX).to_owned()).to_string()
        }
        _ => error.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use simmr_driver::{ExitInfo, InterruptCause, LimitWindow};
    use simmr_proto::{Timestamp, UsdMicros};

    use super::*;

    #[test]
    fn every_interruption_is_recorded_as_interrupted() {
        for cause in [
            InterruptCause::User,
            InterruptCause::Shutdown,
            InterruptCause::Agent,
        ] {
            assert_eq!(
                turn_end_reason(TurnEnd::Interrupted(cause)),
                TurnEndReason::Interrupted
            );
        }
        assert_eq!(turn_end_reason(TurnEnd::Failed), TurnEndReason::Failed);
    }

    #[test]
    fn list_prices_are_recorded_as_api_prices() {
        let cost = cost_of(TurnCost::Reported {
            usd: UsdMicros::new(1_200),
            basis: CostBasis::ListPrice,
        });
        assert_eq!(
            cost,
            payload::TurnCost::Reported {
                usd: UsdMicros::new(1_200),
                basis: payload::CostBasis::ApiPrices
            }
        );
        assert_eq!(cost_of(TurnCost::Lost), payload::TurnCost::Lost);
        assert_eq!(cost_of(TurnCost::None), payload::TurnCost::NotReported);
    }

    #[test]
    fn limit_percentages_are_whole_and_bounded() {
        let reading = LimitsReading::Windows(vec![
            LimitWindow {
                kind: WindowKind::Session,
                used_pct: Some(41.6),
                resets_at: Some(Timestamp::new(5)),
                status: LimitStatus::Warning,
            },
            LimitWindow {
                kind: WindowKind::Other("extra".to_owned()),
                used_pct: Some(180.0),
                resets_at: None,
                status: LimitStatus::Unknown,
            },
            LimitWindow {
                kind: WindowKind::Week,
                used_pct: Some(f32::NAN),
                resets_at: None,
                status: LimitStatus::Rejected,
            },
        ]);
        let payload::LimitsReading::Windows(windows) = limits_of(&reading) else {
            panic!("windows stay windows");
        };
        assert_eq!(windows[0].used_pct, Some(42));
        assert_eq!(windows[1].used_pct, Some(100));
        assert_eq!(windows[1].status, payload::LimitStatus::Allowed);
        assert_eq!(windows[2].used_pct, Some(0));
        assert_eq!(windows[2].status, payload::LimitStatus::Rejected);
    }

    #[test]
    fn long_tool_output_is_cut_at_a_character_boundary() {
        let text = "é".repeat(TOOL_OUTPUT_INLINE);
        let output = tool_output(&ToolResult {
            text,
            structured: None,
        });
        assert!(output.truncated);
        assert!(output.text.len() <= TOOL_OUTPUT_INLINE);
        assert!(output.text.chars().all(|c| c == 'é'));

        let short = tool_output(&ToolResult {
            text: "ok".to_owned(),
            structured: Some(serde_json::json!({"exit": 0})),
        });
        assert_eq!(short.text, "ok");
        assert!(!short.truncated);
    }

    #[test]
    fn a_crash_message_leaves_stderr_out() {
        let error = AgentError::ProcessExited {
            exit: ExitInfo {
                code: None,
                signal: Some(9),
            },
            stderr_tail: "token=canary-stderr".to_owned(),
        };
        let message = safe_error_message(&error);
        assert!(message.contains("signal 9"));
        assert!(!message.contains("canary-stderr"));
    }

    #[test]
    fn agent_text_in_an_error_is_cut_to_2_kib() {
        let long = "ж".repeat(AGENT_TEXT_MAX);
        for error in [
            AgentError::Other {
                message: long.clone(),
                retryable: false,
            },
            AgentError::Server(long.clone()),
            AgentError::InvalidRequest(long.clone()),
        ] {
            let message = safe_error_message(&error);
            assert!(message.len() <= AGENT_TEXT_MAX + 40, "{}", message.len());
            assert!(message.ends_with('ж'));
        }
        let short = AgentError::Server("busy".to_owned());
        assert_eq!(safe_error_message(&short), "the provider failed: busy");
    }
}
