//! Golden tests of the Claude Code stream parser.
//!
//! Each file in `tests/golden/` holds, one JSON object per line, the [`DriverEvent`]s the
//! parser must emit for the recorded session of the same name in `tests/fixtures/`, fed
//! as `common::replay` describes. The per-session tests are ignored until the parser is
//! written; the tests that check the files themselves always run.
//!
//! A recorded session without a golden file is listed, with the reason, in
//! `tests/golden/no_golden.json`.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "test helpers panic on failure by design"
)]

mod common;

use std::collections::BTreeMap;
use std::fs;

use simmr_driver::DriverEvent;

/// Compares the parser's events for one recorded session with its golden file, and on a
/// mismatch names the first differing event.
fn check(name: &str) {
    let entries = common::read_fixture(name);
    let actual = common::replay(&entries).unwrap_or_else(|err| panic!("{name}: {err}"));
    let expected = common::read_golden(name);
    for (n, (a, e)) in actual.iter().zip(&expected).enumerate() {
        assert_eq!(a, e, "{name}: event {} differs", n + 1);
    }
    assert_eq!(
        actual.len(),
        expected.len(),
        "{name}: {} events, expected {}",
        actual.len(),
        expected.len()
    );
}

macro_rules! golden {
    ($($test:ident => $file:literal,)*) => {
        $(
            #[test]
            #[ignore = "the Claude Code stream parser is not written yet"]
            fn $test() {
                check($file);
            }
        )*

        /// The golden files that have a test above.
        const TESTED: &[&str] = &[$($file),*];
    };
}

golden! {
    ask_user_question => "ask_user_question.jsonl",
    close_stdin_midturn => "close_stdin_midturn.jsonl",
    effort_settings => "effort_settings.jsonl",
    env_nesting_claude_code_entrypoint => "env_nesting_CLAUDE_CODE_ENTRYPOINT.jsonl",
    env_nesting_claude_code_child_session => "env_nesting_CLAUDE_CODE_CHILD_SESSION.jsonl",
    env_nesting_claudecode => "env_nesting_CLAUDECODE.jsonl",
    env_nesting_claude_code_session_id => "env_nesting_CLAUDE_CODE_SESSION_ID.jsonl",
    env_nesting_claude_effort => "env_nesting_CLAUDE_EFFORT.jsonl",
    env_nesting_clean => "env_nesting_clean.jsonl",
    error_invalid_model => "error_invalid_model.jsonl",
    error_killed => "error_killed.jsonl",
    error_malformed_stray_control_response => "error_malformed_stray_control_response.jsonl",
    error_malformed_unknown_control_subtype => "error_malformed_unknown_control_subtype.jsonl",
    error_malformed_unknown_type => "error_malformed_unknown_type.jsonl",
    error_sigterm => "error_sigterm.jsonl",
    error_tool_fails => "error_tool_fails.jsonl",
    interrupt_text => "interrupt_text.jsonl",
    interrupt_thinking => "interrupt_thinking.jsonl",
    interrupt_tool => "interrupt_tool.jsonl",
    interrupt_tool_v2_1_337 => "interrupt_tool.v2.1.337.jsonl",
    interrupt_tool_v2_1_339 => "interrupt_tool.v2.1.339.jsonl",
    mcp_and_system_prompt => "mcp_and_system_prompt.jsonl",
    model_and_effort => "model_and_effort.jsonl",
    multi_turn => "multi_turn.jsonl",
    permission_always_allow => "permission_always_allow.jsonl",
    permission_cancelled_by_interrupt => "permission_cancelled_by_interrupt.jsonl",
    permission_cancelled_by_interrupt_v2_1_337 => "permission_cancelled_by_interrupt.v2.1.337.jsonl",
    permission_cancelled_by_interrupt_v2_1_339 => "permission_cancelled_by_interrupt.v2.1.339.jsonl",
    permission_error_response => "permission_error_response.jsonl",
    permission_mode_bypass => "permission_mode_bypass.jsonl",
    permission_mode_name_dontask => "permission_mode_name_dontAsk.jsonl",
    permission_modes => "permission_modes.jsonl",
    permission_mode_switch_to_bypass => "permission_mode_switch_to_bypass.jsonl",
    permissions_answers => "permissions_answers.jsonl",
    permissions_answers_v2_1_337 => "permissions_answers.v2.1.337.jsonl",
    permissions_answers_v2_1_339 => "permissions_answers.v2.1.339.jsonl",
    plain_turn => "plain_turn.jsonl",
    plain_turn_no_partials => "plain_turn_no_partials.jsonl",
    plain_turn_v2_1_337 => "plain_turn.v2.1.337.jsonl",
    plain_turn_v2_1_339 => "plain_turn.v2.1.339.jsonl",
    plan_exit_allow => "plan_exit_allow.jsonl",
    resume_after_sigkill_a => "resume_after_sigkill_a.jsonl",
    resume_after_sigkill_b => "resume_after_sigkill_b.jsonl",
    resume_after_sigterm_a => "resume_after_sigterm_a.jsonl",
    resume_after_sigterm_b => "resume_after_sigterm_b.jsonl",
    resume_a => "resume_a.jsonl",
    resume_b => "resume_b.jsonl",
    resume_fork => "resume_fork.jsonl",
    session_id_flag => "session_id_flag.jsonl",
    thinking_display => "thinking_display.jsonl",
    tool_calls => "tool_calls.jsonl",
    usage_and_compact => "usage_and_compact.jsonl",
    usage_get_usage_full_shape => "usage_get_usage_full_shape.jsonl",
    user_array_content => "user_array_content.jsonl",
}

fn no_golden() -> BTreeMap<String, String> {
    let text = fs::read_to_string(common::golden_dir().join("no_golden.json")).unwrap();
    serde_json::from_str(&text).unwrap()
}

#[test]
fn every_golden_file_parses_and_round_trips() {
    for name in common::jsonl_names(&common::golden_dir()) {
        let lines = common::read_jsonl(&common::golden_dir().join(&name));
        assert!(!lines.is_empty(), "{name} is empty");
        for (n, value) in lines.into_iter().enumerate() {
            let event: DriverEvent = serde_json::from_value(value.clone())
                .unwrap_or_else(|err| panic!("{name}:{}: {err}", n + 1));
            assert_eq!(
                serde_json::to_value(&event).unwrap(),
                value,
                "{name}:{}: the line has fields the event type does not",
                n + 1
            );
        }
        assert!(
            matches!(
                common::read_golden(&name).last(),
                Some(DriverEvent::SessionEnded { .. })
            ),
            "{name} must end with SessionEnded"
        );
    }
}

#[test]
fn every_fixture_has_a_golden_file_or_a_reason() {
    let fixtures = common::jsonl_names(&common::fixtures_dir());
    let goldens = common::jsonl_names(&common::golden_dir());
    let skipped = no_golden();
    assert!(!fixtures.is_empty());
    for name in &fixtures {
        let has_golden = goldens.contains(name);
        let reason = skipped.get(name);
        assert!(
            has_golden != reason.is_some(),
            "{name} needs exactly one of a golden file and a no-golden reason"
        );
        if let Some(reason) = reason {
            assert!(!reason.trim().is_empty(), "{name} has an empty reason");
        }
    }
    for name in goldens.iter().chain(skipped.keys()) {
        assert!(fixtures.contains(name), "{name} names no recorded session");
    }
}

#[test]
fn every_golden_file_has_a_test() {
    let goldens = common::jsonl_names(&common::golden_dir());
    let mut tested: Vec<String> = TESTED.iter().map(|name| (*name).to_owned()).collect();
    tested.sort();
    assert_eq!(tested, goldens);
}
