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

use serde_json::{Value, json};
use simmr_driver::{AgentReply, DEFAULT_DENY_MESSAGE, DriverError, DriverResult, TurnInput};
use simmr_proto::{MessagePart, QuestionAnswer};

/// The `user` line for `input`.
///
/// Text parts become text blocks in order. Other parts are refused: this driver
/// delivers text only.
///
/// # Errors
///
/// [`DriverError::Unsupported`] for any part that is not text.
pub fn user_line(input: &TurnInput) -> DriverResult<Value> {
    let mut blocks = Vec::with_capacity(input.parts.len());
    for part in &input.parts {
        match part {
            MessagePart::Text { text } => blocks.push(json!({"type": "text", "text": text})),
            _ => {
                return Err(DriverError::Unsupported("message parts other than text"));
            }
        }
    }
    Ok(json!({
        "type": "user",
        "message": {"role": "user", "content": blocks},
        "parent_tool_use_id": null,
        "session_id": "",
        "uuid": input.id.as_uuid().to_string(),
    }))
}

/// The `control_response` line answering the CLI's request `request_id`, whose tool
/// input was `input`, with `reply`.
///
/// # Errors
///
/// [`DriverError::ReplyMismatch`] when answers do not fit the questions of `input`.
pub fn reply_line(request_id: &str, input: &Value, reply: &AgentReply) -> DriverResult<Value> {
    let response = match reply {
        AgentReply::Allow => json!({"behavior": "allow", "updatedInput": input}),
        AgentReply::Deny { message } => json!({
            "behavior": "deny",
            "message": non_empty(message.as_deref()),
        }),
        AgentReply::Answers(answers) => {
            json!({
                "behavior": "allow",
                "updatedInput": with_answers(input, answers)?,
            })
        }
        AgentReply::Plan { approve: true, .. } => {
            json!({"behavior": "allow", "updatedInput": input})
        }
        AgentReply::Plan {
            approve: false,
            note,
            ..
        } => json!({
            "behavior": "deny",
            "message": non_empty(note.as_deref()),
        }),
    };
    Ok(json!({
        "type": "control_response",
        "response": {
            "subtype": "success",
            "request_id": request_id,
            "response": response,
        },
    }))
}

/// The `control_response` line refusing a CLI request the driver cannot answer, so the
/// CLI does not wait for one.
#[must_use]
pub fn error_line(request_id: &str, message: &str) -> Value {
    json!({
        "type": "control_response",
        "response": {
            "subtype": "error",
            "request_id": request_id,
            "error": message,
        },
    })
}

/// The input with an `answers` map, one entry per question, from the answers in order.
fn with_answers(input: &Value, answers: &[QuestionAnswer]) -> DriverResult<Value> {
    let questions = input
        .get("questions")
        .and_then(Value::as_array)
        .ok_or_else(|| DriverError::ReplyMismatch("the request has no questions".to_owned()))?;
    if questions.len() != answers.len() {
        return Err(DriverError::ReplyMismatch(format!(
            "{} answers for {} questions",
            answers.len(),
            questions.len()
        )));
    }
    let mut map = serde_json::Map::new();
    for (question, answer) in questions.iter().zip(answers) {
        let text = question
            .get("question")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned();
        let label = match answer {
            QuestionAnswer::Choices(choices) => {
                let options = question
                    .get("options")
                    .and_then(Value::as_array)
                    .map(Vec::as_slice)
                    .unwrap_or_default();
                let mut labels = Vec::with_capacity(choices.len());
                for choice in choices {
                    let option = usize::try_from(*choice)
                        .ok()
                        .and_then(|choice| options.get(choice))
                        .ok_or_else(|| {
                            DriverError::ReplyMismatch(format!("answer {choice} names no option"))
                        })?;
                    labels.push(
                        option
                            .get("label")
                            .and_then(Value::as_str)
                            .unwrap_or_default()
                            .to_owned(),
                    );
                }
                labels.join(", ")
            }
            QuestionAnswer::Text(text) => text.clone(),
        };
        if map.insert(text.clone(), Value::String(label)).is_some() {
            return Err(DriverError::ReplyMismatch(
                "two questions have the same text".to_owned(),
            ));
        }
    }
    let mut updated = input.clone();
    if let Some(object) = updated.as_object_mut() {
        object.insert("answers".to_owned(), Value::Object(map));
    }
    Ok(updated)
}

/// A non-empty message, or the default deny message.
fn non_empty(message: Option<&str>) -> &str {
    message
        .filter(|message| !message.is_empty())
        .unwrap_or(DEFAULT_DENY_MESSAGE)
}

#[cfg(test)]
mod tests {
    use simmr_driver::InputId;
    use uuid::Uuid;

    use super::*;

    fn input(parts: Vec<MessagePart>) -> TurnInput {
        TurnInput {
            id: InputId::from_uuid(Uuid::from_u128(7)),
            parts,
        }
    }

    #[test]
    fn text_parts_become_ordered_blocks() {
        let line = user_line(&input(vec![
            MessagePart::Text {
                text: "first".to_owned(),
            },
            MessagePart::Text {
                text: "second".to_owned(),
            },
        ]))
        .unwrap();
        assert_eq!(line["type"], "user");
        assert_eq!(
            line["message"]["content"],
            json!([
                {"type": "text", "text": "first"},
                {"type": "text", "text": "second"},
            ])
        );
        assert_eq!(line["uuid"], "00000000-0000-0000-0000-000000000007");
    }

    #[test]
    fn other_parts_are_refused() {
        let err = user_line(&input(vec![MessagePart::Skill {
            skill: simmr_proto::SkillRef {
                name: "review".to_owned(),
            },
        }]))
        .unwrap_err();
        assert!(matches!(err, DriverError::Unsupported(_)), "{err}");
    }

    #[test]
    fn allow_echoes_the_input_and_deny_always_has_a_message() {
        let original = json!({"file_path": "/tmp/a"});
        let allow = reply_line("r1", &original, &AgentReply::Allow).unwrap();
        assert_eq!(allow["response"]["response"]["behavior"], "allow");
        assert_eq!(allow["response"]["response"]["updatedInput"], original);

        let deny = reply_line(
            "r1",
            &original,
            &AgentReply::Deny {
                message: Some(String::new()),
            },
        )
        .unwrap();
        assert_eq!(deny["response"]["response"]["behavior"], "deny");
        assert_eq!(
            deny["response"]["response"]["message"],
            DEFAULT_DENY_MESSAGE
        );
    }

    #[test]
    fn question_answers_join_multi_select_labels() {
        let original = json!({
            "questions": [
                {"question": "Colour?", "options": [{"label": "Red"}, {"label": "Blue"}]},
                {"question": "Size?", "options": [{"label": "S"}, {"label": "M"}, {"label": "L"}]},
                {"question": "Why?", "options": []},
            ]
        });
        let line = reply_line(
            "r1",
            &original,
            &AgentReply::Answers(vec![
                QuestionAnswer::Choices(vec![1]),
                QuestionAnswer::Choices(vec![0, 2]),
                QuestionAnswer::Text("because".to_owned()),
            ]),
        )
        .unwrap();
        assert_eq!(
            line["response"]["response"]["updatedInput"]["answers"],
            json!({"Colour?": "Blue", "Size?": "S, L", "Why?": "because"})
        );
        assert_eq!(
            line["response"]["response"]["updatedInput"]["questions"],
            original["questions"]
        );
    }

    #[test]
    fn answers_that_do_not_fit_are_refused() {
        let original = json!({"questions": [{"question": "Q", "options": [{"label": "A"}]}]});
        for reply in [
            AgentReply::Answers(vec![]),
            AgentReply::Answers(vec![QuestionAnswer::Choices(vec![4])]),
        ] {
            assert!(matches!(
                reply_line("r1", &original, &reply),
                Err(DriverError::ReplyMismatch(_))
            ));
        }
        assert!(matches!(
            reply_line("r1", &json!({}), &AgentReply::Answers(vec![])),
            Err(DriverError::ReplyMismatch(_))
        ));
        // Two questions with the same text cannot be told apart in the answers map.
        let twice = json!({"questions": [
            {"question": "Q", "options": [{"label": "A"}]},
            {"question": "Q", "options": [{"label": "B"}]},
        ]});
        assert!(matches!(
            reply_line(
                "r1",
                &twice,
                &AgentReply::Answers(vec![
                    QuestionAnswer::Choices(vec![0]),
                    QuestionAnswer::Choices(vec![0]),
                ]),
            ),
            Err(DriverError::ReplyMismatch(_))
        ));
    }

    #[test]
    fn plan_approval_allows_and_rejection_denies_with_the_note() {
        let original = json!({"plan": "# Do it"});
        let approve = reply_line(
            "r1",
            &original,
            &AgentReply::Plan {
                approve: true,
                then_mode: Some(simmr_proto::PermissionMode::AcceptEdits),
                note: None,
            },
        )
        .unwrap();
        assert_eq!(approve["response"]["response"]["behavior"], "allow");
        let reject = reply_line(
            "r1",
            &original,
            &AgentReply::Plan {
                approve: false,
                then_mode: None,
                note: Some("change the second step".to_owned()),
            },
        )
        .unwrap();
        assert_eq!(
            reject["response"]["response"]["message"],
            "change the second step"
        );
    }
}
