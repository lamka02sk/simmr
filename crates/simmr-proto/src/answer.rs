//! Answers to needs-you items: [`Answer`] as clients send it, [`RecordedAnswer`] as the
//! journal and the views keep it.
//!
//! The two are separate types. An answer can carry a secret on the wire (a sudo password);
//! the recorded form has no field that could hold one. [`Answer`] does not implement
//! `Serialize`, and [`SecretString`] does not either, so no event, snapshot or delta can
//! embed one and still derive `Serialize`. Only [`AnswerItem`], a request body, serializes
//! an answer, through a serializer private to this crate that refuses human-readable formats
//! such as JSON. The secret goes to its one consumer through [`Answer::into_record`].

use serde::{Deserialize, Serialize, Serializer};

use crate::ids::{CommandId, NeedsYouRef};
use crate::secret::SecretString;
use crate::session::PermissionMode;

/// Request body that answers one needs-you item.
///
/// Wire-only, like [`Request`](crate::Request) and [`ClientMsg`](crate::ClientMsg) that
/// carry it: never embed it in a journal event, a snapshot or a delta. Record
/// [`Answer::into_record`] instead.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AnswerItem {
    /// Idempotency key.
    pub command: CommandId,
    /// The item being answered.
    pub item: NeedsYouRef,
    /// The answer.
    #[serde(serialize_with = "wire::serialize")]
    pub answer: Answer,
}

/// An answer as a client sends it.
///
/// `Debug` never shows a secret. The type does not implement `Serialize`, so it cannot be
/// written into the journal by accident: convert it with [`Answer::into_record`] first.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
pub enum Answer {
    /// Answer to a permission request.
    Permission(PermissionDecision),
    /// Answers to a question item, one per question, in the order the questions were asked.
    Question(Vec<QuestionAnswer>),
    /// Answer to a plan the agent wants to carry out.
    Plan(PlanDecision),
    /// A password for a command that needs one.
    Password {
        /// The password. Never journaled, logged or sent to an agent.
        #[serde(deserialize_with = "crate::secret::wire::deserialize")]
        secret: SecretString,
        /// How long the daemon may reuse it.
        scope: SecretScope,
    },
}

/// The serializer for [`Answer`], private to the crate so only wire types can use it.
mod wire {
    use super::{
        Answer, PermissionDecision, PlanDecision, QuestionAnswer, SecretScope, Serialize,
        Serializer,
    };
    use crate::secret::SecretString;

    /// Mirrors [`Answer`] by reference with the same encoding.
    #[derive(Serialize)]
    #[serde(rename = "Answer")]
    enum AnswerRef<'a> {
        Permission(&'a PermissionDecision),
        Question(&'a [QuestionAnswer]),
        Plan(&'a PlanDecision),
        Password {
            #[serde(serialize_with = "write_secret")]
            secret: &'a SecretString,
            scope: SecretScope,
        },
    }

    fn write_secret<S: Serializer>(secret: &&SecretString, s: S) -> Result<S::Ok, S::Error> {
        crate::secret::wire::serialize(secret, s)
    }

    pub(super) fn serialize<S: Serializer>(answer: &Answer, s: S) -> Result<S::Ok, S::Error> {
        match answer {
            Answer::Permission(d) => AnswerRef::Permission(d),
            Answer::Question(a) => AnswerRef::Question(a),
            Answer::Plan(d) => AnswerRef::Plan(d),
            Answer::Password { secret, scope } => AnswerRef::Password {
                secret,
                scope: *scope,
            },
        }
        .serialize(s)
    }
}

impl Answer {
    /// Splits the answer into what may be recorded and the secret, if it carried one.
    #[must_use]
    pub fn into_record(self) -> (RecordedAnswer, Option<SecretString>) {
        match self {
            Self::Permission(decision) => (RecordedAnswer::Permission(decision), None),
            Self::Question(answers) => (RecordedAnswer::Question(answers), None),
            Self::Plan(decision) => (RecordedAnswer::Plan(decision), None),
            Self::Password { secret, scope } => (RecordedAnswer::Password { scope }, Some(secret)),
        }
    }

    /// What may be recorded about this answer, leaving the answer itself untouched.
    #[must_use]
    pub fn to_record(&self) -> RecordedAnswer {
        match self {
            Self::Permission(decision) => RecordedAnswer::Permission(decision.clone()),
            Self::Question(answers) => RecordedAnswer::Question(answers.clone()),
            Self::Plan(decision) => RecordedAnswer::Plan(decision.clone()),
            Self::Password { scope, .. } => RecordedAnswer::Password { scope: *scope },
        }
    }

    /// Whether this answer carries a secret, which restricts who may send it.
    #[must_use]
    pub const fn carries_secret(&self) -> bool {
        matches!(self, Self::Password { .. })
    }
}

impl From<Answer> for RecordedAnswer {
    fn from(answer: Answer) -> Self {
        answer.into_record().0
    }
}

/// An answer as the journal, the views and the audit trail keep it. Holds no secrets.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum RecordedAnswer {
    /// Answer to a permission request, in full: the exact command allowed is the audit record.
    Permission(PermissionDecision),
    /// Answers to a question item.
    Question(Vec<QuestionAnswer>),
    /// Answer to a plan.
    Plan(PlanDecision),
    /// A password was given; only its scope is recorded.
    Password {
        /// How long the daemon may reuse it.
        scope: SecretScope,
    },
}

/// The user's decision on a permission request.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum PermissionDecision {
    /// Allow this one call.
    AllowOnce,
    /// Allow this call and later ones that match, for the rest of the chat or task.
    AllowAlways {
        /// Which later calls count as the same.
        matcher: RuleMatcher,
    },
    /// Deny the call. The agent continues its turn.
    Deny {
        /// What the agent is told; a default is used when absent.
        message: Option<String>,
    },
}

/// Which tool calls a permission rule covers.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum RuleMatcher {
    /// Exactly this command, not a prefix of it.
    ExactCommand(String),
    /// Edits and writes under this path.
    PathUnder(String),
    /// One tool of one MCP server.
    McpTool {
        /// The server's name.
        server: String,
        /// The tool's name.
        tool: String,
    },
}

/// The answer to one question of a question item.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum QuestionAnswer {
    /// Indices of the chosen options. One for a single-choice question.
    Choices(Vec<u32>),
    /// Free text instead of a listed option.
    Text(String),
}

/// The user's decision on a plan.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlanDecision {
    /// Whether the agent may carry the plan out.
    pub approve: bool,
    /// The permission mode to continue in when approved.
    pub then_mode: PermissionMode,
    /// A note for the agent, such as what to change in the plan.
    pub note: Option<String>,
}

/// How long the daemon may reuse a password.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum SecretScope {
    /// Only for the command that asked.
    ThisCommand,
    /// For the rest of this chat or task, on this host.
    RestOfChatOrTask,
}

#[cfg(test)]
mod tests {
    use uuid::Uuid;

    use super::*;
    use crate::ids::{HostId, NeedsYouId};

    const CANARY: &str = "canary-pw-7Hq2xZ";

    fn password_answer() -> Answer {
        Answer::Password {
            secret: SecretString::new(CANARY.to_owned()),
            scope: SecretScope::ThisCommand,
        }
    }

    fn contains(haystack: &[u8], needle: &str) -> bool {
        haystack
            .windows(needle.len())
            .any(|w| w == needle.as_bytes())
    }

    #[test]
    fn the_wire_answer_carries_the_secret() {
        let item = AnswerItem {
            command: CommandId::from_uuid(Uuid::nil()),
            item: NeedsYouRef::new(HostId::LOCAL, NeedsYouId::from_uuid(Uuid::nil())),
            answer: password_answer(),
        };
        let bytes = rmp_serde::to_vec_named(&item).unwrap();
        assert!(contains(&bytes, CANARY), "the daemon needs the password");
        assert_eq!(rmp_serde::from_slice::<AnswerItem>(&bytes).unwrap(), item);
        assert!(!format!("{item:?}").contains(CANARY), "Debug is redacted");
    }

    #[test]
    fn a_password_cannot_be_dumped_as_json() {
        let item = AnswerItem {
            command: CommandId::from_uuid(Uuid::nil()),
            item: NeedsYouRef::new(HostId::LOCAL, NeedsYouId::from_uuid(Uuid::nil())),
            answer: password_answer(),
        };
        let err = serde_json::to_string(&item).unwrap_err();
        assert!(!err.to_string().contains(CANARY));
    }

    #[test]
    fn converting_to_a_recorded_answer_drops_the_secret() {
        let (recorded, secret) = password_answer().into_record();

        assert_eq!(secret.as_ref().map(SecretString::expose), Some(CANARY));
        assert_eq!(
            recorded,
            RecordedAnswer::Password {
                scope: SecretScope::ThisCommand
            }
        );
        assert_eq!(password_answer().to_record(), recorded);
        assert_eq!(RecordedAnswer::from(password_answer()), recorded);

        let packed = rmp_serde::to_vec_named(&recorded).unwrap();
        let json = serde_json::to_vec(&recorded).unwrap();
        assert!(!contains(&packed, CANARY));
        assert!(!contains(&json, CANARY));
        assert!(!format!("{recorded:?}").contains(CANARY));
    }

    #[test]
    fn answers_without_secrets_are_recorded_in_full() {
        let answers = [
            Answer::Permission(PermissionDecision::AllowAlways {
                matcher: RuleMatcher::ExactCommand("cargo test".to_owned()),
            }),
            Answer::Question(vec![
                QuestionAnswer::Choices(vec![1]),
                QuestionAnswer::Text("blue".to_owned()),
            ]),
            Answer::Plan(PlanDecision {
                approve: true,
                then_mode: PermissionMode::AcceptEdits,
                note: None,
            }),
        ];
        for answer in answers {
            assert!(!answer.carries_secret());
            let (recorded, secret) = answer.clone().into_record();
            assert!(secret.is_none());
            let item = AnswerItem {
                command: CommandId::from_uuid(Uuid::nil()),
                item: NeedsYouRef::new(HostId::LOCAL, NeedsYouId::from_uuid(Uuid::nil())),
                answer,
            };
            let wire = serde_json::to_value(&item).unwrap();
            let kept = serde_json::to_value(&recorded).unwrap();
            assert_eq!(
                wire["answer"], kept,
                "same shape on the wire and in the journal"
            );
        }
    }
}
