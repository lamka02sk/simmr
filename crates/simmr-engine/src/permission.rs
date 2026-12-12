//! Permission modes, answers and "allow always" rules.
//!
//! Permission prompts guard against mistakes, not attacks: an agent allowed to run
//! arbitrary commands is the user. The records below still say, for every answer, who
//! gave it.
//!
//! # Modes
//!
//! The chat box's mode is a [`PermissionMode`], the same type the driver takes; each
//! driver maps it to its agent's own mode (Claude Code: `default`, `acceptEdits`, `plan`,
//! `bypassPermissions`). The engine's part:
//!
//! | When | Rule |
//! | --- | --- |
//! | `StartChat`, `ConfigureSession` | The mode must be in the agent's [`Capabilities::modes`]; otherwise [`EngineError::ModeRefused`] and nothing is journaled ([`check_mode`]). A driver that cannot express a mode leaves it out of the list rather than run a looser one. |
//! | Applying a mode | Between turns only, with [`SessionControl::configure`](simmr_driver::SessionControl::configure). Switching to [`PermissionMode::FullAccess`] restarts the agent with resume inside the driver; the engine does nothing special. |
//! | Plan approved | The answer names the mode to continue in; the driver applies it after the agent leaves plan mode, and the engine journals `chat.config_set` with that mode in the same commit as the answer, so the chat box shows it. |
//! | The agent reports a mode | `ConfigChanged { mode }` becomes `session.config_changed` when it differs from what the engine knows. |
//!
//! # Answers
//!
//! [`check_answer`] decides whether an answer fits its item; [`agent_reply`] turns a
//! recorded answer into what the driver sends:
//!
//! | Item | Answer | Agent reply |
//! | --- | --- | --- |
//! | Permission | `AllowOnce` | [`AgentReply::Allow`] |
//! | Permission | `AllowAlways { matcher }` | [`AgentReply::Allow`], and a rule from then on |
//! | Permission | `Deny { message }` | [`AgentReply::Deny`]; the driver sends [`DEFAULT_DENY_MESSAGE`](simmr_driver::DEFAULT_DENY_MESSAGE) when the message is absent or empty |
//! | Question | one [`QuestionAnswer`] per question, choices in range, one choice unless the question is multi-select | [`AgentReply::Answers`] |
//! | Plan | [`PlanDecision`](simmr_proto::PlanDecision) | [`AgentReply::Plan`], `then_mode` only when approving |
//! | any | `Password` | refused: no item asks for one in this version, and the value is dropped at once |
//!
//! # Text the agent controls
//!
//! A request's subject (the command, the path, the tool), its title and its reason come
//! from the agent, and the agent reads files and web pages anyone may have written. The
//! engine journals them **raw**, as the agent sent them: a matcher compares the exact
//! subject, and the user must be able to see exactly what was asked. Only chat titles are
//! normalised ([`normalize_title`](crate::lifecycle::normalize_title)). Clients must
//! therefore show control characters and bidirectional overrides and isolates in these
//! fields visibly (as escapes or symbols), never apply them, so that `rm -rf ~` cannot be
//! shown as something else.
//!
//! # "Allow always in this chat"
//!
//! The answer is journaled as it is: `needs_you.answered { by, answer: Permission(AllowAlways
//! { matcher }) }`. The `permission_rules` projection turns that event into a rule row
//! named by the event's id, scoped to the item's chat. The engine keeps the same rules in a
//! [`RuleSet`], restored from the journal at start. Rules are never handed to the agent
//! and never written to its settings: the agent asks every time, and the engine answers.
//!
//! When a later [`DriverEvent::PermissionRequested`](simmr_driver::DriverEvent::PermissionRequested)
//! in the same chat matches a rule ([`RuleSet::find`]), the engine commits, in one commit:
//!
//! 1. `needs_you.raised` as for any request, actor [`Actor::Agent`](simmr_store::Actor::Agent);
//! 2. `needs_you.answered { by: Answerer::Rule, answer: Permission(AllowOnce) }`, actor
//!    [`Actor::Rule { created_by }`](simmr_store::Actor::Rule) naming the rule's event.
//!
//! It then sends [`AgentReply::Allow`]. The transcript shows the item answered by the rule
//! ("allowed by rule"), and the chat never shows it as waiting, because both events land in
//! the same commit. A user's answer records [`Actor::User`](simmr_store::Actor::User) and
//! the device's [`Answerer`](simmr_proto::Answerer); together these are the audit trail.
//!
//! # Matchers
//!
//! Deliberately small; [`matches()`] is the whole grammar:
//!
//! - [`RuleMatcher::ExactCommand`]: a [`ToolKind::Run`] request whose subject is exactly
//!   the string, byte for byte. No prefix, no trimming, no shell parsing: `cargo test` does
//!   not cover `cargo test --release` or `cargo test; rm -rf ~`.
//! - [`RuleMatcher::PathUnder`]: a [`ToolKind::Edit`] or [`ToolKind::Write`] request whose
//!   subject is the path or lies below it. Both must be absolute; they are compared by
//!   components, so `/src/a` does not cover `/src/ab`; a path with `..` never matches.
//! - [`RuleMatcher::McpTool`]: a [`ToolKind::Mcp`] request for exactly that server and tool.
//!
//! Anything else never matches. [`default_matcher`] is what the UI offers for "always".

use std::path::{Component, Path};

use simmr_driver::{AgentReply, Capabilities};
use simmr_proto::{
    ChatId, EventId, NeedsYouKind, PermissionDecision, PermissionMode, QuestionAnswer,
    RecordedAnswer, RuleMatcher, ToolKind,
};

use crate::error::EngineError;

/// Checks that the agent supports `mode`.
///
/// # Errors
///
/// [`EngineError::ModeRefused`] when it is not in [`Capabilities::modes`].
pub fn check_mode(mode: PermissionMode, caps: &Capabilities) -> Result<(), EngineError> {
    if caps.modes.contains(&mode) {
        Ok(())
    } else {
        Err(EngineError::ModeRefused { mode })
    }
}

/// Whether `matcher` covers a request to use `tool` on `subject`. See the
/// [module documentation](self) for the grammar.
#[must_use]
pub fn matches(matcher: &RuleMatcher, tool: &ToolKind, subject: &str) -> bool {
    match (matcher, tool) {
        (RuleMatcher::ExactCommand(command), ToolKind::Run) => command == subject,
        (RuleMatcher::PathUnder(root), ToolKind::Edit | ToolKind::Write) => {
            path_under(Path::new(subject), Path::new(root))
        }
        (RuleMatcher::McpTool { server, tool }, ToolKind::Mcp { server: s, tool: t }) => {
            server == s && tool == t
        }
        _ => false,
    }
}

/// Whether `path` is `root` or below it, comparing components. Both must be absolute and
/// free of `..`.
fn path_under(path: &Path, root: &Path) -> bool {
    let plain = |p: &Path| {
        p.is_absolute()
            && p.components()
                .all(|c| !matches!(c, Component::ParentDir | Component::Prefix(_)))
    };
    if !plain(path) || !plain(root) {
        return false;
    }
    let mut path = path.components().filter(|c| *c != Component::CurDir);
    root.components()
        .filter(|c| *c != Component::CurDir)
        .all(|part| path.next() == Some(part))
}

/// The matcher the UI offers for "always allow" on a request, or `None` when "always" is
/// not offered for that kind of tool.
#[must_use]
pub fn default_matcher(tool: &ToolKind, subject: &str) -> Option<RuleMatcher> {
    match tool {
        ToolKind::Run => Some(RuleMatcher::ExactCommand(subject.to_owned())),
        ToolKind::Edit | ToolKind::Write => Some(RuleMatcher::PathUnder(subject.to_owned())),
        ToolKind::Mcp { server, tool } => Some(RuleMatcher::McpTool {
            server: server.clone(),
            tool: tool.clone(),
        }),
        ToolKind::Read
        | ToolKind::Search
        | ToolKind::Fetch
        | ToolKind::Subagent
        | ToolKind::Ask
        | ToolKind::Plan
        | ToolKind::Other(_) => None,
    }
}

/// Checks that `answer` fits the item `kind`, and that a plan's mode is one the agent
/// supports.
///
/// # Errors
///
/// [`EngineError::AnswerMismatch`] for an answer of another kind, the wrong number of
/// question answers, a choice out of range or given twice, several choices for a
/// single-choice question, or an "always" matcher that does not cover the request it
/// answers; [`EngineError::ModeRefused`] for a plan approved into an unsupported mode;
/// [`EngineError::Unsupported`] for a password, and for full access as a plan's next mode.
pub fn check_answer(
    kind: &NeedsYouKind,
    answer: &RecordedAnswer,
    caps: &Capabilities,
) -> Result<(), EngineError> {
    match (kind, answer) {
        (_, RecordedAnswer::Password { .. }) => Err(EngineError::Unsupported("a password answer")),
        (NeedsYouKind::Permission { tool, subject, .. }, RecordedAnswer::Permission(decision)) => {
            match decision {
                PermissionDecision::AllowAlways { matcher } if !matches(matcher, tool, subject) => {
                    Err(EngineError::AnswerMismatch(
                        "the rule does not cover the request it answers",
                    ))
                }
                PermissionDecision::AllowOnce
                | PermissionDecision::AllowAlways { .. }
                | PermissionDecision::Deny { .. } => Ok(()),
            }
        }
        (NeedsYouKind::Question { questions }, RecordedAnswer::Question(answers)) => {
            if questions.len() != answers.len() {
                return Err(EngineError::AnswerMismatch("one answer per question"));
            }
            for (question, answer) in questions.iter().zip(answers) {
                match answer {
                    QuestionAnswer::Choices(choices) => {
                        if choices.is_empty() || (!question.multi_select && choices.len() > 1) {
                            return Err(EngineError::AnswerMismatch(
                                "a question takes one choice unless it is multi-select",
                            ));
                        }
                        let mut unique = choices.clone();
                        unique.sort_unstable();
                        unique.dedup();
                        if unique.len() != choices.len() {
                            return Err(EngineError::AnswerMismatch("a choice given twice"));
                        }
                        let count = question.options.len();
                        if choices
                            .iter()
                            .any(|&c| usize::try_from(c).map_or(true, |c| c >= count))
                        {
                            return Err(EngineError::AnswerMismatch("no such option"));
                        }
                    }
                    QuestionAnswer::Text(text) => {
                        if text.trim().is_empty() {
                            return Err(EngineError::AnswerMismatch("an empty answer"));
                        }
                    }
                }
            }
            Ok(())
        }
        (NeedsYouKind::Plan { .. }, RecordedAnswer::Plan(decision)) => {
            if decision.approve {
                if decision.then_mode == PermissionMode::FullAccess {
                    // Full access restarts the agent, and the agent refuses that inside
                    // an answer to its plan request.
                    return Err(EngineError::Unsupported(
                        "full access as a plan's next mode; it needs a restart",
                    ));
                }
                check_mode(decision.then_mode, caps)
            } else {
                Ok(())
            }
        }
        (
            NeedsYouKind::Permission { .. }
            | NeedsYouKind::Question { .. }
            | NeedsYouKind::Plan { .. },
            RecordedAnswer::Permission(_) | RecordedAnswer::Question(_) | RecordedAnswer::Plan(_),
        ) => Err(EngineError::AnswerMismatch(
            "the answer is for another kind of item",
        )),
    }
}

/// What the driver sends for a recorded answer; `None` for a password, which never goes to
/// an agent.
#[must_use]
pub fn agent_reply(answer: &RecordedAnswer) -> Option<AgentReply> {
    match answer {
        RecordedAnswer::Permission(PermissionDecision::AllowOnce)
        | RecordedAnswer::Permission(PermissionDecision::AllowAlways { .. }) => {
            Some(AgentReply::Allow)
        }
        RecordedAnswer::Permission(PermissionDecision::Deny { message }) => {
            Some(AgentReply::Deny {
                message: message.clone(),
            })
        }
        RecordedAnswer::Question(answers) => Some(AgentReply::Answers(answers.clone())),
        RecordedAnswer::Plan(decision) => Some(AgentReply::Plan {
            approve: decision.approve,
            then_mode: decision.approve.then_some(decision.then_mode),
            note: decision.note.clone(),
        }),
        RecordedAnswer::Password { .. } => None,
    }
}

/// One "allow always" rule.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PermissionRule {
    /// The `needs_you.answered` event that made it; the rule's name in the journal and in
    /// [`Actor::Rule`](simmr_store::Actor::Rule).
    pub created_by: EventId,
    /// The chat it applies in.
    pub chat: ChatId,
    /// What it covers.
    pub matcher: RuleMatcher,
}

/// The rules the engine answers with, in the order they were made.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RuleSet {
    rules: Vec<PermissionRule>,
}

impl RuleSet {
    /// An empty set.
    #[must_use]
    pub const fn new() -> Self {
        Self { rules: Vec::new() }
    }

    /// Adds a rule. A rule whose event is already known is ignored, so folding the journal
    /// twice is harmless.
    pub fn insert(&mut self, rule: PermissionRule) {
        if !self.rules.iter().any(|r| r.created_by == rule.created_by) {
            self.rules.push(rule);
        }
    }

    /// The oldest rule of `chat` that covers a request to use `tool` on `subject`.
    #[must_use]
    pub fn find(&self, chat: ChatId, tool: &ToolKind, subject: &str) -> Option<&PermissionRule> {
        self.rules
            .iter()
            .find(|rule| rule.chat == chat && matches(&rule.matcher, tool, subject))
    }

    /// Drops the rules of a chat, when it is archived.
    pub fn remove_chat(&mut self, chat: ChatId) {
        self.rules.retain(|rule| rule.chat != chat);
    }

    /// How many rules there are.
    #[must_use]
    pub fn len(&self) -> usize {
        self.rules.len()
    }

    /// Whether there are none.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.rules.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use simmr_driver::FakeDriver;
    use simmr_proto::{PlanDecision, Question, QuestionOption, SecretScope};
    use uuid::Uuid;

    use super::*;

    fn run(command: &str) -> RuleMatcher {
        RuleMatcher::ExactCommand(command.to_owned())
    }

    #[test]
    fn exact_commands_match_exactly() {
        assert!(matches(&run("cargo test"), &ToolKind::Run, "cargo test"));
        for other in [
            "cargo test --release",
            "cargo test; rm -rf ~",
            " cargo test",
            "cargo",
        ] {
            assert!(
                !matches(&run("cargo test"), &ToolKind::Run, other),
                "{other}"
            );
        }
        assert!(!matches(&run("cargo test"), &ToolKind::Edit, "cargo test"));
    }

    #[test]
    fn paths_match_by_component_and_never_with_dot_dot() {
        let under = RuleMatcher::PathUnder("/work/src".to_owned());
        assert!(matches(&under, &ToolKind::Edit, "/work/src"));
        assert!(matches(&under, &ToolKind::Write, "/work/src/lib.rs"));
        assert!(matches(&under, &ToolKind::Edit, "/work/./src/a/b.rs"));
        assert!(!matches(&under, &ToolKind::Edit, "/work/srcx/lib.rs"));
        assert!(!matches(&under, &ToolKind::Edit, "/work/src/../secrets"));
        assert!(!matches(&under, &ToolKind::Edit, "work/src/lib.rs"));
        assert!(!matches(&under, &ToolKind::Run, "/work/src/lib.rs"));
        let relative = RuleMatcher::PathUnder("src".to_owned());
        assert!(!matches(&relative, &ToolKind::Edit, "src/lib.rs"));
    }

    #[test]
    fn mcp_rules_name_one_tool_of_one_server() {
        let rule = RuleMatcher::McpTool {
            server: "simmr".to_owned(),
            tool: "ask".to_owned(),
        };
        let tool = |server: &str, tool: &str| ToolKind::Mcp {
            server: server.to_owned(),
            tool: tool.to_owned(),
        };
        assert!(matches(&rule, &tool("simmr", "ask"), "anything"));
        assert!(!matches(&rule, &tool("simmr", "tell"), "anything"));
        assert!(!matches(&rule, &tool("other", "ask"), "anything"));
    }

    #[test]
    fn the_default_matcher_covers_its_own_request() {
        let cases = [
            (ToolKind::Run, "npm test"),
            (ToolKind::Edit, "/work/a.rs"),
            (
                ToolKind::Mcp {
                    server: "s".to_owned(),
                    tool: "t".to_owned(),
                },
                "x",
            ),
        ];
        for (tool, subject) in cases {
            let matcher = default_matcher(&tool, subject).unwrap();
            assert!(matches(&matcher, &tool, subject), "{tool:?}");
        }
        assert_eq!(default_matcher(&ToolKind::Read, "/etc/hosts"), None);
    }

    #[test]
    fn rules_answer_only_in_their_chat_and_the_oldest_wins() {
        let chat = ChatId::from_uuid(Uuid::from_u128(1));
        let other = ChatId::from_uuid(Uuid::from_u128(2));
        let first = EventId::from_uuid(Uuid::from_u128(10));
        let mut rules = RuleSet::new();
        rules.insert(PermissionRule {
            created_by: first,
            chat,
            matcher: run("make"),
        });
        rules.insert(PermissionRule {
            created_by: EventId::from_uuid(Uuid::from_u128(11)),
            chat,
            matcher: run("make"),
        });
        rules.insert(PermissionRule {
            created_by: first,
            chat,
            matcher: run("make"),
        });
        assert_eq!(rules.len(), 2);
        assert_eq!(
            rules.find(chat, &ToolKind::Run, "make").unwrap().created_by,
            first
        );
        assert!(rules.find(other, &ToolKind::Run, "make").is_none());
        rules.remove_chat(chat);
        assert!(rules.is_empty());
    }

    fn question(multi_select: bool) -> NeedsYouKind {
        NeedsYouKind::Question {
            questions: vec![Question {
                header: "Pick".to_owned(),
                text: "Which?".to_owned(),
                options: vec![
                    QuestionOption {
                        label: "A".to_owned(),
                        description: None,
                    },
                    QuestionOption {
                        label: "B".to_owned(),
                        description: None,
                    },
                ],
                multi_select,
            }],
        }
    }

    #[test]
    fn answers_must_fit_their_item() {
        let caps = FakeDriver::full_caps();
        let permission = NeedsYouKind::Permission {
            tool: ToolKind::Run,
            subject: "make".to_owned(),
            reason: None,
            host_name: "laptop".to_owned(),
        };
        let allow = RecordedAnswer::Permission(PermissionDecision::AllowOnce);
        assert!(check_answer(&permission, &allow, &caps).is_ok());
        let wrong_rule = RecordedAnswer::Permission(PermissionDecision::AllowAlways {
            matcher: run("make install"),
        });
        assert!(matches!(
            check_answer(&permission, &wrong_rule, &caps),
            Err(EngineError::AnswerMismatch(_))
        ));
        assert!(matches!(
            check_answer(&question(false), &allow, &caps),
            Err(EngineError::AnswerMismatch(_))
        ));

        let pick =
            |choices: Vec<u32>| RecordedAnswer::Question(vec![QuestionAnswer::Choices(choices)]);
        assert!(check_answer(&question(false), &pick(vec![1]), &caps).is_ok());
        assert!(check_answer(&question(false), &pick(vec![0, 1]), &caps).is_err());
        assert!(check_answer(&question(true), &pick(vec![0, 1]), &caps).is_ok());
        assert!(check_answer(&question(true), &pick(vec![2]), &caps).is_err());
        assert!(check_answer(&question(true), &pick(vec![]), &caps).is_err());
        assert!(
            check_answer(&question(true), &pick(vec![0, 0]), &caps).is_err(),
            "a choice given twice"
        );
        assert!(check_answer(&question(false), &RecordedAnswer::Question(vec![]), &caps).is_err());
        let blank = RecordedAnswer::Question(vec![QuestionAnswer::Text("  ".to_owned())]);
        assert!(
            check_answer(&question(false), &blank, &caps).is_err(),
            "free text must not be empty"
        );

        let password = RecordedAnswer::Password {
            scope: SecretScope::ThisCommand,
        };
        assert!(matches!(
            check_answer(&permission, &password, &caps),
            Err(EngineError::Unsupported(_))
        ));
    }

    #[test]
    fn a_plan_may_only_continue_in_a_supported_mode() {
        let mut caps = FakeDriver::full_caps();
        caps.modes = vec![PermissionMode::AskFirst, PermissionMode::PlanOnly];
        let plan = NeedsYouKind::Plan {
            plan: "1. Do it".to_owned(),
        };
        let decide = |approve, then_mode| {
            RecordedAnswer::Plan(PlanDecision {
                approve,
                then_mode,
                note: None,
            })
        };
        assert!(check_answer(&plan, &decide(true, PermissionMode::AskFirst), &caps).is_ok());
        assert!(matches!(
            check_answer(&plan, &decide(true, PermissionMode::AcceptEdits), &caps),
            Err(EngineError::ModeRefused { .. })
        ));
        assert!(check_answer(&plan, &decide(false, PermissionMode::FullAccess), &caps).is_ok());
        assert!(
            matches!(
                check_answer(&plan, &decide(true, PermissionMode::FullAccess), &caps),
                Err(EngineError::Unsupported(_))
            ),
            "approving into full access is refused: it needs a restart"
        );
        assert!(check_mode(PermissionMode::AcceptEdits, &caps).is_err());
    }

    #[test]
    fn replies_follow_the_answer() {
        assert_eq!(
            agent_reply(&RecordedAnswer::Permission(
                PermissionDecision::AllowAlways {
                    matcher: run("make")
                }
            )),
            Some(AgentReply::Allow)
        );
        assert_eq!(
            agent_reply(&RecordedAnswer::Plan(PlanDecision {
                approve: false,
                then_mode: PermissionMode::AcceptEdits,
                note: Some("smaller".to_owned()),
            })),
            Some(AgentReply::Plan {
                approve: false,
                then_mode: None,
                note: Some("smaller".to_owned()),
            })
        );
        assert_eq!(
            agent_reply(&RecordedAnswer::Password {
                scope: SecretScope::ThisCommand
            }),
            None
        );
    }
}
