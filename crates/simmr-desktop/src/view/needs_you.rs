//! The needs-you blocks that sit in the transcript: permission, question and
//! plan approval.
//!
//! A block answers through [`DaemonModel::answer`], with the command id its
//! draft keeps, so a retry after a failure is applied once. Until the reply
//! arrives the buttons are disabled and the outcome is shown; a refused answer
//! (the engine answers some kinds with `NotImplemented`) is shown calmly and
//! the block stays answerable.
//!
//! A password is never asked here: [`Answer::Password`] carries a secret, and
//! the protocol has no needs-you kind for one, so the desktop has no input for
//! secrets. The engine refuses a password answer until an item asks for one
//! through a channel that is not this window.

use std::sync::Arc;

use gpui_kit::component::input::Input;
use gpui_kit::component::{Icon, IconName, Sizable as _, h_flex, v_flex};
use gpui_kit::prelude::*;
use gpui_kit::{
    AnyElement, App, ElementId, Entity, FontWeight, IntoElement, SharedString, TestSupportExt as _,
    Window, div, px,
};
use simmr_proto::{
    Answer, Answerer, CommandId, NeedsYou, NeedsYouKind, NeedsYouRef, NeedsYouState,
    PermissionDecision, Question, QuestionOption, RecordedAnswer, ToolKind, VoidReason,
};
use simmr_ui::components::Button;
use simmr_ui::theme::tokens;
use simmr_ui::{FONT_MONO, palette};

use super::state::{AnswerDraft, ChatViewState};
use super::{LinkOpener, rows};
use crate::bridge::{CommandOutcome, DaemonModel};

/// What became of an answer, as the block shows it.
#[derive(Clone, Debug, PartialEq)]
enum SendState {
    /// The daemon has not answered yet.
    Pending,
    /// It took the answer.
    Sent,
    /// It refused it, with the reason.
    Failed(SharedString),
}

/// Draws one needs-you item: the open block, or one line once it is settled.
pub fn render(
    item: &NeedsYou,
    state: &Entity<ChatViewState>,
    daemon: &Entity<DaemonModel>,
    links: &Arc<dyn LinkOpener>,
    window: &mut Window,
    cx: &mut App,
) -> AnyElement {
    match &item.state {
        NeedsYouState::Open => open_block(item, state, daemon, links, window, cx),
        NeedsYouState::Answered { answer, by, .. } => result_line(
            item,
            format!(
                "{} · {} · {}",
                kind_name(&item.kind),
                answer_line(answer),
                answerer_name(*by)
            ),
            cx,
        ),
        NeedsYouState::Voided { reason } => result_line(
            item,
            format!("{} · {}", kind_name(&item.kind), void_line(*reason)),
            cx,
        ),
    }
}

fn open_block(
    item: &NeedsYou,
    state: &Entity<ChatViewState>,
    daemon: &Entity<DaemonModel>,
    links: &Arc<dyn LinkOpener>,
    window: &mut Window,
    cx: &mut App,
) -> AnyElement {
    // The text fields are GPUI inputs, which need a window: they are made on
    // the first frame of the block, not when its item arrives.
    match &item.kind {
        NeedsYouKind::Question { .. } => {
            state.update(cx, |state, cx| {
                state.ensure_question_inputs(&item.id, window, cx)
            });
        }
        NeedsYouKind::Plan { .. } => {
            state.update(cx, |state, cx| {
                state.ensure_plan_input(&item.id, window, cx)
            });
        }
        NeedsYouKind::Permission { .. } => {}
    }
    let draft = state.read(cx).draft(&item.id).cloned();
    let send = draft
        .as_ref()
        .and_then(|draft| send_state(daemon, draft.command, cx));
    let pending = send == Some(SendState::Pending);
    let palette = palette(cx);

    let body = match &item.kind {
        NeedsYouKind::Permission { .. } => {
            permission_body(item, draft.as_ref(), daemon, pending, cx)
        }
        NeedsYouKind::Question { questions } => {
            question_body(item, questions, draft.as_ref(), state, daemon, pending, cx)
        }
        NeedsYouKind::Plan { plan } => {
            plan_body(item, plan, draft.as_ref(), links, daemon, pending, cx)
        }
    };

    v_flex()
        .id(block_id(item))
        .test_support()
        .aria_label(kind_name(&item.kind).to_owned())
        .w_full()
        .gap(px(10.))
        .p(px(14.))
        .rounded(tokens::RADIUS.card)
        .bg(palette.tint)
        .child(header(item, cx))
        .child(body)
        .children(send_line(send, item, cx))
        .into_any_element()
}

fn header(item: &NeedsYou, cx: &App) -> AnyElement {
    let palette = palette(cx);
    h_flex()
        .items_center()
        .gap_2()
        .child(
            Icon::new(kind_icon(&item.kind))
                .small()
                .text_color(palette.accent),
        )
        .child(
            div()
                .font_weight(FontWeight::SEMIBOLD)
                .text_size(tokens::META.size)
                .text_color(palette.accent)
                .child(kind_name(&item.kind)),
        )
        .child(
            div()
                .text_size(tokens::META.size)
                .text_color(palette.tint_ink)
                .child(item.asker.clone()),
        )
        .into_any_element()
}

fn permission_body(
    item: &NeedsYou,
    draft: Option<&AnswerDraft>,
    daemon: &Entity<DaemonModel>,
    pending: bool,
    cx: &App,
) -> AnyElement {
    let NeedsYouKind::Permission {
        tool,
        subject,
        reason,
        host_name,
    } = &item.kind
    else {
        return div().into_any_element();
    };
    let palette = palette(cx);
    let command = draft.map(|draft| draft.command);
    let ask = match tool {
        ToolKind::Run => format!("Run this command on {host_name}?"),
        ToolKind::Edit => "Edit this file?".to_owned(),
        ToolKind::Write => "Write this file?".to_owned(),
        ToolKind::Read => "Read this file?".to_owned(),
        ToolKind::Search => "Search the project?".to_owned(),
        ToolKind::Fetch => "Fetch this from the web?".to_owned(),
        ToolKind::Mcp { server, tool } => format!("Call {tool} on {server}?"),
        ToolKind::Subagent => "Start a subagent?".to_owned(),
        ToolKind::Ask => "Ask the user a question?".to_owned(),
        ToolKind::Plan => "Leave plan mode?".to_owned(),
        ToolKind::Other(name) => format!("Use {name}?"),
    };
    v_flex()
        .gap_2()
        .child(
            div()
                .text_size(tokens::ASK.size)
                .line_height(tokens::ASK.line_height)
                .child(ask),
        )
        .child(subject_well(subject.clone(), cx))
        .when_some(reason.clone(), |body, reason| {
            body.child(
                div()
                    .text_size(tokens::CHAT_TEXT.size)
                    .text_color(palette.tint_ink)
                    .child(reason),
            )
        })
        .child(
            h_flex()
                .flex_wrap()
                .gap_2()
                .children(command.map(|command| {
                    h_flex()
                        .gap_2()
                        .child(answer_button(
                            control_id(item, "allow-once"),
                            "Allow once",
                            true,
                            pending,
                            item.id,
                            command,
                            Answer::Permission(PermissionDecision::AllowOnce),
                            daemon.clone(),
                        ))
                        .child(answer_button(
                            control_id(item, "allow-always"),
                            "Always allow in this chat",
                            false,
                            pending,
                            item.id,
                            command,
                            Answer::Permission(PermissionDecision::AllowAlways {
                                matcher: super::state::always_matcher(tool, subject),
                            }),
                            daemon.clone(),
                        ))
                        .child(answer_button(
                            control_id(item, "deny"),
                            "Deny",
                            false,
                            pending,
                            item.id,
                            command,
                            Answer::Permission(PermissionDecision::Deny { message: None }),
                            daemon.clone(),
                        ))
                        .into_any_element()
                })),
        )
        .into_any_element()
}

#[allow(clippy::too_many_arguments)]
fn question_body(
    item: &NeedsYou,
    questions: &[Question],
    draft: Option<&AnswerDraft>,
    state: &Entity<ChatViewState>,
    daemon: &Entity<DaemonModel>,
    pending: bool,
    cx: &App,
) -> AnyElement {
    let palette = palette(cx);
    let mut body = v_flex().gap_3();
    for (ix, question) in questions.iter().enumerate() {
        let chosen = draft
            .and_then(|draft| draft.choices.get(ix))
            .cloned()
            .unwrap_or_default();
        let other = draft
            .and_then(|draft| draft.other.get(ix))
            .and_then(Option::as_ref)
            .cloned();
        body = body.child(
            v_flex()
                .gap_1()
                .child(
                    div()
                        .text_size(tokens::META.size)
                        .font_weight(FontWeight::MEDIUM)
                        .text_color(palette.tint_ink)
                        .child(question.header.clone()),
                )
                .child(
                    div()
                        .text_size(tokens::ASK.size)
                        .line_height(tokens::ASK.line_height)
                        .child(question.text.clone()),
                )
                .children(
                    question
                        .options
                        .iter()
                        .enumerate()
                        .map(|(option_ix, option)| {
                            let option_ix = u32::try_from(option_ix).unwrap_or(u32::MAX);
                            choice_row(
                                item,
                                ix,
                                option_ix,
                                option,
                                chosen.contains(&option_ix),
                                question.multi_select,
                                state,
                                cx,
                            )
                        }),
                )
                .when_some(other, |block, input| {
                    block.child(Input::new(&input).aria_label("your own answer"))
                }),
        );
    }
    let answer = {
        let questions = questions.to_vec();
        let draft = draft.cloned();
        let item = item.clone();
        let daemon = daemon.clone();
        move |_: &gpui_kit::ClickEvent, _: &mut Window, cx: &mut App| {
            let Some(draft) = &draft else {
                return;
            };
            if let Some(answer) = draft.question_answers(&questions, cx) {
                daemon.update(cx, |daemon, cx| {
                    daemon.answer(draft.command, item.id, Answer::Question(answer), cx);
                });
            }
        }
    };
    let button = Button::new(control_id(item, "answer-question")).label("Answer");
    let button = if pending { button.disabled() } else { button };
    body.child(h_flex().gap_2().child(button.on_click(answer)))
        .into_any_element()
}

/// One clickable option of a question.
#[allow(clippy::too_many_arguments)]
fn choice_row(
    item: &NeedsYou,
    question: usize,
    option_ix: u32,
    option: &QuestionOption,
    selected: bool,
    multi: bool,
    state: &Entity<ChatViewState>,
    cx: &App,
) -> AnyElement {
    let palette = palette(cx);
    let state = state.clone();
    let item_id = item.id;
    div()
        .id(control_id(item, &format!("option-{question}-{option_ix}")))
        .test_support()
        .aria_label(option.label.clone())
        .flex()
        .items_center()
        .gap_2()
        .px_2()
        .py_1()
        .rounded(tokens::RADIUS.control)
        .cursor_pointer()
        .when(selected, |row| row.bg(palette.selection))
        .on_click(move |_, _, cx| {
            state.update(cx, |state, cx| {
                state.toggle_choice(&item_id, question, option_ix, multi);
                cx.notify();
            });
        })
        .child(
            div()
                .size_3()
                .flex_none()
                .border_1()
                .border_color(if selected {
                    palette.accent
                } else {
                    palette.border
                })
                .when(multi, |mark| mark.rounded_sm())
                .when(!multi, |mark| mark.rounded_full())
                .when(selected, |mark| mark.bg(palette.accent)),
        )
        .child(
            v_flex()
                .gap_0p5()
                .child(
                    div()
                        .text_size(tokens::CHAT_TEXT.size)
                        .child(option.label.clone()),
                )
                .when_some(option.description.clone(), |option, description| {
                    option.child(
                        div()
                            .text_size(tokens::META.size)
                            .text_color(palette.muted)
                            .child(description),
                    )
                }),
        )
        .into_any_element()
}

#[allow(clippy::too_many_arguments)]
fn plan_body(
    item: &NeedsYou,
    plan: &str,
    draft: Option<&AnswerDraft>,
    links: &Arc<dyn LinkOpener>,
    daemon: &Entity<DaemonModel>,
    pending: bool,
    cx: &App,
) -> AnyElement {
    let feedback = draft.and_then(|draft| draft.feedback.clone());
    let approve = plan_button(item, true, draft, daemon, pending);
    let reject = plan_button(item, false, draft, daemon, pending);
    v_flex()
        .gap_2()
        .child(rows::markdown(
            ElementId::Name(format!("plan-md-{}", item.id.id).into()),
            plan.to_owned().into(),
            links,
            cx,
        ))
        .when_some(feedback, |body, input| {
            body.child(Input::new(&input).aria_label("what should change"))
        })
        .child(h_flex().gap_2().child(approve).child(reject))
        .into_any_element()
}

fn plan_button(
    item: &NeedsYou,
    approve: bool,
    draft: Option<&AnswerDraft>,
    daemon: &Entity<DaemonModel>,
    pending: bool,
) -> Button {
    let (id, label) = if approve {
        (control_id(item, "approve-plan"), "Approve")
    } else {
        (control_id(item, "reject-plan"), "Reject")
    };
    let button = Button::new(id).label(label);
    let button = if approve {
        button
    } else {
        button.secondary().on_tint()
    };
    let item = item.clone();
    let daemon = daemon.clone();
    let draft = draft.cloned();
    let disabled = pending || draft.is_none();
    let button = if disabled { button.disabled() } else { button };
    button.on_click(
        move |_: &gpui_kit::ClickEvent, _: &mut Window, cx: &mut App| {
            let Some(draft) = &draft else {
                return;
            };
            let answer = draft.plan(approve, cx);
            daemon.update(cx, |daemon, cx| {
                daemon.answer(draft.command, item.id, answer, cx);
            });
        },
    )
}

#[allow(clippy::too_many_arguments)]
fn answer_button(
    id: ElementId,
    label: &'static str,
    primary: bool,
    pending: bool,
    item: NeedsYouRef,
    command: CommandId,
    answer: Answer,
    daemon: Entity<DaemonModel>,
) -> Button {
    let button = Button::new(id).label(label);
    let button = if primary {
        button
    } else {
        button.secondary().on_tint()
    };
    let button = if pending { button.disabled() } else { button };
    button.on_click(
        move |_: &gpui_kit::ClickEvent, _: &mut Window, cx: &mut App| {
            daemon.update(cx, |daemon, cx| {
                daemon.answer(command, item, answer.clone(), cx);
            });
        },
    )
}

/// The one-line result of a settled item.
fn result_line(item: &NeedsYou, text: String, cx: &App) -> AnyElement {
    let palette = palette(cx);
    h_flex()
        .id(block_id(item))
        .test_support()
        .aria_label(text.clone())
        .items_center()
        .gap_2()
        .px_2()
        .py_1()
        .rounded(tokens::RADIUS.control)
        .bg(palette.quiet)
        .text_size(tokens::META.size)
        .child(
            Icon::new(IconName::Check)
                .xsmall()
                .text_color(palette.running),
        )
        .child(div().text_color(palette.muted).child(text))
        .into_any_element()
}

/// What the block says about the answer it sent.
fn send_line(send: Option<SendState>, item: &NeedsYou, cx: &App) -> Option<AnyElement> {
    let palette = palette(cx);
    let (text, color): (SharedString, _) = match send? {
        SendState::Pending => ("sending…".into(), palette.muted),
        SendState::Sent => ("sent".into(), palette.muted),
        SendState::Failed(error) => (error, palette.accent),
    };
    Some(
        div()
            .id(send_line_id(item))
            .test_support()
            .aria_label(text.clone())
            .text_size(tokens::META.size)
            .text_color(color)
            .child(text)
            .into_any_element(),
    )
}

/// The id of a block's answer-outcome line.
pub(super) fn send_line_id(item: &NeedsYou) -> ElementId {
    ElementId::Name(format!("send-line-{}", item.id.id).into())
}

/// How the daemon's last word on `command` reads.
fn send_state(daemon: &Entity<DaemonModel>, command: CommandId, cx: &App) -> Option<SendState> {
    let daemon = daemon.read(cx);
    daemon
        .command_outcomes()
        .iter()
        .find(|outcome| outcome.command() == command)
        .map(|outcome| match outcome {
            CommandOutcome::Pending(_) => SendState::Pending,
            CommandOutcome::Accepted { .. } => SendState::Sent,
            CommandOutcome::Failed { error, .. } => SendState::Failed(error.to_string().into()),
        })
}

/// A mono block holding the command or path the item is about.
fn subject_well(subject: String, cx: &App) -> AnyElement {
    let palette = palette(cx);
    div()
        .w_full()
        .p_2()
        .rounded(tokens::RADIUS.control)
        .bg(palette.panel)
        .font_family(FONT_MONO)
        .text_size(tokens::MONO.size)
        .child(subject)
        .into_any_element()
}

/// The id of a block, from its item's stable id.
pub(super) fn block_id(item: &NeedsYou) -> ElementId {
    ElementId::Name(format!("needs-you-{}", item.id.id).into())
}

/// The id of one control inside a block.
pub(super) fn control_id(item: &NeedsYou, name: &str) -> ElementId {
    ElementId::Name(format!("{name}-{}", item.id.id).into())
}

fn kind_name(kind: &NeedsYouKind) -> &'static str {
    match kind {
        NeedsYouKind::Permission { .. } => "Permission",
        NeedsYouKind::Question { .. } => "Question",
        NeedsYouKind::Plan { .. } => "Plan",
    }
}

fn kind_icon(kind: &NeedsYouKind) -> IconName {
    match kind {
        NeedsYouKind::Permission { .. } => IconName::TriangleAlert,
        NeedsYouKind::Question { .. } => IconName::CircleAlert,
        NeedsYouKind::Plan { .. } => IconName::Info,
    }
}

fn answer_line(answer: &RecordedAnswer) -> &'static str {
    match answer {
        RecordedAnswer::Permission(PermissionDecision::AllowOnce) => "allowed once",
        RecordedAnswer::Permission(PermissionDecision::AllowAlways { .. }) => "always allowed",
        RecordedAnswer::Permission(PermissionDecision::Deny { .. }) => "denied",
        RecordedAnswer::Question(_) => "answered",
        RecordedAnswer::Plan(decision) if decision.approve => "approved",
        RecordedAnswer::Plan(_) => "rejected",
        RecordedAnswer::Password { .. } => "password given",
    }
}

fn answerer_name(by: Answerer) -> &'static str {
    match by {
        Answerer::Desktop => "you",
        Answerer::Phone(_) => "your phone",
        Answerer::Ctl => "simmrd ctl",
        Answerer::Rule => "a rule",
    }
}

fn void_line(reason: VoidReason) -> &'static str {
    match reason {
        VoidReason::Withdrawn => "withdrawn",
        VoidReason::SessionLost => "the session ended",
    }
}
