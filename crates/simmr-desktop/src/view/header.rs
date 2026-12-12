//! The chat's toolbar: what the open chat is doing, and the stop control.

use gpui_kit::component::{IconName, h_flex};
use gpui_kit::prelude::*;
use gpui_kit::{AnyElement, App, Entity, KeyBinding, Window, div, px};
use simmr_proto::NeedsYouState;
use simmr_ui::components::Button;
use simmr_ui::palette;
use simmr_ui::theme::tokens;

use super::ChatViewState;
use super::status::{ChatStatus, StatusInput, status};
use crate::bridge::{CommandOutcome, ConnectionState, DaemonModel};

/// Stops the running turn; bound to Escape while the transcript has focus.
#[derive(Clone, Copy, Debug, Default, PartialEq, gpui_kit::Action)]
#[action(namespace = chat)]
pub struct StopTurn;

/// The transcript's key context, so Escape only stops while it is focused.
pub const TRANSCRIPT_CONTEXT: &str = "ChatTranscript";

/// Binds the chat view's shortcuts.
pub fn bind_keys(cx: &mut App) {
    cx.bind_keys([KeyBinding::new(
        "escape",
        StopTurn,
        Some(TRANSCRIPT_CONTEXT),
    )]);
}

/// Sends an interrupt for the open chat and shows it as pending.
pub fn stop(state: &Entity<ChatViewState>, daemon: &Entity<DaemonModel>, cx: &mut App) {
    let command = daemon.update(cx, |daemon, cx| daemon.interrupt(cx));
    state.update(cx, |state, cx| {
        state.set_interrupt(command);
        cx.notify();
    });
}

/// The status line and the stop button above the transcript.
pub fn render(state: &Entity<ChatViewState>, daemon: &Entity<DaemonModel>, cx: &App) -> AnyElement {
    let interrupt = state.read(cx).interrupt();
    let pending = interrupt.is_some_and(|command| {
        daemon.read(cx).command_outcomes().iter().any(|outcome| {
            outcome.command() == command && matches!(outcome, CommandOutcome::Pending(_))
        })
    });
    let connected = daemon.read(cx).connection() == ConnectionState::Connected;
    let current = chat_status(daemon, cx, pending);
    let palette = palette(cx);
    let color = match current {
        ChatStatus::Idle => palette.muted,
        ChatStatus::Working => palette.running,
        ChatStatus::NeedsYou | ChatStatus::Error => palette.accent,
        ChatStatus::Stopped => palette.off,
    };
    let label = if pending {
        "stopping…"
    } else {
        current.label()
    };

    let stop_state = state.clone();
    let stop_daemon = daemon.clone();
    let can_stop = connected && !pending && current.can_stop();
    let stop = Button::new("stop-turn")
        .secondary()
        .small()
        .label(if pending { "Stopping…" } else { "Stop" })
        .icon_before(IconName::Square)
        .accessibility_label("Stop the running turn (Escape)")
        .on_click(
            move |_: &gpui_kit::ClickEvent, _: &mut Window, cx: &mut App| {
                stop(&stop_state, &stop_daemon, cx);
            },
        );
    let stop = if can_stop { stop } else { stop.disabled() };
    h_flex()
        .id("chat-toolbar")
        .items_center()
        .gap_2()
        .px_4()
        .py_1()
        .child(div().size(px(6.)).flex_none().rounded_full().bg(color))
        .child(
            div()
                .text_size(tokens::META.size)
                .text_color(color)
                .child(label),
        )
        .child(div().flex_1())
        .child(stop)
        .into_any_element()
}

/// The open chat's status, from its session, its needs-you items and its items.
fn chat_status(daemon: &Entity<DaemonModel>, cx: &App, interrupt_pending: bool) -> ChatStatus {
    let daemon = daemon.read(cx);
    let chat = daemon.chat().map(|chat| chat.read(cx));
    let view = chat.and_then(|chat| chat.view());
    let session = view
        .and_then(|view| view.session)
        .map(|session| session.state);
    let needs_you = view.is_some_and(|view| {
        view.needs_you
            .iter()
            .any(|item| matches!(item.state, NeedsYouState::Open))
    });
    let ended = chat.and_then(|chat| chat.ended());
    let transcript = daemon.transcript().map(|transcript| transcript.read(cx));
    let last = transcript
        .as_ref()
        .and_then(|transcript| transcript.rows().last())
        .map(|row| &row.item.body);
    status(StatusInput {
        session,
        needs_you,
        interrupt_pending,
        ended,
        last,
    })
}
