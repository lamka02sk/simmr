//! The chat's toolbar: what the open chat is doing, and the stop control.

use gpui_kit::component::{IconName, h_flex};
use gpui_kit::prelude::*;
use gpui_kit::{AnyElement, App, Entity, KeyBinding, Role, Window, div, px};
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
///
/// `!Input` keeps Escape from the editable fields inside the transcript:
/// a key bound in a deeper context wins there, and the input owns it.
pub fn bind_keys(cx: &mut App) {
    cx.bind_keys([KeyBinding::new(
        "escape",
        StopTurn,
        Some("ChatTranscript && !Input"),
    )]);
}

/// What the toolbar shows and what Stop may do.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StopState {
    /// The chat's status.
    pub status: ChatStatus,
    /// Whether an interrupt is out and unanswered.
    pub pending: bool,
    /// Whether the daemon is connected.
    pub connected: bool,
}

impl StopState {
    /// Whether pressing Stop now would send an interrupt.
    pub fn can_stop(&self) -> bool {
        self.connected && !self.pending && self.status.can_stop()
    }
}

/// Sends an interrupt for the open chat and shows it as pending.
///
/// Refuses when nothing can stop: no turn runs, the daemon is away, or an
/// interrupt is already out. The Stop button is disabled in those states, and
/// the Escape action goes through here too, so a key press cannot send a
/// second interrupt or one while idle.
pub fn stop(state: &Entity<ChatViewState>, daemon: &Entity<DaemonModel>, cx: &mut App) {
    let current = stop_state(state, daemon, cx);
    if !current.can_stop() {
        return;
    }
    let command = daemon.update(cx, |daemon, cx| daemon.interrupt(cx));
    state.update(cx, |state, cx| {
        state.set_interrupt(command);
        cx.notify();
    });
}

/// The status line and the stop button above the transcript.
pub fn render(state: &Entity<ChatViewState>, daemon: &Entity<DaemonModel>, cx: &App) -> AnyElement {
    let current = stop_state(state, daemon, cx);
    let pending = current.pending;
    let palette = palette(cx);
    // `added` is the green that passes 4.5:1 on both grounds; `running` is
    // reserved for dots and icons, which are not read as text.
    let color = match current.status {
        ChatStatus::Idle => palette.muted,
        ChatStatus::Working => palette.added,
        ChatStatus::NeedsYou | ChatStatus::Error => palette.accent,
        ChatStatus::Stopped => palette.off,
    };
    let label = if pending {
        "stopping…"
    } else {
        current.status.label()
    };

    let stop_state = state.clone();
    let stop_daemon = daemon.clone();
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
    let stop = if current.can_stop() {
        stop
    } else {
        stop.disabled()
    };
    h_flex()
        .id("chat-toolbar")
        .role(Role::Status)
        .aria_label(label.to_owned())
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

/// The open chat's status and the stop control's state.
fn stop_state(state: &Entity<ChatViewState>, daemon: &Entity<DaemonModel>, cx: &App) -> StopState {
    let interrupt = state.read(cx).interrupt();
    let daemon = daemon.read(cx);
    let pending = interrupt.is_some_and(|command| {
        matches!(
            daemon.command_outcome(command),
            Some(CommandOutcome::Pending(_))
        )
    });
    let connected = daemon.connection() == ConnectionState::Connected;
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
    let status = status(StatusInput {
        session,
        needs_you,
        interrupt_pending: pending,
        ended,
        last,
    });
    StopState {
        status,
        pending,
        connected,
    }
}
