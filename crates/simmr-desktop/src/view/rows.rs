//! One transcript row each: the design's message, thinking, tool, marker and
//! error rows.

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use gpui_kit::component::clipboard::Clipboard;
use gpui_kit::component::text::TextView;
use gpui_kit::component::{Icon, IconName, Sizable as _, ThemeStyled as _, h_flex, v_flex};
use gpui_kit::prelude::*;
use gpui_kit::{
    Animation, AnimationExt as _, AnyElement, App, ElementId, Entity, FocusHandle, FontWeight,
    IntoElement, KeyDownEvent, Role, SharedString, TestSupportExt as _, Window, div, px, radians,
};
use simmr_proto::{Marker, ToolCall, ToolOutcome};
use simmr_ui::theme::tokens;
use simmr_ui::{FONT_MONO, palette};

use super::state::{ChatViewState, RowKind, RowState};
use super::{LinkOpener, needs_you, open_link, openable};

/// The most tool output shown before "show more".
pub const TOOL_OUTPUT_PREVIEW: usize = 2 * 1024;
/// The most tool output shown after it, however long the output is.
pub const TOOL_OUTPUT_MAX: usize = 16 * 1024;

/// How long one turn of the running tool's spinner takes.
const SPIN: Duration = Duration::from_millis(900);

/// The tight vertical pitch of the tool, thinking and marker rows.
const TIGHT: gpui_kit::Pixels = px(2.);

/// What part of a tool's output the row shows.
///
/// The output comes from an agent and can be megabytes; a row never lays out
/// more than [`TOOL_OUTPUT_MAX`] bytes of it. The cut lands on a character
/// boundary so the text stays valid UTF-8.
pub fn bounded_output(text: &str, expanded: bool) -> (&str, bool) {
    let limit = if expanded {
        TOOL_OUTPUT_MAX
    } else {
        TOOL_OUTPUT_PREVIEW
    };
    if text.len() <= limit {
        return (text, false);
    }
    let mut end = limit;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    (&text[..end], true)
}

/// Draws one transcript row.
pub fn render(
    row: RowState,
    state: &Entity<ChatViewState>,
    daemon: &Entity<super::super::bridge::DaemonModel>,
    links: &Arc<dyn LinkOpener>,
    window: &mut Window,
    cx: &mut App,
) -> AnyElement {
    match &row.kind {
        RowKind::User { whisper } => user_row(&row, *whisper, cx),
        RowKind::Assistant => assistant_row(&row, links, cx),
        RowKind::Thinking => thinking_row(&row, state, links, window, cx),
        RowKind::Tool(call) => tool_row(&row, call.clone(), state, window, cx),
        RowKind::NeedsYou(item) => column()
            .child(needs_you::render(item, state, daemon, links, window, cx))
            .into_any_element(),
        RowKind::Marker(marker) => marker_row(marker, cx),
        RowKind::Error(message) => error_row(&row, message, cx),
    }
}

/// The width every row shares, so the transcript reads as one column.
pub(super) fn column() -> gpui_kit::Div {
    div().w_full().max_w(px(680.)).mx_auto().px_6()
}

/// Whether a key activates a focused control.
pub(super) fn is_activation_key(event: &KeyDownEvent) -> bool {
    matches!(event.keystroke.key.as_str(), "enter" | "space")
}

/// The focus handle a keyboard-reachable row uses, and whether its ring shows.
pub(super) fn row_focus(id: ElementId, window: &mut Window, cx: &mut App) -> (FocusHandle, bool) {
    let focus = window
        .use_keyed_state(id, cx, |_, cx| cx.focus_handle())
        .read(cx)
        .clone()
        .tab_index(0)
        .tab_stop(true);
    let visible = focus.is_focused(window) && window.last_input_was_keyboard();
    (focus, visible)
}

/// A markdown view with links that leave through `links`.
fn styled(view: TextView, links: &Arc<dyn LinkOpener>) -> TextView {
    let links = Arc::clone(links);
    view.selectable(true)
        .link(|link, _cx| openable(&link.url).then(|| link.clone()))
        .on_link_click(move |url, event, _window, cx| {
            open_link(&links, url.as_ref(), event, cx);
        })
}

/// A copy action on the code blocks of `view`.
///
/// The id is the block's position under `parent`, so two blocks with the same
/// code still copy independently.
fn with_code_copy(view: TextView, parent: ElementId) -> TextView {
    let counter = Arc::new(AtomicU32::new(0));
    view.code_block_actions(move |block, _window, _cx| {
        let parent = ElementId::NamedChild(Arc::new(parent.clone()), "code".into());
        let id = ElementId::NamedChild(
            Arc::new(parent),
            format!("copy-{}", counter.fetch_add(1, Ordering::Relaxed)).into(),
        );
        Clipboard::new(id).value(block.code()).tooltip("Copy code")
    })
}

/// A markdown view with a copy action on code blocks and guarded links.
pub(super) fn markdown(
    id: impl Into<ElementId>,
    text: SharedString,
    links: &Arc<dyn LinkOpener>,
    _cx: &App,
) -> TextView {
    let id = id.into();
    let view = TextView::markdown(id.clone(), text);
    with_code_copy(styled(view, links), id)
}

/// A streaming text view, fed by its own state.
fn streaming(
    id: impl Into<ElementId>,
    state: &Entity<gpui_kit::component::text::TextViewState>,
    links: &Arc<dyn LinkOpener>,
) -> TextView {
    let id = id.into();
    let view = TextView::new(state);
    with_code_copy(styled(view, links), id)
}

fn user_row(row: &RowState, whisper: bool, cx: &App) -> AnyElement {
    let palette = palette(cx);
    column()
        .flex()
        .justify_end()
        .child(
            v_flex()
                .items_end()
                .gap_1()
                .max_w(px(560.))
                .child(
                    div()
                        .px_3()
                        .py_2()
                        .rounded(tokens::RADIUS.chat)
                        .bg(palette.fill)
                        .text_size(tokens::CHAT_TEXT.size)
                        .line_height(tokens::CHAT_TEXT.line_height)
                        .child(row.text.clone()),
                )
                .when(whisper, |bubble| {
                    bubble.child(
                        div()
                            .text_size(tokens::META.size)
                            .text_color(palette.muted)
                            .child("sent during the turn"),
                    )
                }),
        )
        .into_any_element()
}

fn assistant_row(row: &RowState, links: &Arc<dyn LinkOpener>, cx: &App) -> AnyElement {
    let body = match row.live_state() {
        Some(live) => streaming(("live-md", row.idx.get()), live, links).into_any_element(),
        None => markdown(("md", row.idx.get()), row.text.clone(), links, cx).into_any_element(),
    };
    column().child(body).into_any_element()
}

fn thinking_row(
    row: &RowState,
    state: &Entity<ChatViewState>,
    links: &Arc<dyn LinkOpener>,
    window: &mut Window,
    cx: &mut App,
) -> AnyElement {
    let palette = palette(cx);
    let expanded = row.expanded;
    let summary = first_line(&row.text);
    let toggle = toggle_row(
        ("thinking-toggle", row.idx.get()),
        state.clone(),
        row.idx,
        expanded,
        summary,
        palette.muted,
        window,
        cx,
    );
    column()
        .gap_1()
        .child(toggle)
        .when(expanded, |column| {
            column.child(markdown(
                ("thinking-md", row.idx.get()),
                row.text.clone(),
                links,
                cx,
            ))
        })
        .into_any_element()
}

/// The first line of a text, cut short for a one-line summary.
fn first_line(text: &str) -> SharedString {
    let line = text.lines().next().unwrap_or("").trim();
    const MAX: usize = 96;
    match line.char_indices().nth(MAX) {
        Some((cut, _)) => format!("{}…", &line[..cut]).into(),
        None => line.to_owned().into(),
    }
}

/// A keyboard-reachable line that opens and closes a row's detail.
#[allow(clippy::too_many_arguments)]
fn toggle_row(
    id: impl Into<ElementId>,
    state: Entity<ChatViewState>,
    idx: simmr_proto::ItemIdx,
    expanded: bool,
    summary: SharedString,
    color: gpui_kit::Rgba,
    window: &mut Window,
    cx: &mut App,
) -> AnyElement {
    let id = id.into();
    let (focus, focused) = row_focus(id.clone(), window, cx);
    let toggle = move |cx: &mut App| {
        state.update(cx, |state, cx| {
            state.update_row(idx, |row| row.expanded = !row.expanded);
            cx.notify();
        });
    };
    let key = toggle.clone();
    div()
        .id(id)
        .test_support()
        .role(Role::Button)
        .aria_label(summary.clone())
        .aria_expanded(expanded)
        .flex()
        .items_center()
        .gap_1()
        .py(TIGHT)
        .cursor_pointer()
        .text_size(tokens::META.size)
        .text_color(color)
        .track_focus(&focus)
        .when(focused, |row| row.focus_ring_style(window, cx))
        .on_click(move |_, _, cx| toggle(cx))
        .on_key_down(move |event: &KeyDownEvent, _, cx| {
            if is_activation_key(event) {
                cx.stop_propagation();
                key(cx);
            }
        })
        .child(
            Icon::new(if expanded {
                IconName::ChevronDown
            } else {
                IconName::ChevronRight
            })
            .xsmall(),
        )
        .child(
            div()
                .min_w_0()
                .whitespace_nowrap()
                .text_ellipsis()
                .child(summary.clone()),
        )
        .into_any_element()
}

fn tool_row(
    row: &RowState,
    call: ToolCall,
    state: &Entity<ChatViewState>,
    window: &mut Window,
    cx: &mut App,
) -> AnyElement {
    let palette = palette(cx);
    let (icon, color, status) = match call.outcome {
        None => (IconName::Loader, palette.muted, "running"),
        Some(ToolOutcome::Ok) => (IconName::Check, palette.running, "done"),
        Some(ToolOutcome::Error) => (IconName::Close, palette.accent, "failed"),
        Some(ToolOutcome::Denied) => (IconName::Ban, palette.accent, "denied"),
        Some(ToolOutcome::StoppedDuringRun | ToolOutcome::StoppedBeforeRun) => {
            (IconName::Ban, palette.off, "stopped")
        }
    };
    let running = call.outcome.is_none();
    let summary = match &call.subject {
        Some(subject) => format!("{} · {subject}", call.title),
        None => call.title.clone(),
    };
    let expanded = row.expanded;
    let idx = row.idx;
    let toggle = state.clone();
    let (focus, focused) = row_focus(("tool-toggle", idx.get()).into(), window, cx);
    let activate = move |cx: &mut App| {
        toggle.update(cx, |state, cx| {
            state.update_row(idx, |row| row.expanded = !row.expanded);
            cx.notify();
        });
    };
    let key = activate.clone();
    let icon = Icon::new(icon).xsmall().text_color(color);
    // A repeating animation renders its first frame under reduced motion, so
    // the loader is a still icon there instead of a spinner.
    let icon = if running {
        icon.with_animation(
            ("tool-spin", idx.get()),
            Animation::new(SPIN).repeat(),
            |icon, turn| icon.rotate(radians(std::f32::consts::TAU * turn)),
        )
        .into_any_element()
    } else {
        icon.into_any_element()
    };
    let line = h_flex()
        .id(("tool-toggle", idx.get()))
        .test_support()
        .role(Role::Button)
        .aria_label(format!("{} {status}", call.name))
        .aria_expanded(expanded)
        .items_center()
        .gap_2()
        .py(TIGHT)
        .cursor_pointer()
        .track_focus(&focus)
        .when(focused, |row| row.focus_ring_style(window, cx))
        .on_click(move |_, _, cx| activate(cx))
        .on_key_down(move |event: &KeyDownEvent, _, cx| {
            if is_activation_key(event) {
                cx.stop_propagation();
                key(cx);
            }
        })
        .child(icon)
        .child(
            div()
                .flex_none()
                .font_weight(FontWeight::MEDIUM)
                .text_size(tokens::META.size)
                .child(call.name.clone()),
        )
        .child(
            div()
                .flex_1()
                .min_w_0()
                .whitespace_nowrap()
                .text_ellipsis()
                .text_size(tokens::META.size)
                .text_color(palette.muted)
                .child(summary),
        )
        .child(
            Icon::new(if expanded {
                IconName::ChevronDown
            } else {
                IconName::ChevronRight
            })
            .xsmall()
            .text_color(palette.off),
        );

    let detail = expanded.then(|| {
        let (shown, view_cut) = bounded_output(
            call.output
                .as_ref()
                .map_or("", |output| output.text.as_str()),
            row.output_expanded,
        );
        let show_more = view_cut && !row.output_expanded;
        let daemon_cut = call.output.as_ref().is_some_and(|output| output.truncated);
        let output = call.output.as_ref().map(|_| {
            let toggle = state.clone();
            let idx = row.idx;
            v_flex()
                .gap_1()
                .child(label("output", cx))
                .child(well(shown, cx))
                .when(show_more, |detail| {
                    detail.child(show_more_button(idx, toggle.clone(), window, cx))
                })
                .when(!show_more && view_cut, |detail| {
                    detail.child(note(
                        ("view-cut", idx.get()),
                        format!("showing the first {} KiB", TOOL_OUTPUT_MAX / 1024),
                        cx,
                    ))
                })
                // The daemon's own truncation is its flag, not the view's
                // limit: short text can still have been cut.
                .when(daemon_cut && !show_more, |detail| {
                    detail.child(note(
                        ("daemon-cut", idx.get()),
                        "the daemon cut the output short".to_owned(),
                        cx,
                    ))
                })
        });
        v_flex()
            .gap_1()
            .pl(px(22.))
            .pb_2()
            .child(label("input", cx))
            .child(well(
                call.subject.clone().unwrap_or_else(|| call.title.clone()),
                cx,
            ))
            .children(output)
    });

    column().child(line).children(detail).into_any_element()
}

/// The "show more" control, reachable by keyboard like the tool line.
fn show_more_button(
    idx: simmr_proto::ItemIdx,
    state: Entity<ChatViewState>,
    window: &mut Window,
    cx: &mut App,
) -> AnyElement {
    let id: ElementId = ("show-more", idx.get()).into();
    let (focus, focused) = row_focus(id.clone(), window, cx);
    let activate = move |cx: &mut App| {
        state.update(cx, |state, cx| {
            state.update_row(idx, |row| row.output_expanded = true);
            cx.notify();
        });
    };
    let key = activate.clone();
    div()
        .id(id)
        .test_support()
        .role(Role::Button)
        .aria_label("show more output")
        .cursor_pointer()
        .text_size(tokens::META.size)
        .text_color(palette(cx).accent)
        .track_focus(&focus)
        .when(focused, |button| button.focus_ring_style(window, cx))
        .on_click(move |_, _, cx| activate(cx))
        .on_key_down(move |event: &KeyDownEvent, _, cx| {
            if is_activation_key(event) {
                cx.stop_propagation();
                key(cx);
            }
        })
        .child("show more")
        .into_any_element()
}

/// A quiet label over a well of detail.
fn label(text: &'static str, cx: &App) -> AnyElement {
    div()
        .text_size(tokens::META.size)
        .text_color(palette(cx).muted)
        .child(text)
        .into_any_element()
}

/// A small quiet note with a stable id, for tests and for screen readers.
fn note(id: (&'static str, u32), text: String, cx: &App) -> AnyElement {
    div()
        .id(id)
        .test_support()
        .aria_label(text.clone())
        .text_size(tokens::META.size)
        .text_color(palette(cx).muted)
        .child(text)
        .into_any_element()
}

/// A mono block holding tool input or output.
fn well(text: impl Into<SharedString>, cx: &App) -> AnyElement {
    let palette = palette(cx);
    div()
        .w_full()
        .p_2()
        .rounded(tokens::RADIUS.control)
        .bg(palette.panel)
        .border_1()
        .border_color(palette.hairline)
        .font_family(FONT_MONO)
        .text_size(tokens::MONO.size)
        .child(text.into())
        .into_any_element()
}

fn marker_row(marker: &Marker, cx: &App) -> AnyElement {
    let palette = palette(cx);
    let line = match marker {
        Marker::Interrupted => "interrupted".to_owned(),
        Marker::DaemonRestarted => "the daemon restarted".to_owned(),
        Marker::Resumed => "resumed".to_owned(),
        Marker::Compacted { before, after } => {
            format!("compacted {} → {}", count(*before), count(*after))
        }
        Marker::ConfigChanged(config) => {
            format!(
                "switched to {} / {}",
                config.model.0,
                mode_name(config.mode)
            )
        }
    };
    column()
        .py(TIGHT)
        .flex()
        .items_center()
        .gap_2()
        .text_size(tokens::META.size)
        // `off` is a disabled mark at 3:1; marker text is read, so it uses the
        // secondary text colour, which passes 4.5:1 on both grounds.
        .text_color(palette.muted)
        .child(div().h(px(1.)).flex_1().bg(palette.hairline))
        .child(line)
        .child(div().h(px(1.)).flex_1().bg(palette.hairline))
        .into_any_element()
}

/// A token count in thousands, as a marker shows it.
fn count(tokens: u64) -> String {
    if tokens >= 1000 {
        format!("{}k", tokens / 1000)
    } else {
        tokens.to_string()
    }
}

/// The mode's name as the design writes it.
fn mode_name(mode: simmr_proto::PermissionMode) -> &'static str {
    match mode {
        simmr_proto::PermissionMode::AskFirst => "Ask first",
        simmr_proto::PermissionMode::AcceptEdits => "Accept edits",
        simmr_proto::PermissionMode::PlanOnly => "Plan only",
        simmr_proto::PermissionMode::FullAccess => "Full access",
    }
}

fn error_row(row: &RowState, message: &SharedString, cx: &App) -> AnyElement {
    let palette = palette(cx);
    column()
        .child(
            h_flex()
                .id(("error", row.idx.get()))
                .test_support()
                .aria_label(message.clone())
                .items_start()
                .gap_2()
                .p_2()
                .rounded(tokens::RADIUS.control)
                .bg(palette.tint)
                .border_1()
                .border_color(palette.tint_border)
                .child(
                    // Nudged onto the first line's baseline, not the box top.
                    Icon::new(IconName::TriangleAlert)
                        .small()
                        .mt(px(1.))
                        .text_color(palette.accent),
                )
                .child(
                    div()
                        .flex_1()
                        .min_w_0()
                        .text_size(tokens::META.size)
                        .text_color(palette.tint_ink)
                        .child(message.clone()),
                ),
        )
        .into_any_element()
}
