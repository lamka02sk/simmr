//! One transcript row each: the boards' message, thinking, tool, marker and
//! error rows.

use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use gpui_kit::component::clipboard::Clipboard;
use gpui_kit::component::text::TextView;
use gpui_kit::component::{Icon, IconName, Sizable as _, h_flex, v_flex};
use gpui_kit::prelude::*;
use gpui_kit::{
    AnyElement, App, ElementId, Entity, FontWeight, IntoElement, SharedString, TestSupportExt as _,
    Window, div, px,
};
use simmr_proto::{Marker, ToolCall, ToolOutcome};
use simmr_ui::theme::tokens;
use simmr_ui::{FONT_MONO, palette};

use super::state::{ChatViewState, RowKind, RowState};
use super::{LinkOpener, needs_you};

/// The most tool output shown before "show more".
pub const TOOL_OUTPUT_PREVIEW: usize = 2 * 1024;
/// The most tool output shown after it, however long the output is.
pub const TOOL_OUTPUT_MAX: usize = 16 * 1024;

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
        RowKind::Thinking => thinking_row(&row, state, links, cx),
        RowKind::Tool(call) => tool_row(&row, call.clone(), state, cx),
        RowKind::NeedsYou(item) => needs_you::render(item, state, daemon, links, window, cx),
        RowKind::Marker(marker) => marker_row(&row, marker, cx),
        RowKind::Error(message) => error_row(&row, message, cx),
    }
}

/// The width every row shares, so the transcript reads as one column.
fn column() -> gpui_kit::Div {
    div().w_full().max_w(px(680.)).mx_auto().px_6()
}

/// A markdown view with a copy action on code blocks and links that leave
/// through `links`.
pub(super) fn markdown(
    id: impl Into<ElementId>,
    text: SharedString,
    links: &Arc<dyn LinkOpener>,
    _cx: &App,
) -> TextView {
    let links = Arc::clone(links);
    TextView::markdown(id, text)
        .selectable(true)
        .on_link_click(move |url, _event, _window, cx| links.open(url.as_ref(), cx))
        .code_block_actions(|block, _window, _cx| {
            let mut hasher = DefaultHasher::new();
            block.code().as_str().hash(&mut hasher);
            Clipboard::new(ElementId::NamedInteger("copy-code".into(), hasher.finish()))
                .value(block.code())
                .tooltip("Copy code")
        })
}

/// A streaming text view, fed by its own state.
fn streaming(
    state: &Entity<gpui_kit::component::text::TextViewState>,
    links: &Arc<dyn LinkOpener>,
) -> TextView {
    let links = Arc::clone(links);
    TextView::new(state)
        .selectable(true)
        .on_link_click(move |url, _event, _window, cx| links.open(url.as_ref(), cx))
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
        Some(live) => streaming(live, links).into_any_element(),
        None => markdown(("md", row.idx.get()), row.text.clone(), links, cx).into_any_element(),
    };
    column().child(body).into_any_element()
}

fn thinking_row(
    row: &RowState,
    state: &Entity<ChatViewState>,
    links: &Arc<dyn LinkOpener>,
    cx: &App,
) -> AnyElement {
    let palette = palette(cx);
    let expanded = row.expanded;
    let toggle = toggle_row(
        ("thinking-toggle", row.idx.get()),
        state.clone(),
        row.idx,
        expanded,
        "thinking",
        palette.muted,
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

/// A clickable line that opens and closes a row's detail.
fn toggle_row(
    id: impl Into<ElementId>,
    state: Entity<ChatViewState>,
    idx: simmr_proto::ItemIdx,
    expanded: bool,
    label: &'static str,
    color: gpui_kit::Rgba,
) -> AnyElement {
    div()
        .id(id)
        .test_support()
        .aria_label(label.to_owned())
        .flex()
        .items_center()
        .gap_1()
        .h(px(24.))
        .cursor_pointer()
        .text_size(tokens::META.size)
        .text_color(color)
        .on_click(move |_, _, cx| {
            state.update(cx, |state, cx| {
                state.update_row(idx, |row| row.expanded = !row.expanded);
                cx.notify();
            });
        })
        .child(
            Icon::new(if expanded {
                IconName::ChevronDown
            } else {
                IconName::ChevronRight
            })
            .xsmall(),
        )
        .child(label)
        .into_any_element()
}

fn tool_row(row: &RowState, call: ToolCall, state: &Entity<ChatViewState>, cx: &App) -> AnyElement {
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
    let summary = match &call.subject {
        Some(subject) => format!("{} · {subject}", call.title),
        None => call.title.clone(),
    };
    let expanded = row.expanded;
    let idx = row.idx;
    let toggle = state.clone();
    let line = h_flex()
        .id(("tool-toggle", idx.get()))
        .test_support()
        .aria_label(format!("{} {status}", call.name))
        .items_center()
        .gap_2()
        .py_1()
        .cursor_pointer()
        .on_click(move |_, _, cx| {
            toggle.update(cx, |state, cx| {
                state.update_row(idx, |row| row.expanded = !row.expanded);
                cx.notify();
            });
        })
        .child(Icon::new(icon).xsmall().text_color(color))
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
        let (shown, more) = bounded_output(
            call.output
                .as_ref()
                .map_or("", |output| output.text.as_str()),
            row.output_expanded,
        );
        let show_more = more && !row.output_expanded && call.output.is_some();
        let cut = more && row.output_expanded;
        let output = call.output.as_ref().map(|_| {
            let toggle = state.clone();
            let idx = row.idx;
            v_flex()
                .gap_1()
                .child(label("output", cx))
                .child(well(shown, cx))
                .when(show_more, |detail| {
                    detail.child(
                        div()
                            .id(("show-more", idx.get()))
                            .test_support()
                            .aria_label("show more output")
                            .cursor_pointer()
                            .text_size(tokens::META.size)
                            .text_color(palette.accent)
                            .on_click(move |_, _, cx| {
                                toggle.update(cx, |state, cx| {
                                    state.update_row(idx, |row| row.output_expanded = true);
                                    cx.notify();
                                });
                            })
                            .child("show more"),
                    )
                })
                .when(cut, |detail| {
                    detail.child(
                        div()
                            .text_size(tokens::META.size)
                            .text_color(palette.muted)
                            .child("the daemon cut the output short"),
                    )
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

/// A quiet label over a well of detail.
fn label(text: &'static str, cx: &App) -> AnyElement {
    div()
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

fn marker_row(_row: &RowState, marker: &Marker, cx: &App) -> AnyElement {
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
        .py_1()
        .flex()
        .items_center()
        .gap_2()
        .text_size(tokens::META.size)
        .text_color(palette.off)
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

/// The mode's board name.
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
                    Icon::new(IconName::TriangleAlert)
                        .small()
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
