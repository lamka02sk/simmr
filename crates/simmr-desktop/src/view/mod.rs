//! The chat view: the transcript, its rows, the needs-you blocks and the
//! toolbar that stops a turn.
//!
//! [`ChatSurface`] is the [`MainSurface`] of the chat route. It draws the
//! open chat's transcript from the [`DaemonModel`] and leaves the chat box a
//! [`ComposerSlot`] below it; the new-chat route keeps the shell's
//! [`Placeholder`]. The streaming text of a reply is owned by one
//! `TextViewState` per item, fed only with what the item gained.

mod commands;
mod feed;
mod header;
mod needs_you;
mod rows;
mod state;
mod status;

#[cfg(test)]
mod tests;

use std::sync::Arc;

use gpui_kit::component::message_scroller::MessageScroller;
use gpui_kit::component::v_flex;
use gpui_kit::prelude::*;
use gpui_kit::{AnyElement, App, Entity, Pixels, Role, TestSupportExt as _, Window, div, px};
use simmr_proto::ChatId;
use simmr_ui::palette;

use crate::bridge::DaemonModel;
use crate::shell::{AppRoute, MainContext, MainSurface, Placeholder};

pub use state::{AnswerDraft, ChatViewState, Follow, PermissionChoice, RowKind, RowState};
pub use status::ChatStatus;

/// Where a link in the transcript goes.
///
/// The view never opens a browser itself: the app hands it the system opener,
/// and a test hands it one that only records the URL.
pub trait LinkOpener: Send + Sync + 'static {
    /// Opens `url`.
    fn open(&self, url: &str, cx: &mut App);
}

/// Opens links with the desktop's default browser.
pub struct SystemLinks;

impl LinkOpener for SystemLinks {
    fn open(&self, url: &str, cx: &mut App) {
        cx.open_url(url);
    }
}

/// Whether a URL may leave the app: only the web schemes are opened.
///
/// Markdown can carry any scheme, and a `file:` or `ssh:` link would hand
/// the opener something that is not a web page; those render as plain text
/// and are never opened.
pub fn openable(url: &str) -> bool {
    let scheme = url.split_once(':').map_or("", |(scheme, _)| scheme);
    scheme.eq_ignore_ascii_case("http") || scheme.eq_ignore_ascii_case("https")
}

/// Whether a click is one that opens a link.
///
/// A left or middle mouse click opens, as does keyboard activation; a right
/// click belongs to a context menu, not to the link.
pub fn opening_click(event: &gpui_kit::ClickEvent) -> bool {
    use gpui_kit::{ClickEvent, MouseButton};
    match event {
        ClickEvent::Mouse(mouse) => {
            matches!(mouse.up.button, MouseButton::Left | MouseButton::Middle)
        }
        ClickEvent::Keyboard(_) | ClickEvent::Touch(_) => true,
    }
}

/// Hands `url` to `opener` when it is a web link clicked with the opening
/// button; anything else is ignored.
pub fn open_link(
    opener: &Arc<dyn LinkOpener>,
    url: &str,
    event: &gpui_kit::ClickEvent,
    cx: &mut App,
) {
    if openable(url) && opening_click(event) {
        opener.open(url, cx);
    }
}

/// The slot under the transcript where the chat box goes.
pub trait ComposerSlot: 'static {
    /// Draws the chat box for `chat`, if one is open.
    fn render(&self, chat: Option<ChatId>, window: &mut Window, cx: &mut App) -> AnyElement;
}

/// The height the chat box occupies, reserved while it is absent.
pub const CHAT_BOX_HEIGHT: Pixels = px(120.);

/// The empty slot: it keeps the chat box's height so the layout is final.
pub struct EmptyComposer;

impl ComposerSlot for EmptyComposer {
    fn render(&self, _chat: Option<ChatId>, _window: &mut Window, _cx: &mut App) -> AnyElement {
        div()
            .id("composer-slot")
            .w_full()
            .h(CHAT_BOX_HEIGHT)
            .into_any_element()
    }
}

/// Binds the chat view's shortcuts.
pub fn bind_keys(cx: &mut App) {
    header::bind_keys(cx);
}

/// The chat route's main surface.
pub struct ChatSurface {
    daemon: Entity<DaemonModel>,
    state: Entity<ChatViewState>,
    links: Arc<dyn LinkOpener>,
    composer: Box<dyn ComposerSlot>,
    placeholder: Placeholder,
}

impl ChatSurface {
    /// A surface that follows `daemon`.
    pub fn new(daemon: Entity<DaemonModel>, cx: &mut App) -> Self {
        let state = cx.new(|cx| ChatViewState::new(daemon.clone(), cx));
        let placeholder = Placeholder::new(daemon.clone());
        Self {
            daemon,
            state,
            links: Arc::new(SystemLinks),
            composer: Box::new(EmptyComposer),
            placeholder,
        }
    }

    /// Replaces where links go.
    pub fn with_links(mut self, links: Arc<dyn LinkOpener>) -> Self {
        self.links = links;
        self
    }

    /// Fills the chat box slot.
    pub fn with_composer(mut self, composer: Box<dyn ComposerSlot>) -> Self {
        self.composer = composer;
        self
    }

    /// The view state, for the chat box and for tests.
    pub fn state(&self) -> &Entity<ChatViewState> {
        &self.state
    }

    /// One chat: the toolbar, the transcript and the chat box slot.
    fn chat(&self, chat: ChatId, window: &mut Window, cx: &mut App) -> AnyElement {
        let probe = FrameProbe::start();
        let palette = palette(cx);
        let (count, scroller, focus) = {
            let state = self.state.read(cx);
            (
                state.rows().len(),
                state.scroller().clone(),
                state.focus_handle().clone(),
            )
        };

        let rows = self.state.clone();
        let links = Arc::clone(&self.links);
        let row_daemon = self.daemon.clone();
        let list = MessageScroller::new("transcript", scroller, move |ix, window, cx| {
            match rows.read(cx).row(ix) {
                Some(row) => rows::render(row, &rows, &row_daemon, &links, window, cx),
                None => div().into_any_element(),
            }
        })
        .flex_1()
        .min_h_0()
        .jump_button(true)
        .scrollbar(true)
        .with_bottom_fade(palette.ground);

        let stop_state = self.state.clone();
        let stop_daemon = self.daemon.clone();
        let toolbar = header::render(&self.state, &self.daemon, cx);

        let content = v_flex()
            .id("chat")
            .size_full()
            .child(toolbar)
            .child(
                div()
                    .id("transcript-frame")
                    .test_support()
                    .role(Role::Log)
                    .aria_label("Chat transcript")
                    .flex_1()
                    .min_h_0()
                    .track_focus(&focus)
                    .key_context(header::TRANSCRIPT_CONTEXT)
                    .focusable()
                    .on_action(move |_: &header::StopTurn, _: &mut Window, cx: &mut App| {
                        header::stop(&stop_state, &stop_daemon, cx);
                    })
                    .child(if count == 0 {
                        empty_state(cx)
                    } else {
                        list.into_any_element()
                    }),
            )
            .child(self.composer.render(Some(chat), window, cx))
            .into_any_element();
        if let Some(probe) = probe {
            let scroller = self.state.read(cx).scroller().clone();
            probe.finish(count, &scroller, cx);
        }
        content
    }
}

/// A calm line for a chat with nothing in it yet.
fn empty_state(cx: &App) -> AnyElement {
    let palette = palette(cx);
    div()
        .id("chat-empty")
        .size_full()
        .flex()
        .items_center()
        .justify_center()
        .text_size(simmr_ui::theme::tokens::INTERFACE_TEXT.size)
        .text_color(palette.muted)
        .child("no messages yet")
        .into_any_element()
}

/// Times one chat render when `SIMMR_FRAME_PROBE` is set.
///
/// The streaming demo runs with it to report build time and scroll position;
/// a normal run reads no clock and formats nothing.
struct FrameProbe(std::time::Instant);

impl FrameProbe {
    fn start() -> Option<Self> {
        // Read once: a frame should do no environment lookup or formatting.
        static PROBE: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
        let probe = *PROBE.get_or_init(|| std::env::var_os("SIMMR_FRAME_PROBE").is_some());
        probe.then(|| Self(std::time::Instant::now()))
    }

    fn finish(
        self,
        rows: usize,
        scroller: &Entity<gpui_kit::component::message_scroller::MessageScrollerState>,
        cx: &App,
    ) {
        let scroller = scroller.read(cx);
        let scroll = scroller.logical_scroll_top();
        tracing::info!(
            build_ms = self.0.elapsed().as_secs_f64() * 1000.,
            rows,
            following = scroller.is_following_tail(),
            scroll_item = scroll.item_ix,
            scroll_offset = f32::from(scroll.offset_in_item),
            "chat frame"
        );
    }
}

impl MainSurface for ChatSurface {
    fn render(&self, context: &MainContext, window: &mut Window, cx: &mut App) -> AnyElement {
        match context.route {
            AppRoute::NewChat => self.placeholder.render(context, window, cx),
            AppRoute::Chat(chat) => self.chat(chat, window, cx),
        }
    }
}
