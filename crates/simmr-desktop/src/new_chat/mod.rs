//! The New chat screen: the Tofu slot, the greeting and the chat box.
//!
//! The screen is a [`MainSurface`](crate::shell::MainSurface) for
//! [`AppRoute::NewChat`](crate::shell::AppRoute::NewChat). The chat box it
//! holds follows the daemon's selected chat, so the same box serves an open
//! chat when the route changes.

use gpui_kit::component::v_flex;
use gpui_kit::{
    AnyElement, App, Entity, FontWeight, Role, TestSupportExt as _, Window, div, prelude::*, px,
};
use simmr_ui::theme::tokens;
use simmr_ui::{FONT_DISPLAY, palette};

use crate::chat_box::ChatBox;
use crate::shell::{MainContext, MainSurface};

/// The greeting's line, exactly as the design writes it.
const GREETING: &str = "what do you need.";

/// The New chat screen: a place for Tofu, the greeting and the chat box.
pub struct NewChatScreen {
    chat_box: Entity<ChatBox>,
}

impl NewChatScreen {
    /// Builds the screen showing `chat_box`.
    ///
    /// The box follows the daemon's selected chat, so a screen and an open
    /// chat can share one.
    pub fn new(chat_box: Entity<ChatBox>) -> Self {
        Self { chat_box }
    }

    /// The chat box at the bottom of the screen.
    pub fn chat_box(&self) -> &Entity<ChatBox> {
        &self.chat_box
    }
}

impl MainSurface for NewChatScreen {
    fn render(&self, _context: &MainContext, _window: &mut Window, cx: &mut App) -> AnyElement {
        let palette = palette(cx);
        // Anchored at the top: a growing draft then extends downwards instead
        // of shifting the greeting and Tofu's place up.
        v_flex()
            .id("new-chat")
            .size_full()
            .items_center()
            .justify_start()
            .gap(px(20.))
            .px_6()
            .pt(px(180.))
            .pb(px(96.))
            .child(
                // Tofu's place: the drawing is a separate package. The slot
                // keeps the design's size so the greeting below does not move
                // when the drawing arrives.
                div().id("tofu-slot").w(px(104.)).h(px(104.)).flex_none(),
            )
            .child(
                div()
                    .id("new-chat-greeting")
                    .role(Role::Heading)
                    .test_support()
                    .aria_label(GREETING)
                    .font_family(FONT_DISPLAY)
                    .font_weight(FontWeight::BOLD)
                    .text_size(tokens::TOFU_LINE.size)
                    .line_height(tokens::TOFU_LINE.line_height)
                    .text_center()
                    .text_color(palette.ink)
                    .child(GREETING),
            )
            .child(
                div()
                    .w_full()
                    .flex()
                    .justify_center()
                    .mt(px(8.))
                    .child(self.chat_box.clone()),
            )
            .into_any_element()
    }
}
