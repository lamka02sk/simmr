//! Card: the raised surface a group of related content sits on.

use gpui_kit::TestSupportExt as _;
use gpui_kit::component::ActiveTheme as _;
use gpui_kit::prelude::*;
use gpui_kit::{AnyElement, App, ElementId, IntoElement, RenderOnce, Window, div};

use crate::theme::{box_shadow, tokens};

/// A surface with a hairline edge and a small shadow.
#[derive(gpui_kit::IntoElement)]
pub struct Card {
    id: ElementId,
    children: Vec<AnyElement>,
    padded: bool,
    outlined: bool,
}

impl Card {
    /// An empty card.
    pub fn new(id: impl Into<ElementId>) -> Self {
        Self {
            id: id.into(),
            children: Vec::new(),
            padded: true,
            outlined: false,
        }
    }

    /// Turns off the default 12px inner padding.
    pub fn unpadded(mut self) -> Self {
        self.padded = false;
        self
    }

    /// Draws a stronger border, for a card that sits on the page rather than
    /// inside another surface.
    pub fn outlined(mut self) -> Self {
        self.outlined = true;
        self
    }

    /// Adds content.
    pub fn child(mut self, child: impl IntoElement) -> Self {
        self.children.push(child.into_any_element());
        self
    }

    /// Adds content from an iterator.
    pub fn children(mut self, children: impl IntoIterator<Item = impl IntoElement>) -> Self {
        self.children
            .extend(children.into_iter().map(IntoElement::into_any_element));
        self
    }
}

impl RenderOnce for Card {
    fn render(self, _window: &mut Window, cx: &mut App) -> impl IntoElement {
        let palette = crate::theme::palette(cx);
        let dark = cx.theme().mode.is_dark();
        div()
            .id(self.id)
            .flex()
            .flex_col()
            .rounded(tokens::RADIUS.card)
            .border_1()
            .border_color(if self.outlined {
                palette.border
            } else {
                palette.hairline
            })
            .bg(palette.panel)
            .shadow(box_shadow(tokens::small_shadow(dark)))
            .when(self.padded, |card| card.p_3())
            .children(self.children)
            .test_support()
    }
}
