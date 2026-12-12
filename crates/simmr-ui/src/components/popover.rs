//! Popover surface: the panel a floating overlay draws.

use gpui_kit::TestSupportExt as _;
use gpui_kit::component::ActiveTheme as _;
use gpui_kit::prelude::*;
use gpui_kit::{AnyElement, App, ElementId, IntoElement, Pixels, RenderOnce, Window, div};

use crate::theme::{box_shadow, tokens};

/// The raised panel inside a popover, with the design system's edge, radius
/// and shadow.
///
/// Pair it with GPUI Kit's [`Popover`](gpui_kit::component::Popover) for the
/// floating behaviour:
///
/// ```no_run
/// use gpui_kit::component::button::Button;
/// use gpui_kit::component::popover::Popover;
/// use gpui_kit::component::Sizable as _;
/// use gpui_kit::prelude::*;
/// use simmr_ui::components::PopoverSurface;
///
/// Popover::new("model-picker")
///     .trigger(Button::new("model").small().label("model one"))
///     .content(|_, _, _| {
///         PopoverSurface::new("model-picker-panel")
///             .child("One model is wired in.")
///             .into_any_element()
///     });
/// ```
#[derive(gpui_kit::IntoElement)]
pub struct PopoverSurface {
    id: ElementId,
    children: Vec<AnyElement>,
    width: Option<Pixels>,
}

impl PopoverSurface {
    /// An empty surface.
    pub fn new(id: impl Into<ElementId>) -> Self {
        Self {
            id: id.into(),
            children: Vec::new(),
            width: None,
        }
    }

    /// Fixes the surface's width.
    pub fn width(mut self, width: impl Into<Pixels>) -> Self {
        self.width = Some(width.into());
        self
    }

    /// Adds content.
    pub fn child(mut self, child: impl IntoElement) -> Self {
        self.children.push(child.into_any_element());
        self
    }
}

impl RenderOnce for PopoverSurface {
    fn render(self, _window: &mut Window, cx: &mut App) -> impl IntoElement {
        let palette = crate::theme::palette(cx);
        let dark = cx.theme().mode.is_dark();
        div()
            .id(self.id)
            .flex()
            .flex_col()
            .p_1p5()
            .rounded(tokens::RADIUS.card)
            .border_1()
            .border_color(palette.border)
            .bg(palette.raised)
            .text_color(palette.ink)
            .shadow(box_shadow(tokens::popover_shadow(dark)))
            .when_some(self.width, |surface, width| surface.w(width))
            .children(self.children)
            .test_support()
    }
}
