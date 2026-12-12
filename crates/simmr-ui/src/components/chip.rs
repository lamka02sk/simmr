//! Chips: the small pills that label a value or a state.

use std::rc::Rc;

use gpui_kit::TestSupportExt as _;
use gpui_kit::prelude::*;
use gpui_kit::{
    App, ClickEvent, ElementId, IntoElement, RenderOnce, SharedString, Window, div, px,
};

use crate::components::{ClickHandler, HoverHandler};
use crate::theme::{Palette, tokens};

/// What a chip is saying.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ChipTone {
    /// A plain value: a model, an effort, a count.
    #[default]
    Neutral,
    /// Something needs you. The only red on a screen.
    Accent,
    /// Work is running.
    Running,
    /// Lines or items were added.
    Added,
    /// A quiet, secondary detail.
    Muted,
}

impl ChipTone {
    fn colors(self, palette: Palette) -> (gpui_kit::Rgba, gpui_kit::Rgba, gpui_kit::Rgba) {
        match self {
            ChipTone::Neutral => (palette.panel, palette.border, palette.ink),
            ChipTone::Accent => (palette.tint, palette.tint_border, palette.accent),
            ChipTone::Running => (
                palette.running_track,
                palette.running_track,
                palette.running,
            ),
            ChipTone::Added => (palette.added_line, palette.added_line, palette.added),
            ChipTone::Muted => (palette.quiet, palette.hairline, palette.muted),
        }
    }
}

/// A small pill with a label and an optional status dot.
#[derive(gpui_kit::IntoElement)]
pub struct Chip {
    id: ElementId,
    label: SharedString,
    tone: ChipTone,
    dot: bool,
    disabled: bool,
    on_click: Option<ClickHandler>,
    on_hover: Option<HoverHandler>,
}

impl Chip {
    /// A neutral chip.
    pub fn new(id: impl Into<ElementId>, label: impl Into<SharedString>) -> Self {
        Self {
            id: id.into(),
            label: label.into(),
            tone: ChipTone::Neutral,
            dot: false,
            disabled: false,
            on_click: None,
            on_hover: None,
        }
    }

    /// Sets what the chip is saying.
    pub fn tone(mut self, tone: ChipTone) -> Self {
        self.tone = tone;
        self
    }

    /// Draws a status dot in the chip's text colour.
    pub fn dot(mut self) -> Self {
        self.dot = true;
        self
    }

    /// Dims the chip and refuses presses.
    pub fn disabled(mut self) -> Self {
        self.disabled = true;
        self
    }

    /// Runs on a press.
    pub fn on_click(
        mut self,
        handler: impl Fn(&ClickEvent, &mut Window, &mut App) + 'static,
    ) -> Self {
        self.on_click = Some(Rc::new(handler));
        self
    }

    /// Reports pointer enter and leave, for tests and analytics.
    pub fn on_hover(mut self, handler: impl Fn(&bool, &mut Window, &mut App) + 'static) -> Self {
        self.on_hover = Some(Rc::new(handler));
        self
    }
}

impl RenderOnce for Chip {
    fn render(self, _window: &mut Window, cx: &mut App) -> impl IntoElement {
        let palette = crate::theme::palette(cx);
        let (background, border, foreground) = self.tone.colors(palette);
        let disabled = self.disabled;
        let mut chip = div()
            .id(self.id.clone())
            .flex()
            .items_center()
            .h(tokens::CONTROL.small_button)
            .gap_1p5()
            .px_2()
            .items_center()
            .rounded(tokens::RADIUS.control)
            .border_1()
            .border_color(border)
            .bg(background)
            .text_size(px(12.))
            .font_weight(gpui_kit::FontWeight::MEDIUM)
            .text_color(foreground)
            .child(self.label)
            .when(self.dot, |chip| {
                chip.child(div().size(px(6.)).flex_none().rounded_full().bg(foreground))
            })
            .when(!disabled, |chip| {
                chip.hover(move |style| style.bg(palette.selected))
                    .active(move |style| style.bg(palette.fill))
            })
            .when(disabled, |chip| chip.opacity(0.5));
        if let Some(on_hover) = self.on_hover {
            chip = chip.on_hover(move |hovered, window, cx| on_hover(hovered, window, cx));
        }
        if let Some(on_click) = self.on_click.filter(|_| !disabled) {
            chip = chip.on_click(move |event, window, cx| on_click(event, window, cx));
        }
        chip.test_support()
    }
}
