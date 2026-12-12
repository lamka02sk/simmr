//! Chips: the small pills that label a value or a state.

use std::rc::Rc;

use gpui_kit::TestSupportExt as _;
use gpui_kit::component::ThemeStyled as _;
use gpui_kit::prelude::*;
use gpui_kit::{
    App, ClickEvent, ElementId, FontWeight, IntoElement, KeyDownEvent, RenderOnce, SharedString,
    Window, div, px,
};

use crate::components::support::{focus_visible, is_activation_key};
use crate::components::{ClickHandler, HoverHandler};
use crate::theme::{Palette, tokens};

/// What a chip is saying.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ChipTone {
    /// A plain value: a model, an effort, a count. The toolbar pill.
    #[default]
    Neutral,
    /// Something needs you. The only red on a screen.
    Accent,
    /// Work is running. The text stays readable; only the dot is green.
    Running,
    /// Lines or items were added.
    Added,
    /// A quiet, secondary detail.
    Muted,
}

impl ChipTone {
    /// Background, border, text and dot colour for a tone.
    fn colors(
        self,
        palette: Palette,
        open: bool,
    ) -> (
        Option<gpui_kit::Rgba>,
        gpui_kit::Rgba,
        gpui_kit::Rgba,
        gpui_kit::Rgba,
    ) {
        match self {
            ChipTone::Neutral => (
                open.then_some(palette.selected),
                palette.border,
                palette.ink,
                palette.muted,
            ),
            ChipTone::Accent => (
                Some(if open {
                    palette.selection
                } else {
                    palette.tint
                }),
                palette.tint_border,
                palette.accent,
                palette.accent,
            ),
            ChipTone::Running => (
                open.then_some(palette.selected),
                palette.hairline,
                palette.muted,
                palette.running,
            ),
            ChipTone::Added => (
                Some(palette.added_line),
                palette.added_line,
                palette.added,
                palette.added,
            ),
            ChipTone::Muted => (
                open.then_some(palette.selected),
                palette.hairline,
                palette.muted,
                palette.muted,
            ),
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
    open: bool,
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
            open: false,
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

    /// Draws a status dot in the tone's dot colour.
    pub fn dot(mut self) -> Self {
        self.dot = true;
        self
    }

    /// Paints the chip as the control it opens, for a chip that owns a menu.
    pub fn open(mut self, open: bool) -> Self {
        self.open = open;
        self
    }

    /// Dims the chip and refuses presses.
    pub fn disabled(mut self) -> Self {
        self.disabled = true;
        self
    }

    /// Runs on a press, or on Enter or Space while focused.
    pub fn on_click(
        mut self,
        handler: impl Fn(&ClickEvent, &mut Window, &mut App) + 'static,
    ) -> Self {
        self.on_click = Some(Rc::new(handler));
        self
    }

    /// Reports pointer enter and leave.
    pub fn on_hover(mut self, handler: impl Fn(&bool, &mut Window, &mut App) + 'static) -> Self {
        self.on_hover = Some(Rc::new(handler));
        self
    }
}

impl RenderOnce for Chip {
    fn render(self, window: &mut Window, cx: &mut App) -> impl IntoElement {
        let palette = crate::theme::palette(cx);
        let (background, border, foreground, dot_color) = self.tone.colors(palette, self.open);
        let disabled = self.disabled;
        let focus = window
            .use_keyed_state(self.id.clone(), cx, |_, cx| cx.focus_handle())
            .read(cx)
            .clone()
            .tab_index(0)
            .tab_stop(!disabled);
        let focus_visible = focus_visible(&focus, window);
        let on_click = self.on_click.filter(|_| !disabled);
        let activate = on_click.clone();

        let chip = div()
            .id(self.id)
            .flex()
            .items_center()
            .h(tokens::CONTROL.control)
            .gap(px(5.))
            .pl(px(8.))
            .pr(px(5.))
            .rounded(tokens::RADIUS.control)
            .border_1()
            .border_color(border)
            .text_size(px(12.))
            .font_weight(FontWeight::MEDIUM)
            .text_color(foreground)
            .when_some(background, |chip, background| chip.bg(background))
            .when(!disabled, |chip| {
                chip.hover(move |style| style.bg(palette.selected))
                    .active(move |style| style.bg(palette.fill))
            })
            .when(disabled, |chip| chip.opacity(0.5))
            .when(focus_visible, |chip| chip.focus_ring_style(window, cx))
            .child(self.label)
            .when(self.dot, |chip| {
                chip.child(div().size(px(6.)).flex_none().rounded_full().bg(dot_color))
            })
            .test_support()
            .track_focus(&focus)
            .on_key_down(move |event: &KeyDownEvent, window, cx| {
                if let Some(on_click) = &activate
                    && is_activation_key(event)
                {
                    cx.stop_propagation();
                    on_click(&ClickEvent::default(), window, cx);
                }
            });
        let chip = if let Some(on_hover) = self.on_hover {
            chip.on_hover(move |hovered, window, cx| on_hover(hovered, window, cx))
        } else {
            chip
        };
        match on_click {
            Some(on_click) => chip
                .on_click(move |event, window, cx| on_click(event, window, cx))
                .into_any_element(),
            None => chip.into_any_element(),
        }
    }
}
