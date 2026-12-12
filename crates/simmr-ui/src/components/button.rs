//! Buttons: primary, secondary, ghost, small, send and icon-only.

use gpui_kit::component::button::{Button as KitButton, ButtonVariants as _};
use gpui_kit::component::{Disableable as _, IconName, Sizable as _};
use gpui_kit::prelude::*;
use gpui_kit::{App, ClickEvent, ElementId, IntoElement, RenderOnce, SharedString, Window, px};

use crate::components::ClickHandler;
use crate::theme::tokens::{self, RADIUS};

/// Which emphasis a button carries.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ButtonKind {
    /// The one action of a surface: Allow once, Answer. Accent-filled in the boards.
    #[default]
    Primary,
    /// A quieter bordered action beside it: Commit, Edit, Sign out.
    Secondary,
    /// A borderless action for toolbars and rows.
    Ghost,
    /// The ink-filled send button, 32px tall.
    Send,
}

/// A button, styled from the design tokens.
#[derive(gpui_kit::IntoElement)]
pub struct Button {
    id: ElementId,
    kind: ButtonKind,
    label: Option<SharedString>,
    accessibility_label: Option<SharedString>,
    icon: Option<IconName>,
    small: bool,
    height: Option<gpui_kit::Pixels>,
    on_tint: bool,
    disabled: bool,
    on_click: Option<ClickHandler>,
}

impl Button {
    /// A primary button with an id and no content yet.
    pub fn new(id: impl Into<ElementId>) -> Self {
        Self {
            id: id.into(),
            kind: ButtonKind::Primary,
            label: None,
            accessibility_label: None,
            icon: None,
            small: false,
            height: None,
            on_tint: false,
            disabled: false,
            on_click: None,
        }
    }

    /// An icon-only button. The label is required: it is both the announced
    /// name and the tooltip.
    pub fn icon(id: impl Into<ElementId>, icon: IconName, label: impl Into<SharedString>) -> Self {
        let label = label.into();
        Self::new(id)
            .ghost()
            .icon_before(icon)
            .accessibility_label(label)
    }

    /// The text the button shows.
    pub fn label(mut self, label: impl Into<SharedString>) -> Self {
        self.label = Some(label.into());
        self
    }

    /// An icon before the label, or alone when there is no label.
    pub fn icon_before(mut self, icon: IconName) -> Self {
        self.icon = Some(icon);
        self
    }

    /// The name a screen reader announces and the tooltip shown.
    pub fn accessibility_label(mut self, label: impl Into<SharedString>) -> Self {
        self.accessibility_label = Some(label.into());
        self
    }

    /// The 26px size for buttons inside cards and rows.
    pub fn small(mut self) -> Self {
        self.small = true;
        self
    }

    /// Overrides the height, for a control that follows a screen-specific
    /// token instead of the kind's default.
    pub fn height(mut self, height: gpui_kit::Pixels) -> Self {
        self.height = Some(height);
        self
    }

    /// A secondary button.
    pub fn secondary(mut self) -> Self {
        self.kind = ButtonKind::Secondary;
        self
    }

    /// A ghost button: no fill until hovered.
    pub fn ghost(mut self) -> Self {
        self.kind = ButtonKind::Ghost;
        self
    }

    /// The ink-filled send button.
    pub fn send(mut self) -> Self {
        self.kind = ButtonKind::Send;
        self
    }

    /// Draws the border in the needs-you tint, for a button inside that block.
    pub fn on_tint(mut self) -> Self {
        self.on_tint = true;
        self
    }

    /// Refuses presses and dims the button.
    pub fn disabled(mut self) -> Self {
        self.disabled = true;
        self
    }

    /// The height and side padding this button renders with.
    pub fn metrics(&self) -> ButtonMetrics {
        let (default_height, padding) = match (self.kind, self.small) {
            (ButtonKind::Send, _) => (tokens::CONTROL.send, px(12.)),
            (ButtonKind::Secondary, _) | (_, true) => (tokens::CONTROL.small_button, px(9.)),
            (ButtonKind::Primary, _) => (tokens::CONTROL.control, px(12.)),
            (ButtonKind::Ghost, _) => (tokens::CONTROL.control, px(8.)),
        };
        ButtonMetrics {
            height: self.height.unwrap_or(default_height),
            padding,
        }
    }

    /// Runs on a press.
    pub fn on_click(
        mut self,
        handler: impl Fn(&ClickEvent, &mut Window, &mut App) + 'static,
    ) -> Self {
        self.on_click = Some(std::rc::Rc::new(handler));
        self
    }
}

impl RenderOnce for Button {
    fn render(self, _window: &mut Window, cx: &mut App) -> impl IntoElement {
        let palette = crate::theme::palette(cx);
        let metrics = self.metrics();
        let mut button = KitButton::new(self.id);
        button = match self.kind {
            ButtonKind::Primary => button.danger(),
            ButtonKind::Secondary => button.secondary(),
            ButtonKind::Ghost => button.ghost(),
            ButtonKind::Send => button.primary(),
        };
        if self.small {
            button = button.small();
        }
        if let Some(label) = self.label {
            button = button.label(label);
        }
        if let Some(icon) = self.icon {
            button = button.icon(icon);
        }
        if let Some(label) = self.accessibility_label {
            button = button.accessibility_label(label.clone()).tooltip(label);
        }
        button = button
            .h(metrics.height)
            .px(metrics.padding)
            .rounded(match self.kind {
                ButtonKind::Send => RADIUS.field,
                _ => RADIUS.control,
            })
            .font_weight(gpui_kit::FontWeight::MEDIUM);
        // A bordered kind needs a width, not only a colour: without it the
        // border is set but never drawn.
        if self.on_tint {
            button = button.border_1().border_color(palette.tint_border);
        } else if self.kind == ButtonKind::Secondary {
            button = button.border_1().border_color(palette.border);
        }
        if self.disabled {
            button = button.disabled(true);
        }
        if let Some(on_click) = self.on_click {
            button = button.on_click(move |event, window, cx| on_click(event, window, cx));
        }
        button
    }
}

/// The measured shape of a button.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ButtonMetrics {
    /// The rendered height.
    pub height: gpui_kit::Pixels,
    /// The left and right padding.
    pub padding: gpui_kit::Pixels,
}
