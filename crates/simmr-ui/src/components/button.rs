//! Buttons: primary, secondary, ghost, the small size and the icon-only form.

use gpui_kit::component::button::{Button as KitButton, ButtonVariants as _};
use gpui_kit::component::{Disableable as _, IconName, Sizable as _};
use gpui_kit::prelude::*;
use gpui_kit::{App, ClickEvent, ElementId, IntoElement, RenderOnce, SharedString, Window, px};

use crate::components::ClickHandler;
use crate::theme::tokens::{CONTROL, RADIUS};

/// Which emphasis a button carries.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ButtonKind {
    /// The one action of a surface: send, merge, launch. Ink in light, light in dark.
    #[default]
    Primary,
    /// A quieter filled action beside the primary one.
    Secondary,
    /// A borderless action for toolbars and rows.
    Ghost,
}

/// A button, styled from the design tokens.
#[derive(gpui_kit::IntoElement)]
pub struct Button {
    id: ElementId,
    kind: ButtonKind,
    label: Option<SharedString>,
    icon: Option<IconName>,
    small: bool,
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
            icon: None,
            small: false,
            disabled: false,
            on_click: None,
        }
    }

    /// The text the button shows.
    pub fn label(mut self, label: impl Into<SharedString>) -> Self {
        self.label = Some(label.into());
        self
    }

    /// An icon before the label, or alone when there is no label.
    pub fn icon(mut self, icon: IconName) -> Self {
        self.icon = Some(icon);
        self
    }

    /// The 26px size for buttons inside cards and rows.
    pub fn small(mut self) -> Self {
        self.small = true;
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

    /// Refuses presses and dims the button.
    pub fn disabled(mut self) -> Self {
        self.disabled = true;
        self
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
    fn render(self, window: &mut Window, cx: &mut App) -> impl IntoElement {
        let mut button = KitButton::new(self.id);
        button = match self.kind {
            ButtonKind::Primary => button.primary(),
            ButtonKind::Secondary => button.secondary(),
            ButtonKind::Ghost => button.ghost(),
        };
        if self.small {
            button = button.small();
        }
        button = button
            .label(self.label.unwrap_or_default())
            .h(if self.small {
                CONTROL.small_button
            } else {
                CONTROL.control
            })
            .rounded(RADIUS.control)
            .text_size(px(13.));
        if let Some(icon) = self.icon {
            button = button.icon(icon);
        }
        if self.disabled {
            button = button.disabled(true);
        }
        if let Some(on_click) = self.on_click {
            button = button.on_click(move |event, window, cx| on_click(event, window, cx));
        }
        button.render(window, cx)
    }
}
