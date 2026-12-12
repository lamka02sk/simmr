//! Menus: the popover surface, its items, section labels and separators.

use std::rc::Rc;

use gpui_kit::TestSupportExt as _;
use gpui_kit::component::{ActiveTheme as _, Icon, IconName, Sizable as _};
use gpui_kit::prelude::*;
use gpui_kit::{
    AnyElement, App, ClickEvent, ElementId, IntoElement, Pixels, RenderOnce, SharedString, Window,
    div, px,
};

use crate::components::{ClickHandler, HoverHandler};
use crate::theme::{box_shadow, tokens};

/// The floating list a menu lives in.
#[derive(gpui_kit::IntoElement)]
pub struct Menu {
    id: ElementId,
    children: Vec<AnyElement>,
    width: Option<Pixels>,
}

impl Menu {
    /// An empty menu.
    pub fn new(id: impl Into<ElementId>) -> Self {
        Self {
            id: id.into(),
            children: Vec::new(),
            width: None,
        }
    }

    /// Fixes the menu's width.
    pub fn width(mut self, width: impl Into<Pixels>) -> Self {
        self.width = Some(width.into());
        self
    }

    /// Adds an item, section label or separator.
    pub fn child(mut self, child: impl IntoElement) -> Self {
        self.children.push(child.into_any_element());
        self
    }

    /// Adds several entries.
    pub fn children(mut self, children: impl IntoIterator<Item = impl IntoElement>) -> Self {
        self.children
            .extend(children.into_iter().map(IntoElement::into_any_element));
        self
    }
}

impl RenderOnce for Menu {
    fn render(self, _window: &mut Window, cx: &mut App) -> impl IntoElement {
        let palette = crate::theme::palette(cx);
        let dark = cx.theme().mode.is_dark();
        div()
            .id(self.id)
            .flex()
            .flex_col()
            .gap_0p5()
            .p_1p5()
            .rounded(tokens::RADIUS.card)
            .border_1()
            .border_color(palette.border)
            .bg(palette.raised)
            .shadow(box_shadow(tokens::popover_shadow(dark)))
            .when_some(self.width, |menu, width| menu.w(width))
            .children(self.children)
            .test_support()
    }
}

/// One actionable line of a menu.
#[derive(gpui_kit::IntoElement)]
pub struct MenuItem {
    id: ElementId,
    label: SharedString,
    shortcut: Option<SharedString>,
    icon: Option<AnyElement>,
    checked: bool,
    disabled: bool,
    danger: bool,
    on_click: Option<ClickHandler>,
    on_hover: Option<HoverHandler>,
}

impl MenuItem {
    /// An enabled item with a label.
    pub fn new(id: impl Into<ElementId>, label: impl Into<SharedString>) -> Self {
        Self {
            id: id.into(),
            label: label.into(),
            shortcut: None,
            icon: None,
            checked: false,
            disabled: false,
            danger: false,
            on_click: None,
            on_hover: None,
        }
    }

    /// The keyboard shortcut printed at the right edge.
    pub fn shortcut(mut self, shortcut: impl Into<SharedString>) -> Self {
        self.shortcut = Some(shortcut.into());
        self
    }

    /// An icon before the label.
    pub fn icon(mut self, icon: impl IntoElement) -> Self {
        self.icon = Some(icon.into_any_element());
        self
    }

    /// Shows a check mark and marks the item as the chosen one.
    pub fn checked(mut self, checked: bool) -> Self {
        self.checked = checked;
        self
    }

    /// Dims the item and refuses presses.
    pub fn disabled(mut self) -> Self {
        self.disabled = true;
        self
    }

    /// Paints the item in the needs-you accent.
    pub fn danger(mut self) -> Self {
        self.danger = true;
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

    /// Reports pointer enter and leave.
    pub fn on_hover(mut self, handler: impl Fn(&bool, &mut Window, &mut App) + 'static) -> Self {
        self.on_hover = Some(Rc::new(handler));
        self
    }
}

impl RenderOnce for MenuItem {
    fn render(self, _window: &mut Window, cx: &mut App) -> impl IntoElement {
        let palette = crate::theme::palette(cx);
        let disabled = self.disabled;
        let mut item = div()
            .id(self.id)
            .flex()
            .items_center()
            .h(px(30.))
            .gap_2()
            .items_center()
            .rounded(tokens::RADIUS.control)
            .px_2()
            .text_size(px(13.))
            .text_color(if self.danger {
                palette.accent
            } else if disabled {
                palette.muted
            } else {
                palette.ink
            })
            .when_some(self.icon, |item, icon| item.child(icon))
            .child(
                div()
                    .flex_1()
                    .min_w_0()
                    .whitespace_nowrap()
                    .text_ellipsis()
                    .child(self.label),
            )
            .when_some(self.shortcut, |item, shortcut| {
                item.child(
                    div()
                        .flex_none()
                        .text_size(px(12.))
                        .text_color(palette.muted)
                        .child(shortcut),
                )
            })
            .when(self.checked, |item| {
                item.child(Icon::new(IconName::Check).xsmall().text_color(palette.ink))
            })
            .when(!disabled, |item| {
                item.hover(move |style| style.bg(palette.selected))
            })
            .when(disabled, |item| item.opacity(0.5));
        if let Some(on_hover) = self.on_hover {
            item = item.on_hover(move |hovered, window, cx| on_hover(hovered, window, cx));
        }
        if let Some(on_click) = self.on_click.filter(|_| !disabled) {
            item = item.on_click(move |event, window, cx| on_click(event, window, cx));
        }
        item.test_support()
    }
}

/// A heading over a group of menu items.
#[derive(gpui_kit::IntoElement)]
pub struct MenuSection {
    label: SharedString,
}

impl MenuSection {
    /// A section label.
    pub fn new(label: impl Into<SharedString>) -> Self {
        Self {
            label: label.into(),
        }
    }
}

impl RenderOnce for MenuSection {
    fn render(self, _window: &mut Window, cx: &mut App) -> impl IntoElement {
        let palette = crate::theme::palette(cx);
        div()
            .h(px(24.))
            .px_2()
            .flex()
            .items_center()
            .text_size(px(12.))
            .font_weight(gpui_kit::FontWeight::SEMIBOLD)
            .text_color(palette.muted)
            .child(self.label)
    }
}

/// A one-pixel rule between groups of menu items.
#[derive(gpui_kit::IntoElement)]
pub struct MenuSeparator;

impl MenuSeparator {
    /// A separator.
    pub fn new() -> Self {
        Self
    }
}

impl Default for MenuSeparator {
    fn default() -> Self {
        Self::new()
    }
}

impl RenderOnce for MenuSeparator {
    fn render(self, _window: &mut Window, cx: &mut App) -> impl IntoElement {
        let palette = crate::theme::palette(cx);
        div().my_1().mx_2().h(px(1.)).bg(palette.hairline)
    }
}
