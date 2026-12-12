//! Menus: the popover surface, its items, section labels and separators.

use std::rc::Rc;

use gpui_kit::TestSupportExt as _;
use gpui_kit::component::{ActiveTheme as _, Icon, IconName, Sizable as _, ThemeStyled as _};
use gpui_kit::prelude::*;
use gpui_kit::{
    AnyElement, App, ClickEvent, ElementId, IntoElement, KeyDownEvent, Pixels, RenderOnce,
    SharedString, Window, div, px, relative,
};

use crate::components::support::{focus_visible, is_activation_key};
use crate::theme::{box_shadow, tokens};

/// The floating list a menu lives in.
#[derive(gpui_kit::IntoElement)]
pub struct Menu {
    id: ElementId,
    children: Vec<AnyElement>,
    width: Option<Pixels>,
    on_dismiss: Option<crate::components::DismissHandler>,
}

impl Menu {
    /// An empty menu.
    pub fn new(id: impl Into<ElementId>) -> Self {
        Self {
            id: id.into(),
            children: Vec::new(),
            width: None,
            on_dismiss: None,
        }
    }

    /// Fixes the menu's width.
    pub fn width(mut self, width: impl Into<Pixels>) -> Self {
        self.width = Some(width.into());
        self
    }

    /// Runs when Escape is pressed while focus is inside the menu.
    pub fn on_dismiss(mut self, handler: impl Fn(&mut Window, &mut App) + 'static) -> Self {
        self.on_dismiss = Some(Rc::new(handler));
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
        let on_dismiss = self.on_dismiss;
        div()
            .id(self.id)
            .flex()
            .flex_col()
            .gap(px(1.))
            .p_1p5()
            .rounded(tokens::RADIUS.card)
            .border_1()
            .border_color(palette.border)
            .bg(palette.raised)
            .shadow(box_shadow(tokens::popover_shadow(dark)))
            .when_some(self.width, |menu, width| menu.w(width))
            .children(self.children)
            .on_key_down(move |event: &KeyDownEvent, window, cx| {
                match event.keystroke.key.as_str() {
                    "escape" => {
                        if let Some(on_dismiss) = &on_dismiss {
                            cx.stop_propagation();
                            on_dismiss(window, cx);
                        }
                    }
                    "up" => {
                        cx.stop_propagation();
                        window.focus_prev(cx);
                    }
                    "down" => {
                        cx.stop_propagation();
                        window.focus_next(cx);
                    }
                    _ => {}
                }
            })
            .test_support()
    }
}

/// One actionable line of a menu.
#[derive(gpui_kit::IntoElement)]
pub struct MenuItem {
    id: ElementId,
    label: SharedString,
    description: Option<SharedString>,
    shortcut: Option<SharedString>,
    icon: Option<AnyElement>,
    checked: bool,
    highlighted: bool,
    disabled: bool,
    danger: bool,
    on_click: Option<crate::components::ClickHandler>,
    on_hover: Option<crate::components::HoverHandler>,
}

impl MenuItem {
    /// An enabled item with a label.
    pub fn new(id: impl Into<ElementId>, label: impl Into<SharedString>) -> Self {
        Self {
            id: id.into(),
            label: label.into(),
            description: None,
            shortcut: None,
            icon: None,
            checked: false,
            highlighted: false,
            disabled: false,
            danger: false,
            on_click: None,
            on_hover: None,
        }
    }

    /// A second, quieter line under the label, for an entry that needs a word
    /// of explanation.
    pub fn description(mut self, description: impl Into<SharedString>) -> Self {
        self.description = Some(description.into());
        self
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

    /// Shows a check mark and paints the item as the chosen one.
    pub fn checked(mut self, checked: bool) -> Self {
        self.checked = checked;
        self
    }

    /// Paints the item as the one the keyboard cursor is on.
    pub fn highlighted(mut self, highlighted: bool) -> Self {
        self.highlighted = highlighted;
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

impl RenderOnce for MenuItem {
    fn render(self, window: &mut Window, cx: &mut App) -> impl IntoElement {
        let palette = crate::theme::palette(cx);
        let disabled = self.disabled;
        let checked = self.checked;
        let described = self.description.is_some();
        // The name says what the entry is and, for an explained one, what it
        // means: a screen reader hears both lines.
        let name: SharedString = match &self.description {
            Some(description) => format!("{}: {description}", self.label).into(),
            None => self.label.clone(),
        };
        let focus = window
            .use_keyed_state(self.id.clone(), cx, |_, cx| cx.focus_handle())
            .read(cx)
            .clone()
            .tab_index(0)
            .tab_stop(!disabled);
        let focus_visible = focus_visible(&focus, window);
        let on_click = self.on_click;
        let activate = on_click.clone();

        let item = div()
            .id(self.id)
            .flex()
            .items_center()
            .min_h(px(30.))
            .when(described, |item| item.py_1p5())
            .gap_2()
            .rounded(tokens::RADIUS.control)
            .px_2()
            .text_size(px(13.))
            .text_color(if self.danger {
                palette.accent
            } else if disabled {
                palette.faint
            } else {
                palette.ink
            })
            .when(checked || self.highlighted, |item| {
                item.bg(palette.selected)
            })
            .when(!disabled, |item| {
                item.hover(move |style| style.bg(palette.selected))
            })
            .when(focus_visible, |item| item.focus_ring_style(window, cx))
            .when_some(self.icon, |item, icon| item.child(icon))
            .child(
                div()
                    .flex_1()
                    .min_w_0()
                    .flex()
                    .flex_col()
                    .line_height(relative(1.35))
                    .child(
                        div()
                            .whitespace_nowrap()
                            .text_ellipsis()
                            .child(self.label.clone()),
                    )
                    .when_some(self.description, |column, description| {
                        column.child(
                            div()
                                .text_size(px(12.))
                                .text_color(if disabled {
                                    palette.faint
                                } else {
                                    palette.muted
                                })
                                .child(description),
                        )
                    }),
            )
            .role(gpui_kit::Role::MenuItemRadio)
            .aria_selected(checked)
            .aria_label(name)
            .when_some(self.shortcut, |item, shortcut| {
                item.child(
                    div()
                        .flex_none()
                        .text_size(px(12.))
                        .text_color(palette.muted)
                        .child(shortcut),
                )
            })
            .when(checked, |item| {
                item.child(Icon::new(IconName::Check).xsmall().text_color(palette.ink))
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
        let item = if let Some(on_hover) = self.on_hover {
            item.on_hover(move |hovered, window, cx| on_hover(hovered, window, cx))
        } else {
            item
        };
        match on_click {
            Some(on_click) => item
                .on_click(move |event, window, cx| on_click(event, window, cx))
                .into_any_element(),
            None => item.into_any_element(),
        }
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
