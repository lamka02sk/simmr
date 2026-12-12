//! ListRow: one row of a sidebar or a list, at the sidebar-row height.

use std::rc::Rc;

use gpui_kit::TestSupportExt as _;
use gpui_kit::component::{ActiveTheme as _, ThemeStyled as _};
use gpui_kit::prelude::*;
use gpui_kit::{
    AnyElement, App, ClickEvent, ElementId, FontWeight, IntoElement, KeyDownEvent, RenderOnce,
    SharedString, Window, div, px,
};

use crate::components::support::{focus_visible, is_activation_key};
use crate::components::{ClickHandler, HoverHandler};
use crate::theme::{box_shadow, tokens};

/// A single-line row with optional leading and trailing content.
#[derive(gpui_kit::IntoElement)]
pub struct ListRow {
    id: ElementId,
    label: SharedString,
    detail: Option<SharedString>,
    leading: Option<AnyElement>,
    trailing: Option<AnyElement>,
    selected: bool,
    indented: bool,
    muted: bool,
    chat_row: bool,
    on_click: Option<ClickHandler>,
    on_hover: Option<HoverHandler>,
}

impl ListRow {
    /// A row with a label.
    pub fn new(id: impl Into<ElementId>, label: impl Into<SharedString>) -> Self {
        Self {
            id: id.into(),
            label: label.into(),
            detail: None,
            leading: None,
            trailing: None,
            selected: false,
            indented: false,
            muted: false,
            chat_row: false,
            on_click: None,
            on_hover: None,
        }
    }

    /// A second line or a count after the label.
    pub fn detail(mut self, detail: impl Into<SharedString>) -> Self {
        self.detail = Some(detail.into());
        self
    }

    /// An icon or avatar before the label.
    pub fn leading(mut self, leading: impl IntoElement) -> Self {
        self.leading = Some(leading.into_any_element());
        self
    }

    /// A badge, count or action after the label.
    pub fn trailing(mut self, trailing: impl IntoElement) -> Self {
        self.trailing = Some(trailing.into_any_element());
        self
    }

    /// Paints the row as the current one.
    pub fn selected(mut self, selected: bool) -> Self {
        self.selected = selected;
        self
    }

    /// Nests the row under a parent, one step in.
    pub fn indented(mut self) -> Self {
        self.indented = true;
        self
    }

    /// Uses secondary text, for a row that is inactive.
    pub fn muted(mut self) -> Self {
        self.muted = true;
        self
    }

    /// The 26px height the chat list uses, rather than the 24px sidebar row.
    pub fn chat_row(mut self) -> Self {
        self.chat_row = true;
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

impl RenderOnce for ListRow {
    fn render(self, window: &mut Window, cx: &mut App) -> impl IntoElement {
        let palette = crate::theme::palette(cx);
        let dark = cx.theme().mode.is_dark();
        let selected = self.selected;
        let focus = window
            .use_keyed_state(self.id.clone(), cx, |_, cx| cx.focus_handle())
            .read(cx)
            .clone()
            .tab_index(0)
            .tab_stop(true);
        let focus_visible = focus_visible(&focus, window);
        let on_click = self.on_click;
        let activate = on_click.clone();

        let row = div()
            .id(self.id)
            .flex()
            .items_center()
            .h(if self.chat_row {
                px(26.)
            } else {
                tokens::CONTROL.sidebar_row
            })
            .gap_2()
            .rounded(tokens::RADIUS.control)
            .px_2()
            .text_size(px(13.))
            .text_color(if self.muted {
                palette.muted
            } else {
                palette.ink
            })
            .when(selected, |row| {
                row.font_weight(FontWeight::MEDIUM)
                    .bg(palette.panel)
                    .shadow(box_shadow(tokens::small_raised_shadow(dark)))
            })
            .when(!selected, |row| {
                row.hover(move |style| style.bg(palette.selected))
                    .active(move |style| style.bg(palette.fill))
            })
            .when(self.indented, |row| row.ml(px(14.)))
            .when(focus_visible, |row| row.focus_ring_style(window, cx))
            .when_some(self.leading, |row, leading| row.child(leading))
            .child(
                div()
                    .flex_1()
                    .min_w_0()
                    .overflow_hidden()
                    .whitespace_nowrap()
                    .text_ellipsis()
                    .child(self.label),
            )
            .when_some(self.detail, |row, detail| {
                row.child(div().flex_none().text_color(palette.muted).child(detail))
            })
            .when_some(self.trailing, |row, trailing| row.child(trailing))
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
        let row = if let Some(on_hover) = self.on_hover {
            row.on_hover(move |hovered, window, cx| on_hover(hovered, window, cx))
        } else {
            row
        };
        match on_click {
            Some(on_click) => row
                .on_click(move |event, window, cx| on_click(event, window, cx))
                .into_any_element(),
            None => row.into_any_element(),
        }
    }
}
