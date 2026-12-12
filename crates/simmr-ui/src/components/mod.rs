//! The components the first screens are built from.
//!
//! Every component is a stateless [`RenderOnce`](gpui_kit::RenderOnce)
//! element styled from the theme. Stateful behaviour (focus, open menus,
//! checked values) stays with the owner, and a component forwards the events
//! the owner needs.

pub mod button;
pub mod card;
pub mod chip;
pub mod divider;
pub mod list_row;
pub mod menu;
pub mod popover;
pub(crate) mod support;
pub mod switch;

pub use button::{Button, ButtonKind};
pub use card::Card;
pub use chip::{Chip, ChipTone};
pub use divider::Divider;
pub use list_row::ListRow;
pub use menu::{Menu, MenuItem, MenuSection, MenuSeparator};
pub use popover::PopoverSurface;
pub use switch::Switch;

/// A click handler a component forwards to its owner.
pub(crate) type ClickHandler =
    std::rc::Rc<dyn Fn(&gpui_kit::ClickEvent, &mut gpui_kit::Window, &mut gpui_kit::App)>;

/// A dismiss handler, for a menu or popover that closes itself.
pub(crate) type DismissHandler = std::rc::Rc<dyn Fn(&mut gpui_kit::Window, &mut gpui_kit::App)>;

/// A hover handler: called with `true` on enter and `false` on leave.
pub(crate) type HoverHandler =
    std::rc::Rc<dyn Fn(&bool, &mut gpui_kit::Window, &mut gpui_kit::App)>;

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::rc::Rc;

    use gpui_kit::TestAppContext;
    use gpui_kit::component::{IconName, ThemeMode};
    use gpui_kit::test::TestWindowExt as _;
    use gpui_kit::{
        AnyElement, AnyWindowHandle, IntoElement, Render, Window, WindowOptions, div, prelude::*,
        px,
    };

    use super::button::ButtonMetrics;
    use super::*;

    /// A view that rebuilds its element every frame, so tests can hover and
    /// click it after the first render.
    struct Probe {
        build: Rc<dyn Fn() -> AnyElement>,
    }

    impl Render for Probe {
        fn render(
            &mut self,
            _window: &mut Window,
            _cx: &mut gpui_kit::Context<'_, Self>,
        ) -> impl IntoElement {
            (self.build)()
        }
    }

    /// Polls a task the executor has already run to completion.
    fn ready<T: 'static>(task: gpui_kit::Task<T>) -> T {
        use std::future::Future as _;
        let mut task = std::pin::pin!(task);
        match task
            .as_mut()
            .poll(&mut std::task::Context::from_waker(std::task::Waker::noop()))
        {
            std::task::Poll::Ready(output) => output,
            std::task::Poll::Pending => panic!("the task has not finished; run the executor first"),
        }
    }

    /// Starts the design system in `mode` and opens a window on `build`.
    fn open(
        cx: &mut TestAppContext,
        mode: ThemeMode,
        build: impl Fn() -> AnyElement + 'static,
    ) -> AnyWindowHandle {
        cx.update(|cx| {
            gpui_kit::init(cx);
            crate::init(cx, mode).expect("the design system starts");
        });
        let build = Rc::new(build);
        let opening = cx.update(|cx| {
            gpui_kit::open_window(WindowOptions::default(), cx, move |_, cx| {
                cx.new(|_| Probe { build })
            })
        });
        cx.run_until_parked();
        ready(opening).expect("the test window opens").0
    }

    fn gallery() -> impl IntoElement {
        div()
            .flex()
            .flex_col()
            .gap_3()
            .child(Button::new("test-button").label("Allow once"))
            .child(
                Button::new("test-button-secondary")
                    .secondary()
                    .label("Commit"),
            )
            .child(Button::new("test-button-ghost").ghost().label("Skip"))
            .child(
                Button::new("test-button-small")
                    .secondary()
                    .small()
                    .label("Retry"),
            )
            .child(Button::new("test-button-disabled").disabled().label("Off"))
            .child(Button::icon("test-icon-button", IconName::Ellipsis, "More"))
            .child(Button::new("test-button-send").send().label("Send"))
            .child(Chip::new("test-chip-neutral", "model one"))
            .child(
                Chip::new("test-chip-accent", "Needs you")
                    .tone(ChipTone::Accent)
                    .dot(),
            )
            .child(Chip::new("test-chip-status", "Running").tone(ChipTone::Running))
            .child(Chip::new("test-chip-disabled", "Offline").disabled())
            .child(Card::new("test-card").child("A card"))
            .child(ListRow::new("test-row", "A row").selected(true))
            .child(
                Menu::new("test-menu")
                    .child(MenuSection::new("Models"))
                    .child(MenuItem::new("test-menu-item", "model one").shortcut("Ctrl K"))
                    .child(MenuSeparator::new()),
            )
            .child(PopoverSurface::new("test-popover").child("A popover"))
            .child(Switch::new("test-switch").checked(true).label("fade"))
            .child(Divider::horizontal())
    }

    #[gpui_kit::test]
    fn every_component_renders_in_both_themes(cx: &mut TestAppContext) {
        for mode in [ThemeMode::Light, ThemeMode::Dark] {
            let window = open(cx, mode, || gallery().into_any_element());
            cx.update_window(window, |_, window, cx| window.render_frame(cx))
                .expect("the window renders");
            for id in [
                "test-button",
                "test-button-secondary",
                "test-button-ghost",
                "test-button-small",
                "test-button-disabled",
                "test-icon-button",
                "test-button-send",
                "test-chip-neutral",
                "test-chip-accent",
                "test-chip-status",
                "test-chip-disabled",
                "test-card",
                "test-row",
                "test-menu",
                "test-menu-item",
                "test-popover",
                "test-switch",
            ] {
                cx.update_window(window, |_, window, _| {
                    assert!(
                        window.try_find(id).is_some(),
                        "{id} did not render in {mode:?}"
                    );
                })
                .expect("the window renders");
            }
        }
    }

    #[test]
    fn button_metrics_match_the_boards() {
        let primary = Button::new("b").metrics();
        assert_eq!(
            primary,
            ButtonMetrics {
                height: px(28.),
                padding: px(12.),
            }
        );
        let secondary = Button::new("b").secondary().metrics();
        assert_eq!(
            secondary,
            ButtonMetrics {
                height: px(26.),
                padding: px(9.),
            }
        );
        let small = Button::new("b").secondary().small().metrics();
        assert_eq!(small.height, px(26.));
        assert_eq!(small.padding, px(9.));
        let send = Button::new("b").send().metrics();
        assert_eq!(
            send,
            ButtonMetrics {
                height: px(32.),
                padding: px(12.),
            }
        );
    }

    #[gpui_kit::test]
    fn a_chip_is_28_high_and_keyboard_activatable(cx: &mut TestAppContext) {
        let clicks = Rc::new(Cell::new(0));
        let counter = clicks.clone();
        let window = open(cx, ThemeMode::Light, move || {
            let counter = counter.clone();
            Chip::new("focus-chip", "chip")
                .on_click(move |_, _, _| counter.set(counter.get() + 1))
                .into_any_element()
        });
        cx.update_window(window, |_, window, cx| {
            window.render_frame(cx);
            assert_eq!(window.find("focus-chip").bounds().size.height, px(28.));
            window.render_frame(cx);
        })
        .expect("the window renders");
        cx.simulate_keystrokes(window, "tab");
        cx.update_window(window, |_, window, _| {
            assert_eq!(window.find("focus-chip").focused(), Some(true));
        })
        .expect("the window renders");
        cx.simulate_keystrokes(window, "enter");
        assert_eq!(clicks.get(), 1);
    }

    #[gpui_kit::test]
    fn a_list_row_is_a_tab_stop_and_activates(cx: &mut TestAppContext) {
        let clicks = Rc::new(Cell::new(0));
        let counter = clicks.clone();
        let window = open(cx, ThemeMode::Light, move || {
            let counter = counter.clone();
            ListRow::new("focus-row", "row")
                .on_click(move |_, _, _| counter.set(counter.get() + 1))
                .into_any_element()
        });
        cx.update_window(window, |_, window, cx| {
            window.render_frame(cx);
            assert_eq!(window.find("focus-row").bounds().size.height, px(24.));
            window.render_frame(cx);
        })
        .expect("the window renders");
        cx.simulate_keystrokes(window, "tab");
        cx.update_window(window, |_, window, _| {
            assert_eq!(window.find("focus-row").focused(), Some(true));
        })
        .expect("the window renders");
        cx.simulate_keystrokes(window, "space");
        assert_eq!(clicks.get(), 1);
    }

    #[gpui_kit::test]
    fn a_menu_item_is_a_tab_stop_and_escape_dismisses(cx: &mut TestAppContext) {
        let dismissals = Rc::new(Cell::new(0));
        let counter = dismissals.clone();
        let window = open(cx, ThemeMode::Light, move || {
            let counter = counter.clone();
            Menu::new("esc-menu")
                .on_dismiss(move |_, _| counter.set(counter.get() + 1))
                .child(MenuItem::new("esc-item", "item"))
                .child(MenuItem::new("esc-item-2", "item two"))
                .into_any_element()
        });
        cx.update_window(window, |_, window, cx| {
            window.render_frame(cx);
        })
        .expect("the window renders");
        cx.simulate_keystrokes(window, "tab");
        cx.update_window(window, |_, window, _| {
            assert_eq!(window.find("esc-item").focused(), Some(true));
        })
        .expect("the window renders");
        cx.simulate_keystrokes(window, "down");
        cx.update_window(window, |_, window, _| {
            assert_eq!(window.find("esc-item-2").focused(), Some(true));
        })
        .expect("the window renders");
        cx.simulate_keystrokes(window, "escape");
        assert_eq!(dismissals.get(), 1);
    }

    #[gpui_kit::test]
    fn hovering_a_chip_reports_it(cx: &mut TestAppContext) {
        let hovers = Rc::new(Cell::new(0));
        let counter = hovers.clone();
        let window = open(cx, ThemeMode::Light, move || {
            let counter = counter.clone();
            Chip::new("hover-chip", "Hover me")
                .on_hover(move |hovered, _, _| {
                    if *hovered {
                        counter.set(counter.get() + 1);
                    }
                })
                .into_any_element()
        });
        cx.update_window(window, |_, window, cx| {
            window.render_frame(cx);
            window.hover("hover-chip", cx);
        })
        .expect("the window renders");
        assert_eq!(hovers.get(), 1);
    }

    #[gpui_kit::test]
    fn clicking_a_switch_reports_the_requested_value(cx: &mut TestAppContext) {
        let requested = Rc::new(Cell::new(true));
        let target = requested.clone();
        let window = open(cx, ThemeMode::Light, move || {
            let target = target.clone();
            Switch::new("click-switch")
                .checked(true)
                .label("fade")
                .on_change(move |checked, _, _| target.set(*checked))
                .into_any_element()
        });
        cx.update_window(window, |_, window, cx| {
            window.render_frame(cx);
            window.click("click-switch", cx);
        })
        .expect("the window renders");
        assert!(!requested.get());
    }

    #[gpui_kit::test]
    fn a_disabled_chip_refuses_clicks_and_tab(cx: &mut TestAppContext) {
        let clicks = Rc::new(Cell::new(0));
        let counter = clicks.clone();
        let window = open(cx, ThemeMode::Light, move || {
            let counter = counter.clone();
            Chip::new("disabled-chip", "Offline")
                .disabled()
                .on_click(move |_, _, _| counter.set(counter.get() + 1))
                .into_any_element()
        });
        cx.update_window(window, |_, window, cx| {
            window.render_frame(cx);
            window.click("disabled-chip", cx);
        })
        .expect("the window renders");
        assert_eq!(clicks.get(), 0);
    }
}
