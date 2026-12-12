//! The design system's component gallery, in both appearances.
//!
//! Run it with the `driver` feature and switch appearance from the driver:
//!
//! ```sh
//! printf 'appearance dark\nframe 2\nappearance light\nframe 2\nquit\n' \
//!   | GPUI_KIT_DRIVER=stdin GPUI_KIT_DRIVER_SIZE=1200x800 \
//!     cargo run -p simmr-ui --example gallery --features driver
//! ```

use gpui_kit::component::{ActiveTheme as _, IconName, ThemeMode};
use gpui_kit::prelude::*;
use gpui_kit::{App, Context, IntoElement, Render, Window, div, px};
use simmr_ui::components::{
    Button, Card, Chip, ChipTone, Divider, ListRow, Menu, MenuItem, MenuSection, MenuSeparator,
    PopoverSurface, Switch,
};
use simmr_ui::{FONT_BODY, FONT_DISPLAY, FONT_MONO, palette};

struct Gallery {
    fade: bool,
}

impl Gallery {
    fn new() -> Self {
        Self { fade: true }
    }

    fn section(title: &'static str, body: impl IntoElement, cx: &App) -> impl IntoElement {
        let palette = palette(cx);
        div()
            .flex()
            .flex_col()
            .gap_3()
            .w(px(360.))
            .child(
                div()
                    .font_family(FONT_DISPLAY)
                    .font_weight(gpui_kit::FontWeight::BOLD)
                    .text_size(px(16.))
                    .child(title),
            )
            .child(body)
            .text_color(palette.ink)
    }
}

impl Render for Gallery {
    fn render(&mut self, _window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let palette = palette(cx);
        let dark = cx.theme().mode.is_dark();
        let buttons = div()
            .flex()
            .flex_wrap()
            .gap_2()
            .items_center()
            .child(Button::new("btn-primary").label("Allow once"))
            .child(Button::new("btn-secondary").secondary().label("Commit"))
            .child(Button::new("btn-ghost").ghost().label("Skip"))
            .child(Button::new("btn-small").secondary().small().label("Retry"))
            .child(Button::new("btn-disabled").disabled().label("Off"))
            .child(Button::icon("btn-icon", IconName::Ellipsis, "More"))
            .child(Button::new("btn-send").send().label("Send"));

        let chips = div()
            .flex()
            .flex_wrap()
            .gap_2()
            .items_center()
            .child(Chip::new("chip-neutral", "model one"))
            .child(Chip::new("chip-open", "effort").open(true))
            .child(
                Chip::new("chip-accent", "Needs you")
                    .tone(ChipTone::Accent)
                    .dot(),
            )
            .child(
                Chip::new("chip-running", "Running")
                    .tone(ChipTone::Running)
                    .dot(),
            )
            .child(Chip::new("chip-added", "+12").tone(ChipTone::Added))
            .child(Chip::new("chip-muted", "devbox").tone(ChipTone::Muted))
            .child(Chip::new("chip-disabled", "Offline").disabled());

        let rows = div()
            .flex()
            .flex_col()
            .gap_0p5()
            .child(ListRow::new("row-selected", "Why is CI slower on Mondays").selected(true))
            .child(ListRow::new("row-plain", "Compare queue drivers"))
            .child(
                ListRow::new("row-chat", "Draft the 2.4 changelog")
                    .chat_row()
                    .detail("2"),
            )
            .child(
                ListRow::new("row-detail", "Unify shipping rate tables")
                    .detail("1")
                    .indented(),
            )
            .child(ListRow::new("row-muted", "Nightly dependency audit").muted());

        let menu = Menu::new("menu")
            .width(px(240.))
            .child(MenuSection::new("Models"))
            .child(MenuItem::new("menu-opus", "model one").checked(true))
            .child(MenuItem::new("menu-sonnet", "model two"))
            .child(MenuItem::new("menu-shortcut", "Search").shortcut("Ctrl K"))
            .child(MenuSeparator::new())
            .child(MenuItem::new("menu-disabled", "model three").disabled())
            .child(MenuItem::new("menu-danger", "Delete chat").danger());

        let switch = Switch::new("gallery-switch")
            .checked(self.fade)
            .label("fade")
            .on_change(cx.listener(|this, checked, _window, cx| {
                this.fade = *checked;
                cx.notify();
            }));

        let card = Card::new("card").child(
            div()
                .flex()
                .flex_col()
                .gap_2()
                .child(
                    div()
                        .font_family(FONT_DISPLAY)
                        .font_weight(gpui_kit::FontWeight::BOLD)
                        .text_size(px(16.))
                        .child("Card title"),
                )
                .child(
                    div()
                        .text_size(px(13.))
                        .text_color(palette.muted)
                        .child("A surface for related content, with a hairline edge."),
                )
                .child(Divider::horizontal())
                .child(
                    div()
                        .font_family(FONT_MONO)
                        .text_size(px(12.))
                        .child("cargo test -p simmr-ui"),
                ),
        );

        let popover = PopoverSurface::new("popover").width(px(320.)).child(
            div()
                .flex()
                .flex_col()
                .gap_2()
                .child(
                    div()
                        .font_family(FONT_DISPLAY)
                        .font_weight(gpui_kit::FontWeight::BOLD)
                        .child("Popover"),
                )
                .child(
                    div()
                        .text_size(px(13.))
                        .text_color(palette.muted)
                        .child("The raised panel inside a floating overlay."),
                ),
        );

        div()
            .id("gallery")
            .size_full()
            .overflow_y_scroll()
            .bg(palette.ground)
            .text_color(palette.ink)
            .font_family(FONT_BODY)
            .text_size(px(13.))
            .p_6()
            .flex()
            .flex_wrap()
            .items_start()
            .gap_8()
            .child(Self::section("Buttons", buttons, cx))
            .child(Self::section("Chips", chips, cx))
            .child(Self::section("List rows", rows, cx))
            .child(Self::section("Menu", menu, cx))
            .child(Self::section(
                "Card, popover, switch, divider",
                div()
                    .flex()
                    .flex_col()
                    .gap_4()
                    .child(card)
                    .child(popover)
                    .child(
                        div()
                            .flex()
                            .items_center()
                            .gap_4()
                            .child(switch)
                            .child(Switch::new("gallery-switch-off").label("off")),
                    )
                    .child(Divider::horizontal().label("end")),
                cx,
            ))
            .child(
                div()
                    .text_size(px(12.))
                    .text_color(palette.muted)
                    .child(if dark { "simmr-dark" } else { "simmr-light" }),
            )
    }
}

fn main() {
    gpui_kit::application()
        .with_assets(gpui_kit::assets::Assets)
        .run(|cx: &mut App| {
            gpui_kit::init(cx);
            let mode = match std::env::var("GALLERY_THEME").as_deref() {
                Ok("dark") => ThemeMode::Dark,
                _ => ThemeMode::Light,
            };
            if let Err(error) = simmr_ui::init(cx, mode) {
                eprintln!("cannot start the gallery: {error}");
                return;
            }
            gpui_kit::open_window(
                gpui_kit::WindowOptions {
                    window_bounds: Some(gpui_kit::WindowBounds::Windowed(
                        gpui_kit::Bounds::centered(None, gpui_kit::size(px(1200.), px(800.)), cx),
                    )),
                    titlebar: Some(gpui_kit::TitlebarOptions {
                        title: Some("Simmr design system".into()),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                cx,
                |_window, cx| cx.new(|_| Gallery::new()),
            )
            .detach_and_log_err(cx);
            cx.activate(true);
        });
}
