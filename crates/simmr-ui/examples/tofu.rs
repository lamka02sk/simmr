//! Tofu at 24, 48 and 96 px in both states, on the current appearance.
//!
//! ```sh
//! TOFU_THEME=dark cargo run -p simmr-ui --example tofu
//! ```

use gpui_kit::component::ThemeMode;
use gpui_kit::prelude::*;
use gpui_kit::{App, Context, ElementId, IntoElement, Render, Window, div, px};
use simmr_ui::tofu::{Tofu, TofuState};
use simmr_ui::{FONT_BODY, palette};

/// The sizes the drawing is checked at.
const SIZES: [f32; 3] = [24.0, 48.0, 96.0];

struct TofuGrid;

impl Render for TofuGrid {
    fn render(&mut self, _window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let palette = palette(cx);
        let row = |state: TofuState, name: &'static str| {
            div()
                .flex()
                .items_end()
                .gap_8()
                .child(div().w(px(72.)).text_size(px(13.)).child(name))
                .children(SIZES.into_iter().map(move |size| {
                    div()
                        .flex()
                        .flex_col()
                        .items_center()
                        .gap_2()
                        .child(
                            Tofu::new(ElementId::Name(format!("{name}-{size}").into()))
                                .size(px(size))
                                .state(state),
                        )
                        .child(
                            div()
                                .text_size(px(11.))
                                .text_color(palette.muted)
                                .child(format!("{size} px")),
                        )
                }))
        };

        div()
            .size_full()
            .bg(palette.ground)
            .text_color(palette.ink)
            .font_family(FONT_BODY)
            .p_6()
            .flex()
            .flex_col()
            .gap_6()
            .child(row(TofuState::Idle, "idle"))
            .child(row(TofuState::Thinking, "thinking"))
    }
}

fn main() {
    gpui_kit::application()
        .with_assets(gpui_kit::assets::Assets)
        .run(|cx: &mut App| {
            gpui_kit::init(cx);
            let mode = match std::env::var("TOFU_THEME").as_deref() {
                Ok("dark") => ThemeMode::Dark,
                _ => ThemeMode::Light,
            };
            if let Err(error) = simmr_ui::init(cx, mode) {
                eprintln!("cannot start the Tofu example: {error}");
                return;
            }
            gpui_kit::open_window(
                gpui_kit::WindowOptions {
                    window_bounds: Some(gpui_kit::WindowBounds::Windowed(
                        gpui_kit::Bounds::centered(None, gpui_kit::size(px(640.), px(400.)), cx),
                    )),
                    titlebar: Some(gpui_kit::TitlebarOptions {
                        title: Some("Tofu sizes".into()),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                cx,
                |_window, cx| cx.new(|_| TofuGrid),
            )
            .detach_and_log_err(cx);
            cx.activate(true);
        });
}
