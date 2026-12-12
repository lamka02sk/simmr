//! The Simmr desktop app: its window, the shell and the bridge to the daemon.
//!
//! # Shape
//!
//! - [`DaemonModel`] owns the client connection and one GPUI entity per live
//!   subscription topic: the sidebar, the open chat and its transcript. A
//!   tokio task per subscription reads it and forwards events into a channel;
//!   a GPUI task awaiting that channel applies them, one batch per wake.
//! - [`Shell`] is the window's root view: the sidebar frame, the main header,
//!   the connection banner and the route between [`AppRoute::NewChat`] and
//!   [`AppRoute::Chat`].
//! - [`MainSurface`] is the slot the main area draws through. [`Placeholder`]
//!   fills it until the chat view and chat box arrive.
//! - The client runs on a tokio runtime the app builds in `main` and hands in,
//!   so GPUI code never awaits socket I/O.

#![warn(missing_docs)]

use std::path::PathBuf;
use std::sync::Arc;

use gpui_kit::component::ThemeMode;
use gpui_kit::prelude::*;
use gpui_kit::{Bounds, WindowBounds, WindowOptions, px, size};
use simmr_client::Client;
use simmr_ui::Appearance;

pub mod args;
pub mod bridge;
pub mod models;
pub mod shell;
#[cfg(test)]
pub(crate) mod testing;

pub use args::{Args, ArgsError, Invocation, USAGE, default_socket};
pub use bridge::{ConnectionState, DaemonHandle, DaemonModel, TRANSCRIPT_TAIL};
pub use models::{ChatModel, SidebarModel, TopicModel, TranscriptModel};
pub use shell::{AppRoute, MainContext, MainSurface, Placeholder, Shell};

/// The window's title.
pub const WINDOW_TITLE: &str = "Simmr";

/// The window's starting size, in pixels.
const WINDOW_SIZE: (f32, f32) = (1200., 800.);

/// The smallest the window may be made, in pixels.
const WINDOW_MIN_SIZE: (f32, f32) = (720., 480.);

/// The tokio runtime the daemon client runs on: two worker threads, named.
///
/// # Errors
///
/// The I/O error when the runtime cannot start.
pub fn runtime() -> std::io::Result<tokio::runtime::Runtime> {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .thread_name("simmr-client")
        .enable_all()
        .build()
}

/// Opens the window against the daemon at `socket`.
///
/// `client` is `None` when the daemon is not running: the window still opens,
/// says so in a banner, and names the command that starts it. `runtime` is the
/// handle the client runs on, handed in so the app and its tests take the same
/// path.
pub fn run(
    appearance: Appearance,
    runtime: tokio::runtime::Handle,
    client: Option<Arc<Client>>,
    socket: PathBuf,
) {
    gpui_kit::application()
        .with_assets(gpui_kit::assets::Assets)
        .run(move |cx| {
            gpui_kit::init(cx);
            let mode = match appearance {
                Appearance::Light => ThemeMode::Light,
                Appearance::Dark => ThemeMode::Dark,
                Appearance::System => cx.window_appearance().into(),
            };
            if let Err(error) = simmr_ui::init(cx, mode) {
                tracing::error!(%error, "the design system did not start");
                return;
            }
            Shell::bind_keys(cx);
            let bounds = Bounds::centered(None, size(px(WINDOW_SIZE.0), px(WINDOW_SIZE.1)), cx);
            let opening = gpui_kit::open_window(
                WindowOptions {
                    window_bounds: Some(WindowBounds::Windowed(bounds)),
                    window_min_size: Some(size(px(WINDOW_MIN_SIZE.0), px(WINDOW_MIN_SIZE.1))),
                    titlebar: Some(gpui_kit::TitlebarOptions {
                        title: Some(WINDOW_TITLE.into()),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                cx,
                move |window, cx| {
                    let daemon = cx.new(|cx| DaemonModel::new(runtime, client, socket, cx));
                    cx.new(|cx| Shell::new(window, daemon, appearance, cx))
                },
            );
            opening.detach_and_log_err(cx);
            cx.activate(true);
        });
}
