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
//!   fills it until the chat view arrives: [`NewChatScreen`] for a new chat,
//!   the transcript with the [`ChatBox`] under it for an open one.
//! - The client runs on a tokio runtime the app builds in `main` and hands in,
//!   so GPUI code never awaits socket I/O.

#![warn(missing_docs)]

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use gpui_kit::component::ThemeMode;
use gpui_kit::prelude::*;
use gpui_kit::{Bounds, WindowBounds, WindowOptions, px, size};
use simmr_client::Client;
use simmr_ui::Appearance;

pub mod args;
pub mod bridge;
pub mod chat_box;
pub mod models;
pub mod new_chat;
pub mod shell;
#[cfg(test)]
pub(crate) mod testing;
pub mod view;

pub use args::{Args, ArgsError, Invocation, USAGE, default_socket};
pub use bridge::{CommandOutcome, ConnectionState, DaemonHandle, DaemonModel, UI_EVENTS};
pub use chat_box::{ChatBox, ChatBoxComposer};
pub use models::{
    ChatModel, SidebarModel, TRANSCRIPT_TAIL, TopicModel, TranscriptModel, TranscriptRow,
};
pub use new_chat::NewChatScreen;
pub use shell::{AppRoute, MainContext, MainSurface, Placeholder, Shell};
pub use view::{ChatStatus, ChatSurface, ChatViewState, ComposerSlot, LinkOpener};

/// The window's title.
pub const WINDOW_TITLE: &str = "Simmr";

/// The window's starting size, in pixels.
const WINDOW_SIZE: (f32, f32) = (1200., 800.);

/// The smallest the window may be made, in pixels.
const WINDOW_MIN_SIZE: (f32, f32) = (720., 480.);

/// How long the client gets to close cleanly when the window exits.
const CLOSE_TIMEOUT: Duration = Duration::from_secs(2);

/// How long the runtime gets to wind down after that.
const RUNTIME_GRACE: Duration = Duration::from_secs(1);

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

/// Closes the daemon connection if this is its last handle, then stops the runtime.
///
/// Closing before the runtime stops lets the client say goodbye to the daemon;
/// the timeouts keep a wedged task from hanging the process on exit.
pub fn shutdown(runtime: tokio::runtime::Runtime, client: Option<Arc<Client>>) {
    if let Some(client) = client.and_then(|client| Arc::try_unwrap(client).ok()) {
        let closed =
            runtime.block_on(async { tokio::time::timeout(CLOSE_TIMEOUT, client.close()).await });
        if closed.is_err() {
            tracing::warn!("the daemon client did not close in time");
        }
    }
    runtime.shutdown_timeout(RUNTIME_GRACE);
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
            view::bind_keys(cx);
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
                    // One chat box fills the chat route's composer slot; the
                    // New chat route builds its own screen from the same model.
                    let chat_box = ChatBox::new(daemon.clone(), window, cx);
                    let main = Box::new(
                        ChatSurface::new(daemon.clone(), cx)
                            .with_composer(Box::new(ChatBoxComposer::new(chat_box))),
                    );
                    cx.new(|cx| Shell::new(window, daemon, appearance, cx).with_main(main))
                },
            );
            opening.detach_and_log_err(cx);
            cx.activate(true);
        });
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A runtime with a task that never finishes.
    fn stuck_runtime() -> tokio::runtime::Runtime {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("the test runtime starts");
        runtime.spawn(async { std::future::pending::<()>().await });
        runtime
    }

    #[test]
    fn shutdown_gives_a_stuck_task_its_grace_then_stops() {
        let started = std::time::Instant::now();
        shutdown(stuck_runtime(), None);
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "shutdown returned after its grace period"
        );
    }

    #[test]
    fn shutdown_closes_the_last_client() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("the test runtime starts");
        let daemon = crate::testing::TestDaemon::start(&runtime);
        let client = daemon.connect(&runtime);
        // Nothing observable survives the runtime; the test is that the close
        // path runs and returns.
        let started = std::time::Instant::now();
        shutdown(runtime, Some(client));
        assert!(started.elapsed() < Duration::from_secs(5));
    }
}
