//! The window's shell: the sidebar frame, the main header and the route.
//!
//! The main area is drawn through [`MainSurface`]. [`Placeholder`] is what it
//! shows now: the greeting for a new chat and the raw transcript rows for a
//! chat. The chat view, the chat box and Tofu replace it without touching the
//! shell or the bridge.

use gpui_kit::component::{IconName, h_flex, v_flex};
use gpui_kit::prelude::*;
use gpui_kit::{
    AnyElement, App, Context, ElementId, Entity, FocusHandle, Focusable, FontWeight, IntoElement,
    KeyBinding, Render, Role, Subscription, TestSupportExt as _, Window, div, px,
};
use simmr_proto::{ChatId, EndReason, ItemBody, TranscriptItem};
use simmr_ui::components::{Button, Chip, ChipTone, ListRow};
use simmr_ui::theme::tokens;
use simmr_ui::{Appearance, FONT_BODY, FONT_DISPLAY, FONT_MONO, palette, set_appearance};

use crate::bridge::{ConnectionState, DaemonModel};
use crate::models::{ChatModel, TranscriptModel};

/// Opens the new-chat surface; bound to Ctrl N.
#[derive(Clone, Copy, Debug, Default, PartialEq, gpui_kit::Action)]
#[action(namespace = shell)]
pub struct NewChat;

/// Opens the next chat in the sidebar; bound to Ctrl Down.
#[derive(Clone, Copy, Debug, Default, PartialEq, gpui_kit::Action)]
#[action(namespace = shell)]
pub struct NextChat;

/// Opens the previous chat in the sidebar; bound to Ctrl Up.
#[derive(Clone, Copy, Debug, Default, PartialEq, gpui_kit::Action)]
#[action(namespace = shell)]
pub struct PreviousChat;

/// Which surface the main area shows.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AppRoute {
    /// The empty new chat.
    NewChat,
    /// One chat.
    Chat(ChatId),
}

/// What the main area knows about the current route when it draws.
#[non_exhaustive]
pub struct MainContext {
    /// The route to draw.
    pub route: AppRoute,
    /// The daemon connection, for a surface that reacts to it.
    pub connection: ConnectionState,
    /// The open chat, once one is selected.
    pub chat: Option<Entity<ChatModel>>,
    /// The open session's transcript.
    pub transcript: Option<Entity<TranscriptModel>>,
}

/// Draws the main area.
///
/// The shell owns the frame, the header and the banner; a surface owns what
/// sits under them. The chat view and chat box packages replace
/// [`Placeholder`] with their own implementations.
pub trait MainSurface: 'static {
    /// Draws the content for `context`.
    fn render(&self, context: &MainContext, window: &mut Window, cx: &mut App) -> AnyElement;
}

/// The main area before the chat view and chat box arrive.
///
/// A new chat shows the greeting text from the boards, without Tofu's drawing,
/// and a slot where the chat box goes. A chat shows its transcript as plain
/// rows of kind and text, so the data path is visible end to end.
#[derive(Default)]
pub struct Placeholder;

impl MainSurface for Placeholder {
    fn render(&self, context: &MainContext, _window: &mut Window, cx: &mut App) -> AnyElement {
        match context.route {
            AppRoute::NewChat => new_chat(cx),
            AppRoute::Chat(_) => transcript(context, cx),
        }
    }
}

/// The greeting of an empty chat, and the chat box slot.
fn new_chat(cx: &mut App) -> AnyElement {
    let palette = palette(cx);
    v_flex()
        .id("new-chat")
        .size_full()
        .items_center()
        .justify_center()
        .gap_5()
        .px_6()
        .pb(px(96.))
        .child(
            div()
                .id("new-chat-greeting")
                .role(Role::Heading)
                .test_support()
                .aria_label("what do you need.")
                .font_family(FONT_DISPLAY)
                .font_weight(FontWeight::BOLD)
                .text_size(tokens::TOFU_LINE.size)
                .line_height(tokens::TOFU_LINE.line_height)
                .text_center()
                .child("what do you need."),
        )
        .child(
            div()
                .id("chat-box-slot")
                .w_full()
                .max_w(px(680.))
                .h(px(120.))
                .flex()
                .items_center()
                .justify_center()
                .rounded(tokens::RADIUS.chat)
                .border_1()
                .border_color(palette.border)
                .bg(palette.panel)
                .text_size(px(13.))
                .text_color(palette.muted)
                .child("the chat box goes here"),
        )
        .into_any_element()
}

/// What a topic that ended says in the placeholder.
fn ended_line(reason: EndReason) -> &'static str {
    match reason {
        EndReason::Lagging => "the daemon fell behind; waiting for a fresh view",
        EndReason::NotFound => "this chat does not exist (any more)",
        EndReason::Forbidden => "the daemon does not allow this view",
        EndReason::Closed => "the daemon closed this view",
    }
}

/// The selected session's items as plain text rows.
fn transcript(context: &MainContext, cx: &mut App) -> AnyElement {
    let Some(transcript) = &context.transcript else {
        if let Some(reason) = context.chat.as_ref().and_then(|chat| chat.read(cx).ended()) {
            return empty_line(ended_line(reason), cx);
        }
        return empty_line("waiting for the session…", cx);
    };
    let transcript = transcript.read(cx);
    let mut rows = v_flex().max_w(px(680.)).mx_auto().py_3().px_6().gap_1();
    if transcript.has_more_before() {
        rows = rows.child(quiet_line("older items exist", cx));
    }
    if transcript.items().is_empty() {
        rows = rows.child(quiet_line("no items yet", cx));
    }
    if let Some(reason) = transcript.ended() {
        rows = rows.child(quiet_line(ended_line(reason), cx));
    }
    rows = rows.children(transcript.items().iter().map(|item| item_row(item, cx)));
    div()
        .id("transcript")
        .flex_1()
        .min_h_0()
        .w_full()
        .overflow_y_scroll()
        .child(rows)
        .into_any_element()
}

/// One transcript item as its kind and text.
fn item_row(item: &TranscriptItem, cx: &App) -> AnyElement {
    let palette = palette(cx);
    let text = item_text(item);
    h_flex()
        .id(("transcript-row", item.idx.get()))
        .test_support()
        .aria_label(text.clone())
        .items_start()
        .gap_2()
        .py_1()
        .child(
            div()
                .w(px(72.))
                .flex_none()
                .font_family(FONT_MONO)
                .text_size(tokens::META.size)
                .text_color(palette.muted)
                .child(item_kind(item)),
        )
        .child(
            div()
                .flex_1()
                .min_w_0()
                .text_size(tokens::CHAT_TEXT.size)
                .text_color(palette.ink)
                .child(text),
        )
        .into_any_element()
}

/// The short name of an item's kind.
fn item_kind(item: &TranscriptItem) -> &'static str {
    match &item.body {
        ItemBody::User { .. } => "you",
        ItemBody::Assistant { .. } => "tofu",
        ItemBody::Thinking { .. } => "thinking",
        ItemBody::ToolCall(_) => "tool",
        ItemBody::NeedsYou(_) => "needs you",
        ItemBody::Marker(_) => "marker",
        ItemBody::Error { .. } => "error",
    }
}

/// The text an item shows in the placeholder.
fn item_text(item: &TranscriptItem) -> String {
    match &item.body {
        ItemBody::User { message, .. } => message
            .parts
            .iter()
            .filter_map(|part| match part {
                simmr_proto::MessagePart::Text { text } => Some(text.as_str()),
                _ => None,
            })
            .collect::<Vec<_>>()
            .join(" "),
        ItemBody::Assistant { text } => text.clone(),
        ItemBody::Thinking { text } => text.clone().unwrap_or_else(|| "…".to_owned()),
        ItemBody::ToolCall(call) => match &call.subject {
            Some(subject) => format!("{}: {subject}", call.title),
            None => call.title.clone(),
        },
        ItemBody::NeedsYou(item) => format!("{} asks for your answer", item.asker),
        ItemBody::Marker(_) => "·".to_owned(),
        ItemBody::Error { message } => message.clone(),
    }
}

/// A centered line for an empty main area.
fn empty_line(text: &'static str, cx: &App) -> AnyElement {
    let palette = palette(cx);
    div()
        .flex_1()
        .flex()
        .items_center()
        .justify_center()
        .text_size(px(13.))
        .text_color(palette.muted)
        .child(text)
        .into_any_element()
}

/// A quiet line inside the transcript list.
fn quiet_line(text: &'static str, cx: &App) -> AnyElement {
    let palette = palette(cx);
    div()
        .py_1()
        .text_size(tokens::META.size)
        .text_color(palette.muted)
        .child(text)
        .into_any_element()
}

/// The window's root view.
pub struct Shell {
    daemon: Entity<DaemonModel>,
    route: AppRoute,
    appearance: Appearance,
    main: Box<dyn MainSurface>,
    focus_handle: FocusHandle,
    _subscriptions: Vec<Subscription>,
}

impl Shell {
    /// Binds the shell's shortcuts: Ctrl N for a new chat, Ctrl Up and Ctrl
    /// Down through the chat list.
    pub fn bind_keys(cx: &mut App) {
        cx.bind_keys([
            KeyBinding::new("ctrl-n", NewChat, None),
            KeyBinding::new("ctrl-down", NextChat, None),
            KeyBinding::new("ctrl-up", PreviousChat, None),
        ]);
    }

    /// Builds the shell around `daemon`, showing `appearance`.
    pub fn new(
        window: &mut Window,
        daemon: Entity<DaemonModel>,
        appearance: Appearance,
        cx: &mut Context<Self>,
    ) -> Self {
        let focus_handle = cx.focus_handle();
        let mut subscriptions = vec![cx.observe(&daemon, |_, _, cx| cx.notify())];
        // Follow the desktop's light or dark preference while it changes.
        let this = cx.entity().downgrade();
        subscriptions.push(window.observe_window_appearance(move |window, cx| {
            if let Some(shell) = this.upgrade() {
                shell.update(cx, |shell, cx| {
                    if shell.appearance == Appearance::System {
                        set_appearance(Appearance::System, Some(window), cx);
                        cx.notify();
                    }
                });
            }
        }));
        set_appearance(appearance, Some(window), cx);
        Self {
            daemon,
            route: AppRoute::NewChat,
            appearance,
            main: Box::new(Placeholder),
            focus_handle,
            _subscriptions: subscriptions,
        }
    }

    /// Uses `main` to draw the main area instead of the placeholder.
    pub fn with_main(mut self, main: Box<dyn MainSurface>) -> Self {
        self.main = main;
        self
    }

    /// The surface the main area shows.
    pub fn route(&self) -> AppRoute {
        self.route
    }

    /// Which appearance the shell shows.
    pub fn appearance(&self) -> Appearance {
        self.appearance
    }

    /// The daemon model the shell renders.
    pub fn daemon(&self) -> &Entity<DaemonModel> {
        &self.daemon
    }

    /// Shows `appearance`, now and for the next render.
    pub fn show_appearance(
        &mut self,
        appearance: Appearance,
        window: Option<&mut Window>,
        cx: &mut Context<Self>,
    ) {
        self.appearance = appearance;
        set_appearance(appearance, window, cx);
        cx.notify();
    }

    /// Switches to `route`, subscribing to a chat or closing the open one.
    pub fn open_route(&mut self, route: AppRoute, cx: &mut Context<Self>) {
        match route {
            AppRoute::NewChat => self.daemon.update(cx, |daemon, cx| daemon.deselect(cx)),
            AppRoute::Chat(chat) => self
                .daemon
                .update(cx, |daemon, cx| daemon.select_chat(chat, cx)),
        }
        self.route = route;
        cx.notify();
    }

    /// Moves `step` chats through the sidebar's list, opening the first when
    /// nothing is open.
    fn step_chat(&mut self, step: isize, cx: &mut Context<Self>) {
        let ids: Vec<ChatId> = self
            .daemon
            .read(cx)
            .sidebar()
            .read(cx)
            .chats()
            .iter()
            .map(|chat| chat.id)
            .collect();
        if ids.is_empty() {
            return;
        }
        let current = match self.route {
            AppRoute::Chat(chat) => ids.iter().position(|id| *id == chat),
            AppRoute::NewChat => None,
        };
        let next = match current {
            Some(ix) => (ix as isize + step).clamp(0, ids.len() as isize - 1) as usize,
            None if step < 0 => ids.len() - 1,
            None => 0,
        };
        self.open_route(AppRoute::Chat(ids[next]), cx);
    }

    fn on_new_chat(&mut self, _: &NewChat, _window: &mut Window, cx: &mut Context<Self>) {
        self.open_route(AppRoute::NewChat, cx);
    }

    fn on_next_chat(&mut self, _: &NextChat, _window: &mut Window, cx: &mut Context<Self>) {
        self.step_chat(1, cx);
    }

    fn on_previous_chat(&mut self, _: &PreviousChat, _window: &mut Window, cx: &mut Context<Self>) {
        self.step_chat(-1, cx);
    }

    /// The title of the main header.
    fn title(&self, cx: &App) -> gpui_kit::SharedString {
        match self.route {
            AppRoute::NewChat => "New chat".into(),
            AppRoute::Chat(_) => self
                .daemon
                .read(cx)
                .chat()
                .and_then(|chat| chat.read(cx).title().map(gpui_kit::SharedString::from))
                .unwrap_or_else(|| "Chat".into()),
        }
    }

    /// What the main area draws from.
    fn main_context(&self, cx: &App) -> MainContext {
        let daemon = self.daemon.read(cx);
        MainContext {
            route: self.route,
            connection: daemon.connection(),
            chat: daemon.chat().cloned(),
            transcript: daemon.transcript().cloned(),
        }
    }

    /// The sidebar column: wordmark, new chat, the recent chats and the limits slot.
    fn render_sidebar(&self, cx: &mut Context<Self>) -> AnyElement {
        let palette = palette(cx);
        let selected = match self.route {
            AppRoute::Chat(chat) => Some(chat),
            AppRoute::NewChat => None,
        };
        let this = cx.entity();
        let rows: Vec<AnyElement> = {
            let sidebar = self.daemon.read(cx).sidebar().read(cx);
            sidebar
                .chats()
                .iter()
                .map(|chat| {
                    let id = chat.id;
                    let this = this.clone();
                    ListRow::new(ElementId::from(*id.as_uuid()), chat.title.clone())
                        .chat_row()
                        .selected(selected == Some(id))
                        .on_click(move |_, _, cx| {
                            this.update(cx, |shell, cx| {
                                shell.open_route(AppRoute::Chat(id), cx);
                            });
                        })
                        .into_any_element()
                })
                .collect()
        };
        let empty = rows.is_empty();
        v_flex()
            .id("sidebar")
            .w(px(240.))
            .h_full()
            .flex_none()
            .gap_3()
            .px_2()
            .pt_3()
            .pb_2()
            .bg(palette.sidebar)
            .child(
                h_flex().px_1().child(
                    div()
                        .font_family(FONT_DISPLAY)
                        .font_weight(FontWeight::EXTRA_BOLD)
                        .text_size(tokens::WORDMARK.size)
                        .line_height(tokens::WORDMARK.line_height)
                        .child(
                            h_flex()
                                .child("simm")
                                .child(div().text_color(palette.brand).child("r")),
                        ),
                ),
            )
            .child(
                Button::new("new-chat")
                    .secondary()
                    .label("New chat")
                    .icon_before(IconName::Plus)
                    .on_click(cx.listener(|shell, _, _, cx| {
                        shell.open_route(AppRoute::NewChat, cx);
                    })),
            )
            .child(
                v_flex()
                    .id("chat-list")
                    .gap_0p5()
                    .children(rows)
                    .when(empty, |list| {
                        list.child(
                            div()
                                .px_2()
                                .py_1()
                                .text_size(tokens::META.size)
                                .text_color(palette.muted)
                                .child("no chats yet"),
                        )
                    }),
            )
            .child(div().flex_1())
            .child(
                div()
                    .id("limits-slot")
                    .flex_none()
                    .h(tokens::CONTROL.control)
                    .border_t_1()
                    .border_color(palette.border)
                    .pt_2(),
            )
            .into_any_element()
    }

    /// The main area's header: the route's title and the connection state.
    fn render_header(&self, cx: &mut Context<Self>) -> AnyElement {
        let connection = self.daemon.read(cx).connection();
        let (label, tone) = match connection {
            ConnectionState::Connected => ("connected", ChipTone::Running),
            ConnectionState::Reconnecting => ("reconnecting", ChipTone::Neutral),
            ConnectionState::Unavailable => ("offline", ChipTone::Muted),
        };
        h_flex()
            .id("main-header")
            .items_center()
            .gap_2()
            .px_4()
            .py_3()
            .child(
                div()
                    .flex_1()
                    .min_w_0()
                    .font_family(FONT_DISPLAY)
                    .font_weight(FontWeight::BOLD)
                    .text_size(px(16.))
                    .line_height(px(20.))
                    .whitespace_nowrap()
                    .text_ellipsis()
                    .child(self.title(cx)),
            )
            .child(Chip::new("connection-state", label).tone(tone).dot())
            .into_any_element()
    }

    /// The calm strip shown while the daemon is away, and nothing while it is here.
    fn render_banner(&self, cx: &mut Context<Self>) -> Option<AnyElement> {
        let connection = self.daemon.read(cx).connection();
        let line = connection.banner()?;
        let palette = palette(cx);
        let socket = (connection == ConnectionState::Unavailable)
            .then(|| self.daemon.read(cx).socket().display().to_string());
        Some(
            h_flex()
                .id("daemon-banner")
                .role(Role::Status)
                .test_support()
                .aria_label(line)
                .w_full()
                .items_center()
                .gap_2()
                .px_4()
                .py_2()
                .bg(palette.quiet)
                .border_b_1()
                .border_color(palette.hairline)
                .text_size(px(12.))
                .child(div().text_color(palette.ink).child(line))
                .when_some(connection.hint(), |row, hint| {
                    row.child(
                        div()
                            .font_family(FONT_MONO)
                            .text_color(palette.muted)
                            .child(hint),
                    )
                })
                .when_some(socket, |row, socket| {
                    row.child(
                        div()
                            .font_family(FONT_MONO)
                            .text_color(palette.off)
                            .child(socket),
                    )
                })
                .into_any_element(),
        )
    }
}

impl Focusable for Shell {
    fn focus_handle(&self, _: &App) -> FocusHandle {
        self.focus_handle.clone()
    }
}

impl Render for Shell {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let palette = palette(cx);
        let banner = self.render_banner(cx);
        let context = self.main_context(cx);
        let content = self.main.render(&context, window, cx);
        h_flex()
            .id("shell")
            .items_stretch()
            .size_full()
            .bg(palette.ground)
            .text_color(palette.ink)
            .font_family(FONT_BODY)
            .text_size(px(13.))
            .track_focus(&self.focus_handle)
            .on_action(cx.listener(Self::on_new_chat))
            .on_action(cx.listener(Self::on_next_chat))
            .on_action(cx.listener(Self::on_previous_chat))
            .child(self.render_sidebar(cx))
            .child(
                v_flex()
                    .flex_1()
                    .min_w_0()
                    .h_full()
                    .child(self.render_header(cx))
                    .children(banner)
                    .child(content),
            )
    }
}

#[cfg(test)]
mod tests {
    use gpui_kit::component::{ActiveTheme as _, ThemeMode};
    use gpui_kit::test::TestWindowExt as _;
    use gpui_kit::{AnyWindowHandle, TestAppContext};
    use simmr_client::SubscriptionEvent;
    use simmr_proto::{
        ItemIdx, ItemState, JournalPos, SidebarView, Timestamp, Topic, TopicSnapshot,
        TranscriptView, TurnIdx,
    };

    use super::*;
    use crate::bridge::TRANSCRIPT_TAIL;
    use crate::models::TopicModel as _;
    use crate::testing::{self, TestDaemon};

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

    /// Starts the design system, binds the shell's keys and opens a window on the shell.
    fn open(
        cx: &mut TestAppContext,
        appearance: Appearance,
        daemon: Entity<DaemonModel>,
    ) -> (AnyWindowHandle, Entity<Shell>) {
        cx.update(|cx| {
            gpui_kit::init(cx);
            simmr_ui::init(cx, ThemeMode::Light).expect("the design system starts");
            Shell::bind_keys(cx);
        });
        let opening = cx.update(|cx| {
            gpui_kit::open_window(gpui_kit::WindowOptions::default(), cx, move |window, cx| {
                cx.new(|cx| Shell::new(window, daemon, appearance, cx))
            })
        });
        cx.run_until_parked();
        ready(opening).expect("the test window opens")
    }

    /// A daemon model with no connection.
    fn offline(cx: &mut TestAppContext, runtime: &tokio::runtime::Runtime) -> Entity<DaemonModel> {
        cx.update(|cx| {
            cx.new(|cx| {
                DaemonModel::new(
                    runtime.handle().clone(),
                    None,
                    std::path::PathBuf::from("/tmp/simmr.sock"),
                    cx,
                )
            })
        })
    }

    #[gpui_kit::test]
    fn the_route_follows_clicks_and_keys(cx: &mut TestAppContext) {
        let runtime = testing::runtime();
        let daemon = offline(cx, &runtime);
        let (first, second) = (ChatId::generate(), ChatId::generate());
        daemon.update(cx, |daemon, cx| {
            daemon.sidebar().update(cx, |sidebar, _| {
                sidebar.apply(SubscriptionEvent::Snapshot {
                    seq: 0,
                    as_of: JournalPos::new(0),
                    body: TopicSnapshot::Sidebar(SidebarView {
                        chats: vec![
                            testing::chat_row(first, "first", 2),
                            testing::chat_row(second, "second", 1),
                        ],
                    }),
                });
            });
        });
        let (window, shell) = open(cx, Appearance::Light, daemon);
        let focus = cx.update(|cx| shell.read(cx).focus_handle(cx));

        cx.update_window(window, |_, window, cx| {
            window.focus(&focus, cx);
            window.render_frame(cx);
            assert_eq!(
                window.find("new-chat-greeting").label(),
                Some("what do you need.")
            );
            window.click(ElementId::from(*first.as_uuid()), cx);
        })
        .expect("the window renders");
        cx.update(|cx| assert_eq!(shell.read(cx).route(), AppRoute::Chat(first)));

        cx.update_window(window, |_, window, cx| window.press("ctrl-down", cx))
            .expect("the window renders");
        cx.update(|cx| assert_eq!(shell.read(cx).route(), AppRoute::Chat(second)));

        cx.update_window(window, |_, window, cx| window.press("ctrl-up", cx))
            .expect("the window renders");
        cx.update(|cx| assert_eq!(shell.read(cx).route(), AppRoute::Chat(first)));

        cx.update_window(window, |_, window, cx| window.press("ctrl-n", cx))
            .expect("the window renders");
        cx.update(|cx| assert_eq!(shell.read(cx).route(), AppRoute::NewChat));
    }

    #[gpui_kit::test]
    fn the_banner_follows_the_connection(cx: &mut TestAppContext) {
        let runtime = testing::runtime();
        let daemon = offline(cx, &runtime);
        let (window, _shell) = open(cx, Appearance::Light, daemon.clone());

        cx.update_window(window, |_, window, cx| {
            window.render_frame(cx);
            assert_eq!(
                window.find("daemon-banner").label(),
                Some("daemon is not running")
            );
        })
        .expect("the window renders");

        daemon.update(cx, |daemon, cx| {
            daemon.set_connection(ConnectionState::Reconnecting, cx);
        });
        cx.update_window(window, |_, window, cx| {
            window.render_frame(cx);
            assert_eq!(
                window.find("daemon-banner").label(),
                Some("reconnecting to the daemon…")
            );
        })
        .expect("the window renders");

        daemon.update(cx, |daemon, cx| {
            daemon.set_connection(ConnectionState::Connected, cx);
        });
        cx.update_window(window, |_, window, cx| {
            window.render_frame(cx);
            assert!(window.try_find("daemon-banner").is_none());
        })
        .expect("the window renders");
    }

    #[gpui_kit::test]
    fn switching_the_appearance_lands_the_theme(cx: &mut TestAppContext) {
        let runtime = testing::runtime();
        let daemon = offline(cx, &runtime);
        let (_window, shell) = open(cx, Appearance::Light, daemon);

        cx.update(|cx| {
            assert_eq!(
                cx.theme().background,
                simmr_ui::Palette::LIGHT.ground.into()
            );
        });
        shell.update(cx, |shell, cx| {
            shell.show_appearance(Appearance::Dark, None, cx);
        });
        cx.update(|cx| {
            assert!(cx.theme().mode.is_dark());
            assert_eq!(cx.theme().background, simmr_ui::Palette::DARK.ground.into());
        });
        shell.update(cx, |shell, cx| {
            shell.show_appearance(Appearance::Light, None, cx);
        });
        cx.update(|cx| {
            assert_eq!(
                cx.theme().background,
                simmr_ui::Palette::LIGHT.ground.into()
            );
        });
    }

    #[gpui_kit::test]
    fn a_selected_chat_shows_its_raw_transcript(cx: &mut TestAppContext) {
        let runtime = testing::runtime();
        let daemon = TestDaemon::start(&runtime);
        let chat = ChatId::generate();
        let session = testing::session();
        daemon
            .source
            .set_view(
                Topic::Sidebar,
                TopicSnapshot::Sidebar(SidebarView {
                    chats: vec![testing::chat_row(chat, "the chat", 1)],
                }),
            )
            .unwrap();
        daemon
            .source
            .set_view(
                Topic::Chat(chat),
                TopicSnapshot::Chat(testing::chat_view(chat, Some(session))),
            )
            .unwrap();
        daemon
            .source
            .set_view(
                Topic::Transcript {
                    session,
                    tail: TRANSCRIPT_TAIL,
                },
                TopicSnapshot::Transcript(TranscriptView {
                    session,
                    items: vec![TranscriptItem {
                        idx: ItemIdx::new(0),
                        turn: TurnIdx::new(0),
                        at: Timestamp::new(0),
                        state: ItemState::Complete,
                        body: ItemBody::Assistant {
                            text: "the answer".to_owned(),
                        },
                    }],
                    more_before: false,
                }),
            )
            .unwrap();
        let client = daemon.connect(&runtime);
        let model = cx.update(|cx| {
            cx.new(|cx| {
                DaemonModel::new(
                    runtime.handle().clone(),
                    Some(client),
                    daemon.socket().to_path_buf(),
                    cx,
                )
            })
        });
        let (window, shell) = open(cx, Appearance::Light, model);

        testing::settle(&runtime, cx, |cx| {
            cx.update(|cx| {
                shell
                    .read(cx)
                    .daemon()
                    .read(cx)
                    .sidebar()
                    .read(cx)
                    .is_loaded()
            })
        });
        cx.update_window(window, |_, window, cx| {
            window.render_frame(cx);
            window.click(ElementId::from(*chat.as_uuid()), cx);
        })
        .expect("the window renders");
        testing::settle(&runtime, cx, |cx| {
            cx.update(|cx| {
                shell
                    .read(cx)
                    .daemon()
                    .read(cx)
                    .transcript()
                    .is_some_and(|transcript| transcript.read(cx).is_loaded())
            })
        });
        cx.update_window(window, |_, window, cx| window.render_frame(cx))
            .expect("the window renders");
        cx.update_window(window, |_, window, _| {
            assert_eq!(
                window.find(("transcript-row", 0u32)).label(),
                Some("the answer")
            );
        })
        .expect("the window renders");
    }
}
