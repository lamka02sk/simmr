//! The chat box: the composer the New chat and Chat routes show.
//!
//! It is a growing text area with the design's row of controls under it: the
//! attach placeholder, the model, effort, permission and environment menus,
//! the context meter with the chat's stats, and send. The first message of a
//! new chat starts one; a message in an open chat goes to it. When a turn is
//! running, a new message joins it and the box says so.
//!
//! # Embedding
//!
//! Build it once with [`ChatBox::new`] and keep the entity for as long as the
//! screen lives. It follows the daemon's selected chat, so one entity serves
//! the New chat box and every open chat:
//!
//! ```no_run
//! # use gpui_kit::prelude::*;
//! # use simmr_desktop::{ChatBox, DaemonModel};
//! # fn embed(
//! #     daemon: gpui_kit::Entity<DaemonModel>,
//! #     window: &mut gpui_kit::Window,
//! #     cx: &mut gpui_kit::App,
//! # ) {
//! let chat_box = ChatBox::new(daemon, window, cx);
//! // In a render method, place the entity where the composer belongs:
//! let element = chat_box.clone();
//! # let _ = element;
//! # }
//! ```
//!
//! The parent owns width and placement: the box fills its parent up to 680px,
//! the chat column width of the design. Drafts live in a global store keyed by
//! chat, so a route change keeps what was typed.

mod commands;
mod composer;
mod draft;
mod settings;
mod stats;

use gpui_kit::component::Disableable as _;
use gpui_kit::component::button::{Button as KitButton, ButtonVariants as _};
use gpui_kit::component::input::{InputEvent, Textarea, TextareaState};
use gpui_kit::component::progress::ProgressCircle;
use gpui_kit::component::{ActiveTheme as _, Icon, IconName, Sizable as _, h_flex, v_flex};
use gpui_kit::prelude::*;
use gpui_kit::{
    AnyElement, App, Context, Entity, FocusHandle, Focusable as _, FontWeight, IntoElement,
    KeyDownEvent, Render, Role, SharedString, Subscription, TestSupportExt as _, Window, div, px,
    relative,
};
use simmr_proto::{
    ChatId, ChatStats, CommandId, ContextUse, Effort, ModelId, PermissionMode, SessionState,
};
use simmr_ui::components::{Menu, MenuItem, MenuSeparator};
use simmr_ui::theme::tokens;
use simmr_ui::{FONT_BODY, box_shadow, palette};

use crate::bridge::{CommandOutcome, DaemonModel};

pub use commands::SettingChange;
pub use composer::{CompactState, ComposerModel, Send, SendState};
pub use draft::Drafts;
pub use settings::{EFFORTS, HOSTS, MODES, SessionSettings, new_chat_defaults};

use settings::local_host;

/// The tallest the text area grows before it scrolls.
const MAX_INPUT_ROWS: usize = 8;

/// The shortest it is: the design's two rows.
const MIN_INPUT_ROWS: usize = 2;

/// The chat column width of the design.
const BOX_WIDTH: f32 = 680.;

/// The padding inside the chat box.
const CARD_PADDING: f32 = 8.;

/// The gap between the chat box's rows.
const CARD_GAP: f32 = 6.;

/// The height of the controls row under the text area.
const CONTROLS_HEIGHT: f32 = 28.;

/// The height of one line under the controls, error or queued.
const FEEDBACK_LINE: f32 = 18.;

/// The menus the box opens above the controls.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum MenuKind {
    /// The attach placeholder.
    Attach,
    /// The model.
    Model,
    /// The reasoning effort.
    Effort,
    /// The permission mode.
    Permissions,
    /// The host.
    Environment,
    /// Context use and the chat's numbers.
    Stats,
}

impl MenuKind {
    /// Every menu, for the tests.
    #[cfg(test)]
    const ALL: &'static [Self] = &[
        Self::Attach,
        Self::Model,
        Self::Effort,
        Self::Permissions,
        Self::Environment,
        Self::Stats,
    ];

    /// The stable id the menu and its trigger share.
    fn id(self) -> &'static str {
        match self {
            Self::Attach => "chat-box-attach",
            Self::Model => "chat-box-model",
            Self::Effort => "chat-box-effort",
            Self::Permissions => "chat-box-permissions",
            Self::Environment => "chat-box-environment",
            Self::Stats => "chat-box-stats",
        }
    }

    /// The menu's width in the design.
    fn width(self) -> f32 {
        match self {
            Self::Attach => 224.,
            Self::Model => 232.,
            Self::Effort => 312.,
            Self::Permissions => 296.,
            Self::Environment => 232.,
            Self::Stats => 272.,
        }
    }

    /// Where the menu sits against the box: from the left or the right edge.
    fn offset(self) -> MenuOffset {
        match self {
            Self::Attach => MenuOffset::Left(9.),
            Self::Model => MenuOffset::Left(43.),
            Self::Effort => MenuOffset::Left(153.),
            Self::Permissions => MenuOffset::Left(238.),
            Self::Environment => MenuOffset::Right(115.),
            Self::Stats => MenuOffset::Right(81.),
        }
    }

    /// Whether the trigger draws an outline; the design leaves it off for the
    /// environment and the stats.
    fn bordered(self) -> bool {
        !matches!(self, Self::Environment | Self::Stats)
    }
}

/// Which edge a menu is placed from.
enum MenuOffset {
    /// Pixels from the left edge.
    Left(f32),
    /// Pixels from the right edge.
    Right(f32),
}

/// What a key pressed in the text area does.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Press {
    /// Enter: send.
    Send,
    /// Shift+Enter or Ctrl+Enter: leave the input its own handling.
    Insert,
}

/// What pressing a key does, given what the design binds.
fn press_of(shift: bool, secondary: bool) -> Press {
    if shift || secondary {
        Press::Insert
    } else {
        Press::Send
    }
}

/// The text area's placeholder: the design's words for each route.
fn placeholder_for(chat: Option<ChatId>) -> &'static str {
    match chat {
        None => "type it, or say it.",
        Some(_) => "what do you need.",
    }
}

/// The chat box: the text area and the controls under it.
pub struct ChatBox {
    daemon: Entity<DaemonModel>,
    composer: Entity<TextareaState>,
    model: ComposerModel,
    open_menu: Option<MenuKind>,
    /// Where focus goes while a menu is open.
    menu_focus: FocusHandle,
    /// The chat whose view last filled the settings, so a late snapshot still
    /// lands once.
    synced_settings: Option<ChatId>,
    /// Settings changes sent to the daemon and not answered yet; the chat's
    /// view must not overwrite the shown values until they are.
    configure: Vec<CommandId>,
    /// The entry the keyboard cursor is on in the open menu.
    menu_index: usize,
    /// Whether the text area has the focus, for its ring.
    input_focused: bool,
    _subscriptions: Vec<Subscription>,
}

impl ChatBox {
    /// Builds the box for the daemon's current chat.
    ///
    /// It follows the daemon from there: selecting another chat swaps the
    /// draft and the settings, so one entity serves every route.
    pub fn new(daemon: Entity<DaemonModel>, window: &mut Window, cx: &mut App) -> Entity<Self> {
        Drafts::init(cx);
        let chat = daemon.read(cx).selected();
        let draft = Drafts::read(cx, chat);
        let composer = cx.new(|cx| {
            TextareaState::new(window, cx)
                .placeholder(placeholder_for(chat))
                // Enter reports itself instead of inserting a newline; Shift
                // and Ctrl still insert one.
                .submit_on_enter(true)
                .auto_grow(MIN_INPUT_ROWS, MAX_INPUT_ROWS)
                .default_value(draft.clone())
        });
        cx.new(|cx| {
            let mut this = Self {
                daemon: daemon.clone(),
                composer: composer.clone(),
                model: ComposerModel::new(chat, draft),
                open_menu: None,
                menu_focus: cx.focus_handle(),
                synced_settings: None,
                configure: Vec::new(),
                menu_index: 0,
                input_focused: false,
                _subscriptions: Vec::new(),
            };
            this._subscriptions
                .push(cx.subscribe_in(&composer, window, Self::on_input));
            let weak = cx.entity().downgrade();
            this._subscriptions
                .push(window.observe(&daemon, cx, move |daemon, window, cx| {
                    if let Some(chat_box) = weak.upgrade() {
                        chat_box.update(cx, |chat_box, cx| {
                            chat_box.sync_from_daemon(daemon, window, cx);
                        });
                    }
                }));
            // Focus leaving the open menu - Tab, a click elsewhere - closes
            // it and comes back to the text area.
            let weak = cx.entity().downgrade();
            let menu_focus = this.menu_focus.clone();
            this._subscriptions
                .push(window.on_focus_out(&menu_focus, cx, move |_, window, cx| {
                    if let Some(chat_box) = weak.upgrade() {
                        chat_box.update(cx, |chat_box, cx| {
                            chat_box.close_menu(window, cx);
                        });
                    }
                }));
            this
        })
    }

    /// The text area, for tests and for a parent that wants to focus it.
    pub fn composer(&self) -> &Entity<TextareaState> {
        &self.composer
    }

    /// The view model, for tests.
    pub fn model(&self) -> &ComposerModel {
        &self.model
    }

    /// Which menu is open, for tests.
    pub fn open_menu(&self) -> Option<&'static str> {
        self.open_menu.map(MenuKind::id)
    }

    /// Applies what the text area reports.
    fn on_input(
        &mut self,
        _input: &Entity<TextareaState>,
        event: &InputEvent,
        _window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        match event {
            InputEvent::Change => {
                let text = self.composer.read(cx).value().to_string();
                self.model.set_draft(text.clone());
                Drafts::write(cx, self.model.chat(), text);
                cx.notify();
            }
            InputEvent::PressEnter { shift, secondary }
                if press_of(*shift, *secondary) == Press::Send =>
            {
                self.send(cx);
            }
            InputEvent::Focus => {
                self.input_focused = true;
                // Focus moved back to the text area: a menu left open would
                // cover what is typed next.
                if self.open_menu.take().is_some() {
                    cx.notify();
                }
            }
            InputEvent::Blur => self.input_focused = false,
            _ => {}
        }
    }

    /// Whether a turn is running in the open chat, so a message joins it.
    fn running(&self, cx: &App) -> bool {
        self.daemon
            .read(cx)
            .chat()
            .and_then(|chat| chat.read(cx).view().and_then(|view| view.session))
            .is_some_and(|session| {
                matches!(session.state, SessionState::InTurn | SessionState::Waiting)
            })
    }

    /// The open chat's numbers, once its view has arrived.
    fn chat_stats(&self, cx: &App) -> Option<ChatStats> {
        self.daemon
            .read(cx)
            .chat()
            .and_then(|chat| chat.read(cx).view().map(|view| view.stats))
    }

    /// Sends the draft: starts a chat, or messages the open one.
    ///
    /// The draft stays until the daemon accepts it, so a failure loses
    /// nothing; a retry reuses the command id.
    fn send(&mut self, cx: &mut Context<Self>) {
        if self.composer.read(cx).is_composing() {
            return;
        }
        let running = self.running(cx);
        let Some(request) = self.model.send(running) else {
            return;
        };
        if self.daemon.read(cx).commands().is_none() {
            // Nothing can go out: say so under the box and keep the draft.
            if let Some(command) = pending_command(self.model.send_state()) {
                self.model.failed(command, "the daemon is not connected");
            }
            cx.notify();
            return;
        }
        match request {
            Send::Start(start) => self.daemon.update(cx, |daemon, cx| {
                daemon.start_chat(start.command, start.config, start.message, cx);
            }),
            Send::Message {
                command,
                chat,
                text,
            } => self.daemon.update(cx, |daemon, cx| {
                daemon.send_message(command, chat, text, cx);
            }),
        }
        cx.notify();
    }

    /// Opens `kind`, or closes it when it is the open one.
    ///
    /// The keyboard cursor starts on the current value when the menu has one,
    /// else on the first entry, and the menu takes the focus.
    fn toggle_menu(&mut self, kind: MenuKind, window: &mut Window, cx: &mut Context<Self>) {
        if self.open_menu == Some(kind) {
            self.open_menu = None;
        } else {
            self.open_menu = Some(kind);
            let entries = self.entries(kind, cx);
            self.menu_index = entries
                .iter()
                .position(|entry| entry.checked && !entry.disabled)
                .or_else(|| Self::selectable(&entries).first().copied())
                .unwrap_or(0);
            window.focus(&self.menu_focus, cx);
        }
        cx.notify();
    }

    /// Closes the open menu and gives the text area its focus back.
    fn close_menu(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if self.open_menu.take().is_some() {
            let focus = self.composer.read(cx).focus_handle(cx).clone();
            window.focus(&focus, cx);
            cx.notify();
        }
    }

    /// Applies a menu choice: locally now, and to the chat if one is open.
    ///
    /// A change for an open chat is only shown once it went out: without a
    /// daemon it is dropped, so the menus keep showing the chat's own
    /// settings.
    fn choose(&mut self, change: SettingChange, window: &mut Window, cx: &mut Context<Self>) {
        match self.model.chat() {
            Some(chat) => {
                if self.daemon.read(cx).commands().is_none() {
                    self.close_menu(window, cx);
                    return;
                }
                let command = CommandId::generate();
                self.configure.push(command);
                self.model.apply_setting(&change);
                self.daemon.update(cx, |daemon, cx| {
                    daemon.configure_session(command, chat, change, cx);
                });
            }
            None => self.model.apply_setting(&change),
        }
        self.close_menu(window, cx);
    }

    /// Requests a compact of the open chat.
    ///
    /// Without a daemon nothing can go out, so the request is answered here
    /// with a calm error instead of staying pending.
    fn compact(&mut self, cx: &mut Context<Self>) {
        let Some(chat) = self.model.chat() else {
            return;
        };
        let Some(compact) = self.model.compact() else {
            return;
        };
        if self.daemon.read(cx).commands().is_none() {
            self.model
                .compact_failed(compact.command, "the daemon is not connected");
        } else {
            self.daemon
                .update(cx, |daemon, cx| daemon.compact(compact.command, chat, cx));
        }
        cx.notify();
    }

    /// Applies the daemon's answers and follows its selected chat.
    fn sync_from_daemon(
        &mut self,
        daemon: Entity<DaemonModel>,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        // Outcomes first: an accepted start selects the new chat in the same
        // notification, and following it must not drop the waiting command.
        let settled = {
            let daemon = daemon.read(cx);
            let mut wanted = vec![
                pending_command(self.model.send_state()),
                pending_command_for_compact(self.model.compact_state()),
            ];
            wanted.extend(self.configure.iter().copied().map(Some));
            daemon
                .command_outcomes()
                .iter()
                .filter(|outcome| wanted.contains(&Some(outcome.command())))
                .filter_map(|outcome| match outcome {
                    CommandOutcome::Pending(_) => None,
                    CommandOutcome::Accepted { command, .. } => Some((*command, Ok(()))),
                    CommandOutcome::Failed { command, error, .. } => {
                        Some((*command, Err(error.to_string())))
                    }
                })
                .collect::<Vec<_>>()
        };
        for (command, result) in settled {
            match result {
                Ok(()) => {
                    if let Some(accepted) = self.model.accepted(command) {
                        // The reply can arrive after the user moved to another
                        // chat: clear the draft stored for the chat it went to
                        // when it still holds the text sent.
                        Drafts::clear_stored_if(cx, accepted.chat, &accepted.text);
                        if accepted.cleared {
                            self.composer
                                .update(cx, |state, cx| state.set_value("", window, cx));
                        }
                    }
                    self.model.compact_accepted(command);
                    self.configure.retain(|id| *id != command);
                }
                Err(error) => {
                    self.model.failed(command, error.as_str());
                    self.model.compact_failed(command, error.as_str());
                    if self.configure.contains(&command) {
                        // The change was refused: show the chat's own settings
                        // again on the next pass.
                        self.configure.retain(|id| *id != command);
                        self.synced_settings = None;
                    }
                }
            }
            cx.notify();
        }

        let selected = daemon.read(cx).selected();
        if !self.running(cx) {
            self.model.turn_ended();
        }
        if selected != self.model.chat() {
            let draft = Drafts::read(cx, selected);
            self.model.follow(selected, draft.clone());
            self.composer.update(cx, |state, cx| {
                state.set_value(draft.clone(), window, cx);
                state.set_placeholder(placeholder_for(selected), window, cx);
            });
            self.synced_settings = None;
            self.open_menu = None;
            cx.notify();
        }

        // A chat's view carries the settings the menus show; a late snapshot
        // fills them once the chat is open.
        if let Some(chat) = selected
            && self.configure.is_empty()
            && self.synced_settings != Some(chat)
            && let Some(config) = daemon
                .read(cx)
                .chat()
                .and_then(|chat| chat.read(cx).view().map(|view| view.config.clone()))
        {
            self.synced_settings = Some(chat);
            self.model
                .set_settings(SessionSettings::from_config(&config));
            cx.notify();
        }
    }

    /// One trigger of the controls row: a bordered control that opens `kind`.
    fn menu_trigger(
        &self,
        kind: MenuKind,
        icon: Option<IconName>,
        label: Option<SharedString>,
        accessible: String,
        cx: &mut Context<Self>,
    ) -> KitButton {
        let palette = palette(cx);
        let open = self.open_menu == Some(kind);
        let mut button = KitButton::new(kind.id())
            .ghost()
            .h(tokens::CONTROL.control)
            .rounded(tokens::RADIUS.control)
            .text_size(px(12.))
            .font_weight(FontWeight::MEDIUM)
            .aria_expanded(open)
            .accessibility_label(accessible)
            .when(open, |button| button.bg(palette.selected))
            .when(kind.bordered(), |button| {
                button.border_1().border_color(palette.border)
            })
            .when(!kind.bordered(), |button| button.text_color(palette.muted))
            .on_click(cx.listener(move |this, _, window, cx| {
                this.toggle_menu(kind, window, cx);
            }));
        if let Some(icon) = icon {
            button = button.icon(icon);
        }
        match label {
            Some(label) => button.label(label).dropdown_caret(true).px(px(7.)),
            None => button.w(tokens::CONTROL.control).px(px(0.)),
        }
    }

    /// The text area, with the accent ring the design gives it while focused.
    fn render_input(&self, cx: &mut Context<Self>) -> AnyElement {
        let palette = palette(cx);
        div()
            .rounded(tokens::RADIUS.field)
            .border_2()
            .border_color(if self.input_focused {
                palette.accent
            } else {
                palette.panel
            })
            .child(
                Textarea::new(&self.composer)
                    .appearance(false)
                    .bordered(false)
                    .aria_label("Message Tofu")
                    .text_size(tokens::CHAT_TEXT.size)
                    .line_height(tokens::CHAT_TEXT.line_height)
                    .px(px(6.))
                    .py(px(4.)),
            )
            .into_any_element()
    }

    /// The controls under the text area.
    fn render_controls(
        &self,
        context: Option<ContextUse>,
        can_send: bool,
        cx: &mut Context<Self>,
    ) -> AnyElement {
        let palette = palette(cx);
        let settings = self.model.settings();
        let local = local_host();
        let context_name = match context {
            Some(context) => format!(
                "Context {}% used. Chat stats",
                stats::context_percent(context)
            ),
            None => "Context not reported yet. Chat stats".to_owned(),
        };
        h_flex()
            .id("chat-box-controls")
            .flex_wrap()
            .items_center()
            .gap(px(6.))
            .child(self.menu_trigger(
                MenuKind::Attach,
                Some(IconName::File),
                None,
                "Attach".to_owned(),
                cx,
            ))
            .child(self.menu_trigger(
                MenuKind::Model,
                None,
                Some(settings.model_name().to_owned().into()),
                format!(
                    "Model: {} through {}",
                    settings.model_name(),
                    settings.agent_name()
                ),
                cx,
            ))
            .child(self.menu_trigger(
                MenuKind::Effort,
                Some(IconName::ChartPie),
                Some(settings.effort_name().into()),
                format!("Effort: {}", settings.effort_name()),
                cx,
            ))
            .child(self.menu_trigger(
                MenuKind::Permissions,
                None,
                Some(settings.mode_name().into()),
                format!("Permissions: {}", settings.mode_name()),
                cx,
            ))
            .child(div().flex_1())
            .child(self.menu_trigger(
                MenuKind::Environment,
                Some(IconName::Cpu),
                Some(local.name.into()),
                format!("Environment: {}", local.name),
                cx,
            ))
            .child({
                let button = KitButton::new(MenuKind::Stats.id())
                    .ghost()
                    .h(tokens::CONTROL.control)
                    .w(tokens::CONTROL.control)
                    .rounded(tokens::RADIUS.control)
                    .accessibility_label(context_name)
                    .on_click(cx.listener(|this, _, window, cx| {
                        this.toggle_menu(MenuKind::Stats, window, cx);
                    }));
                match context {
                    Some(context) => button.icon(
                        ProgressCircle::new("chat-box-stats-ring")
                            .value(stats::context_percent(context) as f32)
                            .color(palette.ink),
                    ),
                    // No numbers yet: a plain mark instead of an empty ring.
                    None => button.icon(IconName::ChartPie),
                }
            })
            .child(
                KitButton::new("chat-box-dictate")
                    .ghost()
                    .h(px(28.))
                    .w(px(28.))
                    .icon(Icon::new(IconName::Mic).text_color(palette.off))
                    .accessibility_label("Dictate")
                    .disabled(true),
            )
            .child(
                KitButton::new("chat-box-send")
                    .primary()
                    .h(px(32.))
                    .w(px(32.))
                    .rounded(tokens::RADIUS.field)
                    .icon(IconName::ArrowUp)
                    .accessibility_label("Send")
                    .disabled(!can_send)
                    .on_click(cx.listener(|this, _, _, cx| this.send(cx))),
            )
            .into_any_element()
    }

    /// The line under the box when the last send failed.
    fn render_error(&self, error: &str, cx: &App) -> AnyElement {
        let palette = palette(cx);
        let text = format!("could not send: {error}");
        h_flex()
            .id("chat-box-error")
            .role(Role::Alert)
            .test_support()
            .aria_label(text.clone())
            .h(px(FEEDBACK_LINE))
            .gap_2()
            .px(px(6.))
            .text_size(tokens::META.size)
            .text_color(palette.accent)
            .child(text)
            .into_any_element()
    }

    /// The line under the box while a message waits to join a running turn.
    fn render_queued(&self, cx: &App) -> AnyElement {
        let palette = palette(cx);
        let text = "queued; it joins the running turn.";
        h_flex()
            .id("chat-box-queued")
            .h(px(FEEDBACK_LINE))
            .test_support()
            .gap(px(6.))
            .px(px(6.))
            .text_size(tokens::META.size)
            .text_color(palette.muted)
            .child(div().size(px(5.)).rounded_full().bg(palette.muted))
            .child(text)
            .into_any_element()
    }

    /// One row of the stats panel: a name and its number.
    fn stat_row(&self, name: &'static str, value: String, cx: &App) -> AnyElement {
        let palette = palette(cx);
        h_flex()
            .justify_between()
            .h(px(24.))
            .gap_3()
            .child(div().text_color(palette.muted).child(name))
            .child(div().child(value))
            .into_any_element()
    }

    /// The panel behind the context meter: context use, numbers and compact.
    fn stats_menu(&self, menu: Menu, cx: &mut Context<Self>) -> Menu {
        let palette = palette(cx);
        let stats = self.chat_stats(cx);
        let context = stats.and_then(|stats| stats.context);
        let percent = context.map(stats::context_percent).unwrap_or(0);
        let usage_line = match context {
            Some(context) => format!(
                "{} of {} tokens",
                stats::format_tokens(context.used),
                stats::format_tokens(context.window)
            ),
            None => "not reported yet".to_owned(),
        };
        let mut menu = menu
            .child(
                h_flex()
                    .items_baseline()
                    .justify_between()
                    .gap_3()
                    .px(px(8.))
                    .pt(px(4.))
                    .child(div().font_weight(FontWeight::MEDIUM).child("Context"))
                    .child(
                        div()
                            .text_size(px(12.))
                            .text_color(palette.muted)
                            .child(usage_line),
                    ),
            )
            .child(
                div()
                    .id("chat-box-stats-meter")
                    .role(Role::Meter)
                    .aria_label("Context used")
                    .aria_numeric_value(f64::from(percent))
                    .aria_min_numeric_value(0.)
                    .aria_max_numeric_value(100.)
                    .mx(px(8.))
                    .mt(px(6.))
                    .h(px(6.))
                    .rounded(px(3.))
                    .bg(palette.fill)
                    .child(
                        div()
                            .h(px(6.))
                            .rounded(px(3.))
                            .bg(palette.ink)
                            .w(relative(percent as f32 / 100.)),
                    ),
            )
            .child(
                div()
                    .px(px(8.))
                    .pt(px(6.))
                    .text_size(px(12.))
                    .text_color(palette.muted)
                    .child(format!(
                        "{percent}% used. Older messages are summarised when it fills up."
                    )),
            )
            .child(MenuSeparator::new());
        menu = match stats {
            Some(stats) => menu
                .child(
                    v_flex()
                        .px(px(8.))
                        .child(self.stat_row("Messages", stats.turns.to_string(), cx))
                        .child(self.stat_row(
                            "Tokens in",
                            stats::format_tokens(stats.usage.input + stats.usage.cache_read),
                            cx,
                        ))
                        .child(self.stat_row(
                            "Tokens out",
                            stats::format_tokens(stats.usage.output),
                            cx,
                        ))
                        .child(self.stat_row(
                            "Cost",
                            match stats.cost {
                                Some(cost) => stats::format_cost(cost),
                                None => "not reported".to_owned(),
                            },
                            cx,
                        )),
                )
                .child(MenuSeparator::new()),
            None => menu
                .child(
                    div()
                        .px(px(8.))
                        .py(px(4.))
                        .text_size(px(12.))
                        .text_color(palette.muted)
                        .child("No messages yet."),
                )
                .child(MenuSeparator::new()),
        };

        let (label, disabled) = match self.model.compact_state() {
            CompactState::Pending(_) => ("Compacting…", true),
            _ => ("Compact now", self.model.chat().is_none()),
        };
        let this = cx.entity();
        let mut item = MenuItem::new("chat-box-compact", label)
            .icon(Icon::new(IconName::ChevronsUpDown).xsmall())
            .highlighted(self.menu_index == 0);
        if disabled {
            item = item.disabled();
        } else {
            item = item.on_click(move |_, window, cx| {
                this.update(cx, |chat_box, cx| {
                    chat_box.activate(MenuChoice::Compact, window, cx);
                });
            });
        }
        menu = menu.child(item);
        match self.model.compact_state() {
            CompactState::Failed { error, .. } => {
                menu = menu.child(
                    div()
                        .px(px(8.))
                        .pb(px(4.))
                        .text_size(px(12.))
                        .text_color(palette.muted)
                        .child(format!("could not compact: {error}")),
                );
            }
            CompactState::Accepted => {
                menu = menu.child(
                    div()
                        .px(px(8.))
                        .pb(px(4.))
                        .text_size(px(12.))
                        .text_color(palette.muted)
                        .child("compacted."),
                );
            }
            _ => {}
        }
        menu
    }

    /// The entries of `kind`, as both the pointer and the keyboard see them.
    fn entries(&self, kind: MenuKind, _cx: &App) -> Vec<MenuEntry> {
        let settings = self.model.settings();
        match kind {
            MenuKind::Attach => ATTACH_ITEMS
                .iter()
                .enumerate()
                .map(|(index, (icon, label))| MenuEntry {
                    id: format!("chat-box-attach-{index}"),
                    label: (*label).to_owned(),
                    detail: None,
                    icon: Some(icon.clone()),
                    checked: false,
                    disabled: true,
                    choice: MenuChoice::Inert,
                })
                .collect(),
            MenuKind::Model => vec![MenuEntry {
                id: format!("chat-box-model-{}", entry_slug(settings.model_name())),
                label: settings.model_name().to_owned(),
                detail: None,
                icon: None,
                checked: true,
                disabled: false,
                choice: MenuChoice::Model(settings.model.clone()),
            }],
            MenuKind::Effort => EFFORTS
                .iter()
                .map(|choice| MenuEntry {
                    id: format!("chat-box-effort-{}", entry_slug(choice.name)),
                    label: choice.name.to_owned(),
                    detail: Some(choice.detail),
                    icon: None,
                    checked: settings.effort == Some(choice.effort),
                    disabled: false,
                    choice: MenuChoice::Effort(choice.effort),
                })
                .collect(),
            MenuKind::Permissions => MODES
                .iter()
                .map(|choice| MenuEntry {
                    id: format!("chat-box-mode-{}", entry_slug(choice.name)),
                    label: choice.name.to_owned(),
                    detail: Some(choice.detail),
                    icon: None,
                    checked: settings.mode == choice.mode,
                    disabled: false,
                    choice: MenuChoice::Mode(choice.mode),
                })
                .collect(),
            MenuKind::Environment => HOSTS
                .iter()
                .map(|host| MenuEntry {
                    id: format!("chat-box-host-{}", entry_slug(host.name)),
                    label: host.name.to_owned(),
                    detail: Some(host.detail),
                    icon: None,
                    checked: host.local,
                    disabled: !host.local,
                    choice: MenuChoice::Host(host.name),
                })
                .collect(),
            MenuKind::Stats => {
                let (label, disabled) = match self.model.compact_state() {
                    CompactState::Pending(_) => ("Compacting…", true),
                    _ => ("Compact now", self.model.chat().is_none()),
                };
                vec![MenuEntry {
                    id: "chat-box-compact".to_owned(),
                    label: label.to_owned(),
                    detail: None,
                    icon: None,
                    checked: false,
                    disabled,
                    choice: MenuChoice::Compact,
                }]
            }
        }
    }

    /// The selectable entry indices of `entries`, in order.
    fn selectable(entries: &[MenuEntry]) -> Vec<usize> {
        (0..entries.len())
            .filter(|index| !entries[*index].disabled)
            .collect()
    }

    /// Moves the keyboard cursor `step` entries on, wrapping and skipping the
    /// disabled ones.
    fn step_selection(&mut self, entries: &[MenuEntry], step: isize) {
        let selectable = Self::selectable(entries);
        if selectable.is_empty() {
            return;
        }
        let current = selectable
            .iter()
            .position(|index| *index == self.menu_index)
            .unwrap_or(0) as isize;
        let next = (current + step).rem_euclid(selectable.len() as isize) as usize;
        self.menu_index = selectable[next];
    }

    /// Runs the entry the keyboard cursor is on.
    fn activate_selected(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let Some(kind) = self.open_menu else {
            return;
        };
        let entries = self.entries(kind, cx);
        let Some(entry) = entries.get(self.menu_index) else {
            return;
        };
        if entry.disabled {
            return;
        }
        let choice = entry.choice.clone();
        self.activate(choice, window, cx);
    }

    /// Runs one menu entry.
    fn activate(&mut self, choice: MenuChoice, window: &mut Window, cx: &mut Context<Self>) {
        match choice {
            MenuChoice::Inert => {}
            MenuChoice::Model(model) => self.choose(SettingChange::Model(model), window, cx),
            MenuChoice::Effort(effort) => self.choose(SettingChange::Effort(effort), window, cx),
            MenuChoice::Mode(mode) => self.choose(SettingChange::Mode(mode), window, cx),
            MenuChoice::Host(_) => self.close_menu(window, cx),
            MenuChoice::Compact => self.compact(cx),
        }
    }

    /// Keys while a menu is open: the menu keeps the focus, wraps at the ends,
    /// skips disabled entries, and Tab gives the text area its focus back.
    fn on_box_key(&mut self, event: &KeyDownEvent, window: &mut Window, cx: &mut Context<Self>) {
        eprintln!("box key: {:?}", event.keystroke);
        let Some(kind) = self.open_menu else {
            return;
        };
        match event.keystroke.key.as_str() {
            "escape" => {
                cx.stop_propagation();
                self.close_menu(window, cx);
            }
            "up" | "down" => {
                cx.stop_propagation();
                let entries = self.entries(kind, cx);
                let step = if event.keystroke.key == "down" { 1 } else { -1 };
                self.step_selection(&entries, step);
                cx.notify();
            }
            "enter" | "space" => {
                cx.stop_propagation();
                self.activate_selected(window, cx);
            }
            "tab" => {
                cx.stop_propagation();
                self.close_menu(window, cx);
            }
            _ => {}
        }
    }

    /// One menu entry as a row.
    fn menu_item(&self, entry: &MenuEntry, index: usize, cx: &mut Context<Self>) -> MenuItem {
        let mut item = MenuItem::new(entry.id.clone(), entry.label.clone())
            .checked(entry.checked)
            .highlighted(index == self.menu_index);
        if let Some(detail) = entry.detail {
            item = item.description(detail);
        }
        if let Some(icon) = &entry.icon {
            item = item.icon(Icon::new(icon.clone()).xsmall());
        }
        if entry.disabled {
            return item.disabled();
        }
        let choice = entry.choice.clone();
        let this = cx.entity();
        item.on_click(move |_, window, cx| {
            this.update(cx, |chat_box, cx| {
                chat_box.activate(choice.clone(), window, cx);
            });
        })
    }

    /// The menu `kind`, with its entries.
    fn menu(&self, kind: MenuKind, cx: &mut Context<Self>) -> Menu {
        let mut menu = Menu::new(format!("{}-menu", kind.id())).width(px(kind.width()));
        if kind == MenuKind::Stats {
            return self.stats_menu(menu, cx);
        }
        for (index, entry) in self.entries(kind, cx).iter().enumerate() {
            menu = menu.child(self.menu_item(entry, index, cx));
        }
        menu
    }

    /// The open menu, placed above the controls row.
    ///
    /// It is a sibling of the bordered box, not a child, so it paints over the
    /// box's edge; its bottom edge clears the controls row, and the lines under
    /// them, so a tall menu never covers the trigger that opened it.
    fn render_menu(&self, kind: MenuKind, feedback: usize, cx: &mut Context<Self>) -> AnyElement {
        let mut slot = div()
            .id(format!("{}-slot", kind.id()))
            .absolute()
            .bottom(px(menu_bottom(feedback)))
            .track_focus(&self.menu_focus)
            .child(self.menu(kind, cx));
        slot = match kind.offset() {
            MenuOffset::Left(left) => slot.left(px(left)),
            MenuOffset::Right(right) => slot.right(px(right)),
        };
        slot.into_any_element()
    }
}

/// The attach menu's entries, all inert in this package.
const ATTACH_ITEMS: &[(IconName, &str)] = &[
    (IconName::File, "Upload from computer"),
    (IconName::FolderOpen, "Add from project"),
    (IconName::Frame, "Take a screenshot"),
];

/// One entry of a chat box menu, shared by the pointer and the keyboard.
struct MenuEntry {
    /// Stable element id.
    id: String,
    /// The first line.
    label: String,
    /// The quieter second line.
    detail: Option<&'static str>,
    /// A small mark before the label.
    icon: Option<IconName>,
    /// Whether it is the current value.
    checked: bool,
    /// Whether it refuses presses.
    disabled: bool,
    /// What choosing it does.
    choice: MenuChoice,
}

/// What choosing a menu entry does.
#[derive(Clone, Debug, PartialEq)]
enum MenuChoice {
    /// Nothing: the attach placeholder.
    Inert,
    /// Use this model.
    Model(ModelId),
    /// Use this reasoning effort.
    Effort(Effort),
    /// Use this permission mode.
    Mode(PermissionMode),
    /// Keep this host; only the local one is served.
    Host(&'static str),
    /// Compact the conversation.
    Compact,
}

/// An entry id's part for a name: lowercase, words joined by dashes.
fn entry_slug(name: &str) -> String {
    name.to_lowercase().replace(' ', "-")
}

/// The bottom offset of an open menu from the box's edge.
///
/// The card is padded by [`CARD_PADDING`], its rows are [`CARD_GAP`] apart,
/// the controls are [`CONTROLS_HEIGHT`] tall, and each line under them is
/// [`FEEDBACK_LINE`]: the menu sits a gap above the controls, however many
/// lines follow them.
fn menu_bottom(feedback: usize) -> f32 {
    CARD_PADDING + CONTROLS_HEIGHT + CARD_GAP + feedback as f32 * (FEEDBACK_LINE + CARD_GAP)
}

/// The command a waiting send is about.
fn pending_command(state: &SendState) -> Option<CommandId> {
    match state {
        SendState::Pending { command, .. } | SendState::Failed { command, .. } => Some(*command),
        SendState::Idle => None,
    }
}

/// The command a waiting compact is about.
fn pending_command_for_compact(state: &CompactState) -> Option<CommandId> {
    match state {
        CompactState::Pending(command) | CompactState::Failed { command, .. } => Some(*command),
        CompactState::Idle | CompactState::Accepted => None,
    }
}

/// The chat route's composer slot: the chat box under the transcript.
pub struct ChatBoxComposer {
    chat_box: Entity<ChatBox>,
}

impl ChatBoxComposer {
    /// Wraps `chat_box`, which follows the daemon's selected chat.
    pub fn new(chat_box: Entity<ChatBox>) -> Self {
        Self { chat_box }
    }

    /// The chat box it draws.
    pub fn chat_box(&self) -> &Entity<ChatBox> {
        &self.chat_box
    }
}

impl crate::view::ComposerSlot for ChatBoxComposer {
    fn render(&self, _chat: Option<ChatId>, _window: &mut Window, _cx: &mut App) -> AnyElement {
        h_flex()
            .w_full()
            .justify_center()
            .px(px(24.))
            .pb(px(16.))
            .child(self.chat_box.clone())
            .into_any_element()
    }
}

impl Render for ChatBox {
    fn render(&mut self, _window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let palette = palette(cx);
        let context = self.chat_stats(cx).and_then(|stats| stats.context);
        let can_send = self.model.can_send();
        let queued = self.model.queued();
        let error = self.model.send_error().map(str::to_owned);
        let feedback = usize::from(error.is_some()) + usize::from(queued);
        let card = div()
            .id("chat-box")
            .w_full()
            .flex()
            .flex_col()
            .gap(px(CARD_GAP))
            .p(px(CARD_PADDING))
            .rounded(tokens::RADIUS.chat)
            .border_1()
            .border_color(palette.border)
            .bg(palette.panel)
            .text_color(palette.ink)
            .font_family(FONT_BODY)
            .shadow(box_shadow(tokens::small_shadow(cx.theme().mode.is_dark())))
            .child(self.render_input(cx))
            .child(self.render_controls(context, can_send, cx))
            .when_some(error, |card, error| {
                card.child(self.render_error(&error, cx))
            })
            .when(queued, |card| card.child(self.render_queued(cx)));
        div()
            .id("chat-box-root")
            .relative()
            .w_full()
            .max_w(px(BOX_WIDTH))
            .flex()
            .flex_col()
            .on_key_down(cx.listener(Self::on_box_key))
            .child(card)
            .when_some(self.open_menu, |root, kind| {
                root.child(self.render_menu(kind, feedback, cx))
            })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use gpui_kit::component::ThemeMode;
    use gpui_kit::test::TestWindowExt as _;
    use gpui_kit::{AnyWindowHandle, TestAppContext, WindowOptions};
    use simmr_proto::{ConfigureSession, Message, Request, SendMessage, Target};

    use super::*;
    use crate::shell::{AppRoute, MainContext, MainSurface as _};
    use crate::testing::{self, RecordingRouter, TestDaemon};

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

    /// A daemon in this process, on a private socket, with a client.
    struct Fixture {
        runtime: tokio::runtime::Runtime,
        _dir: tempfile::TempDir,
        daemon: TestDaemon,
        router: Arc<RecordingRouter>,
        model: Entity<DaemonModel>,
    }

    fn fixture(cx: &mut TestAppContext, refuse_start: bool) -> Fixture {
        let runtime = testing::runtime();
        let dir = tempfile::tempdir().expect("a temp dir");
        let router = Arc::new(RecordingRouter::default());
        router.refuse_start(refuse_start);
        let daemon =
            TestDaemon::start_with(&runtime, dir.path().join("simmrd.sock"), router.clone());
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
        Fixture {
            runtime,
            _dir: dir,
            daemon,
            router,
            model,
        }
    }

    /// A view that keeps the chat box at the bottom of the window, where its
    /// menus have room to open.
    struct Harness {
        chat_box: Entity<ChatBox>,
    }

    impl Render for Harness {
        fn render(&mut self, _window: &mut Window, _cx: &mut Context<Self>) -> impl IntoElement {
            v_flex()
                .size_full()
                .justify_end()
                .p_4()
                .child(self.chat_box.clone())
        }
    }

    /// Starts the design system and opens a window on the chat box.
    fn open(
        cx: &mut TestAppContext,
        daemon: Entity<DaemonModel>,
    ) -> (AnyWindowHandle, Entity<ChatBox>) {
        cx.update(|cx| {
            gpui_kit::init(cx);
            simmr_ui::init(cx, ThemeMode::Light).expect("the design system starts");
        });
        let opening = cx.update(|cx| {
            gpui_kit::open_window(WindowOptions::default(), cx, move |window, cx| {
                let chat_box = ChatBox::new(daemon, window, cx);
                cx.new(|_| Harness { chat_box })
            })
        });
        cx.run_until_parked();
        let (window, harness) = ready(opening).expect("the test window opens");
        let chat_box = harness.read_with(cx, |harness, _| harness.chat_box.clone());
        (window, chat_box)
    }

    /// Gives the text area focus, as clicking it would.
    fn focus_input(chat_box: &Entity<ChatBox>, window: AnyWindowHandle, cx: &mut TestAppContext) {
        cx.update_window(window, |_, window, cx| {
            window.render_frame(cx);
            chat_box.update(cx, |chat_box, cx| {
                chat_box
                    .composer()
                    .read(cx)
                    .focus_handle(cx)
                    .clone()
                    .focus(window, cx);
            });
        })
        .expect("the window renders");
    }

    /// The text in the box.
    fn draft(chat_box: &Entity<ChatBox>, cx: &mut TestAppContext) -> String {
        cx.update(|cx| chat_box.read(cx).composer().read(cx).value().to_string())
    }

    #[gpui_kit::test]
    fn enter_sends_and_shift_enter_inserts_a_newline(cx: &mut TestAppContext) {
        let fixture = fixture(cx, false);
        let chat = ChatId::generate();
        fixture
            .model
            .update(cx, |daemon, cx| daemon.select_chat(chat, cx));
        let (window, chat_box) = open(cx, fixture.model.clone());
        focus_input(&chat_box, window, cx);

        cx.update_window(window, |_, window, cx| {
            window.input("first line", cx);
            window.press("shift-enter", cx);
            window.input("second line", cx);
        })
        .expect("the window renders");
        assert_eq!(draft(&chat_box, cx), "first line\nsecond line");
        assert!(
            fixture.router.requests().is_empty(),
            "shift-enter only inserts"
        );

        cx.update_window(window, |_, window, cx| window.press("enter", cx))
            .expect("the window renders");
        testing::pump(&fixture.runtime, cx);
        let requests = fixture.router.requests();
        assert_eq!(requests.len(), 1, "{requests:?}");
        let Request::SendMessage(SendMessage {
            command,
            chat: target,
            message,
        }) = &requests[0]
        else {
            panic!("expected a send, got {requests:?}");
        };
        assert_eq!(*target, chat);
        assert_eq!(message, &Message::text("first line\nsecond line"));
        let _ = command;
    }

    #[gpui_kit::test]
    fn a_menu_choice_sends_the_exact_configure_payload(cx: &mut TestAppContext) {
        let fixture = fixture(cx, false);
        let chat = ChatId::generate();
        fixture
            .model
            .update(cx, |daemon, cx| daemon.select_chat(chat, cx));
        let (window, _chat_box) = open(cx, fixture.model.clone());

        cx.update_window(window, |_, window, cx| {
            window.render_frame(cx);
            window.click("chat-box-effort", cx);
        })
        .expect("the window renders");
        cx.update_window(window, |_, window, cx| {
            window.render_frame(cx);
            window.click("chat-box-effort-high", cx);
        })
        .expect("the window renders");
        testing::pump(&fixture.runtime, cx);

        let requests = fixture.router.requests();
        assert_eq!(requests.len(), 1, "{requests:?}");
        let Request::ConfigureSession(ConfigureSession {
            command,
            target,
            model,
            effort,
            mode,
        }) = &requests[0]
        else {
            panic!("expected a configure, got {requests:?}");
        };
        assert_eq!(
            (*target, model.clone(), *effort, *mode),
            (
                Target::Chat(chat),
                None,
                Some(simmr_proto::Effort::High),
                None
            ),
            "only the changed field is set; command {command}"
        );
    }

    #[gpui_kit::test]
    fn escape_closes_the_menu_and_returns_focus_to_the_text_area(cx: &mut TestAppContext) {
        let fixture = fixture(cx, false);
        let (window, chat_box) = open(cx, fixture.model.clone());
        cx.update_window(window, |_, window, cx| {
            window.render_frame(cx);
            window.click("chat-box-model", cx);
        })
        .expect("the window renders");
        cx.update(|_cx| assert_eq!(chat_box.read(_cx).open_menu(), Some("chat-box-model")));

        cx.update_window(window, |_, window, cx| window.press("escape", cx))
            .expect("the window renders");
        cx.update_window(window, |_, window, cx| {
            assert!(chat_box.read(cx).open_menu().is_none());
            assert!(
                chat_box
                    .read(cx)
                    .composer()
                    .read(cx)
                    .focus_handle(cx)
                    .is_focused(window),
                "the text area has the focus back"
            );
        })
        .expect("the window renders");
    }

    #[gpui_kit::test]
    fn every_menu_opens(cx: &mut TestAppContext) {
        let fixture = fixture(cx, false);
        let (window, _chat_box) = open(cx, fixture.model.clone());
        for kind in MenuKind::ALL {
            cx.update_window(window, |_, window, cx| {
                window.render_frame(cx);
                window.click(kind.id(), cx);
            })
            .expect("the window renders");
            cx.update_window(window, |_, window, cx| {
                window.render_frame(cx);
                assert!(
                    window.try_find(format!("{}-menu", kind.id())).is_some(),
                    "{} did not open",
                    kind.id()
                );
            })
            .expect("the window renders");
            cx.update_window(window, |_, window, cx| window.press("escape", cx))
                .expect("the window renders");
        }
    }

    #[gpui_kit::test]
    fn starting_a_chat_from_the_new_chat_box_routes_into_it(cx: &mut TestAppContext) {
        let fixture = fixture(cx, false);
        let created = testing::created_chat();
        fixture
            .daemon
            .source
            .set_view(
                simmr_proto::Topic::Chat(created),
                simmr_proto::TopicSnapshot::Chat(testing::chat_view(created, None)),
            )
            .expect("the chat view is set");
        let (window, chat_box) = open(cx, fixture.model.clone());
        focus_input(&chat_box, window, cx);

        cx.update_window(window, |_, window, cx| {
            window.input("first words", cx);
            window.press("enter", cx);
        })
        .expect("the window renders");
        testing::settle(&fixture.runtime, cx, |cx| {
            cx.update(|cx| fixture.model.read(cx).selected() == Some(created))
        });

        let requests = fixture.router.requests();
        assert_eq!(requests.len(), 1, "{requests:?}");
        let Request::StartChat(start) = &requests[0] else {
            panic!("expected a start, got {requests:?}");
        };
        assert_eq!(start.host, simmr_proto::HostId::LOCAL);
        assert_eq!(start.config, new_chat_defaults());
        assert_eq!(start.message, Message::text("first words"));
        assert_eq!(draft(&chat_box, cx), "", "the draft cleared on accept");
    }

    #[gpui_kit::test]
    fn a_failed_send_keeps_the_draft_and_shows_the_error(cx: &mut TestAppContext) {
        let fixture = fixture(cx, true);
        let (window, chat_box) = open(cx, fixture.model.clone());
        focus_input(&chat_box, window, cx);

        cx.update_window(window, |_, window, cx| {
            window.input("keep me", cx);
            window.press("enter", cx);
        })
        .expect("the window renders");
        testing::settle(&fixture.runtime, cx, |cx| {
            cx.update(|cx| {
                matches!(
                    fixture.model.read(cx).last_command(),
                    Some(crate::bridge::CommandOutcome::Failed { .. })
                )
            })
        });
        cx.update_window(window, |_, window, cx| {
            window.render_frame(cx);
            assert!(window.try_find("chat-box-error").is_some());
        })
        .expect("the window renders");
        assert_eq!(draft(&chat_box, cx), "keep me");
    }

    #[gpui_kit::test]
    fn a_draft_survives_a_route_change(cx: &mut TestAppContext) {
        let fixture = fixture(cx, false);
        let (first, second) = (ChatId::generate(), ChatId::generate());
        fixture
            .model
            .update(cx, |daemon, cx| daemon.select_chat(first, cx));
        let (window, chat_box) = open(cx, fixture.model.clone());
        focus_input(&chat_box, window, cx);

        cx.update_window(window, |_, window, cx| window.input("draft one", cx))
            .expect("the window renders");
        fixture
            .model
            .update(cx, |daemon, cx| daemon.select_chat(second, cx));
        cx.run_until_parked();
        assert_eq!(draft(&chat_box, cx), "", "the second chat starts empty");
        cx.update_window(window, |_, window, cx| window.input("draft two", cx))
            .expect("the window renders");

        fixture
            .model
            .update(cx, |daemon, cx| daemon.select_chat(first, cx));
        cx.run_until_parked();
        assert_eq!(draft(&chat_box, cx), "draft one", "the first draft is back");
    }

    #[gpui_kit::test]
    fn a_refused_compact_is_shown_calmly(cx: &mut TestAppContext) {
        let fixture = fixture(cx, false);
        let chat = ChatId::generate();
        fixture
            .model
            .update(cx, |daemon, cx| daemon.select_chat(chat, cx));
        let (window, chat_box) = open(cx, fixture.model.clone());

        cx.update_window(window, |_, window, cx| {
            window.render_frame(cx);
            window.click("chat-box-stats", cx);
        })
        .expect("the window renders");
        cx.update_window(window, |_, window, cx| {
            window.render_frame(cx);
            window.click("chat-box-compact", cx);
        })
        .expect("the window renders");
        testing::pump(&fixture.runtime, cx);
        cx.update_window(window, |_, window, cx| {
            window.render_frame(cx);
            assert!(window.try_find("chat-box-compact").is_some());
        })
        .expect("the window renders");
        cx.update(|cx| {
            assert!(matches!(
                chat_box.read(cx).model.compact_state(),
                CompactState::Failed { .. }
            ));
        });
    }

    #[gpui_kit::test]
    fn shift_enter_alone_sends_nothing(cx: &mut TestAppContext) {
        let fixture = fixture(cx, false);
        let chat = ChatId::generate();
        fixture
            .model
            .update(cx, |daemon, cx| daemon.select_chat(chat, cx));
        let (window, chat_box) = open(cx, fixture.model.clone());
        focus_input(&chat_box, window, cx);
        cx.update_window(window, |_, window, cx| window.input("one line", cx))
            .expect("the window renders");

        // Its own update: the send must see the text as it was, not the batch's.
        cx.update_window(window, |_, window, cx| window.press("shift-enter", cx))
            .expect("the window renders");
        cx.run_until_parked();

        assert_eq!(draft(&chat_box, cx), "one line\n");
        assert!(fixture.router.requests().is_empty(), "nothing was sent");
        cx.update(|cx| {
            assert_eq!(chat_box.read(cx).model().send_state(), &SendState::Idle);
        });
    }

    #[gpui_kit::test]
    fn a_message_sent_during_a_turn_is_shown_as_queued(cx: &mut TestAppContext) {
        let fixture = fixture(cx, false);
        let chat = ChatId::generate();
        let session = testing::session();
        let mut view = testing::chat_view(chat, Some(session));
        let mut attached = view.session.expect("a session");
        attached.state = SessionState::InTurn;
        view.session = Some(attached);
        fixture
            .daemon
            .source
            .set_view(
                simmr_proto::Topic::Chat(chat),
                simmr_proto::TopicSnapshot::Chat(view),
            )
            .expect("the chat view is set");
        fixture
            .model
            .update(cx, |daemon, cx| daemon.select_chat(chat, cx));
        let (window, chat_box) = open(cx, fixture.model.clone());
        testing::settle(&fixture.runtime, cx, |cx| {
            cx.update(|cx| {
                fixture
                    .model
                    .read(cx)
                    .chat()
                    .is_some_and(|chat| chat.read(cx).is_loaded())
            })
        });
        focus_input(&chat_box, window, cx);
        cx.update_window(window, |_, window, cx| {
            window.input("joins the turn", cx);
            window.press("enter", cx);
        })
        .expect("the window renders");
        testing::pump(&fixture.runtime, cx);

        cx.update(|cx| assert!(chat_box.read(cx).model().queued()));
        cx.update_window(window, |_, window, cx| {
            window.render_frame(cx);
            assert!(window.try_find("chat-box-queued").is_some());
        })
        .expect("the window renders");
    }

    #[gpui_kit::test]
    fn the_new_chat_choices_reach_start_chat(cx: &mut TestAppContext) {
        let fixture = fixture(cx, false);
        let (window, chat_box) = open(cx, fixture.model.clone());
        for (trigger, entry) in [
            ("chat-box-effort", "chat-box-effort-medium"),
            ("chat-box-permissions", "chat-box-mode-plan-only"),
        ] {
            cx.update_window(window, |_, window, cx| {
                window.render_frame(cx);
                window.click(trigger, cx);
            })
            .expect("the window renders");
            cx.update_window(window, |_, window, cx| {
                window.render_frame(cx);
                window.click(entry, cx);
            })
            .expect("the window renders");
        }
        testing::pump(&fixture.runtime, cx);

        focus_input(&chat_box, window, cx);
        cx.update_window(window, |_, window, cx| {
            window.input("hello", cx);
            window.press("enter", cx);
        })
        .expect("the window renders");
        testing::pump(&fixture.runtime, cx);

        let requests = fixture.router.requests();
        let Request::StartChat(start) = &requests[0] else {
            panic!("expected a start, got {requests:?}");
        };
        assert_eq!(start.config.effort, Some(simmr_proto::Effort::Medium));
        assert_eq!(start.config.mode, simmr_proto::PermissionMode::PlanOnly);
    }

    #[gpui_kit::test]
    fn an_accepted_message_does_not_come_back_after_a_chat_switch(cx: &mut TestAppContext) {
        let fixture = fixture(cx, false);
        let created = testing::created_chat();
        let other = ChatId::generate();
        fixture
            .daemon
            .source
            .set_view(
                simmr_proto::Topic::Chat(created),
                simmr_proto::TopicSnapshot::Chat(testing::chat_view(created, None)),
            )
            .expect("the chat view is set");
        let (window, chat_box) = open(cx, fixture.model.clone());
        focus_input(&chat_box, window, cx);
        cx.update_window(window, |_, window, cx| {
            window.input("hello", cx);
            window.press("enter", cx);
        })
        .expect("the window renders");

        // The user moves to another chat before the daemon answers.
        fixture
            .model
            .update(cx, |daemon, cx| daemon.select_chat(other, cx));
        cx.run_until_parked();
        testing::settle(&fixture.runtime, cx, |cx| {
            cx.update(|cx| fixture.model.read(cx).selected() == Some(created))
        });

        // Back on the New chat box, the sent text is gone.
        fixture.model.update(cx, |daemon, cx| daemon.deselect(cx));
        cx.run_until_parked();
        assert_eq!(draft(&chat_box, cx), "");
    }

    #[gpui_kit::test]
    fn arrows_wrap_in_the_menu_and_skip_disabled_entries(cx: &mut TestAppContext) {
        let fixture = fixture(cx, false);
        let chat = ChatId::generate();
        fixture
            .model
            .update(cx, |daemon, cx| daemon.select_chat(chat, cx));
        let (window, chat_box) = open(cx, fixture.model.clone());
        cx.update_window(window, |_, window, cx| {
            window.render_frame(cx);
            window.click("chat-box-effort", cx);
        })
        .expect("the window renders");

        // High is the current effort: four steps down wrap past Max to Low.
        cx.update_window(window, |_, window, cx| {
            for _ in 0..4 {
                window.press("down", cx);
            }
            window.press("enter", cx);
        })
        .expect("the window renders");
        testing::pump(&fixture.runtime, cx);
        let requests = fixture.router.requests();
        assert!(
            matches!(&requests[0], Request::ConfigureSession(config) if config.effort == Some(simmr_proto::Effort::Low)),
            "{requests:?}"
        );

        // The other hosts are disabled: one step down wraps back to the local
        // one, and Enter on it closes the menu.
        cx.update_window(window, |_, window, cx| {
            window.render_frame(cx);
            window.click("chat-box-environment", cx);
        })
        .expect("the window renders");
        cx.update_window(window, |_, window, cx| {
            window.press("down", cx);
            window.press("enter", cx);
        })
        .expect("the window renders");
        cx.update(|cx| assert!(chat_box.read(cx).open_menu().is_none()));
    }

    /// A window view drawing the real chat route around the composer slot.
    struct ChatRouteHarness {
        surface: crate::view::ChatSurface,
        daemon: Entity<DaemonModel>,
        chat: ChatId,
        chat_box: Entity<ChatBox>,
    }

    impl Render for ChatRouteHarness {
        fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
            let (connection, chat, transcript) = {
                let daemon = self.daemon.read(cx);
                (
                    daemon.connection(),
                    daemon.chat().cloned(),
                    daemon.transcript().cloned(),
                )
            };
            let context = MainContext {
                route: AppRoute::Chat(self.chat),
                connection,
                chat,
                transcript,
            };
            self.surface.render(&context, window, cx)
        }
    }

    #[gpui_kit::test]
    fn the_chat_route_shows_the_box_under_the_transcript_and_sends(cx: &mut TestAppContext) {
        use gpui_kit::test::TestQueryExt as _;

        let fixture = fixture(cx, false);
        let chat = ChatId::generate();
        fixture
            .model
            .update(cx, |daemon, cx| daemon.select_chat(chat, cx));
        cx.update(|cx| {
            gpui_kit::init(cx);
            simmr_ui::init(cx, ThemeMode::Light).expect("the design system starts");
        });
        let opening = cx.update(|cx| {
            let daemon = fixture.model.clone();
            gpui_kit::open_window(WindowOptions::default(), cx, move |window, cx| {
                let chat_box = ChatBox::new(daemon.clone(), window, cx);
                let surface = crate::view::ChatSurface::new(daemon.clone(), cx)
                    .with_composer(Box::new(ChatBoxComposer::new(chat_box.clone())));
                cx.new(|_| ChatRouteHarness {
                    surface,
                    daemon,
                    chat,
                    chat_box,
                })
            })
        });
        cx.run_until_parked();
        let (window, harness) = ready(opening).expect("the test window opens");
        let chat_box = harness.read_with(cx, |harness, _| harness.chat_box.clone());

        cx.update_window(window, |_, window, cx| {
            window.render_frame(cx);
            let transcript = window.find("transcript-frame").bounds();
            let input = window.find_by_label("Message Tofu");
            assert!(input.visible());
            assert!(
                input.bounds().top() >= transcript.bottom(),
                "the box sits under the transcript: {:?} vs {transcript:?}",
                input.bounds()
            );
        })
        .expect("the window renders");

        focus_input(&chat_box, window, cx);
        cx.update_window(window, |_, window, cx| {
            window.input("hello from the chat route", cx);
            window.press("enter", cx);
        })
        .expect("the window renders");
        testing::pump(&fixture.runtime, cx);
        let requests = fixture.router.requests();
        assert!(
            matches!(
                &requests[0],
                Request::SendMessage(message)
                    if message.chat == chat
                        && message.message == Message::text("hello from the chat route")
            ),
            "{requests:?}"
        );
    }

    #[gpui_kit::test]
    fn a_ten_thousand_character_draft_stays_intact(cx: &mut TestAppContext) {
        let fixture = fixture(cx, false);
        let (window, chat_box) = open(cx, fixture.model.clone());
        focus_input(&chat_box, window, cx);
        let long: String = "the quick brown fox jumps over the lazy dog\n".repeat(238);
        assert!(long.len() > 10_000);

        cx.update_window(window, |_, window, cx| {
            window.input(&long, cx);
        })
        .expect("the window renders");
        assert_eq!(draft(&chat_box, cx), long);

        // One more keystroke re-reads and re-renders the whole draft.
        let started = std::time::Instant::now();
        cx.update_window(window, |_, window, cx| {
            window.input("x", cx);
            window.render_frame(cx);
        })
        .expect("the window renders");
        let elapsed = started.elapsed();
        assert!(draft(&chat_box, cx).ends_with('x'));
        assert!(
            elapsed < std::time::Duration::from_millis(500),
            "one keystroke on a long draft took {elapsed:?}"
        );
    }
}
