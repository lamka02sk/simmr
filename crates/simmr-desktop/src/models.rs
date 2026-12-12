//! The state each daemon topic keeps in the window.
//!
//! Every topic arrives as one snapshot and then deltas. A snapshot replaces
//! everything a model held; a delta changes it. The bridge in [`crate::bridge`]
//! feeds these models from the daemon and the shell renders them.

use gpui_kit::SharedString;
use simmr_client::SubscriptionEvent;
use simmr_proto::{
    ChatDelta, ChatId, ChatRow, ChatView, EndReason, ItemBody, ItemIdx, SessionRef, SidebarDelta,
    SidebarView, TopicDelta, TopicSnapshot, TranscriptDelta, TranscriptItem, TranscriptView,
};

/// How many of the newest transcript items a chat keeps.
///
/// Appending past it drops the oldest and marks the transcript as having more
/// before. The real chat view reads older pages with a request.
pub const TRANSCRIPT_TAIL: u32 = 200;

/// A topic view kept by the window: it replaces its state from a snapshot and
/// applies every delta to it.
///
/// A model is plain state, not a GPUI entity, so it is tested without a window.
/// The bridge wraps it in an entity and notifies once per received batch.
pub trait TopicModel: 'static {
    /// Applies one event. Snapshots reset the model; a delta for another topic
    /// is ignored, because each model only hears its own.
    fn apply(&mut self, event: SubscriptionEvent);
}

/// The recent chats of the sidebar.
#[derive(Debug, Default)]
pub struct SidebarModel {
    chats: Vec<ChatRow>,
    loaded: bool,
    ended: Option<EndReason>,
}

impl SidebarModel {
    /// The chats, most recently active first.
    pub fn chats(&self) -> &[ChatRow] {
        &self.chats
    }

    /// Whether the first snapshot has arrived.
    pub fn is_loaded(&self) -> bool {
        self.loaded
    }

    /// Why the subscription ended, if it did.
    pub fn ended(&self) -> Option<EndReason> {
        self.ended
    }

    fn snapshot(&mut self, view: SidebarView) {
        self.loaded = true;
        self.ended = None;
        self.chats = view.chats;
        self.chats
            .sort_by_key(|chat| std::cmp::Reverse(chat.last_activity));
    }

    fn delta(&mut self, delta: SidebarDelta) {
        match delta {
            SidebarDelta::ChatUpserted(row) => {
                match self.chats.iter_mut().find(|chat| chat.id == row.id) {
                    Some(existing) => *existing = row,
                    None => self.chats.push(row),
                }
                self.chats
                    .sort_by_key(|chat| std::cmp::Reverse(chat.last_activity));
            }
            SidebarDelta::ChatRemoved(id) => self.chats.retain(|chat| chat.id != id),
        }
    }
}

impl TopicModel for SidebarModel {
    fn apply(&mut self, event: SubscriptionEvent) {
        match event {
            SubscriptionEvent::Snapshot {
                body: TopicSnapshot::Sidebar(view),
                ..
            } => self.snapshot(view),
            SubscriptionEvent::Delta {
                body: TopicDelta::Sidebar(delta),
                ..
            } => self.delta(delta),
            SubscriptionEvent::Ended { reason } => self.ended = Some(reason),
            _ => {}
        }
    }
}

/// The selected chat: its title, session, settings and open needs-you items.
#[derive(Debug, Default)]
pub struct ChatModel {
    chat: Option<ChatId>,
    view: Option<ChatView>,
    ended: Option<EndReason>,
}

impl ChatModel {
    /// A model for the chat `chat`, empty until its snapshot arrives.
    pub fn new(chat: ChatId) -> Self {
        Self {
            chat: Some(chat),
            ..Self::default()
        }
    }

    /// The chat this model follows.
    pub fn chat(&self) -> Option<ChatId> {
        self.chat
    }

    /// The view as last received, if any.
    pub fn view(&self) -> Option<&ChatView> {
        self.view.as_ref()
    }

    /// Whether the first snapshot has arrived.
    pub fn is_loaded(&self) -> bool {
        self.view.is_some()
    }

    /// The chat's title once known.
    pub fn title(&self) -> Option<&str> {
        self.view.as_ref().map(|view| view.header.title.as_str())
    }

    /// The session behind the chat, once one started.
    pub fn session(&self) -> Option<SessionRef> {
        self.view
            .as_ref()
            .and_then(|view| view.session)
            .map(|session| session.session)
    }

    /// Why the subscription ended, if it did.
    pub fn ended(&self) -> Option<EndReason> {
        self.ended
    }

    fn delta(&mut self, delta: ChatDelta) {
        let Some(view) = self.view.as_mut() else {
            return;
        };
        match delta {
            ChatDelta::HeaderChanged(header) => view.header = header,
            ChatDelta::SessionChanged(session) => view.session = session,
            ChatDelta::ConfigChanged(config) => view.config = config,
            ChatDelta::StatsChanged(stats) => view.stats = stats,
            ChatDelta::NeedsYouOpened(item) => {
                // The daemon may repeat an item; upsert by its id, not by index.
                match view.needs_you.iter_mut().find(|open| open.id == item.id) {
                    Some(existing) => *existing = item,
                    None => view.needs_you.push(item),
                }
                view.needs_you.sort_by_key(|open| open.raised_at);
            }
            ChatDelta::NeedsYouClosed(item) => {
                view.needs_you.retain(|open| open.id != item.id);
            }
        }
    }
}

impl TopicModel for ChatModel {
    fn apply(&mut self, event: SubscriptionEvent) {
        match event {
            SubscriptionEvent::Snapshot {
                body: TopicSnapshot::Chat(view),
                ..
            } => {
                self.chat = Some(view.header.id);
                self.ended = None;
                self.view = Some(view);
            }
            SubscriptionEvent::Delta {
                body: TopicDelta::Chat(delta),
                ..
            } => self.delta(delta),
            SubscriptionEvent::Ended { reason } => self.ended = Some(reason),
            _ => {}
        }
    }
}

/// One item of the transcript and the plain text the placeholder shows.
///
/// The text is derived once per change, not once per frame: the view clones the
/// [`SharedString`], which only bumps its refcount, however long the text is.
#[derive(Clone, Debug, PartialEq)]
pub struct TranscriptRow {
    /// The item as the daemon sent it.
    pub item: TranscriptItem,
    /// Its display text.
    pub text: SharedString,
}

impl TranscriptRow {
    /// A row for `item`, with its text derived.
    fn new(item: TranscriptItem) -> Self {
        let text = item_text(&item).into();
        Self { item, text }
    }

    /// The short name of the item's kind.
    pub fn kind(&self) -> &'static str {
        match &self.item.body {
            ItemBody::User { .. } => "you",
            ItemBody::Assistant { .. } => "tofu",
            ItemBody::Thinking { .. } => "thinking",
            ItemBody::ToolCall(_) => "tool",
            ItemBody::NeedsYou(_) => "needs you",
            ItemBody::Marker(_) => "marker",
            ItemBody::Error { .. } => "error",
        }
    }

    /// Derives the text again after its item changed.
    fn refresh(&mut self) {
        self.text = item_text(&self.item).into();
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

/// The items of the selected session, oldest first.
#[derive(Debug, Default)]
pub struct TranscriptModel {
    session: Option<SessionRef>,
    rows: Vec<TranscriptRow>,
    more_before: bool,
    ended: Option<EndReason>,
}

impl TranscriptModel {
    /// The rows held, ordered by their stable index.
    pub fn rows(&self) -> &[TranscriptRow] {
        &self.rows
    }

    /// The session the items belong to.
    pub fn session(&self) -> Option<SessionRef> {
        self.session
    }

    /// Whether the first snapshot has arrived.
    pub fn is_loaded(&self) -> bool {
        self.session.is_some()
    }

    /// Whether the daemon holds older items than the ones held here.
    pub fn has_more_before(&self) -> bool {
        self.more_before
    }

    /// Why the subscription ended, if it did.
    pub fn ended(&self) -> Option<EndReason> {
        self.ended
    }

    fn snapshot(&mut self, view: TranscriptView) {
        self.session = Some(view.session);
        self.ended = None;
        self.rows = view.items.into_iter().map(TranscriptRow::new).collect();
        self.more_before = view.more_before;
    }

    fn delta(&mut self, delta: TranscriptDelta) {
        match delta {
            TranscriptDelta::ItemAppended(item) => {
                // An item older than the tail is not shown: it would arrive
                // without the items before it, the same policy as updates.
                if self.rows.first().is_some_and(|row| item.idx < row.item.idx) {
                    return;
                }
                match self
                    .rows
                    .binary_search_by_key(&item.idx, |row| row.item.idx)
                {
                    Ok(ix) => self.rows[ix] = TranscriptRow::new(item),
                    Err(ix) => self.rows.insert(ix, TranscriptRow::new(item)),
                }
                self.trim();
            }
            TranscriptDelta::ItemUpdated(item) => {
                if let Ok(ix) = self
                    .rows
                    .binary_search_by_key(&item.idx, |row| row.item.idx)
                {
                    self.rows[ix] = TranscriptRow::new(item);
                }
            }
            TranscriptDelta::TextDelta { item, text } => self.append_text(item, &text),
            TranscriptDelta::ThinkingDelta { item, text, .. } => {
                if let Some(text) = text {
                    self.append_text(item, &text);
                }
            }
        }
    }

    /// Drops the oldest rows past [`TRANSCRIPT_TAIL`].
    fn trim(&mut self) {
        let excess = self.rows.len().saturating_sub(TRANSCRIPT_TAIL as usize);
        if excess > 0 {
            self.rows.drain(..excess);
            self.more_before = true;
        }
    }

    /// Appends streamed text to the item at `idx`, if that item is held.
    fn append_text(&mut self, idx: ItemIdx, text: &str) {
        let Ok(ix) = self.rows.binary_search_by_key(&idx, |row| row.item.idx) else {
            return;
        };
        let row = &mut self.rows[ix];
        match &mut row.item.body {
            ItemBody::Assistant { text: body } => body.push_str(text),
            ItemBody::Thinking { text: body } => {
                body.get_or_insert_with(String::new).push_str(text);
            }
            _ => return,
        }
        row.refresh();
    }
}

impl TopicModel for TranscriptModel {
    fn apply(&mut self, event: SubscriptionEvent) {
        match event {
            SubscriptionEvent::Snapshot {
                body: TopicSnapshot::Transcript(view),
                ..
            } => self.snapshot(view),
            SubscriptionEvent::Delta {
                body: TopicDelta::Transcript(delta),
                ..
            } => self.delta(delta),
            SubscriptionEvent::Ended { reason } => self.ended = Some(reason),
            _ => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use simmr_proto::{
        ChatHeader, ItemState, JournalPos, Marker, SidebarView, Timestamp, TopicDelta,
        TopicSnapshot, TranscriptView, TurnIdx,
    };

    use crate::testing::{chat_view, session};

    use super::*;

    fn snapshot(body: TopicSnapshot) -> SubscriptionEvent {
        SubscriptionEvent::Snapshot {
            seq: 0,
            as_of: JournalPos::new(0),
            body,
        }
    }

    fn delta(seq: u64, body: TopicDelta) -> SubscriptionEvent {
        SubscriptionEvent::Delta {
            seq,
            as_of: JournalPos::new(i64::try_from(seq).unwrap()),
            body,
        }
    }

    fn row(title: &str, at: i64) -> ChatRow {
        crate::testing::chat_row(ChatId::generate(), title, at)
    }

    fn item(idx: u32, body: ItemBody) -> TranscriptItem {
        TranscriptItem {
            idx: ItemIdx::new(idx),
            turn: TurnIdx::new(0),
            at: Timestamp::new(0),
            state: ItemState::Complete,
            body,
        }
    }

    #[test]
    fn a_sidebar_snapshot_then_deltas_keep_the_list_ordered() {
        let mut model = SidebarModel::default();
        let (a, b, c) = (row("a", 2), row("b", 1), row("c", 3));
        model.apply(snapshot(TopicSnapshot::Sidebar(SidebarView {
            chats: vec![b.clone(), a.clone()],
        })));
        assert!(model.is_loaded());
        assert_eq!(model.chats(), [a.clone(), b.clone()], "newest first");

        model.apply(delta(
            1,
            TopicDelta::Sidebar(SidebarDelta::ChatUpserted(c.clone())),
        ));
        assert_eq!(model.chats(), [c.clone(), a.clone(), b.clone()]);
        model.apply(delta(
            2,
            TopicDelta::Sidebar(SidebarDelta::ChatUpserted(row("a", 9))),
        ));
        assert_eq!(model.chats()[0].title, "a", "an upsert reorders");
        model.apply(delta(
            3,
            TopicDelta::Sidebar(SidebarDelta::ChatRemoved(c.id)),
        ));
        assert!(model.chats().iter().all(|chat| chat.id != c.id));

        model.apply(SubscriptionEvent::Ended {
            reason: EndReason::NotFound,
        });
        assert_eq!(model.ended(), Some(EndReason::NotFound));

        // A fresh snapshot replaces the list instead of extending it, and
        // clears the ended state.
        model.apply(snapshot(TopicSnapshot::Sidebar(SidebarView {
            chats: vec![b.clone()],
        })));
        assert_eq!(model.chats(), [b]);
        assert_eq!(model.ended(), None);
    }

    #[test]
    fn a_chat_snapshot_then_deltas_update_the_view() {
        let chat = ChatId::generate();
        let session_ref = session();
        let mut model = ChatModel::new(chat);
        model.apply(snapshot(TopicSnapshot::Chat(chat_view(
            chat,
            Some(session_ref),
        ))));
        assert!(model.is_loaded());
        assert_eq!(model.session(), Some(session_ref));

        model.apply(delta(
            1,
            TopicDelta::Chat(ChatDelta::HeaderChanged(ChatHeader {
                id: chat,
                title: "renamed".to_owned(),
                created_at: Timestamp::new(1),
            })),
        ));
        assert_eq!(model.title(), Some("renamed"));

        model.apply(delta(2, TopicDelta::Chat(ChatDelta::SessionChanged(None))));
        assert_eq!(model.session(), None);

        let needs_you = |raised_at: i64| simmr_proto::NeedsYou {
            id: simmr_proto::NeedsYouRef::new(
                simmr_proto::HostId::LOCAL,
                simmr_proto::NeedsYouId::generate(),
            ),
            owner: simmr_proto::NeedsYouOwner::Chat(chat),
            asker: "Tofu".to_owned(),
            raised_at: Timestamp::new(raised_at),
            kind: simmr_proto::NeedsYouKind::Plan {
                plan: "the plan".to_owned(),
            },
            state: simmr_proto::NeedsYouState::Open,
        };
        let (later, earlier) = (needs_you(2), needs_you(1));
        model.apply(delta(
            3,
            TopicDelta::Chat(ChatDelta::NeedsYouOpened(later.clone())),
        ));
        model.apply(delta(
            4,
            TopicDelta::Chat(ChatDelta::NeedsYouOpened(earlier.clone())),
        ));
        let view = model.view().unwrap();
        assert_eq!(
            view.needs_you,
            [earlier.clone(), later.clone()],
            "oldest first"
        );
        model.apply(delta(
            5,
            TopicDelta::Chat(ChatDelta::NeedsYouClosed(earlier)),
        ));
        assert_eq!(
            model.view().unwrap().needs_you.as_slice(),
            std::slice::from_ref(&later)
        );

        // The same item opened again is upserted by id, not appended twice.
        let mut repeated = later;
        repeated.asker = "implementer".to_owned();
        model.apply(delta(
            6,
            TopicDelta::Chat(ChatDelta::NeedsYouOpened(repeated)),
        ));
        assert_eq!(model.view().unwrap().needs_you.len(), 1);
        assert_eq!(model.view().unwrap().needs_you[0].asker, "implementer");

        // A fresh snapshot replaces everything, including the open items.
        model.apply(snapshot(TopicSnapshot::Chat(chat_view(chat, None))));
        assert_eq!(model.view().unwrap().needs_you, []);
    }

    #[test]
    fn a_transcript_snapshot_then_deltas_keep_indices_stable() {
        let session_ref = session();
        let view = |items: Vec<TranscriptItem>| {
            snapshot(TopicSnapshot::Transcript(TranscriptView {
                session: session_ref,
                items,
                more_before: true,
            }))
        };
        let mut model = TranscriptModel::default();
        model.apply(view(vec![
            item(
                2,
                ItemBody::Thinking {
                    text: Some("hmm".to_owned()),
                },
            ),
            item(
                3,
                ItemBody::Assistant {
                    text: "one".to_owned(),
                },
            ),
        ]));
        assert!(model.is_loaded());
        assert!(model.has_more_before());
        assert_eq!(model.rows().len(), 2, "a tail snapshot keeps its indices");

        model.apply(delta(
            1,
            TopicDelta::Transcript(TranscriptDelta::ItemAppended(item(
                4,
                ItemBody::Marker(Marker::Interrupted),
            ))),
        ));
        assert_eq!(
            model
                .rows()
                .iter()
                .map(|row| row.item.idx.get())
                .collect::<Vec<_>>(),
            [2, 3, 4]
        );

        model.apply(delta(
            2,
            TopicDelta::Transcript(TranscriptDelta::TextDelta {
                item: ItemIdx::new(3),
                text: " two".to_owned(),
            }),
        ));
        assert_eq!(model.rows()[1].text.as_ref(), "one two");

        model.apply(delta(
            3,
            TopicDelta::Transcript(TranscriptDelta::ThinkingDelta {
                item: ItemIdx::new(2),
                text: Some(" more".to_owned()),
                estimated_tokens: Some(3),
            }),
        ));
        assert_eq!(model.rows()[0].text.as_ref(), "hmm more");

        model.apply(delta(
            4,
            TopicDelta::Transcript(TranscriptDelta::ItemUpdated(item(
                3,
                ItemBody::Assistant {
                    text: "replaced".to_owned(),
                },
            ))),
        ));
        assert_eq!(model.rows()[1].text.as_ref(), "replaced");

        // Items outside the subscribed tail are ignored, not inserted.
        model.apply(delta(
            5,
            TopicDelta::Transcript(TranscriptDelta::TextDelta {
                item: ItemIdx::new(1),
                text: "lost".to_owned(),
            }),
        ));
        model.apply(delta(
            6,
            TopicDelta::Transcript(TranscriptDelta::ItemUpdated(item(
                1,
                ItemBody::Assistant {
                    text: "lost".to_owned(),
                },
            ))),
        ));
        model.apply(delta(
            7,
            TopicDelta::Transcript(TranscriptDelta::ItemAppended(item(
                1,
                ItemBody::Assistant {
                    text: "older".to_owned(),
                },
            ))),
        ));
        assert_eq!(model.rows().len(), 3);
        assert_eq!(
            model.rows()[0].item.idx.get(),
            2,
            "an item before the tail is ignored"
        );

        // A fresh snapshot resets the list.
        model.apply(view(vec![item(
            9,
            ItemBody::Error {
                message: "boom".to_owned(),
            },
        )]));
        assert_eq!(model.rows().len(), 1);
        assert_eq!(model.rows()[0].item.idx.get(), 9);
    }

    #[test]
    fn a_transcript_drops_the_oldest_items_past_the_tail() {
        let session_ref = session();
        let items = (0..TRANSCRIPT_TAIL)
            .map(|idx| {
                item(
                    idx,
                    ItemBody::Assistant {
                        text: format!("row {idx}"),
                    },
                )
            })
            .collect();
        let mut model = TranscriptModel::default();
        model.apply(snapshot(TopicSnapshot::Transcript(TranscriptView {
            session: session_ref,
            items,
            more_before: false,
        })));
        assert_eq!(model.rows().len(), TRANSCRIPT_TAIL as usize);
        assert!(!model.has_more_before());

        model.apply(delta(
            1,
            TopicDelta::Transcript(TranscriptDelta::ItemAppended(item(
                TRANSCRIPT_TAIL,
                ItemBody::Assistant {
                    text: "new".to_owned(),
                },
            ))),
        ));
        assert_eq!(model.rows().len(), TRANSCRIPT_TAIL as usize);
        assert_eq!(
            model.rows()[0].item.idx.get(),
            1,
            "the oldest row was dropped"
        );
        assert!(model.has_more_before());
    }

    #[test]
    fn a_delta_for_another_topic_is_ignored() {
        let mut sidebar = SidebarModel::default();
        sidebar.apply(delta(1, TopicDelta::Chat(ChatDelta::SessionChanged(None))));
        assert!(sidebar.chats().is_empty());
    }
}
