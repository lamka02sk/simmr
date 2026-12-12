//! Drafts kept per chat while the app runs.
//!
//! The draft lives in the chat box's text area, but the route can replace the
//! box at any moment, so every change is also written here. It is a GPUI
//! global: one store, shared by every chat box, keyed by the chat the text
//! belongs to (`None` is the New chat box).

use std::collections::HashMap;

use gpui_kit::{App, Global};
use simmr_proto::ChatId;

/// The drafts typed into the chat box, by chat.
#[derive(Debug, Default)]
pub struct Drafts {
    texts: HashMap<Option<ChatId>, String>,
}

impl Global for Drafts {}

impl Drafts {
    /// Makes the store available to `cx` if it is not yet.
    pub fn init(cx: &mut App) {
        if !cx.has_global::<Self>() {
            cx.set_global(Self::default());
        }
    }

    /// The draft for `chat`, empty when there is none.
    pub fn get(&self, chat: Option<ChatId>) -> &str {
        self.texts
            .get(&chat)
            .map(String::as_str)
            .unwrap_or_default()
    }

    /// Keeps `text` as `chat`'s draft; an empty text removes it.
    pub fn set(&mut self, chat: Option<ChatId>, text: impl Into<String>) {
        let text = text.into();
        if text.is_empty() {
            self.texts.remove(&chat);
        } else {
            self.texts.insert(chat, text);
        }
    }

    /// Removes `chat`'s draft when it still holds `text`, as it does when a
    /// sent message was accepted; returns whether it did.
    pub fn clear_if(&mut self, chat: Option<ChatId>, text: &str) -> bool {
        if self.get(chat) != text {
            return false;
        }
        self.set(chat, "");
        true
    }

    /// Reads one chat's draft from the global store.
    pub fn read(cx: &App, chat: Option<ChatId>) -> String {
        cx.global::<Self>().get(chat).to_owned()
    }

    /// Removes one chat's draft from the global store when it still holds
    /// `text`; returns whether it did.
    pub fn clear_stored_if(cx: &mut App, chat: Option<ChatId>, text: &str) -> bool {
        cx.global_mut::<Self>().clear_if(chat, text)
    }

    /// Writes one chat's draft to the global store.
    pub fn write(cx: &mut App, chat: Option<ChatId>, text: impl Into<String>) {
        cx.global_mut::<Self>().set(chat, text);
    }
}

#[cfg(test)]
mod tests {
    use uuid::Uuid;

    use super::*;

    fn chat(n: u128) -> Option<ChatId> {
        Some(ChatId::from_uuid(Uuid::from_u128(n)))
    }

    #[test]
    fn each_chat_keeps_its_own_draft() {
        let mut drafts = Drafts::default();
        drafts.set(chat(1), "first");
        drafts.set(chat(2), "second");
        drafts.set(None, "new chat");
        assert_eq!(drafts.get(chat(1)), "first");
        assert_eq!(drafts.get(chat(2)), "second");
        assert_eq!(drafts.get(None), "new chat");

        drafts.set(chat(1), "first, edited");
        assert_eq!(drafts.get(chat(1)), "first, edited");
        assert_eq!(drafts.get(chat(2)), "second", "the other chat is untouched");
    }

    #[test]
    fn clearing_a_draft_forgets_it() {
        let mut drafts = Drafts::default();
        drafts.set(chat(1), "typed");
        drafts.set(chat(1), "");
        assert_eq!(drafts.get(chat(1)), "");
        assert!(drafts.texts.is_empty());
    }
}
