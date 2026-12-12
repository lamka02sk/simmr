//! Seeds a demo database for headless runs of the app.
//!
//! ```sh
//! cargo run -p simmr-desktop --example seed_demo -- /tmp/demo/data
//! ```
//!
//! It writes two chats, one with a session and a short transcript, into
//! `<dir>/simmr.db`. Point `simmrd` at the same directory with `--data-dir`.

use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

use simmr_proto::{
    AgentKind, ChatId, EventId, HostId, ItemIdx, Message, ModelId, PermissionMode, SessionConfig,
    SessionId, SessionRef, Timestamp, TurnIdx,
};
use simmr_store::payload::{
    ChatCreated, ItemCompleted, ItemContent, SessionAttached, SessionOwner, SessionStarted,
};
use simmr_store::{Actor, AggSeq, Aggregate, Commit, DeviceRef, Event, NewEvent, Store};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let dir = std::env::args()
        .nth(1)
        .ok_or("usage: seed_demo <data dir>")?;
    std::fs::create_dir_all(&dir)?;
    let mut store = Store::open(&Path::new(&dir).join("simmr.db"))?;

    let at = Timestamp::new(now_ms());
    let config = SessionConfig {
        agent: AgentKind::ClaudeCode,
        model: ModelId("model-one".to_owned()),
        effort: None,
        mode: PermissionMode::AskFirst,
    };
    let chat = ChatId::generate();
    let session_id = SessionId::generate();
    let session = SessionRef::new(HostId::LOCAL, session_id);
    let events = vec![
        event(
            at,
            Aggregate::Chat(chat),
            1,
            ChatCreated {
                title: "Why is CI slower on Mondays".to_owned(),
                host: HostId::LOCAL,
                config: config.clone(),
            },
        ),
        event(at, Aggregate::Chat(chat), 2, SessionAttached { session }),
        event(
            at,
            Aggregate::Session(session_id),
            1,
            SessionStarted {
                owner: SessionOwner::Chat(chat),
                config,
                native_id: None,
            },
        ),
        event(
            at,
            Aggregate::Session(session_id),
            2,
            ItemCompleted {
                idx: ItemIdx::new(0),
                turn: TurnIdx::new(0),
                at,
                content: ItemContent::User {
                    message: Message::text("Why is CI so much slower on Mondays?"),
                    whisper: false,
                },
            },
        ),
        event(
            at,
            Aggregate::Session(session_id),
            3,
            ItemCompleted {
                idx: ItemIdx::new(1),
                turn: TurnIdx::new(0),
                at,
                content: ItemContent::Assistant {
                    text: "the build cache. it expires after 7 days and nothing warms it over \
                       the weekend, so the first run on Monday rebuilds everything.\n\nMondays."
                        .to_owned(),
                },
            },
        ),
        event(
            at,
            Aggregate::Chat(ChatId::generate()),
            1,
            ChatCreated {
                title: "Compare queue drivers".to_owned(),
                host: HostId::LOCAL,
                config: SessionConfig {
                    agent: AgentKind::ClaudeCode,
                    model: ModelId("model-one".to_owned()),
                    effort: None,
                    mode: PermissionMode::AskFirst,
                },
            },
        ),
    ];
    store.append(&Commit {
        events,
        applied: None,
    })?;
    println!("chat {chat}, session {session_id}");
    Ok(())
}

/// One journal event for `aggregate` at version `seq`.
fn event(at: Timestamp, aggregate: Aggregate, seq: u32, payload: impl Into<Event>) -> NewEvent {
    NewEvent {
        event_id: EventId::generate(),
        at,
        aggregate,
        agg_seq: AggSeq::new(seq),
        actor: Actor::User {
            device: DeviceRef::Desktop,
        },
        cause: None,
        event: payload.into(),
    }
}

/// Milliseconds since the Unix epoch.
fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |since| {
            i64::try_from(since.as_millis()).unwrap_or(i64::MAX)
        })
}
