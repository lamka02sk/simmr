//! Rebuild equivalence: projections built event by event on the live path must equal
//! projections rebuilt from the journal alone.
//!
//! The harness appends a sequence of commits through [`Store::append`], dumps every
//! projection table, rebuilds all projections from the journal, dumps again and compares
//! the two dumps table by table. It runs on the hand-written sequence in
//! [`sample`](crate::sample); a generated sequence can use the same harness.

use std::collections::HashMap;

use proptest::prelude::*;
use simmr_proto::*;
use uuid::Uuid;

use crate::actor::{Actor, DeviceRef};
use crate::aggregate::{AggSeq, Aggregate};
use crate::envelope::{Commit, NewEvent};
use crate::event::Event;
use crate::payload::*;
use crate::projection::ProjectionDump;
use crate::sample;
use crate::store::Store;

/// Appends `commits` on the live path, then rebuilds. Returns the dump after the live
/// appends and the dump after the rebuild.
fn live_then_rebuilt(commits: &[Commit]) -> (ProjectionDump, ProjectionDump) {
    let dir = tempfile::tempdir().unwrap();
    let mut store = Store::open(&dir.path().join("simmr.db")).unwrap();
    for commit in commits {
        store.append(commit).unwrap();
    }
    let live = store.dump_projections().unwrap();
    store.rebuild_projections().unwrap();
    let rebuilt = store.dump_projections().unwrap();
    (live, rebuilt)
}

/// Asserts two dumps are equal, naming the first table that differs.
fn assert_same_tables(live: &ProjectionDump, rebuilt: &ProjectionDump) {
    assert_eq!(
        live.tables.keys().collect::<Vec<_>>(),
        rebuilt.tables.keys().collect::<Vec<_>>()
    );
    for (table, rows) in &live.tables {
        assert_eq!(
            rows, &rebuilt.tables[table],
            "table {table} differs between the live path and a rebuild"
        );
    }
}

/// Splits the sample into commits the way the engine would make them: one event per
/// commit, then a few events together, so both shapes go through the projectors.
fn sample_commits() -> Vec<Commit> {
    let events = sample::chat_sequence();
    let (single, grouped) = events.split_at(events.len() / 2);
    single
        .iter()
        .map(|event| vec![event.clone()])
        .chain(grouped.chunks(3).map(<[NewEvent]>::to_vec))
        .map(|events| Commit {
            events,
            applied: None,
        })
        .collect()
}

#[test]
fn rebuilding_from_the_journal_reproduces_the_live_projections() {
    let (live, rebuilt) = live_then_rebuilt(&sample_commits());
    assert!(
        live.tables.values().any(|rows| !rows.is_empty()),
        "the sample writes rows"
    );
    assert_same_tables(&live, &rebuilt);
}

#[test]
fn the_harness_compares_empty_projections() {
    let (live, rebuilt) = live_then_rebuilt(&[]);
    assert_same_tables(&live, &rebuilt);
    assert!(live.tables.values().all(Vec::is_empty));
}

#[test]
fn the_sample_commits_keep_every_event_in_order() {
    let flat: Vec<_> = sample_commits()
        .into_iter()
        .flat_map(|commit| commit.events)
        .collect();
    assert_eq!(flat, sample::chat_sequence());
}

/// Replaying the same events, as a retried commit does, appends nothing and changes
/// nothing in the projections.
#[test]
fn replaying_the_same_events_changes_nothing() {
    let (_dir, mut store) = seeded_store();
    let before = store.dump_projections().unwrap();
    let last = store.reader().unwrap().last_pos().unwrap();
    for event in sample::chat_sequence() {
        store
            .append(&Commit {
                events: vec![event],
                applied: None,
            })
            .unwrap();
    }
    assert_eq!(store.reader().unwrap().last_pos().unwrap(), last);
    assert_eq!(store.dump_projections().unwrap(), before);
}

fn seeded_store() -> (tempfile::TempDir, Store) {
    let dir = tempfile::tempdir().unwrap();
    let mut store = Store::open(&dir.path().join("simmr.db")).unwrap();
    for chunk in sample::chat_sequence().chunks(3) {
        store
            .append(&Commit {
                events: chunk.to_vec(),
                applied: None,
            })
            .unwrap();
    }
    (dir, store)
}

fn config() -> SessionConfig {
    SessionConfig {
        agent: AgentKind::ClaudeCode,
        model: ModelId("m".to_owned()),
        effort: Some(Effort::Medium),
        mode: PermissionMode::AskFirst,
    }
}

/// Builds a valid event sequence from arbitrary bytes, one event per byte, only choosing
/// an event whose preconditions are already met (a session before its turns, an item
/// before its answer, and so on).
struct Script {
    events: Vec<NewEvent>,
    seqs: HashMap<Aggregate, u32>,
    chat: ChatId,
    session: SessionId,
    chat_created: bool,
    started: bool,
    turn_open: bool,
    turn: u32,
    next_item: u32,
    content_items: Vec<u32>,
    open_items: Vec<NeedsYouId>,
    next_item_id: u128,
}

impl Script {
    fn new() -> Self {
        Self {
            events: Vec::new(),
            seqs: HashMap::new(),
            chat: ChatId::from_uuid(Uuid::from_u128(0x100)),
            session: SessionId::from_uuid(Uuid::from_u128(0x200)),
            chat_created: false,
            started: false,
            turn_open: false,
            turn: 0,
            next_item: 0,
            content_items: Vec::new(),
            open_items: Vec::new(),
            next_item_id: 0x300,
        }
    }

    fn push(&mut self, aggregate: Aggregate, actor: Actor, event: impl Into<Event>) {
        let seq = self.seqs.entry(aggregate).or_insert(0);
        *seq += 1;
        let n = u128::try_from(self.events.len()).unwrap() + 1;
        self.events.push(NewEvent {
            event_id: EventId::from_uuid(Uuid::from_u128(0x4000 + n)),
            at: Timestamp::new(1_765_000_000_000 + i64::try_from(n).unwrap() * 100),
            aggregate,
            agg_seq: AggSeq::new(*seq),
            actor,
            cause: None,
            event: event.into(),
        });
    }

    fn step(&mut self, byte: u8) {
        let desktop = Actor::User {
            device: DeviceRef::Desktop,
        };
        let engine = Actor::Engine;
        match byte % 18 {
            0 => self.push(
                Aggregate::Settings,
                desktop,
                SettingsChanged {
                    setting: Setting::NewChatDefaults(config()),
                },
            ),
            1 if !self.chat_created => {
                self.chat_created = true;
                self.push(
                    Aggregate::Chat(self.chat),
                    desktop,
                    ChatCreated {
                        title: "chat".to_owned(),
                        host: HostId::LOCAL,
                        config: config(),
                    },
                );
            }
            2 if self.chat_created => self.push(
                Aggregate::Chat(self.chat),
                desktop,
                ChatRenamed {
                    title: "renamed".to_owned(),
                },
            ),
            3 if self.chat_created => self.push(
                Aggregate::Chat(self.chat),
                desktop,
                MessageSent {
                    message: Message::text("hello"),
                },
            ),
            4 if self.chat_created => self.push(
                Aggregate::Chat(self.chat),
                desktop,
                ChatConfigSet { config: config() },
            ),
            5 if self.chat_created && !self.started => {
                self.started = true;
                self.push(
                    Aggregate::Session(self.session),
                    engine,
                    SessionStarted {
                        owner: SessionOwner::Chat(self.chat),
                        config: config(),
                        native_id: None,
                    },
                );
            }
            6 if self.started => self.push(
                Aggregate::Session(self.session),
                engine,
                SessionConfigChanged { config: config() },
            ),
            7 if self.started && !self.turn_open => {
                self.turn_open = true;
                self.push(
                    Aggregate::Session(self.session),
                    engine,
                    TurnStarted {
                        turn: TurnIdx::new(self.turn),
                    },
                );
            }
            8 if self.turn_open => {
                let idx = self.next_item;
                self.next_item += 1;
                self.content_items.push(idx);
                let content = match byte % 4 {
                    0 => ItemContent::Assistant {
                        text: "text".to_owned(),
                    },
                    1 => ItemContent::Thinking {
                        text: Some("thought".to_owned()),
                    },
                    2 => ItemContent::Marker(Marker::Interrupted),
                    _ => ItemContent::Error {
                        message: "error".to_owned(),
                    },
                };
                self.push(
                    Aggregate::Session(self.session),
                    engine,
                    ItemCompleted {
                        idx: ItemIdx::new(idx),
                        turn: TurnIdx::new(self.turn),
                        at: Timestamp::new(1_765_000_000_000),
                        content,
                    },
                );
            }
            9 if !self.content_items.is_empty() => {
                let idx = self.content_items[usize::from(byte) % self.content_items.len()];
                self.push(
                    Aggregate::Session(self.session),
                    engine,
                    ItemUpdated {
                        idx: ItemIdx::new(idx),
                        content: ItemContent::Assistant {
                            text: "updated".to_owned(),
                        },
                    },
                );
            }
            10 if self.turn_open => self.push(
                Aggregate::Session(self.session),
                engine,
                UsageRecorded {
                    turn: TurnIdx::new(self.turn),
                    usage: Usage {
                        input: 10,
                        output: 5,
                        cache_read: 3,
                        cache_write: 2,
                        reasoning: 1,
                    },
                    cost: TurnCost::Reported {
                        usd: UsdMicros::new(7),
                        basis: CostBasis::Billed,
                    },
                    context: Some(ContextUse {
                        used: 100,
                        window: 1_000,
                    }),
                },
            ),
            11 if self.turn_open => {
                self.push(
                    Aggregate::Session(self.session),
                    engine,
                    TurnEnded {
                        turn: TurnIdx::new(self.turn),
                        reason: TurnEndReason::Completed,
                        duration_ms: 50,
                    },
                );
                self.turn_open = false;
                self.turn += 1;
            }
            12 if self.turn_open => {
                let id = NeedsYouId::from_uuid(Uuid::from_u128(self.next_item_id));
                self.next_item_id += 1;
                let idx = self.next_item;
                self.next_item += 1;
                self.open_items.push(id);
                let kind = match byte % 3 {
                    0 => NeedsYouKind::Permission {
                        tool: ToolKind::Run,
                        subject: "cargo test".to_owned(),
                        reason: None,
                        host_name: "laptop".to_owned(),
                    },
                    1 => NeedsYouKind::Question { questions: vec![] },
                    _ => NeedsYouKind::Plan {
                        plan: "plan".to_owned(),
                    },
                };
                self.push(
                    Aggregate::NeedsYou(id),
                    engine,
                    NeedsYouRaised {
                        place: Some(ItemPlace {
                            session: SessionRef::new(HostId::LOCAL, self.session),
                            turn: TurnIdx::new(self.turn),
                            item: ItemIdx::new(idx),
                        }),
                        owner: NeedsYouOwner::Chat(self.chat),
                        asker: "asker".to_owned(),
                        kind,
                    },
                );
            }
            13 | 14 if !self.open_items.is_empty() => {
                let id = self.open_items.pop().unwrap();
                if byte.is_multiple_of(2) {
                    self.push(
                        Aggregate::NeedsYou(id),
                        desktop,
                        NeedsYouAnswered {
                            by: Answerer::Desktop,
                            answer: RecordedAnswer::Permission(PermissionDecision::AllowAlways {
                                matcher: RuleMatcher::ExactCommand("cargo test".to_owned()),
                            }),
                        },
                    );
                } else {
                    self.push(
                        Aggregate::NeedsYou(id),
                        engine,
                        NeedsYouVoided {
                            reason: VoidReason::Withdrawn,
                        },
                    );
                }
            }
            15 if self.started => {
                let event = match byte % 4 {
                    0 => Event::from(SessionSuspended {}),
                    1 => Event::from(SessionResumed { native_id: None }),
                    2 => Event::from(SessionLost {}),
                    _ => Event::from(SessionEnded {}),
                };
                self.push(Aggregate::Session(self.session), engine, event);
            }
            16 if self.started => {
                if byte.is_multiple_of(2) {
                    self.push(
                        Aggregate::Session(self.session),
                        engine,
                        LimitsObserved {
                            reading: LimitsReading::Unknown,
                        },
                    );
                } else {
                    self.push(
                        Aggregate::Session(self.session),
                        engine,
                        SessionCompacted {
                            before: 100,
                            after: 40,
                        },
                    );
                }
            }
            17 if self.started => self.push(
                Aggregate::Chat(self.chat),
                engine,
                SessionAttached {
                    session: SessionRef::new(HostId::LOCAL, self.session),
                },
            ),
            _ => {}
        }
    }
}

fn scripted(script: &[u8]) -> Vec<NewEvent> {
    let mut state = Script::new();
    for byte in script {
        state.step(*byte);
    }
    state.events
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    /// A random valid sequence gives the same tables whether applied live or rebuilt.
    #[test]
    fn a_random_valid_sequence_rebuilds_to_the_same_tables(
        script in prop::collection::vec(any::<u8>(), 0..120)
    ) {
        let events = scripted(&script);
        let chunk = 1 + script.len() % 4;
        let commits: Vec<Commit> = events
            .chunks(chunk)
            .map(|events| Commit { events: events.to_vec(), applied: None })
            .collect();
        let (live, rebuilt) = live_then_rebuilt(&commits);
        assert_same_tables(&live, &rebuilt);
    }
}
