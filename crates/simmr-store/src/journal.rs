//! Appending to and reading from the `journal` table.
//!
//! Every function here works on a connection or transaction it is given; the caller owns
//! the transaction boundary (see [`Store::append`](crate::Store::append)).

use rusqlite::{Connection, OptionalExtension, params};
use simmr_proto::{CommandId, EventId, HostId, JournalPos, Timestamp};
use uuid::Uuid;

use crate::actor::Actor;
use crate::aggregate::{AggSeq, Aggregate};
use crate::envelope::{Envelope, NewEvent, StoredEvent};
use crate::error::StoreError;
use crate::event::{Event, EventKind};

/// What appending one event did.
#[derive(Debug)]
pub(crate) enum Outcome {
    /// The event is new and was appended.
    Appended(Box<StoredEvent>),
    /// The same event was appended before, at this position. Nothing changed.
    Repeat(JournalPos),
}

/// Appends one of this daemon's own events.
///
/// Checks, in order: the event belongs to its aggregate's kind; an event with the same id
/// is either identical (a repeat, returned as such) or refused; the aggregate is at the
/// version before `new.agg_seq`. Then assigns the next position, which is never one used
/// before even if rows were deleted, and records the blobs the event refers to.
pub(crate) fn append_local(conn: &Connection, new: &NewEvent) -> Result<Outcome, StoreError> {
    let kind = new.event.kind();
    if kind.aggregate() != new.aggregate.kind() {
        return Err(StoreError::WrongAggregate {
            kind,
            expected: kind.aggregate(),
            found: new.aggregate.kind(),
        });
    }

    let row = EncodedRow::new(new)?;
    if let Some(pos) = find_repeat(conn, &row, new.event_id)? {
        return Ok(Outcome::Repeat(pos));
    }

    let current: u32 = conn.query_row(
        "SELECT coalesce(max(agg_seq), 0) FROM journal
         WHERE host = 0 AND agg_kind = ?1 AND agg_id = ?2",
        params![row.agg_kind, row.agg_id],
        |r| r.get(0),
    )?;
    let current = AggSeq::new(current);
    if new.agg_seq != current.next() {
        return Err(StoreError::SeqConflict {
            aggregate: new.aggregate,
            expected: new.agg_seq,
            current,
        });
    }

    // The next position comes from SQLite's AUTOINCREMENT high-water mark, not from
    // `max(pos)`: compaction may delete the newest rows, and a reused position would make a
    // mirror drop the new event as already seen.
    let pos: i64 = conn.query_row(
        "SELECT coalesce((SELECT seq FROM sqlite_sequence WHERE name = 'journal'), 0) + 1",
        [],
        |r| r.get(0),
    )?;
    conn.execute(
        "INSERT INTO journal (pos, host, origin_pos, event_id, at_ms, agg_kind, agg_id, agg_seq,
                              kind, schema, actor, cause, payload)
         VALUES (?1, 0, ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
        params![
            pos,
            row.event_id,
            row.at_ms,
            row.agg_kind,
            row.agg_id,
            row.agg_seq,
            row.kind,
            row.schema,
            row.actor,
            row.cause,
            row.payload,
        ],
    )?;
    for blob in new.event.blob_refs() {
        conn.execute(
            "INSERT OR IGNORE INTO blob_refs (hash, pos) VALUES (?1, ?2)",
            params![blob.hash.as_bytes().as_slice(), pos],
        )?;
    }

    let pos = JournalPos::new(pos);
    Ok(Outcome::Appended(Box::new(StoredEvent {
        envelope: Envelope {
            pos,
            host: HostId::LOCAL,
            origin_pos: pos,
            event_id: new.event_id,
            at: new.at,
            aggregate: new.aggregate,
            agg_seq: new.agg_seq,
            schema: kind.schema(),
            actor: new.actor,
            cause: new.cause,
        },
        event: new.event.clone(),
    })))
}

/// The journal's last position, or 0 when it is empty.
pub(crate) fn last_pos(conn: &Connection) -> Result<JournalPos, StoreError> {
    let pos = conn.query_row("SELECT coalesce(max(pos), 0) FROM journal", [], |r| {
        r.get(0)
    })?;
    Ok(JournalPos::new(pos))
}

/// Reads up to `limit` events after `after`, in position order, upcast to current schemas.
pub(crate) fn read_after(
    conn: &Connection,
    after: JournalPos,
    limit: u32,
) -> Result<Vec<StoredEvent>, StoreError> {
    let mut stmt = conn.prepare(
        "SELECT pos, host, origin_pos, event_id, at_ms, agg_kind, agg_id, agg_seq, kind, schema,
                actor, cause, payload
         FROM journal WHERE pos > ?1 ORDER BY pos LIMIT ?2",
    )?;
    let rows = stmt.query_map(params![after.get(), limit], |r| {
        Ok(RawRow {
            pos: r.get(0)?,
            host: r.get(1)?,
            origin_pos: r.get(2)?,
            event_id: r.get(3)?,
            at_ms: r.get(4)?,
            agg_kind: r.get(5)?,
            agg_id: r.get(6)?,
            agg_seq: r.get(7)?,
            kind: r.get(8)?,
            schema: r.get(9)?,
            actor: r.get(10)?,
            cause: r.get(11)?,
            payload: r.get(12)?,
        })
    })?;
    rows.map(|row| row.map_err(StoreError::from).and_then(RawRow::decode))
        .collect()
}

/// A new event's columns, encoded.
struct EncodedRow {
    event_id: [u8; 16],
    at_ms: i64,
    agg_kind: i64,
    agg_id: [u8; 16],
    agg_seq: u32,
    kind: &'static str,
    schema: u16,
    actor: Vec<u8>,
    cause: Option<[u8; 16]>,
    payload: Vec<u8>,
}

impl EncodedRow {
    fn new(new: &NewEvent) -> Result<Self, StoreError> {
        let kind = new.event.kind();
        Ok(Self {
            event_id: new.event_id.as_uuid().into_bytes(),
            at_ms: new.at.get(),
            agg_kind: new.aggregate.kind().code(),
            agg_id: new.aggregate.id_bytes(),
            agg_seq: new.agg_seq.get(),
            kind: kind.name(),
            schema: kind.schema(),
            actor: rmp_serde::to_vec_named(&new.actor).map_err(|source| StoreError::Encode {
                what: "actor",
                source,
            })?,
            cause: new.cause.map(|c| c.as_uuid().into_bytes()),
            payload: new.event.encode_payload()?,
        })
    }
}

/// Looks for an event with the same id. Returns its position if it is the same event, and
/// refuses the append if it is a different one.
fn find_repeat(
    conn: &Connection,
    row: &EncodedRow,
    event_id: EventId,
) -> Result<Option<JournalPos>, StoreError> {
    let existing = conn
        .query_row(
            "SELECT pos, host, at_ms, agg_kind, agg_id, agg_seq, kind, schema, actor, cause,
                    payload
             FROM journal WHERE event_id = ?1",
            [row.event_id.as_slice()],
            |r| {
                let same = r.get::<_, u32>(1)? == 0
                    && r.get::<_, i64>(2)? == row.at_ms
                    && r.get::<_, i64>(3)? == row.agg_kind
                    && r.get::<_, Vec<u8>>(4)? == row.agg_id
                    && r.get::<_, u32>(5)? == row.agg_seq
                    && r.get::<_, String>(6)? == row.kind
                    && r.get::<_, u16>(7)? == row.schema
                    && r.get::<_, Vec<u8>>(8)? == row.actor
                    && r.get::<_, Option<Vec<u8>>>(9)? == row.cause.map(|c| c.to_vec())
                    && r.get::<_, Vec<u8>>(10)? == row.payload;
                Ok((r.get::<_, i64>(0)?, same))
            },
        )
        .optional()?;
    match existing {
        None => Ok(None),
        Some((pos, true)) => Ok(Some(JournalPos::new(pos))),
        Some((_, false)) => Err(StoreError::EventIdReused(event_id)),
    }
}

/// A journal row as read, before decoding.
struct RawRow {
    pos: i64,
    host: u32,
    origin_pos: i64,
    event_id: Vec<u8>,
    at_ms: i64,
    agg_kind: i64,
    agg_id: Vec<u8>,
    agg_seq: u32,
    kind: String,
    schema: u16,
    actor: Vec<u8>,
    cause: Option<Vec<u8>>,
    payload: Vec<u8>,
}

impl RawRow {
    fn decode(self) -> Result<StoredEvent, StoreError> {
        let kind = EventKind::from_name(&self.kind).ok_or(StoreError::UnknownKind(self.kind))?;
        let event = Event::decode(kind, self.schema, &self.payload)?;
        let actor: Actor =
            rmp_serde::from_slice(&self.actor).map_err(|source| StoreError::Decode {
                what: "actor",
                source,
            })?;
        let cause = self
            .cause
            .as_deref()
            .map(|bytes| uuid(bytes, "cause").map(CommandId::from_uuid))
            .transpose()?;
        Ok(StoredEvent {
            envelope: Envelope {
                pos: JournalPos::new(self.pos),
                host: HostId::new(self.host),
                origin_pos: JournalPos::new(self.origin_pos),
                event_id: EventId::from_uuid(uuid(&self.event_id, "event id")?),
                at: Timestamp::new(self.at_ms),
                aggregate: Aggregate::from_columns(self.agg_kind, &self.agg_id)?,
                agg_seq: AggSeq::new(self.agg_seq),
                schema: self.schema,
                actor,
                cause,
            },
            event,
        })
    }
}

fn uuid(bytes: &[u8], what: &str) -> Result<Uuid, StoreError> {
    Uuid::from_slice(bytes)
        .map_err(|_| StoreError::Corrupt(format!("{what} of {} bytes", bytes.len())))
}

#[cfg(test)]
mod tests {
    use rusqlite::Connection;
    use simmr_proto::{ChatId, SessionId};

    use super::*;
    use crate::migrate::{JOURNAL_MIGRATIONS, migrate};
    use crate::payload::{ChatArchived, ChatRenamed, SessionLost};
    use crate::sample;

    fn journal() -> Connection {
        let mut conn = Connection::open_in_memory().unwrap();
        conn.pragma_update(None, "foreign_keys", true).unwrap();
        migrate(&mut conn, JOURNAL_MIGRATIONS, None).unwrap();
        conn
    }

    fn renamed(chat: ChatId, seq: u32, title: &str) -> NewEvent {
        NewEvent {
            event_id: EventId::generate(),
            at: Timestamp::new(1_000),
            aggregate: Aggregate::Chat(chat),
            agg_seq: AggSeq::new(seq),
            actor: Actor::Engine,
            cause: None,
            event: ChatRenamed {
                title: title.to_owned(),
            }
            .into(),
        }
    }

    fn appended(outcome: Outcome) -> StoredEvent {
        match outcome {
            Outcome::Appended(stored) => *stored,
            Outcome::Repeat(pos) => panic!("unexpected repeat at {pos}"),
        }
    }

    #[test]
    fn positions_are_dense_and_events_read_back_unchanged() {
        let conn = journal();
        let events = sample::chat_sequence();
        for (i, new) in events.iter().enumerate() {
            let stored = appended(append_local(&conn, new).unwrap());
            assert_eq!(stored.envelope.pos.get(), i64::try_from(i).unwrap() + 1);
            assert_eq!(stored.envelope.origin_pos, stored.envelope.pos);
        }
        assert_eq!(
            last_pos(&conn).unwrap().get(),
            i64::try_from(events.len()).unwrap()
        );

        let read = read_after(&conn, JournalPos::new(0), u32::MAX).unwrap();
        assert_eq!(read.len(), events.len());
        for (stored, new) in read.iter().zip(&events) {
            assert_eq!(stored.event, new.event);
            assert_eq!(stored.envelope.event_id, new.event_id);
            assert_eq!(stored.envelope.aggregate, new.aggregate);
            assert_eq!(stored.envelope.agg_seq, new.agg_seq);
            assert_eq!(stored.envelope.actor, new.actor);
            assert_eq!(stored.envelope.cause, new.cause);
            assert_eq!(stored.envelope.host, HostId::LOCAL);
        }

        let tail = read_after(&conn, JournalPos::new(3), 2).unwrap();
        let positions: Vec<_> = tail.iter().map(|e| e.envelope.pos.get()).collect();
        assert_eq!(positions, [4, 5]);
    }

    #[test]
    fn positions_are_never_reused_after_the_newest_rows_are_deleted() {
        let conn = journal();
        let chat = ChatId::generate();
        for seq in 1..=3 {
            append_local(&conn, &renamed(chat, seq, "a")).unwrap();
        }
        conn.execute("DELETE FROM journal WHERE pos = 3", [])
            .unwrap();
        let other = ChatId::generate();
        let next = appended(append_local(&conn, &renamed(other, 1, "b")).unwrap());
        assert_eq!(next.envelope.pos, JournalPos::new(4));
        assert_eq!(next.envelope.origin_pos, JournalPos::new(4));
    }

    #[test]
    fn a_stale_aggregate_version_conflicts() {
        let conn = journal();
        let chat = ChatId::generate();
        appended(append_local(&conn, &renamed(chat, 1, "a")).unwrap());

        for seq in [1, 3] {
            let err = append_local(&conn, &renamed(chat, seq, "b")).unwrap_err();
            assert!(
                matches!(err, StoreError::SeqConflict { current, .. } if current.get() == 1),
                "{err}"
            );
        }
        appended(append_local(&conn, &renamed(chat, 2, "b")).unwrap());

        let other = ChatId::generate();
        appended(append_local(&conn, &renamed(other, 1, "c")).unwrap());
    }

    #[test]
    fn a_repeated_event_is_a_no_op() {
        let conn = journal();
        let chat = ChatId::generate();
        let first = renamed(chat, 1, "a");
        let stored = appended(append_local(&conn, &first).unwrap());

        let again = append_local(&conn, &first).unwrap();
        assert!(matches!(again, Outcome::Repeat(pos) if pos == stored.envelope.pos));
        assert_eq!(last_pos(&conn).unwrap(), stored.envelope.pos);

        let mut changed = first.clone();
        changed.event = ChatArchived {}.into();
        assert!(matches!(
            append_local(&conn, &changed),
            Err(StoreError::EventIdReused(id)) if id == first.event_id
        ));
    }

    #[test]
    fn an_event_must_match_its_aggregate_kind() {
        let conn = journal();
        let new = NewEvent {
            aggregate: Aggregate::Chat(ChatId::generate()),
            event: SessionLost {}.into(),
            ..renamed(ChatId::generate(), 1, "x")
        };
        assert!(matches!(
            append_local(&conn, &new),
            Err(StoreError::WrongAggregate { .. })
        ));
        let new = NewEvent {
            aggregate: Aggregate::Session(SessionId::generate()),
            ..renamed(ChatId::generate(), 1, "x")
        };
        assert!(matches!(
            append_local(&conn, &new),
            Err(StoreError::WrongAggregate { .. })
        ));
    }

    #[test]
    fn blob_references_are_recorded_with_the_event() {
        let conn = journal();
        for new in sample::chat_sequence() {
            append_local(&conn, &new).unwrap();
        }
        let refs: i64 = conn
            .query_row("SELECT count(*) FROM blob_refs", [], |r| r.get(0))
            .unwrap();
        assert_eq!(refs, sample::BLOB_REFS_IN_CHAT_SEQUENCE);
    }

    #[test]
    fn unknown_kinds_in_the_journal_are_reported() {
        let conn = journal();
        let chat = ChatId::generate();
        append_local(&conn, &renamed(chat, 1, "a")).unwrap();
        conn.execute("UPDATE journal SET kind = 'chat.renamed_later'", [])
            .unwrap();
        assert!(matches!(
            read_after(&conn, JournalPos::new(0), 10),
            Err(StoreError::UnknownKind(kind)) if kind == "chat.renamed_later"
        ));
    }
}
