//! Rebuild equivalence: projections built event by event on the live path must equal
//! projections rebuilt from the journal alone.
//!
//! The harness appends a sequence of batches through [`Store::append`], dumps every
//! projection table, rebuilds all projections from the journal, dumps again and compares
//! the two dumps table by table. It runs on the hand-written sequence in
//! [`sample`](crate::sample); a generated sequence can use the same harness.

use crate::envelope::NewEvent;
use crate::projection::ProjectionDump;
use crate::sample;
use crate::store::Store;

/// Appends `batches` on the live path, then rebuilds. Returns the dump after the live
/// appends and the dump after the rebuild.
fn live_then_rebuilt(batches: &[Vec<NewEvent>]) -> (ProjectionDump, ProjectionDump) {
    let dir = tempfile::tempdir().unwrap();
    let mut store = Store::open(&dir.path().join("simmr.db")).unwrap();
    for batch in batches {
        store.append(batch).unwrap();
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

/// Splits the sample into batches the way the engine would commit them: one event per
/// batch, then a few events together, so both batch shapes go through the projectors.
fn sample_batches() -> Vec<Vec<NewEvent>> {
    let events = sample::chat_sequence();
    let (single, grouped) = events.split_at(events.len() / 2);
    single
        .iter()
        .map(|event| vec![event.clone()])
        .chain(grouped.chunks(3).map(<[NewEvent]>::to_vec))
        .collect()
}

#[test]
#[ignore = "the projection writers are not written yet"]
fn rebuilding_from_the_journal_reproduces_the_live_projections() {
    let (live, rebuilt) = live_then_rebuilt(&sample_batches());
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
fn the_sample_batches_keep_every_event_in_order() {
    let flat: Vec<_> = sample_batches().into_iter().flatten().collect();
    assert_eq!(flat, sample::chat_sequence());
}
