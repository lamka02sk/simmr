//! Forward-only schema migrations, tracked with `PRAGMA user_version`.
//!
//! Migrations cover the tables that are not projections: the journal and the bookkeeping
//! around it in `simmr.db`, and the blob table in `blobs.db`. Projection tables are not
//! migrated; a change to one bumps its version and the store rebuilds it from the journal
//! (see [`crate::projection`]).

use std::path::Path;

use rusqlite::Connection;

use crate::error::StoreError;

/// One schema migration: a SQL file run once, in its own transaction.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Migration {
    /// The `user_version` the database has after this migration. Dense from 1.
    pub version: u32,
    /// The file name, for errors and logs.
    pub name: &'static str,
    /// The SQL.
    pub sql: &'static str,
}

/// Migrations of `simmr.db`: the journal, `meta`, `processes`, `applied_commands` and
/// `blob_refs`.
pub const JOURNAL_MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    name: "0001_journal.sql",
    sql: include_str!("../migrations/simmr/0001_journal.sql"),
}];

/// Migrations of `blobs.db`.
pub const BLOB_MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    name: "0001_blobs.sql",
    sql: include_str!("../migrations/blobs/0001_blobs.sql"),
}];

/// What [`migrate`] did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Migrated {
    /// `user_version` before.
    pub from: u32,
    /// `user_version` after.
    pub to: u32,
}

/// Brings a database up to the newest of `migrations`.
///
/// Each pending migration runs in its own transaction together with the `user_version`
/// update, so a failure leaves the database at the last version that completed. Before
/// migrating a database that already has a schema, the runner copies it to `backup` with
/// `VACUUM INTO`; a new, empty database needs no backup.
///
/// Foreign keys are switched off while migrations run, so a migration that rebuilds a
/// table (create a new one, copy, drop the old, rename) does not cascade deletes into the
/// tables that refer to it. Before each commit `PRAGMA foreign_key_check` must report
/// nothing, or the migration is rolled back. The setting the connection had is restored
/// afterwards, whatever the outcome.
///
/// # Errors
///
/// - [`StoreError::MigrationOrder`] if `migrations` is not numbered `1, 2, 3, …`.
/// - [`StoreError::NewerDatabase`] if the database is newer than every migration.
/// - [`StoreError::BackupRequired`] if a backup is needed and `backup` is `None`.
/// - [`StoreError::BackupPathNotUtf8`] if SQLite cannot be given the backup path.
/// - [`StoreError::ForeignKeyViolation`] if a migration leaves dangling references; that
///   migration is rolled back.
/// - [`StoreError::Sqlite`] if a statement fails; that migration is rolled back.
pub fn migrate(
    conn: &mut Connection,
    migrations: &[Migration],
    backup: Option<&Path>,
) -> Result<Migrated, StoreError> {
    check_order(migrations)?;
    let known = migrations.last().map_or(0, |m| m.version);
    let from: u32 = conn.pragma_query_value(None, "user_version", |row| row.get(0))?;
    if from > known {
        return Err(StoreError::NewerDatabase { found: from, known });
    }
    if from == known {
        return Ok(Migrated { from, to: from });
    }
    if from > 0 {
        let backup = backup.ok_or(StoreError::BackupRequired { from })?;
        let target = backup
            .to_str()
            .ok_or_else(|| StoreError::BackupPathNotUtf8(backup.to_owned()))?;
        conn.execute("VACUUM INTO ?1", [target])?;
    }
    // `foreign_keys` cannot change inside a transaction, so it is set around them.
    let foreign_keys: bool = conn.pragma_query_value(None, "foreign_keys", |row| row.get(0))?;
    conn.pragma_update(None, "foreign_keys", false)?;
    let result = run_pending(conn, migrations, from);
    conn.pragma_update(None, "foreign_keys", foreign_keys)?;
    result?;
    Ok(Migrated { from, to: known })
}

fn run_pending(
    conn: &mut Connection,
    migrations: &[Migration],
    from: u32,
) -> Result<(), StoreError> {
    for migration in migrations.iter().filter(|m| m.version > from) {
        let tx = conn.transaction()?;
        tx.execute_batch(migration.sql)?;
        let violations = tx
            .prepare("PRAGMA foreign_key_check")?
            .query_map([], |_| Ok(()))?
            .count();
        if violations > 0 {
            return Err(StoreError::ForeignKeyViolation {
                migration: migration.name,
                violations,
            });
        }
        tx.pragma_update(None, "user_version", migration.version)?;
        tx.commit()?;
    }
    Ok(())
}

fn check_order(migrations: &[Migration]) -> Result<(), StoreError> {
    for (expected, migration) in (1..).zip(migrations) {
        if migration.version != expected {
            return Err(StoreError::MigrationOrder {
                name: migration.name,
                version: migration.version,
                expected,
            });
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn user_version(conn: &Connection) -> u32 {
        conn.pragma_query_value(None, "user_version", |row| row.get(0))
            .unwrap()
    }

    #[test]
    fn migration_lists_are_dense_from_one() {
        check_order(JOURNAL_MIGRATIONS).unwrap();
        check_order(BLOB_MIGRATIONS).unwrap();
        let gap = [
            Migration {
                version: 1,
                name: "a",
                sql: "",
            },
            Migration {
                version: 3,
                name: "b",
                sql: "",
            },
        ];
        assert!(matches!(
            check_order(&gap),
            Err(StoreError::MigrationOrder { expected: 2, .. })
        ));
    }

    #[test]
    fn migrations_apply_to_an_empty_database_once() {
        let mut conn = Connection::open_in_memory().unwrap();
        let first = migrate(&mut conn, JOURNAL_MIGRATIONS, None).unwrap();
        assert_eq!(first, Migrated { from: 0, to: 1 });
        assert_eq!(user_version(&conn), 1);

        let again = migrate(&mut conn, JOURNAL_MIGRATIONS, None).unwrap();
        assert_eq!(again, Migrated { from: 1, to: 1 });
    }

    #[test]
    fn a_newer_database_is_refused() {
        let mut conn = Connection::open_in_memory().unwrap();
        conn.pragma_update(None, "user_version", 99).unwrap();
        assert!(matches!(
            migrate(&mut conn, JOURNAL_MIGRATIONS, None),
            Err(StoreError::NewerDatabase {
                found: 99,
                known: 1
            })
        ));
    }

    #[test]
    fn an_existing_schema_is_backed_up_before_migrating() {
        let dir = tempfile::tempdir().unwrap();
        let mut conn = Connection::open(dir.path().join("simmr.db")).unwrap();
        let next = [
            JOURNAL_MIGRATIONS[0],
            Migration {
                version: 2,
                name: "0002_test.sql",
                sql: "CREATE TABLE extra (x INTEGER) STRICT;",
            },
        ];
        migrate(&mut conn, &next[..1], None).unwrap();

        assert!(matches!(
            migrate(&mut conn, &next, None),
            Err(StoreError::BackupRequired { from: 1 })
        ));
        let backup = dir.path().join("simmr.db.v1.bak");
        let done = migrate(&mut conn, &next, Some(&backup)).unwrap();
        assert_eq!(done, Migrated { from: 1, to: 2 });

        let saved = Connection::open(&backup).unwrap();
        assert_eq!(user_version(&saved), 1);
    }

    fn count(conn: &Connection, table: &str) -> i64 {
        conn.query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r.get(0))
            .unwrap()
    }

    #[test]
    fn rebuilding_a_referenced_table_keeps_the_rows_that_refer_to_it() {
        let dir = tempfile::tempdir().unwrap();
        let mut conn = Connection::open_in_memory().unwrap();
        conn.pragma_update(None, "foreign_keys", true).unwrap();
        let steps = [
            Migration {
                version: 1,
                name: "parent and child",
                sql: "CREATE TABLE parent (id INTEGER PRIMARY KEY) STRICT;
                      CREATE TABLE child (
                        parent INTEGER NOT NULL REFERENCES parent (id) ON DELETE CASCADE
                      ) STRICT;
                      INSERT INTO parent VALUES (1);
                      INSERT INTO child VALUES (1);",
            },
            Migration {
                version: 2,
                name: "rebuild parent",
                sql: "CREATE TABLE parent_new (id INTEGER PRIMARY KEY, note TEXT) STRICT;
                      INSERT INTO parent_new (id) SELECT id FROM parent;
                      DROP TABLE parent;
                      ALTER TABLE parent_new RENAME TO parent;",
            },
        ];
        migrate(&mut conn, &steps[..1], None).unwrap();
        let backup = dir.path().join("rebuild.bak");
        migrate(&mut conn, &steps, Some(&backup)).unwrap();

        assert_eq!(count(&conn, "child"), 1, "no cascade from the rebuild");
        let on: bool = conn
            .pragma_query_value(None, "foreign_keys", |r| r.get(0))
            .unwrap();
        assert!(on, "foreign keys are on again");
    }

    #[test]
    fn a_migration_that_leaves_dangling_references_is_rolled_back() {
        let dir = tempfile::tempdir().unwrap();
        let mut conn = Connection::open_in_memory().unwrap();
        conn.pragma_update(None, "foreign_keys", true).unwrap();
        let steps = [
            Migration {
                version: 1,
                name: "parent and child",
                sql: "CREATE TABLE parent (id INTEGER PRIMARY KEY) STRICT;
                      CREATE TABLE child (parent INTEGER NOT NULL REFERENCES parent (id)) STRICT;
                      INSERT INTO parent VALUES (1);
                      INSERT INTO child VALUES (1);",
            },
            Migration {
                version: 2,
                name: "orphan the child",
                sql: "DELETE FROM parent;",
            },
        ];
        migrate(&mut conn, &steps[..1], None).unwrap();
        let backup = dir.path().join("orphan.bak");
        assert!(matches!(
            migrate(&mut conn, &steps, Some(&backup)),
            Err(StoreError::ForeignKeyViolation { violations: 1, .. })
        ));
        assert_eq!(user_version(&conn), 1);
        assert_eq!(count(&conn, "parent"), 1);
        let on: bool = conn
            .pragma_query_value(None, "foreign_keys", |r| r.get(0))
            .unwrap();
        assert!(on, "foreign keys are on again after a failure");
    }

    #[test]
    fn a_failing_migration_leaves_the_last_good_version() {
        let mut conn = Connection::open_in_memory().unwrap();
        let broken = [
            Migration {
                version: 1,
                name: "ok",
                sql: "CREATE TABLE a (x INTEGER) STRICT;",
            },
            Migration {
                version: 2,
                name: "broken",
                sql: "CREATE TABLE b (x INTEGER) STRICT; CREATE TABLE a (y INTEGER);",
            },
        ];
        let dir = tempfile::tempdir().unwrap();
        migrate(&mut conn, &broken[..1], None).unwrap();
        let backup = dir.path().join("b.bak");
        assert!(migrate(&mut conn, &broken, Some(&backup)).is_err());
        assert_eq!(user_version(&conn), 1);
        let b_exists: bool = conn
            .query_row(
                "SELECT count(*) > 0 FROM sqlite_master WHERE name = 'b'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert!(!b_exists, "the failed migration was rolled back");
    }
}
