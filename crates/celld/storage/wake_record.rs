// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! Alarm installation identity, committed atomically with the alarm row.
use celld_logic::wake::{AlarmSnapshot, AlarmSource, PublicationId};
use rusqlite::{params, Connection, OptionalExtension as _};

/// An installation is named by the epoch of the connection that has it open and by the
/// sequence in this row ([`snapshot`]). The ownership protocol advances the epoch before
/// a restored image can write, so an old DELETE never names what a later owner has, and
/// the sequence is never reset. Zero means that this image has no alarm history, so an
/// empty cell needs retirement only when a scan finds it.
///
/// The row is written when a database is made, and by the triggers. An open writes
/// nothing: each one would be a transaction in the history of the cell, and a snapshot
/// in the bucket. The epoch in the row is only the one that made it. It does not name an
/// alarm: a restore to a point brings an old row back, whose name can be retired.
pub(crate) fn initialize(c: &Connection, scope: &str, epoch: u64) -> anyhow::Result<()> {
    anyhow::ensure!(epoch > 0, "wake writer epoch must be positive");
    c.execute_batch(
        "CREATE TABLE IF NOT EXISTS _cf_WAKE (
           scope TEXT PRIMARY KEY, epoch TEXT NOT NULL CHECK(length(epoch)=16),
           sequence INTEGER NOT NULL CHECK(typeof(sequence)='integer' AND sequence>=0),
           at_ms INTEGER
         );",
    )?;
    let epoch = format!("{epoch:016x}");
    let prior: Option<String> = c
        .query_row(
            "SELECT epoch FROM _cf_WAKE WHERE scope=?1",
            [scope],
            |row| row.get(0),
        )
        .optional()?;
    anyhow::ensure!(
        prior.as_ref().is_none_or(|prior| prior <= &epoch),
        "wake writer epoch cannot move backwards"
    );
    // A legacy alarm has no immutable publication to preserve. Install its
    // identity in the newly authorized epoch without changing the deadline,
    // handler generation, or retry state. Offline migration seeds discovery
    // before any such database opens, including alarms with lost old hints.
    // Existing histories are never rebuilt: that would reuse retired keys.
    c.execute_batch("SAVEPOINT celld_wake_open;")?;
    let result = (|| -> anyhow::Result<()> {
        c.execute(
            "INSERT INTO _cf_WAKE(scope,epoch,sequence,at_ms)
             VALUES(?1,?2,0,(SELECT at_ms FROM _cf_ALARM WHERE scope=?1))
             ON CONFLICT(scope) DO NOTHING",
            params![scope, epoch],
        )?;
        // Triggers also cover handler consumption, retry, and transaction
        // rollback. Callback bookkeeping cannot make identity atomic with SQL.
        c.execute_batch(
            "CREATE TRIGGER IF NOT EXISTS _cf_WAKE_insert AFTER INSERT ON _cf_ALARM BEGIN
               UPDATE _cf_WAKE SET sequence=sequence+1,at_ms=NEW.at_ms WHERE scope=NEW.scope;
             END;
             CREATE TRIGGER IF NOT EXISTS _cf_WAKE_update AFTER UPDATE OF at_ms,generation ON _cf_ALARM BEGIN
               UPDATE _cf_WAKE SET sequence=sequence+1,at_ms=NEW.at_ms WHERE scope=NEW.scope;
             END;
             CREATE TRIGGER IF NOT EXISTS _cf_WAKE_delete AFTER DELETE ON _cf_ALARM BEGIN
               UPDATE _cf_WAKE SET sequence=sequence+1,at_ms=NULL WHERE scope=OLD.scope;
             END;",
        )?;
        let consistent: bool = c.query_row(
            "SELECT at_ms IS (SELECT at_ms FROM _cf_ALARM WHERE scope=?1)
             FROM _cf_WAKE WHERE scope=?1",
            [scope],
            |row| row.get(0),
        )?;
        anyhow::ensure!(consistent, "alarm and wake installation disagree");
        Ok(())
    })();
    if result.is_err() {
        c.execute_batch("ROLLBACK TO celld_wake_open;")?;
    }
    c.execute_batch("RELEASE celld_wake_open;")?;
    result
}

/// Call while holding the connection's source lock. An open transaction has
/// no publication identity yet: its sequence can still be rolled back.
pub(crate) fn snapshot(
    c: &Connection,
    scope: &str,
    epoch: u64,
    position: u64,
) -> anyhow::Result<AlarmSnapshot> {
    anyhow::ensure!(
        c.is_autocommit(),
        "wake snapshot requires a committed transaction"
    );
    // SQLite keeps autocommit enabled while a RETURNING cursor holds an
    // implicit write open. Publishing that sequence before rollback would
    // let the next installation reuse an already published key.
    super::ensure_no_unfinished_write_cursor(c)?;
    let (sequence, at_ms): (u64, Option<i64>) = c.query_row(
        "SELECT sequence,at_ms FROM _cf_WAKE WHERE scope=?1",
        [scope],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    anyhow::ensure!(epoch > 0, "invalid wake writer epoch");
    Ok(AlarmSnapshot::committed(
        at_ms,
        AlarmSource {
            id: PublicationId { epoch, sequence },
            position,
        },
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    const CELL: &str = "Room:a";

    fn open(path: &std::path::Path, epoch: u64) -> Connection {
        let c = Connection::open(path).unwrap();
        crate::storage::schema(&c).unwrap();
        initialize(&c, CELL, epoch).unwrap();
        c
    }

    fn name(c: &Connection, epoch: u64) -> (PublicationId, Option<i64>) {
        let alarm = snapshot(c, CELL, epoch, 0).unwrap();
        (alarm.source().unwrap().id, alarm.at_ms())
    }

    fn id(epoch: u64, sequence: u64) -> PublicationId {
        PublicationId { epoch, sequence }
    }

    /// An open writes nothing and still gives the alarm the name of its epoch. So a DELETE
    /// of an earlier owner names nothing that this one has, also when the database went
    /// back to an earlier state: its row then has a name that is retired already.
    #[test]
    fn an_open_names_the_alarm_and_writes_nothing() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("cell.db");
        let c = open(&path, 3);
        assert_eq!(name(&c, 3), (id(3, 0), None));
        c.execute(
            "INSERT INTO _cf_ALARM(scope, at_ms) VALUES (?1, 500)",
            [CELL],
        )
        .unwrap();
        assert_eq!(name(&c, 3), (id(3, 1), Some(500)));
        drop(c);
        let armed = std::fs::read(&path).unwrap();

        let c = open(&path, 7);
        assert_eq!(c.total_changes(), 0);
        assert_eq!(name(&c, 7), (id(7, 1), Some(500)));
        drop(c);
        assert_eq!(
            std::fs::read(&path).unwrap(),
            armed,
            "the file is as it was"
        );

        let c = open(&path, 8);
        c.execute("DELETE FROM _cf_ALARM", []).unwrap();
        let retired = name(&c, 8);
        assert_eq!(retired, (id(8, 2), None));
        drop(c);

        std::fs::write(&path, &armed).unwrap();
        let c = open(&path, 9);
        let (back, at_ms) = name(&c, 9);
        assert_eq!((back, at_ms), (id(9, 1), Some(500)));
        assert!(back > retired.0);
    }
}
