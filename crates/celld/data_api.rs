// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! The database of a cell for a caller that is not the application.
//!
//! The caller gets a connection of its own to the file of the open cell, on a thread
//! of its own. No JavaScript takes part, the object goes on, and nothing that the
//! caller does to the connection outlives it.

use anyhow::Context as _;
use rusqlite::config::DbConfig;
use rusqlite::{Connection, OpenFlags};

use crate::runtime::RuntimeManager;

pub mod items;
pub mod r2;

/// One state of a database. The writes that come after it do not change it.
pub struct Snapshot {
    connection: Connection,
}

impl Snapshot {
    /// Take a snapshot of a cell that is open here at `epoch`. Every write in it is
    /// proven, as before an answer of the application. The caller holds the activity of
    /// the cell for as long as the snapshot lives, so the cell stays.
    pub async fn take(runtime: &RuntimeManager, cell: &str, epoch: u64) -> anyhow::Result<Self> {
        let path = runtime.db_path(cell, epoch);
        let vfs = match runtime.replication() {
            Some(replication) => replication.ltx().activation_vfs(cell, epoch)?,
            None => None,
        };
        let snapshot = crate::asyncrt::blocking(move || {
            let connection = connect(&path, vfs.as_deref())?;
            // The first read takes the snapshot, and BEGIN alone does not.
            connection.execute_batch("PRAGMA query_only = ON; BEGIN")?;
            connection.query_row("SELECT count(*) FROM sqlite_schema", [], |_| Ok(()))?;
            anyhow::Ok(Self { connection })
        })
        .await
        .context("the snapshot was given up")??;
        // Position 0 stands for all that is committed by now.
        runtime.await_durable(cell, epoch, 0).await?;
        Ok(snapshot)
    }

    /// Read on a thread that may wait for the disk.
    pub async fn read<T: Send + 'static>(
        self,
        read: impl FnOnce(&Connection) -> rusqlite::Result<T> + Send + 'static,
    ) -> anyhow::Result<T> {
        let read = crate::asyncrt::blocking(move || read(&self.connection));
        Ok(read.await.context("the read was given up")??)
    }

    /// How large the database is, without its WAL.
    pub async fn bytes(self) -> anyhow::Result<u64> {
        let sql = "SELECT page_count * page_size FROM pragma_page_count, pragma_page_size";
        self.read(|db| db.query_row(sql, [], |row| row.get(0)))
            .await
    }
}

/// A connection beside the one of the object. It never copies the WAL into the
/// database, also not when it closes: the replicator counts on being told of that.
fn connect(path: &std::path::Path, vfs: Option<&str>) -> rusqlite::Result<Connection> {
    // Without CREATE: a cell that has just gone must not leave an empty database.
    let flags = OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NO_MUTEX;
    let connection = match vfs {
        Some(vfs) => celld_ltx::paged_vfs::connect(path, flags, vfs)?,
        None => Connection::open_with_flags(path, flags)?,
    };
    connection.set_db_config(DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE, true)?;
    connection.pragma_update(None, "wal_autocheckpoint", 0)?;
    Ok(connection)
}
