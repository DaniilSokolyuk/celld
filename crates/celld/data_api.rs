// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! The database of a cell for a caller that is not the application.
//!
//! The caller gets a connection of its own to the file of the open cell, on a thread
//! of its own. No JavaScript takes part, the object goes on, and nothing that the
//! caller does to the connection outlives it.

// The reads run on threads of their own, outside the execution domain.
#![allow(clippy::disallowed_methods)]

use std::path::PathBuf;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::Context as _;
use bytes::Bytes;
use futures_util::StreamExt as _;
use rusqlite::config::DbConfig;
use rusqlite::{Connection, OpenFlags};
use tokio::sync::mpsc;

use crate::runtime::RuntimeManager;

pub mod export;
pub mod import;
pub mod statements;

pub mod items;
pub mod r2;

/// One state of a database. The writes that come after it do not change it.
pub struct Snapshot {
    connection: Connection,
    limit: Limit,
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
            let limit = Limit::start(&path)?;
            crate::storage::register_vec0_extension(&connection)?;
            // The first read takes the snapshot, and BEGIN alone does not.
            connection.execute_batch("PRAGMA query_only = ON; BEGIN")?;
            connection.query_row("SELECT count(*) FROM sqlite_schema", [], |_| Ok(()))?;
            anyhow::Ok(Self { connection, limit })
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

/// What became of an import.
pub enum Import {
    Done(import::Loaded),
    Failed(import::Error),
    /// It is in the database, and nobody has proven that it stays.
    Unknown(anyhow::Error),
}

/// A piece of a file, or why there is no more. `None` is its end: a reader that is gone
/// must not look like one.
pub type Piece = Option<Result<Vec<u8>, String>>;

/// Load a file into a cell that is open here at `epoch`. The caller holds the activity of
/// the cell until this returns, and `closed` ends with it.
pub async fn import(
    runtime: &RuntimeManager,
    cell: &str,
    epoch: u64,
    closed: import::Closed,
    mut pieces: mpsc::Receiver<Piece>,
) -> anyhow::Result<Import> {
    let (began, longest) = (Instant::now(), import::longest()?);
    // A statement that began before the database was closed ends first.
    runtime.turns_over(cell, epoch).await;
    let path = runtime.db_path(cell, epoch);
    let vfs = match runtime.replication() {
        Some(replication) => replication.ltx().activation_vfs(cell, epoch)?,
        None => None,
    };
    let running = closed.running.clone();
    let loaded = crate::asyncrt::blocking(move || {
        let limits = import::Limits::start(&path, running)?;
        let mut db = connect(&path, vfs.as_deref())?;
        // The replicator has the lock of the database while it shortens the WAL.
        db.busy_timeout(Duration::from_secs(60))?;
        crate::storage::guard_engine(&db, true)?;
        let pieces = std::iter::from_fn(move || match pieces.blocking_recv() {
            Some(piece) => piece,
            None => Some(Err("its reader is gone".to_owned())),
        });
        // The look at the first statement can have come to the end already, and the reader
        // says nothing after that.
        let pieces = pieces.fuse();
        anyhow::Ok(import::load(&mut db, pieces, limits))
    });
    let loaded = match loaded.await.context("the import was given up")?? {
        Ok(loaded) => loaded,
        Err(error) => return Ok(Import::Failed(error)),
    };
    closed.running.committed.store(true, Ordering::SeqCst);
    let begun = crate::asyncrt::mono_ms();
    if let Some(replication) = runtime.replication() {
        // If this fails, the proof packs it again and says why it cannot.
        if let Err(error) = replication.ltx().pack(cell, epoch).await {
            tracing::warn!(%error, "an import could not be packed before its proof");
        }
    }
    let packed = crate::asyncrt::mono_ms();
    // The bucket can be slow at the end of a large upload. The database stays closed as
    // long as an import may take, and the caller hears "unknown" only after that.
    let proof = loop {
        // Position 0 stands for all that is committed by now.
        let proof = runtime.await_durable(cell, epoch, 0).await;
        let gone = runtime.published_epoch(cell) != Some(epoch);
        if proof.is_ok() || gone || closed.running.is_over() || began.elapsed() >= longest {
            break proof;
        }
        crate::asyncrt::sleep(Duration::from_secs(1)).await;
    };
    tracing::info!(
        event = "import_proof",
        pack_ms = packed - begun,
        proof_ms = crate::asyncrt::mono_ms() - packed,
        proven = proof.is_ok(),
        "the proof of an import has ended"
    );
    Ok(match proof {
        Ok(_) => Import::Done(loaded),
        Err(error) => Import::Unknown(error),
    })
}

/// How many exports a node runs at once. Each has a thread, a snapshot that keeps its
/// WAL from starting over, and some pieces of its answer in memory.
pub const EXPORTS: usize = 4;
static PLACES: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(EXPORTS);

/// A place for one export, or none when all are taken.
pub fn place() -> Option<Place> {
    PLACES.try_acquire().ok()
}

pub type Place = tokio::sync::SemaphorePermit<'static>;

/// The SQL of a database, from [`Snapshot::export`].
pub type Text = futures_util::stream::BoxStream<'static, Bytes>;

impl Snapshot {
    /// The database as SQL. The text is read as it is taken, and its last line says
    /// whether it is complete. `held` is given back as soon as the snapshot is closed,
    /// also when the caller has not yet taken what was read.
    pub async fn export(
        self,
        options: export::Options,
        held: impl Send + 'static,
    ) -> Result<Text, export::Error> {
        let plan = crate::asyncrt::blocking(move || {
            export::Plan::read(&self.connection, &options).map(|plan| (self, plan))
        });
        let (snapshot, plan) = plan.await.map_err(|_| export::Error::Closed)??;
        let limit = snapshot.limit.clone();
        let (chunks, mut taken) = mpsc::channel(CHUNKS);
        let written = crate::asyncrt::blocking(move || {
            // What is declared last is dropped first.
            let _held = held;
            let mut snapshot = snapshot;
            let mut chunks = Chunks {
                text: String::new(),
                to: chunks,
                limit: snapshot.limit.clone(),
            };
            let (to, limit) = (chunks.to.clone(), chunks.limit.clone());
            // A step can sort a table, or pass many rows, before it has one.
            let over = move || to.is_closed() || limit.reached().is_some();
            snapshot.connection.progress_handler(100_000, Some(over))?;
            let written = plan.write(&snapshot.connection, &mut chunks)?;
            chunks.send()?;
            Ok::<_, export::Error>(written)
        });
        let end = async move {
            let line = match written.await {
                Ok(Ok(all)) => format!("-- complete: {} tables, {} rows\n", all.tables, all.rows),
                failed => {
                    let error = match (limit.reached(), failed) {
                        (Some(reached), _) => reached,
                        (None, Ok(Err(export::Error::Sqlite(error)))) => error.to_string(),
                        _ => "the read was given up".to_owned(),
                    };
                    let error = error.replace(['\n', '\r'], " ");
                    format!("-- not complete: {error}\n")
                }
            };
            Bytes::from(line)
        };
        let chunks = futures_util::stream::poll_fn(move |context| taken.poll_recv(context));
        Ok(chunks.chain(futures_util::stream::once(end)).boxed())
    }
}

/// How many pieces of an answer wait for its reader.
const CHUNKS: usize = 4;
const CHUNK_BYTES: usize = 64 * 1024;

/// Collects statements to pieces, and waits while the reader has enough of them.
struct Chunks {
    text: String,
    to: mpsc::Sender<Bytes>,
    limit: Limit,
}

impl Chunks {
    fn send(&mut self) -> Result<(), export::Error> {
        let mut chunk = Bytes::from(std::mem::take(&mut self.text));
        loop {
            match self.to.try_send(chunk) {
                Ok(()) => return Ok(()),
                Err(mpsc::error::TrySendError::Full(back)) if self.limit.reached().is_none() => {
                    chunk = back;
                    std::thread::sleep(Duration::from_millis(2));
                }
                Err(_) => return Err(export::Error::Closed),
            }
        }
    }
}

impl export::Sink for Chunks {
    fn push(&mut self, text: &str) -> Result<(), export::Error> {
        if !self.text.is_empty() && self.text.len() + text.len() > CHUNK_BYTES {
            self.send()?;
        }
        self.text.push_str(text);
        Ok(())
    }
}

/// How long a snapshot may last. SQLite cannot start its WAL over beside one, so the
/// writes of the application take disk that the other cells need too. What the file of
/// the WAL has room for already costs nothing.
#[derive(Clone)]
struct Limit {
    wal: Arc<PathBuf>,
    wal_bytes: u64,
    until_ms: u64,
}

impl Limit {
    fn start(database: &std::path::Path) -> anyhow::Result<Self> {
        let seconds: u64 = crate::env_vars::positive_or("CELLD_DATA_READ_TIMEOUT_S", 3600)?;
        let megabytes: u64 = crate::env_vars::positive_or("CELLD_DATA_READ_WAL_MB", 512)?;
        let mut wal = database.as_os_str().to_owned();
        wal.push("-wal");
        let mut limit = Self {
            wal: Arc::new(wal.into()),
            wal_bytes: 0,
            until_ms: crate::asyncrt::mono_ms().saturating_add(seconds.saturating_mul(1000)),
        };
        let more = megabytes.saturating_mul(1024 * 1024);
        limit.wal_bytes = limit.wal_now().saturating_add(more);
        Ok(limit)
    }

    fn wal_now(&self) -> u64 {
        std::fs::metadata(&*self.wal).map_or(0, |file| file.len())
    }

    fn reached(&self) -> Option<String> {
        // Its cell cannot go to another node before the read ends.
        if crate::statement_limit::stops() {
            return Some("the node stops".to_owned());
        }
        if crate::asyncrt::mono_ms() >= self.until_ms {
            return Some("it took longer than CELLD_DATA_READ_TIMEOUT_S".to_owned());
        }
        (self.wal_now() >= self.wal_bytes)
            .then(|| "the application wrote more than CELLD_DATA_READ_WAL_MB meanwhile".to_owned())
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
    // What SQLite sorts goes to the disk.
    connection.pragma_update(None, "temp_store", "FILE")?;
    Ok(connection)
}
