// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! The database of a cell for a caller that is not the application.
//!
//! The caller gets a connection of its own to the file of the open cell, on a thread
//! of its own. No JavaScript takes part, the object goes on, and nothing that the
//! caller does to the connection outlives it.

// The reads run on threads of their own, outside the execution domain.
#![allow(clippy::disallowed_methods)]

use std::collections::BTreeMap;
use std::io::{Read as _, Seek as _, Write as _};
use std::path::PathBuf;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::Context as _;
use bytes::Bytes;
use futures_util::StreamExt as _;
use rusqlite::config::DbConfig;
use rusqlite::hooks::{AuthContext, Authorization};
use rusqlite::{Connection, ErrorCode, OpenFlags};
use tokio::sync::mpsc;

use crate::runtime::RuntimeManager;

pub mod export;
pub mod import;
pub mod restore;
pub mod sql;
pub mod statements;
pub mod v8value;

/// The cells that a control plane asks for now, each with the number of its requests.
static ASKED: Mutex<BTreeMap<String, usize>> = Mutex::new(BTreeMap::new());

/// A request of a control plane for a cell. While it lives, the cell opens also when the
/// application has no class for it any more.
pub struct Asked(String);

impl Asked {
    pub fn for_cell(cell: &str) -> Self {
        *ASKED.lock().unwrap().entry(cell.to_owned()).or_default() += 1;
        Self(cell.to_owned())
    }
}

impl Drop for Asked {
    fn drop(&mut self) {
        let mut asked = ASKED.lock().unwrap();
        if let Some(requests) = asked.get_mut(&self.0) {
            *requests -= 1;
            if *requests == 0 {
                asked.remove(&self.0);
            }
        }
    }
}

pub(crate) fn is_asked(cell: &str) -> bool {
    ASKED.lock().unwrap().contains_key(cell)
}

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
        let prepare = crate::storage::register_vec0_extension;
        Self::take_prepared(runtime, cell, epoch, prepare).await
    }

    /// [`Self::take`] for the SQL of a caller, which gets what that of an application has.
    pub async fn take_for_sql(
        runtime: &RuntimeManager,
        cell: &str,
        epoch: u64,
    ) -> anyhow::Result<Self> {
        let prepare = |connection: &Connection| crate::storage::guard_engine(connection, true);
        Self::take_prepared(runtime, cell, epoch, prepare).await
    }

    async fn take_prepared(
        runtime: &RuntimeManager,
        cell: &str,
        epoch: u64,
        prepare: impl FnOnce(&Connection) -> anyhow::Result<()> + Send + 'static,
    ) -> anyhow::Result<Self> {
        let path = runtime.db_path(cell, epoch);
        let vfs = match runtime.replication() {
            Some(replication) => replication.ltx().activation_vfs(cell, epoch)?,
            None => None,
        };
        let snapshot = crate::asyncrt::blocking(move || {
            let connection = connect(&path, vfs.as_deref())?;
            let limit = Limit::start(&path)?;
            prepare(&connection)?;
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
    let over = || closed.running.is_over() || began.elapsed() >= longest;
    let proof = prove(runtime, cell, epoch, over).await;
    Ok(match proof {
        Ok(_) => Import::Done(loaded),
        Err(error) => Import::Unknown(error),
    })
}

/// Prove a transaction that is committed. The bucket can be slow at the end of a large
/// upload, so this asks again until it is `over`.
async fn prove(
    runtime: &RuntimeManager,
    cell: &str,
    epoch: u64,
    over: impl Fn() -> bool,
) -> anyhow::Result<()> {
    let begun = crate::asyncrt::mono_ms();
    if let Some(replication) = runtime.replication() {
        // If this fails, the proof packs it again and says why it cannot.
        if let Err(error) = replication.ltx().pack(cell, epoch).await {
            tracing::warn!(%error, "a transaction could not be packed before its proof");
        }
    }
    let packed = crate::asyncrt::mono_ms();
    let proof = loop {
        // Position 0 stands for all that is committed by now.
        let proof = runtime.await_durable(cell, epoch, 0).await;
        let gone = runtime.published_epoch(cell) != Some(epoch);
        if proof.is_ok() || gone || over() {
            break proof;
        }
        crate::asyncrt::sleep(Duration::from_secs(1)).await;
    };
    tracing::info!(
        event = "import_proof",
        pack_ms = packed - begun,
        proof_ms = crate::asyncrt::mono_ms() - packed,
        proven = proof.is_ok(),
        "the proof of a transaction from outside has ended"
    );
    proof.map(|_| ())
}

/// What became of SQL that writes.
pub enum Written {
    /// It is there and proven. The file has the lines of its answer.
    Done(sql::Total, std::fs::File),
    /// Nothing of it is there.
    Failed(sql::Error),
    /// It is in the database, and nobody has proven that it stays.
    Unknown(anyhow::Error),
}

/// How long the events of an object wait for SQL that writes, if its caller says nothing.
/// `blockConcurrencyWhile` may take as long at Cloudflare.
const WRITE_MS: u64 = 30_000;

/// Run statements that write, between two events of the object. The caller holds the
/// activity of the cell until this returns.
///
/// The statements come from a file and the answer goes to one, so that no slow caller
/// keeps the object waiting. Its events wait until the transaction is proven, because an
/// answer of the application could show its rows.
pub async fn write_sql(
    runtime: &RuntimeManager,
    cell: &str,
    epoch: u64,
    options: sql::Options,
    statements: std::fs::File,
) -> anyhow::Result<Written> {
    let path = runtime.db_path(cell, epoch);
    let vfs = match runtime.replication() {
        Some(replication) => replication.ltx().activation_vfs(cell, epoch)?,
        None => None,
    };
    let longest = Duration::from_millis(options.timeout_ms.unwrap_or(WRITE_MS));
    let limits = import::Limits::start(&path, Arc::default())?.within(longest);
    let limits = Arc::new(limits);
    let begun = Instant::now();
    let directory = path.parent().context("a database has a directory")?;
    let answer = tempfile::tempfile_in(directory)?;
    let (gate, db) = loop {
        let free = async {
            let gate = crate::js::hold_cell_gate(cell).await;
            runtime.turns_over(cell, epoch).await;
            gate
        };
        let left = longest.saturating_sub(begun.elapsed());
        let Ok(gate) = crate::asyncrt::timeout(left, free).await else {
            let error = "the object was at work for longer than timeout_ms allows";
            return Ok(Written::Failed(sql::Error::Request(error.into())));
        };
        let (path, vfs) = (path.clone(), vfs.clone());
        let opened = crate::asyncrt::blocking(move || {
            let db = connect(&path, vfs.as_deref())?;
            db.busy_timeout(Duration::ZERO)?;
            crate::storage::guard_engine(&db, true)?;
            db.pragma_update(None, "foreign_keys", true)?;
            match db.execute_batch("BEGIN IMMEDIATE") {
                Err(error) if error.sqlite_error_code() == Some(ErrorCode::DatabaseBusy) => {
                    Ok(None)
                }
                begun => anyhow::Ok(begun.map(|()| Some(db))?),
            }
        });
        if let Some(db) = opened.await.context("the write was given up")?? {
            break (gate, db);
        }
        // A transaction of the application goes over several of its events, or a
        // checkpoint runs. The first needs the gate open to come to its end.
        drop(gate);
        if let Some(why) = limits.over() {
            return Ok(Written::Failed(sql::Error::Request(format!(
                "the object was in a transaction of its own: {why}"
            ))));
        }
        crate::asyncrt::sleep(Duration::from_millis(20)).await;
    };
    let (asked, scope) = (limits.clone(), cell.to_owned());
    let ran = crate::asyncrt::blocking(move || {
        let mut db = db;
        // A transaction that is still open ends with its connection.
        run_write(&mut db, &scope, options, statements, answer, &asked)
    });
    let (total, answer) = match ran.await.context("the write was given up")? {
        Ok(ran) => ran,
        Err(error) => {
            let why = limits.over().map(sql::Error::Request);
            return Ok(Written::Failed(why.unwrap_or(error)));
        }
    };
    let proof = prove(runtime, cell, epoch, || limits.over().is_some()).await;
    drop(gate);
    Ok(match proof {
        Ok(()) => Written::Done(total, answer),
        Err(error) => Written::Unknown(error),
    })
}

fn run_write(
    db: &mut Connection,
    scope: &str,
    options: sql::Options,
    mut statements: std::fs::File,
    answer: std::fs::File,
    limits: &Arc<import::Limits>,
) -> Result<(sql::Total, std::fs::File), sql::Error> {
    let file = |error: std::io::Error| sql::Error::Request(error.to_string());
    let asked = limits.clone();
    db.progress_handler(10_000, Some(move || asked.over().is_some()))
        .map_err(sql::Error::Database)?;
    let guard = crate::storage::guard_sql(db);
    guard.map_err(|error| sql::Error::Request(format!("{error:#}")))?;
    statements.rewind().map_err(file)?;
    let pieces = std::iter::from_fn(move || {
        let mut piece = vec![0; CHUNK_BYTES];
        match statements.read(&mut piece) {
            Ok(0) => None,
            Ok(bytes) => {
                piece.truncate(bytes);
                Some(Ok(piece))
            }
            Err(error) => Some(Err(error.to_string())),
        }
    });
    let mut answer = File(std::io::BufWriter::new(answer));
    let mut lines = sql::Lines::new(pieces);
    let total = sql::run(db, scope, &mut lines, options.summary, &mut answer)?;
    let mut answer = answer
        .0
        .into_inner()
        .map_err(|error| file(error.into_error()))?;
    answer.rewind().map_err(file)?;
    if let Some(why) = limits.over() {
        return Err(sql::Error::Request(why));
    }
    // COMMIT is of celld.
    db.authorizer(None::<fn(AuthContext<'_>) -> Authorization>)
        .map_err(sql::Error::Database)?;
    db.execute_batch("COMMIT").map_err(sql::Error::Database)?;
    Ok((total, answer))
}

/// An answer that is kept until its transaction is proven.
struct File(std::io::BufWriter<std::fs::File>);

impl export::Sink for File {
    fn push(&mut self, text: &str) -> Result<(), export::Error> {
        let written = self.0.write_all(text.as_bytes());
        written.map_err(|error| export::Error::Refused(format!("keep the answer: {error}")))
    }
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

impl Snapshot {
    /// Run statements that only read, and answer with their rows as they are taken. The
    /// last line says whether the answer is complete.
    pub fn sql(
        mut self,
        cell: &str,
        options: sql::Options,
        mut statements: mpsc::Receiver<Piece>,
        held: impl Send + 'static,
    ) -> Text {
        self.limit.allow(options.timeout_ms);
        let scope = cell.to_owned();
        let limit = self.limit.clone();
        let (chunks, mut taken) = mpsc::channel(CHUNKS);
        let ran = crate::asyncrt::blocking(move || {
            // As in an export.
            let _held = held;
            let mut snapshot = self;
            let mut chunks = Chunks {
                text: String::new(),
                to: chunks,
                limit: snapshot.limit.clone(),
            };
            let (to, limit) = (chunks.to.clone(), chunks.limit.clone());
            let over = move || match to.is_closed() {
                true => Some("nobody reads the answer".to_owned()),
                false => limit.reached(),
            };
            let waits = over.clone();
            let over = move || over().is_some();
            let guard = crate::storage::guard_reads(&mut snapshot.connection);
            guard.map_err(|error| sql::Error::Request(format!("{error:#}")))?;
            let handler = snapshot.connection.progress_handler(10_000, Some(over));
            handler.map_err(sql::Error::Database)?;
            let db = &snapshot.connection;
            let pieces = std::iter::from_fn(move || next_piece(&mut statements, &waits));
            let mut lines = sql::Lines::new(pieces);
            let total = sql::run(db, &scope, &mut lines, options.summary, &mut chunks)?;
            chunks.send()?;
            Ok::<_, sql::Error>(total)
        });
        let end = async move {
            let line = match ran.await {
                Ok(Ok(total)) => serde_json::json!({
                    "done": true, "rows": total.rows, "statements": total.statements,
                }),
                Ok(Err(error)) => {
                    let mut line = error.line("failed");
                    // SQLite says no more than that it was interrupted.
                    if let Some(reached) = limit.reached() {
                        line["error"] = reached.into();
                    }
                    line
                }
                Err(_) => sql::Error::Closed.line("failed"),
            };
            Bytes::from(format!("{line}\n"))
        };
        let chunks = futures_util::stream::poll_fn(move |context| taken.poll_recv(context));
        chunks.chain(futures_util::stream::once(end)).boxed()
    }
}

/// Wait for a piece of a request, and not longer than the request may take: a caller can
/// send a byte now and then for ever.
fn next_piece(pieces: &mut mpsc::Receiver<Piece>, over: &impl Fn() -> Option<String>) -> Piece {
    loop {
        if let Some(why) = over() {
            return Some(Err(why));
        }
        match pieces.try_recv() {
            Ok(piece) => return piece,
            Err(mpsc::error::TryRecvError::Disconnected) => {
                return Some(Err("the request did not arrive to its end".to_owned()));
            }
            Err(mpsc::error::TryRecvError::Empty) => std::thread::sleep(Duration::from_millis(2)),
        }
    }
}

/// Keep a request on the disk until it is here as a whole. It has the time of a read for
/// that, or what the caller allows.
pub async fn keep(
    runtime: &RuntimeManager,
    cell: &str,
    epoch: u64,
    mut pieces: mpsc::Receiver<Piece>,
    timeout_ms: Option<u64>,
) -> anyhow::Result<std::fs::File> {
    let path = runtime.db_path(cell, epoch);
    let mut limit = Limit::start(&path)?;
    limit.allow(timeout_ms);
    let directory = path.parent().context("a database has a directory")?;
    let directory = directory.to_owned();
    let kept = crate::asyncrt::blocking(move || {
        let mut file = tempfile::tempfile_in(&directory)?;
        loop {
            // It has no snapshot, so the size of the WAL does not matter.
            let Some(piece) = next_piece(&mut pieces, &|| limit.late()) else {
                return anyhow::Ok(file);
            };
            let piece = piece.map_err(|error| anyhow::anyhow!(error))?;
            let disk = crate::node_log::scratch::space(&directory)?;
            anyhow::ensure!(
                disk.free > crate::node_log::scratch::FREE_BYTES + piece.len() as u64,
                "the disk of the node has no room for this request"
            );
            file.write_all(&piece)?;
        }
    });
    kept.await.context("the request was given up")?
}

/// The lines of a file, and then the last one.
pub fn file_and_line(file: std::fs::File, last: serde_json::Value) -> Text {
    let pieces = futures_util::stream::unfold(Some(file), |file| async move {
        let mut file = file?;
        let read = crate::asyncrt::blocking(move || {
            let mut piece = vec![0; CHUNK_BYTES];
            let bytes = file.read(&mut piece).ok()?;
            piece.truncate(bytes);
            Some((file, piece))
        });
        // The transaction is done all the same, and the last line says so.
        let (file, piece) = read.await.ok().flatten()?;
        (!piece.is_empty()).then(|| (Bytes::from(piece), Some(file)))
    });
    let last = Bytes::from(format!("{last}\n"));
    pieces
        .chain(futures_util::stream::once(async move { last }))
        .boxed()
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

    /// The time that the caller allows, if that is shorter.
    fn allow(&mut self, timeout_ms: Option<u64>) {
        let until = timeout_ms.map(|longest| crate::asyncrt::mono_ms().saturating_add(longest));
        self.until_ms = until.map_or(self.until_ms, |until| until.min(self.until_ms));
    }

    fn late(&self) -> Option<String> {
        // Its cell cannot go to another node before the read ends.
        if crate::statement_limit::stops() {
            return Some("the node stops".to_owned());
        }
        let error = "it took longer than CELLD_DATA_READ_TIMEOUT_S, or than the caller allows";
        (crate::asyncrt::mono_ms() >= self.until_ms).then(|| error.to_owned())
    }

    fn reached(&self) -> Option<String> {
        if let Some(late) = self.late() {
            return Some(late);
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
