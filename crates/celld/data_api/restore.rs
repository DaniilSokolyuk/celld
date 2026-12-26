// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! Put a cell back to a point of its history, from the node that has it open.
//!
//! The database at the point is built from the bucket while the application goes on. Then
//! the cell is closed: the requests that it has end, and new ones wait. The node evicts
//! it, takes the next epoch in its own name, so that no other node opens the cell, and
//! writes the snapshot there. The history below stays, so the point before is one to go
//! back to.
//!
//! The snapshot is one object, so a node that dies on the way leaves the cell as it was or
//! restored. `cells/<cell>/restore.json` has the id of the last restore and how it ended.
//! It says "done" only once that is proven: every owner takes the next epoch with a
//! compare-and-swap of the record, so when the record still names the epoch of the restore
//! after the snapshot is there, whoever opens the cell next begins with the snapshot.
//! "Failed" is proven as well, see [`after_a_crash`].

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;
use std::time::Duration;

use anyhow::Context as _;
use celld_logic::{EvictError, EvictFailure};
use tokio::sync::Notify;

use crate::actor::AppHandle;
use crate::bucket::Bucket;
use crate::cell_history::{client, History};
use crate::cell_restore::{
    build, check_facets, goes_above, place, Built, Point, Restored, Spare, GAP,
};
use crate::ownership_store::{read_free_owner, take_free_epoch, BucketOwnership, FreeOwner};
use crate::runtime::RuntimeManager;

/// What a restore does now.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Phase {
    /// The application goes on.
    Building,
    /// The cell is closed, and what it was doing ends.
    Closing,
    Writing,
}

impl Phase {
    pub fn name(self) -> &'static str {
        match self {
            Phase::Building => "building",
            Phase::Closing => "closing",
            Phase::Writing => "writing",
        }
    }
}

/// The restores of this node. Each needs the compressed database twice on the disk.
static RUNNING: Mutex<BTreeMap<String, (Phase, String)>> = Mutex::new(BTreeMap::new());
/// How many cells are closed, so that a request needs no lock.
static CLOSED_NOW: AtomicUsize = AtomicUsize::new(0);
static OPENED: Notify = Notify::const_new();

/// What the restore of this cell does here now, and its id.
pub fn running(cell: &str) -> Option<(Phase, String)> {
    RUNNING.lock().unwrap().get(cell).cloned()
}

/// A restore, until this is dropped. Then the cell is open again.
pub struct Running(String);

impl Running {
    /// Begin a restore of a cell, or say what is in the way.
    pub fn begin(cell: &str, id: &str) -> Result<Self, &'static str> {
        let mut running = RUNNING.lock().unwrap();
        if running.contains_key(cell) {
            return Err("a restore of this cell is already running");
        }
        if !running.is_empty() {
            return Err("this node already runs a restore of another cell");
        }
        running.insert(cell.to_owned(), (Phase::Building, id.to_owned()));
        Ok(Self(cell.to_owned()))
    }

    fn is_now(&self, phase: Phase) {
        let mut running = RUNNING.lock().unwrap();
        let (now, _) = running.get_mut(&self.0).expect("it runs until the drop");
        if std::mem::replace(now, phase) == Phase::Building {
            CLOSED_NOW.fetch_add(1, Ordering::SeqCst);
        }
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        let ended = RUNNING.lock().unwrap().remove(&self.0);
        if ended.is_some_and(|(phase, _)| phase != Phase::Building) {
            CLOSED_NOW.fetch_sub(1, Ordering::SeqCst);
        }
        OPENED.notify_waiters();
    }
}

fn is_closed(cell: &str) -> bool {
    CLOSED_NOW.load(Ordering::SeqCst) > 0
        && running(cell).is_some_and(|(phase, _)| phase != Phase::Building)
}

/// A new request waits here while its cell is closed. False when it has waited for
/// `longest` and the cell is still closed.
pub(crate) async fn open_again(cell: &str, longest: Duration) -> bool {
    if !is_closed(cell) {
        return true;
    }
    crate::asyncrt::timeout(longest, opened(cell)).await.is_ok()
}

/// Wait until no restore has the cell closed.
pub(crate) async fn opened(cell: &str) {
    while is_closed(cell) {
        let opened = OPENED.notified();
        tokio::pin!(opened);
        // A cell that opens after this look is not missed.
        opened.as_mut().enable();
        if !is_closed(cell) {
            return;
        }
        opened.await;
    }
}

/// Why a restore did not succeed.
#[derive(Debug)]
pub enum Error {
    /// The cell is as it was.
    NotRun(anyhow::Error),
    /// The history says whether the cell is restored.
    Unknown(anyhow::Error),
}

/// What the bucket says about the last restore of a cell.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Record {
    pub id: String,
    /// Where it goes. The names are those of Cloudflare's API.
    #[serde(rename = "bookmark")]
    pub to: String,
    pub state: State,
    /// The node that runs it.
    pub node: String,
    /// The epoch that the snapshot opens.
    pub epoch: u64,
    /// The transaction of the snapshot. Without it the restore has not touched the cell,
    /// and it first has to write this record.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub txid: Option<u64>,
    /// The way back.
    #[serde(rename = "previous_bookmark", skip_serializing_if = "Option::is_none")]
    pub before: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub now: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    /// The restores before this one, the last one first. A request for one of them that
    /// comes late does not run again.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub earlier: Vec<Record>,
}

/// How many restores a cell remembers.
pub const KEPT: usize = 16;

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum State {
    Running,
    Done,
    /// The cell is as it was.
    Failed,
    Unknown,
}

impl Record {
    /// The restore of this id, if the cell remembers it.
    pub fn end_of(&self, id: &str) -> Option<&Self> {
        let mut all = std::iter::once(self).chain(&self.earlier);
        all.find(|record| record.id == id)
    }

    /// This one and those before it, for the record of a new restore.
    pub fn into_earlier(mut self) -> Vec<Self> {
        let mut earlier = std::mem::take(&mut self.earlier);
        earlier.insert(0, self);
        earlier.truncate(KEPT - 1);
        earlier
    }

    fn key(cell: &str) -> String {
        format!("cells/{cell}/restore.json")
    }

    /// The record, and its etag.
    pub async fn read(store: &Bucket, cell: &str) -> anyhow::Result<Option<(Self, String)>> {
        let Some((bytes, etag)) = store.get(&Self::key(cell)).await? else {
            return Ok(None);
        };
        let record = serde_json::from_slice(&bytes).context("restore.json of the cell")?;
        Ok(Some((record, etag)))
    }

    /// Write it in place of the one that `etag` names. None when another one is there.
    pub async fn write(
        &self,
        store: &Bucket,
        cell: &str,
        etag: Option<&str>,
    ) -> anyhow::Result<Option<String>> {
        let body = serde_json::to_vec(self)?;
        store.put_cas(&Self::key(cell), body, etag).await
    }

    pub fn end(mut self, end: &Result<Restored, Error>) -> Self {
        let error = match end {
            Ok(restored) => {
                self.state = State::Done;
                self.before = Some(restored.before.to_string());
                self.now = Some(restored.now.to_string());
                return self;
            }
            Err(Error::NotRun(error)) => {
                self.state = State::Failed;
                error
            }
            Err(Error::Unknown(error)) => {
                self.state = State::Unknown;
                error
            }
        };
        self.error = Some(format!("{error:#}"));
        self
    }
}

/// How a restore ended whose node is gone, or none when that is not proven yet.
///
/// The node can also be slow and go on. So "failed" needs something that it cannot get
/// past. Before its record has a transaction that is the record: the caller writes the end
/// in place of it, and the restore stops when it finds another one. Later it is the epoch,
/// which only one can take. `is_here` says that this node ran the restore, and runs it no
/// more.
pub async fn after_a_crash(
    ownership: &BucketOwnership,
    cell: &str,
    record: Record,
    is_here: bool,
) -> anyhow::Result<Option<Record>> {
    let error = anyhow::anyhow!("its node stopped before it changed anything");
    let failed = record.clone().end(&Err(Error::NotRun(error)));
    let Some(txid) = record.txid else {
        return Ok(Some(failed));
    };
    let store = ownership.bucket_client();
    let owner = ownership.read_owner(cell).await?;
    if owner.as_ref().map_or(0, |owner| owner.epoch) < record.epoch {
        if is_here {
            return Ok(Some(failed));
        }
        // An epoch without an object changes nothing for the next owner.
        let FreeOwner::Free { epoch, etag } = read_free_owner(&store, cell).await? else {
            return Ok(None);
        };
        let is_taken = epoch < record.epoch
            && take_free_epoch(&store, cell, "", record.epoch, &etag)
                .await?
                .is_some();
        return Ok(is_taken.then_some(failed));
    }
    // In this order: a snapshot that is there while the record still names its epoch is
    // what the next owner begins with.
    let mut is_there = has_snapshot(&store, cell, record.epoch, txid).await?;
    let owner = ownership.read_owner(cell).await?;
    let owner = owner.filter(|owner| owner.epoch == record.epoch);
    // The restore has given the epoch back, or never had it, so it writes there no more. It
    // can have done so since the first look.
    let is_over = (owner.as_ref()).is_some_and(|owner| owner.node.as_ref() != Some(&record.node));
    if !is_there && is_over {
        is_there = has_snapshot(&store, cell, record.epoch, txid).await?;
    }
    if !is_there {
        let error = "its node stopped while it wrote the snapshot; look at the data";
        let unknown = || record.end(&Err(Error::Unknown(anyhow::anyhow!(error))));
        return Ok(Some(match is_over {
            true => failed,
            false => unknown(),
        }));
    }
    let history = History::read(&store, cell).await?;
    let stands = owner.is_some() || history.goes_through(record.epoch).await?;
    let now = Point {
        epoch: record.epoch,
        txid,
    };
    Ok(Some(match history.last_before(record.epoch) {
        Some(before) if stands => Record {
            state: State::Done,
            before: Some(before.to_string()),
            now: Some(now.to_string()),
            ..record
        },
        _ => {
            let error = "another node opened the cell before the snapshot was there";
            record.end(&Err(Error::Unknown(anyhow::anyhow!(error))))
        }
    }))
}

/// Whether the snapshot of a restore is in the bucket. An owner that took the epoch before
/// the restore can have one there too, of another transaction.
async fn has_snapshot(store: &Bucket, cell: &str, epoch: u64, txid: u64) -> anyhow::Result<bool> {
    let files = client(store, cell, epoch);
    let files = celld_ltx::ReplicaClient::ltx_files_by_level(&files).await?;
    let files = files.get(celld_ltx::replica::SNAPSHOT_LEVEL as usize);
    Ok(files.is_some_and(|files| files.iter().any(|file| file.max_txid.0 == txid)))
}

/// Whether the cell, which this node has open, has a write or a restore in an epoch after
/// the one of `seen`.
pub async fn went_on(
    runtime: &RuntimeManager,
    store: &Bucket,
    cell: &str,
    seen: Point,
) -> anyhow::Result<bool> {
    let epoch = runtime.published_epoch(cell).context("the cell has gone")?;
    if epoch <= seen.epoch {
        return Ok(false);
    }
    // An epoch has nothing in the bucket before its first write, and in a pair not at once
    // after it either. So this node says whether there was one.
    if let Some(replication) = runtime.replication() {
        if !replication.ltx().is_unwritten(cell, epoch).await {
            return Ok(true);
        }
    }
    let history = open_history(runtime, store, cell).await?;
    let last = history.point(None).await?;
    Ok(last.is_some_and(|last| last.point.epoch > seen.epoch))
}

/// The history of the cell that this node has open, with what is in the bundles.
async fn open_history<'a>(
    runtime: &RuntimeManager,
    store: &'a Bucket,
    cell: &'a str,
) -> anyhow::Result<History<'a>> {
    let epoch = runtime.published_epoch(cell).context("the cell has gone")?;
    match runtime.replication() {
        Some(replication) => History::read_open(store, cell, &replication.ltx(), epoch).await,
        None => History::read(store, cell).await,
    }
}

/// Let the scan for alarms open the cell if this node dies: the restored database can have
/// an alarm that nobody knows. An entry is only a hint. The database says when its alarm is
/// due, and the next owner deletes the entry.
async fn wake_later(store: &Bucket, cell: &str, epoch: u64) -> anyhow::Result<()> {
    let id = celld_logic::wake::PublicationId { epoch, sequence: 1 };
    let now = crate::asyncrt::wall_ms();
    let body = serde_json::json!({
        "format": 2, "cell": cell, "due_ms": now, "identity": id.to_string(),
    });
    let key = celld_logic::wake::entry_key(now, cell, id);
    store.put(&key, serde_json::to_vec(&body)?).await
}

/// Build the database at `to`, while the application goes on.
///
/// Now, because a point that only a bundle has is gone once the cell has left its node.
pub async fn prepare(
    runtime: &RuntimeManager,
    store: &Bucket,
    cell: &str,
    to: Point,
) -> anyhow::Result<Built> {
    check_facets(store, cell, false).await?;
    let history = open_history(runtime, store, cell).await?;
    let last = history.end().await?;
    let txid = last.txid.max(to.txid) + 2 * GAP;
    build(&history, cell, to, txid, Spare::OfANode).await
}

/// Close the cell, which this node has open, and put the snapshot in its place. The
/// caller holds no activity of the cell.
pub async fn replace(
    app: &AppHandle,
    store: &Bucket,
    node: &str,
    running: &Running,
    expected: u64,
    built: Built,
) -> Result<Restored, Error> {
    let cell = &running.0;
    running.is_now(Phase::Closing);
    // From the release to this claim any node can open the cell, so nothing is in between.
    let (epoch, etag) = released(app, store, cell).await.map_err(Error::NotRun)?;
    let epoch = epoch + 1;
    if epoch != expected {
        // The record of the restore names the other one, and would be read wrongly.
        return Err(Error::NotRun(anyhow::anyhow!(
            "{cell} went to another epoch meanwhile; nothing is changed, try again"
        )));
    }
    let taken = take_free_epoch(store, cell, node, epoch, &etag).await;
    let record = taken.map_err(Error::NotRun)?.ok_or_else(|| {
        Error::NotRun(anyhow::anyhow!(
            "{cell} was opened meanwhile; nothing is changed, try again"
        ))
    })?;
    let txid = built.txid;
    let before = async {
        let history = History::read(store, cell).await?;
        check_facets(store, cell, false).await?;
        let before = history.end().await?;
        goes_above(cell, epoch, before, txid)?;
        wake_later(store, cell, epoch).await?;
        anyhow::Ok(before)
    };
    let before = match before.await {
        Ok(before) => before,
        Err(error) => {
            // An epoch without an object changes nothing.
            if let Err(error) = take_free_epoch(store, cell, "", epoch, &record).await {
                tracing::warn!(%error, cell, "the record of a cell still names this node");
            }
            return Err(Error::NotRun(error));
        }
    };
    running.is_now(Phase::Writing);
    let restored = place(store, cell, epoch, before, built).await;
    let restored = restored.map_err(Error::Unknown)?;
    // Nobody has opened the cell since, if the record is still the one of this restore.
    match take_free_epoch(store, cell, "", restored.now.epoch, &record).await {
        Ok(Some(_)) => Ok(restored),
        Ok(None) => Err(Error::Unknown(anyhow::anyhow!(
            "another node opened {cell} while its snapshot was written"
        ))),
        Err(error) => Err(Error::Unknown(error.context(
            "the snapshot is there, and nobody has proven that the cell begins with it",
        ))),
    }
}

/// Evict the cell, and wait until its record names nobody. The requests that began have as
/// long to end as a new one waits.
async fn released(app: &AppHandle, store: &Bucket, cell: &str) -> anyhow::Result<(u64, String)> {
    let deadline = crate::asyncrt::mono_ms() + app.operation_deadline_ms;
    let mut evicted = false;
    loop {
        let late = crate::asyncrt::mono_ms() >= deadline;
        if !evicted {
            match app.evict(cell.to_owned(), true).await {
                Ok(_) => evicted = true,
                Err(EvictError::Failed(EvictFailure::ActorUnavailable)) => {
                    anyhow::bail!("the node stops; nothing is changed")
                }
                Err(error) if late => anyhow::bail!(
                    "what the cell was doing did not end in time ({}); nothing is changed",
                    error.reason()
                ),
                Err(_) => {}
            }
        }
        if evicted {
            // The eviction answers before it writes the record.
            match read_free_owner(store, cell).await? {
                FreeOwner::Free { epoch, etag } => return Ok((epoch, etag)),
                FreeOwner::Absent => anyhow::bail!("{cell} has no record; nothing is changed"),
                FreeOwner::Held { node } if late => {
                    anyhow::bail!("node {node} has {cell}; nothing is changed, try again")
                }
                FreeOwner::Held { .. } => {}
            }
        }
        crate::asyncrt::sleep(Duration::from_millis(50)).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn record(id: &str) -> Record {
        Record {
            id: id.into(),
            to: String::new(),
            state: State::Done,
            node: "a".into(),
            epoch: 1,
            txid: Some(1),
            before: None,
            now: None,
            error: None,
            earlier: Vec::new(),
        }
    }

    #[test]
    fn a_cell_remembers_its_last_restores() {
        let mut last = record("0");
        for n in 1..=KEPT {
            assert_eq!(last.end_of("0").unwrap().id, "0");
            last = Record {
                earlier: last.into_earlier(),
                ..record(&n.to_string())
            };
        }
        assert!(last.end_of("0").is_none());
        assert_eq!(last.end_of("1").unwrap().id, "1");
        assert_eq!(last.earlier.len(), KEPT - 1);
        assert!(last.earlier.iter().all(|record| record.earlier.is_empty()));
    }
}
