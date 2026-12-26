// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! Cases of lost data, and of databases that do not open.
//!
//! A case says what became of one cell; the records beside a log say what became of the
//! log. A node writes it before anybody can open the cell without the lost rows, into the
//! bucket, so it outlives the node and can be read while no node runs.
//!
//! One event can concern thousands of cells. So an object, `losses/<event>-<n>.json`, has
//! the cases of many cells, and a reader gets one record for each. The name comes from
//! what happened: a pass that is repeated, and two nodes that see the same thing, write
//! the same object.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use anyhow::Context as _;
use celld_ltx::ReplicaClient as _;
use futures_util::StreamExt as _;
use serde::{Deserialize, Serialize};
use tracing::{error, info, warn};

use crate::bucket::Bucket;
use crate::cell_history::{client, History};
use crate::cell_restore::Point;
use crate::ownership_store::{now_ms, BucketOwnership};

mod cli;
mod history;
mod watch;

pub use cli::run as run_command;
pub use watch::{run as watch, Watch};

const PREFIX: &str = "losses/";
/// How many cells are looked at together.
const TOGETHER: usize = 32;
/// The cells or objects of one page of a listing.
const PAGE: usize = 1000;
/// The cells of one object: at most about 1 MB.
const ROWS: usize = 2000;
/// How many objects are in memory together.
const OBJECTS: usize = 4;
/// How far the clock of the store can be from the one of the node.
const CLOCKS_MS: u64 = 5_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Kind {
    Loss,
    /// The cell does not open.
    Unavailable,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Certainty {
    Proven,
    Possible,
}

/// The list in `docs/losses.md`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Reason {
    LogEpochLost,
    LeaseRecordMissing,
    BundleUnreadable,
    RowsBehindAGap,
    HistoryGap,
    OwnerRecordMissing,
    CannotOpen,
}

/// What is known of one cell.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Row {
    /// `None`: not every cell that the event concerns has a row. Only a reader sees this.
    pub cell: Option<String>,
    /// Of a loss.
    pub certainty: Option<Certainty>,
    /// The last point that the database has.
    pub from: Option<String>,
    /// When the bucket got that point.
    pub from_ms: Option<u64>,
    /// The last point that is lost, when it is known.
    pub to: Option<String>,
    /// The key, or the start of the keys, of the lost rows, when they were kept.
    pub kept: Option<String>,
    pub resolved: bool,
    pub resolved_ms: Option<u64>,
}

/// One case, as a reader gets it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Case {
    pub id: String,
    pub time_ms: u64,
    /// The node that wrote the case.
    pub node: String,
    pub kind: Kind,
    pub reason: Reason,
    /// What it happened to: a log epoch, a session, a bundle, or the cell itself.
    pub source: String,
    #[serde(flatten)]
    pub row: Row,
}

/// One object.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Stored {
    time_ms: u64,
    node: String,
    kind: Kind,
    reason: Reason,
    source: String,
    /// The event can concern cells that have no row.
    unnamed: bool,
    /// Every row that can be missing was compared, so no cell comes in that only can lack
    /// some. In the first object only.
    compared: bool,
    rows: Vec<Row>,
}

impl Row {
    fn new(cell: &str, certainty: Option<Certainty>) -> Self {
        Self {
            cell: Some(cell.to_string()),
            certainty,
            from: None,
            from_ms: None,
            to: None,
            kept: None,
            resolved: false,
            resolved_ms: None,
        }
    }

    fn is_proven(&self) -> bool {
        self.certainty == Some(Certainty::Proven)
    }

    fn resolve(&mut self) {
        (self.resolved, self.resolved_ms) = (true, Some(now_ms()));
    }

    /// Add what `new` knows more. `again`: what was over can begin again.
    fn learn(&mut self, new: &Row, again: bool) {
        if self.resolved && again {
            *self = new.clone();
        } else if new.is_proven() {
            self.certainty = new.certainty;
            self.from = self.from.take().or_else(|| new.from.clone());
            self.to = self.to.take().max(new.to.clone());
            self.kept = new.kept.clone().or_else(|| self.kept.take());
            (self.resolved, self.resolved_ms) = (false, None);
        } else if !self.resolved && !self.is_proven() {
            // Another pass has brought more rows to the bucket.
            if new.from > self.from {
                (self.from, self.from_ms) = (new.from.clone(), new.from_ms);
            }
            self.to = self.to.take().max(new.to.clone());
        }
    }
}

impl Stored {
    /// Add the row to the one of its cell, or, if there is `room`, as a new one.
    fn put(&mut self, new: &Row, room: bool) {
        // A cell can stop to open again. A log epoch is lost once.
        let again = self.kind == Kind::Unavailable || self.reason == Reason::HistoryGap;
        match self.rows.iter_mut().find(|row| row.cell == new.cell) {
            Some(row) => row.learn(new, again),
            None if room => self.rows.push(new.clone()),
            None => {}
        }
    }

    /// The place of its last cell in a listing, if nothing more fits in.
    fn end_if_full(&self) -> Option<String> {
        let places = self.rows.iter().filter_map(|row| row.cell.as_deref());
        places.map(place).max().filter(|_| self.rows.len() >= ROWS)
    }

    fn has(&self, cell: &Option<String>) -> bool {
        self.rows.iter().any(|row| row.cell == *cell)
    }

    /// The cases for a reader, by id. `name` is the one of the object.
    fn cases(self, name: &str) -> Vec<Case> {
        let mut rows = self.rows;
        if self.unnamed {
            let certainty = (self.kind == Kind::Loss).then_some(Certainty::Possible);
            let cell = None;
            rows.push(Row {
                cell,
                ..Row::new("", certainty)
            });
        }
        let cases = rows.into_iter().map(|row| Case {
            id: match &row.cell {
                Some(cell) => format!("{name}-{}", short(cell)),
                None => format!("{name}-{:016}", 0),
            },
            time_ms: self.time_ms,
            node: self.node.clone(),
            kind: self.kind,
            reason: self.reason,
            source: self.source.clone(),
            row,
        });
        let mut cases: Vec<_> = cases.collect();
        cases.sort_by(|a, b| a.id.cmp(&b.id));
        cases
    }
}

fn short(text: &str) -> String {
    use sha2::Digest as _;
    format!("{:x}", sha2::Sha256::digest(text))[..16].to_string()
}

/// The text of a point. An earlier point of a cell is also the smaller text.
fn bookmark(point: Point) -> String {
    format!("{:016x}-{:016x}", point.epoch, point.txid)
}

fn point_of(text: &str) -> Option<Point> {
    let (epoch, txid) = text.split_once('-')?;
    let number = |text| u64::from_str_radix(text, 16).ok();
    Some(Point {
        epoch: number(epoch)?,
        txid: number(txid)?,
    })
}

/// What a listing sorts a cell by: its prefix ends with this sign.
fn place(cell: &str) -> String {
    format!("{cell}/")
}

/// The cell of a facet, or the cell itself.
fn root_of(stream: &str) -> &str {
    stream.split('/').next().unwrap_or(stream)
}

/// A setting that the start of the node has checked.
fn setting(name: &str, default: u64) -> u64 {
    crate::env_vars::with_default(name, default).unwrap_or(default)
}

// ---- Counters ------------------------------------------------------------------

static PROVEN: AtomicU64 = AtomicU64::new(0);
static POSSIBLE: AtomicU64 = AtomicU64::new(0);
static UNAVAILABLE: AtomicU64 = AtomicU64::new(0);

fn count(kind: Kind, certainty: Option<Certainty>) {
    let counter = match (kind, certainty) {
        (Kind::Unavailable, _) => &UNAVAILABLE,
        (Kind::Loss, Some(Certainty::Proven)) => &PROVEN,
        (Kind::Loss, _) => &POSSIBLE,
    };
    counter.fetch_add(1, Ordering::Relaxed);
}

/// What this process has written since its start, for `/state`.
pub fn counters() -> serde_json::Value {
    let read = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
    serde_json::json!({
        "proven": read(&PROVEN),
        "possible": read(&POSSIBLE),
        "unavailable": read(&UNAVAILABLE),
    })
}

// ---- The objects ---------------------------------------------------------------

/// An object that does not parse is as good as none, so that it stops nobody. The next
/// write replaces it.
async fn read(bucket: &Bucket, key: &str) -> anyhow::Result<Option<(Option<Stored>, String)>> {
    let Some((bytes, token)) = bucket.get(key).await? else {
        return Ok(None);
    };
    let stored = serde_json::from_slice(&bytes);
    if let Err(error) = &stored {
        warn!(key, %error, "an object with cases of lost data is damaged and is skipped");
    }
    Ok(Some((stored.ok(), token)))
}

/// Change an object, and answer it as it was and as it is. `None`: it stays absent.
async fn edit(
    bucket: &Bucket,
    key: &str,
    change: impl Fn(Option<Stored>) -> Option<Stored>,
) -> anyhow::Result<(Option<Stored>, Option<Stored>)> {
    for _ in 0..5 {
        let held = read(bucket, key).await?;
        let (before, token) = held.map_or((None, None), |(held, token)| (held, Some(token)));
        let after = change(before.clone());
        if after == before {
            return Ok((before, after));
        }
        let Some(after) = after else {
            return Ok((before, None));
        };
        let body = serde_json::to_vec(&after)?;
        if bucket.put_cas(key, body, token.as_deref()).await?.is_some() {
            return Ok((before, Some(after)));
        }
    }
    anyhow::bail!("{key} lost every CAS race")
}

/// One page of the cases, by id.
#[derive(Debug, Serialize)]
pub struct Page {
    pub losses: Vec<Case>,
    /// Ask again with this as `after`.
    pub next: Option<String>,
}

/// Read a page. `all` includes the resolved cases. A page can have fewer cases than
/// `limit` and still have a next one.
pub async fn page(
    bucket: &Bucket,
    after: Option<&str>,
    limit: usize,
    all: bool,
) -> anyhow::Result<Page> {
    let mut losses = Vec::new();
    // The last case can lie in the middle of an object.
    let begun = after.map(|id| id.rsplit_once('-').map_or(id, |(name, _)| name));
    let key_of = |name: &str| format!("{PREFIX}{name}.json");
    let from = begun.map(key_of);
    let listed = bucket.list_page(PREFIX, from.as_deref(), limit, None);
    let listed = listed.await.context("list the cases")?;
    let keys = from.into_iter();
    let keys = keys.chain(listed.objects.into_iter().map(|entry| entry.key));
    let reads = keys.map(|key| async move {
        let stored = read(bucket, &key).await?.and_then(|(stored, _)| stored);
        anyhow::Ok((name_of(&key).to_string(), stored))
    });
    let mut reads = futures_util::stream::iter(reads).buffered(OBJECTS);
    let mut last = None;
    while let Some(read) = reads.next().await {
        let (name, stored) = read?;
        for case in stored.map_or(Vec::new(), |stored| stored.cases(&name)) {
            if after.is_some_and(|after| *case.id <= *after) || case.row.resolved && !all {
                continue;
            }
            if losses.len() == limit {
                let next = losses.last().map(|case: &Case| case.id.clone());
                return Ok(Page { losses, next });
            }
            losses.push(case);
        }
        last = Some(format!("{name}-{}", "f".repeat(16)));
    }
    let next = last.filter(|_| listed.truncated);
    Ok(Page { losses, next })
}

fn name_of(key: &str) -> &str {
    let name = key.strip_prefix(PREFIX).unwrap_or(key);
    name.strip_suffix(".json").unwrap_or(name)
}

// ---- Events --------------------------------------------------------------------

/// What there is to write about an event.
#[derive(Clone, Debug)]
pub(crate) enum Work {
    /// A case for each cell that the node had.
    All,
    Some(BTreeSet<String>),
    Rows(Vec<Row>),
    /// The end of the cases that are not proven.
    End,
}

/// Something that happened, and that `by` found.
#[derive(Clone, Debug)]
pub(crate) struct Event {
    kind: Kind,
    reason: Reason,
    source: String,
    by: String,
}

impl Event {
    pub(crate) fn loss(reason: Reason, source: String, by: &str) -> Self {
        let (kind, by) = (Kind::Loss, by.to_string());
        Self {
            kind,
            reason,
            source,
            by,
        }
    }

    pub(crate) fn log_epoch(session: &str, epoch: u64, by: &str) -> Self {
        Self::loss(Reason::LogEpochLost, format!("{session}.e{epoch}"), by)
    }

    /// `cell` does not open.
    fn unavailable(reason: Reason, cell: &str, by: &str) -> Self {
        let kind = Kind::Unavailable;
        Self {
            kind,
            ..Self::loss(reason, cell.to_string(), by)
        }
    }

    /// The names of its objects begin like this.
    fn prefix(&self) -> String {
        let about = format!("{:?}\0{:?}\0{}", self.kind, self.reason, self.source);
        format!("{PREFIX}{}-", short(&about))
    }

    fn key(&self, number: usize) -> String {
        format!("{}{number:04}.json", self.prefix())
    }

    fn object(&self) -> Stored {
        Stored {
            time_ms: now_ms(),
            node: self.by.clone(),
            kind: self.kind,
            reason: self.reason,
            source: self.source.clone(),
            unnamed: false,
            compared: false,
            rows: Vec::new(),
        }
    }

    async fn keys(&self, bucket: &Bucket) -> anyhow::Result<Vec<String>> {
        let page = bucket.list_page(&self.prefix(), None, PAGE, None).await?;
        Ok(page.objects.into_iter().map(|entry| entry.key).collect())
    }

    /// Write rows: each to the one that its cell has, and the others behind them.
    async fn put(&self, bucket: &Bucket, rows: Vec<Row>) -> anyhow::Result<()> {
        self.put_from(bucket, rows, &mut Full::default()).await
    }

    /// The same without the objects that a pass in the order of the listing has behind it.
    async fn put_from(
        &self,
        bucket: &Bucket,
        mut rows: Vec<Row>,
        full: &mut Full,
    ) -> anyhow::Result<()> {
        let cells = rows.iter().filter_map(|row| row.cell.as_deref());
        if let Some(first) = cells.map(place).min() {
            full.pass(&first);
        }
        let mut number = full.behind;
        // The object after the last one is there to take the rest.
        while !rows.is_empty() {
            let room = |held: &Stored| number + 1 == PAGE || held.rows.len() < ROWS;
            let change = |held: Option<Stored>| {
                let mut held = held.unwrap_or_else(|| self.object());
                for row in &rows {
                    let room = room(&held);
                    held.put(row, room);
                }
                Some(held)
            };
            let (before, after) = edit(bucket, &self.key(number), change).await?;
            let after = after.expect("the change answers an object");
            full.saw(number, after.end_if_full());
            for row in &after.rows {
                let known = before
                    .as_ref()
                    .and_then(|before| before.rows.iter().find(|known| known.cell == row.cell));
                let same = |known: &Row| {
                    (known.certainty, known.resolved) == (row.certainty, row.resolved)
                };
                if !known.is_some_and(same) {
                    count(self.kind, row.certainty);
                    warn!(
                        event = "loss_case",
                        kind = ?self.kind,
                        certainty = ?row.certainty,
                        reason = ?self.reason,
                        source = self.source,
                        cell = row.cell,
                        from = row.from,
                        to = row.to,
                        "data is lost or can be, or a cell does not open"
                    );
                }
            }
            rows.retain(|row| !after.has(&row.cell));
            number += 1;
        }
        Ok(())
    }

    /// Say whether the event can concern cells without a row.
    async fn set_unnamed(&self, bucket: &Bucket, unnamed: bool) -> anyhow::Result<()> {
        let change = |held: Option<Stored>| {
            let held = held.unwrap_or_else(|| self.object());
            let unnamed = unnamed && !held.compared;
            Some(Stored { unnamed, ..held })
        };
        edit(bucket, &self.key(0), change).await?;
        Ok(())
    }

    /// Close the open cases, but not the ones that are to `stay`.
    async fn resolve(&self, bucket: &Bucket, stay: impl Fn(&Row) -> bool) -> anyhow::Result<()> {
        for key in self.keys(bucket).await? {
            let change = |held: Option<Stored>| {
                let mut held = held?;
                held.unnamed = false;
                let open = held.rows.iter_mut().filter(|row| !row.resolved);
                open.filter(|row| !stay(row)).for_each(Row::resolve);
                Some(held)
            };
            let (before, after) = edit(bucket, &key, change).await?;
            if before != after {
                info!(event = "loss_cases_resolved", key, "cases are resolved");
            }
        }
        Ok(())
    }

    fn row(&self, cell: &str) -> Row {
        Row::new(
            root_of(cell),
            (self.kind == Kind::Loss).then_some(Certainty::Possible),
        )
    }

    /// The row of a cell that can lack its last rows. `before_ms`: what the bucket got
    /// later does not belong to the end that it lost.
    async fn row_at_the_end(
        &self,
        bucket: &Bucket,
        cell: &str,
        before_ms: u64,
    ) -> anyhow::Result<Row> {
        let end = History::read(bucket, root_of(cell))
            .await?
            .end_before(before_ms);
        Ok(Row {
            from: end.map(|(point, _)| bookmark(point)),
            from_ms: end.and_then(|(_, at)| at),
            ..self.row(cell)
        })
    }

    /// Write the cases of these cells, or say that nobody knows the cells.
    pub(crate) async fn name_some(
        &self,
        ownership: &BucketOwnership,
        cells: impl Iterator<Item = &str>,
    ) {
        let cells: BTreeSet<_> = cells.map(root_of).map(str::to_string).collect();
        self.now_or_later(ownership, Work::Some(cells)).await;
    }

    /// Write what cells lack.
    pub(crate) async fn lacks(&self, ownership: &BucketOwnership, rows: Vec<Row>) {
        self.now_or_later(ownership, Work::Rows(rows)).await;
    }

    /// The disk of the node had every row, so what is not proven is well.
    pub(crate) async fn end(&self, ownership: &BucketOwnership) {
        self.now_or_later(ownership, Work::End).await;
    }

    /// A cell has `through` and lacks the rows up to `last`.
    pub(crate) fn lacking(
        &self,
        (stream, epoch): (&str, u64),
        (through, last): (u64, u64),
        certainty: Certainty,
        kept: Option<String>,
    ) -> Row {
        // The transactions of a facet say nothing about its object.
        let own = root_of(stream) == stream;
        let point = |txid| (own && txid > 0).then(|| bookmark(Point { epoch, txid }));
        Row {
            certainty: Some(certainty),
            from: point(through),
            to: point(last),
            kept,
            ..self.row(stream)
        }
    }

    /// The rows of a follower that came back: `last` of each cell epoch. What the
    /// database lacks of them is lost.
    pub(crate) async fn compare(
        &self,
        bucket: &Bucket,
        ends: BTreeMap<(String, u64), u64>,
        kept: &str,
    ) -> anyhow::Result<()> {
        // One object after the other, and only what is asked for stays in memory.
        let asked: BTreeSet<_> = ends.keys().map(|(stream, _)| root_of(stream)).collect();
        let mut known = BTreeMap::new();
        let mut unnamed = false;
        for key in self.keys(bucket).await? {
            let Some((Some(stored), _)) = read(bucket, &key).await? else {
                continue;
            };
            unnamed |= stored.unnamed;
            let rows = stored.rows.into_iter();
            let rows = rows.filter_map(|row| Some((row.cell?, row.from)));
            known.extend(rows.filter(|(cell, _)| asked.contains(cell.as_str())));
        }
        let mut lacking = Vec::new();
        for ((stream, epoch), last) in ends {
            // A leader that lives lost the rows of one cell. It has those of the others,
            // whose layout in the bucket can be behind for a while.
            let row = known.get(root_of(&stream));
            if row.is_none() && !unnamed {
                continue;
            }
            // No owner writes in this epoch any more, but it can be gone since.
            let files = client(bucket, &stream, epoch).ltx_files_by_level().await?;
            let listed = files.iter().flatten().map(|file| file.max_txid.0).max();
            let own = root_of(&stream) == stream;
            let from = row
                .filter(|_| own)
                .map(|from| from.as_deref().and_then(point_of));
            let (through, certainty) = match (from, listed) {
                // The database went on from a later epoch, so it had all of this one.
                (Some(Some(from)), _) if from.epoch > epoch => continue,
                (Some(Some(from)), _) if from.epoch == epoch => {
                    (from.txid.max(listed.unwrap_or(0)), Certainty::Proven)
                }
                // Nothing of this epoch was in the bucket.
                (Some(_), _) => (listed.unwrap_or(0), Certainty::Proven),
                (None, Some(listed)) => (listed, Certainty::Proven),
                (None, None) => (0, Certainty::Possible),
            };
            if through < last {
                let kept = Some(kept.to_string());
                lacking.push(self.lacking((&stream, epoch), (through, last), certainty, kept));
            }
        }
        self.put(bucket, lacking).await
    }

    /// Every row that can be missing was compared, so what is not proven is well. A pass
    /// that still names the cells sees that before its end.
    pub(crate) async fn resolve_the_rest(&self, bucket: &Bucket) -> anyhow::Result<()> {
        // Also when no case is there yet: another node can still have it to write.
        let compared = |held: Option<Stored>| {
            let held = held.unwrap_or_else(|| self.object());
            let compared = true;
            Some(Stored { compared, ..held })
        };
        edit(bucket, &self.key(0), compared).await?;
        self.resolve_what_is_not_proven(bucket).await
    }

    async fn resolve_what_is_not_proven(&self, bucket: &Bucket) -> anyhow::Result<()> {
        self.resolve(bucket, |row| row.is_proven() || row.to.is_some())
            .await
    }

    /// Give each cell of the node that lost something a case. Until all of them have
    /// one, the event says so.
    ///
    /// The caller keeps the cells closed until this returns.
    pub(crate) async fn name_all(&self, ownership: &BucketOwnership) {
        self.now_or_later(ownership, Work::All).await;
    }

    /// Write a case, or after `CELLD_LOSS_NAMES_MS` leave it to the watch. This has no
    /// error: a case is worth less than an open cell, and a store can refuse these
    /// writes alone. The record beside the log says of the loss as well.
    async fn now_or_later(&self, ownership: &BucketOwnership, work: Work) {
        let wait = Duration::from_millis(setting("CELLD_LOSS_NAMES_MS", 5_000));
        // A recovery can come here for each of its cells, and waits only once. What it
        // writes later stays in its order too.
        let why = if ownership.watch().is_late() {
            "others wait already".to_string()
        } else {
            let now = self.carry_out(ownership.bucket_ref(), &work, u64::MAX);
            match crate::asyncrt::timeout(wait, now).await {
                Ok(Ok(_)) => return,
                Ok(Err(error)) => format!("{error:#}"),
                Err(_) => "it took too long".to_string(),
            }
        };
        error!(
            event = "loss_case_late",
            reason = ?self.reason,
            source = self.source,
            why,
            "data is lost or can be, and not every cell has its case yet; the cells open all \
             the same, and this node goes on with the cases"
        );
        ownership.watch().later(self.clone(), work, now_ms());
    }

    /// False when the cells opened before all of them had a case. They can do so from
    /// `opened_ms` on.
    async fn carry_out(
        &self,
        bucket: &Bucket,
        work: &Work,
        opened_ms: u64,
    ) -> anyhow::Result<bool> {
        match work {
            Work::All => {
                self.set_unnamed(bucket, true).await?;
                let all = self.name_cells(bucket, opened_ms).await?;
                self.set_unnamed(bucket, !all).await?;
                if !all {
                    count(self.kind, Some(Certainty::Possible));
                }
                return Ok(all);
            }
            Work::Some(cells) if cells.is_empty() => {
                self.set_unnamed(bucket, true).await?;
                count(self.kind, Some(Certainty::Possible));
            }
            Work::Some(cells) => {
                let before_ms = opened_ms.saturating_sub(CLOCKS_MS);
                let mut rows = Vec::with_capacity(cells.len());
                for cell in cells {
                    rows.push(self.row_at_the_end(bucket, cell, before_ms).await?);
                }
                self.put(bucket, rows).await?;
            }
            Work::Rows(rows) => self.put(bucket, rows.clone()).await?,
            Work::End => self.resolve_the_rest(bucket).await?,
        }
        Ok(true)
    }

    /// True when each cell that the node had has a case. From `opened_ms` on the cells can
    /// open, and the record of one that did does not say who had it before. A failure of
    /// the store ends the pass only at its end, so the next one has less to do.
    async fn name_cells(&self, bucket: &Bucket, opened_ms: u64) -> anyhow::Result<bool> {
        if self.is_compared(bucket).await? {
            return Ok(true);
        }
        let named = self.name_each(bucket, opened_ms).await;
        // A follower came back meanwhile, and its rows spoke for all cells.
        if self.is_compared(bucket).await? {
            self.resolve_what_is_not_proven(bucket).await?;
            return Ok(true);
        }
        named
    }

    async fn is_compared(&self, bucket: &Bucket) -> anyhow::Result<bool> {
        let held = read(bucket, &self.key(0)).await?;
        Ok(held.is_some_and(|(held, _)| held.is_some_and(|held| held.compared)))
    }

    async fn name_each(&self, bucket: &Bucket, opened_ms: u64) -> anyhow::Result<bool> {
        let mut full = Full::default();
        let before_ms = opened_ms.saturating_sub(CLOCKS_MS);
        let (mut all, mut failed) = (true, None);
        let mut token = None;
        loop {
            let page = bucket.common_prefixes_page("cells/", None, token, PAGE);
            let page = page.await.context("list the cells")?;
            let cells = crate::cell_cli::cell_scopes_from_prefixes(page.prefixes, None, None);
            let looks = cells.map(|cell| async move {
                Ok(match owner_of(bucket, &cell).await? {
                    // It was made since.
                    Look::Owned {
                        epoch: ..=1,
                        written_ms,
                        ..
                    } if written_ms >= before_ms => None,
                    Look::Owned { written_ms, .. } if written_ms >= before_ms => Some(None),
                    // The source of such an event begins with `<node>/`.
                    Look::Owned { node, .. } if node == root_of(&self.source) => {
                        Some(Some(self.row_at_the_end(bucket, &cell, before_ms).await?))
                    }
                    Look::Owned { .. } | Look::Absent => None,
                    Look::Damaged => Some(None),
                })
            });
            let mut looks = futures_util::stream::iter(looks).buffer_unordered(TOGETHER);
            let mut rows = Vec::new();
            while let Some(look) = looks.next().await {
                let look: anyhow::Result<Option<Option<Row>>> = look;
                match look {
                    Ok(None) => {}
                    Ok(Some(None)) => all = false,
                    Ok(Some(Some(row))) => rows.push(row),
                    Err(error) => failed = Some(error),
                }
            }
            drop(looks);
            self.put_from(bucket, rows, &mut full).await?;
            token = page.page_token;
            if token.is_none() {
                return failed.map_or(Ok(all), Err);
            }
        }
    }
}

/// The full objects of an event that a pass over the cells has met.
#[derive(Default)]
struct Full {
    /// How many of the first objects have only cells before the ones that come now.
    behind: usize,
    /// The place of the last cell of each one after them.
    ends: BTreeMap<usize, String>,
}

impl Full {
    fn saw(&mut self, number: usize, end: Option<String>) {
        self.ends.extend(end.map(|end| (number, end)));
    }

    /// The cells from the place `first` on come now.
    fn pass(&mut self, first: &str) {
        while self
            .ends
            .get(&self.behind)
            .is_some_and(|end| **end < *first)
        {
            self.ends.remove(&self.behind);
            self.behind += 1;
        }
    }
}

/// The record of the owner of a cell.
enum Look {
    Owned {
        node: String,
        epoch: u64,
        written_ms: u64,
    },
    Absent,
    Damaged,
}

async fn owner_of(bucket: &Bucket, cell: &str) -> anyhow::Result<Look> {
    #[derive(Deserialize)]
    struct Owner {
        node: String,
        epoch: u64,
    }
    let key = format!("cells/{cell}/own.json");
    let Some((bytes, written_ms)) = bucket.get_dated(&key).await? else {
        return Ok(Look::Absent);
    };
    Ok(match serde_json::from_slice(&bytes) {
        Ok(Owner { node, epoch }) => Look::Owned {
            node,
            epoch,
            written_ms,
        },
        Err(error) => {
            warn!(key, %error, "the record of an owner is damaged");
            Look::Damaged
        }
    })
}

#[cfg(test)]
#[path = "losses_tests.rs"]
mod tests;
