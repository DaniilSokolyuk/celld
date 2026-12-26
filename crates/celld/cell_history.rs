// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! `celld cell history`: the points to which a cell can go back.
//!
//! The end of each object of the history is a point. The header of the object has the
//! time of its last transaction, also after objects were merged. The bucket says when the
//! object was written, which is never earlier. So a point of a time is found with one
//! listing and a few headers, and no node has to have the cell open.
//!
//! A pair has its last transactions in bundles, where each of them is a point.

use std::collections::BTreeMap;
use std::sync::Arc;

use anyhow::{bail, ensure, Context};
use celld_ltx::client::epochs::EpochChain;
use celld_ltx::client::object_store::{list_stream, ObjectStoreConfig};
use celld_ltx::client::Levels;
use celld_ltx::ltx::{FileInfo, Header, HEADER_SIZE};
use celld_ltx::object_store::path::Path;
use celld_ltx::{
    replica, BundleFetcher, BundleOverlayClient, ObjectStoreClient, ReplicaClient as _, TXID,
};
use futures_util::{StreamExt as _, TryStreamExt as _};

use crate::bucket::Bucket;
use crate::cell_restore::Point;
use crate::cli_options::{FleetFlags, FLEET_HELP};
use crate::cli_output::{Format, Output, Record};
use crate::ltx_repl::LtxRepl;
use crate::node_log::cell_rows::{self, CellRow, Rows};

/// How many epochs are listed at once, when they are too many for one listing.
const LISTS: usize = 16;

/// The text of a point. An earlier point of a cell is also the smaller text.
impl std::fmt::Display for Point {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:016x}-{:016x}", self.epoch, self.txid)
    }
}

impl std::str::FromStr for Point {
    type Err = anyhow::Error;

    fn from_str(text: &str) -> anyhow::Result<Self> {
        let number = |text: &str| {
            let digits = text.len() == 16 && text.bytes().all(|b| b.is_ascii_hexdigit());
            let number = digits.then(|| u64::from_str_radix(text, 16).ok()).flatten();
            number.filter(|number| *number > 0)
        };
        let point = text.split_once('-').and_then(|(epoch, txid)| {
            let (epoch, txid) = (number(epoch)?, number(txid)?);
            Some(Point { epoch, txid })
        });
        point.with_context(|| format!("{text:?} is not a bookmark of celld cell history"))
    }
}

/// The objects that the bucket has of one cell.
pub(crate) struct History<'a> {
    store: &'a Bucket,
    scope: &'a str,
    pub(crate) epochs: BTreeMap<u64, Levels>,
    /// The transactions of an epoch that only bundles have.
    bundled: BTreeMap<u64, Arc<Rows>>,
}

/// The objects of an epoch, with the transactions that only bundles have.
pub(crate) type Client = BundleOverlayClient<ObjectStoreClient>;

impl<'a> History<'a> {
    pub(crate) async fn read(store: &'a Bucket, scope: &'a str) -> anyhow::Result<Self> {
        let path = format!("{}cells/{scope}/ltx", store.prefix);
        let listed = list_stream(store.store.as_ref(), &path).await?;
        let epochs = futures_util::stream::iter(listed)
            .map(|(epoch, levels)| async move {
                let levels = match levels {
                    Some(levels) => levels,
                    None => client(store, scope, epoch).ltx_files_by_level().await?,
                };
                anyhow::Ok((epoch, levels))
            })
            .buffer_unordered(LISTS)
            .try_collect()
            .await?;
        Ok(Self {
            store,
            scope,
            epochs,
            bundled: BTreeMap::new(),
        })
    }

    /// [`Self::read`], with the transactions that only the bundles of the owner have.
    pub(crate) async fn read_all(
        store: &'a Bucket,
        scope: &'a str,
        reads: &(dyn Fn(usize) + Sync),
    ) -> anyhow::Result<Self> {
        // First the bundles: what one has can come under the cell meanwhile, and then it
        // goes from there.
        let rows = cell_rows::of_owner(store, scope, reads).await?;
        let mut history = Self::read(store, scope).await?;
        history.add(rows);
        Ok(history)
    }

    /// [`Self::read`] at the node that has the cell open at `epoch`. Its index names the
    /// bundles, so none is searched.
    pub(crate) async fn read_open(
        store: &'a Bucket,
        scope: &'a str,
        ltx: &LtxRepl,
        epoch: u64,
    ) -> anyhow::Result<Self> {
        let rows = ltx.bundled_rows(scope, epoch).await?;
        let mut history = Self::read(store, scope).await?;
        let rows = rows.into_iter().map(|located| CellRow {
            located,
            written: None,
        });
        history.add(rows.collect());
        Ok(history)
    }

    /// Add the rows that go on where the objects of an epoch end.
    pub(crate) fn add(&mut self, rows: Vec<CellRow>) {
        let mut epochs: BTreeMap<u64, Vec<CellRow>> = BTreeMap::new();
        for row in rows {
            let epoch = epochs.entry(row.located.row.cell_epoch).or_default();
            epoch.push(row);
        }
        for (epoch, rows) in epochs {
            let levels = self
                .epochs
                .entry(epoch)
                .or_insert_with(|| vec![Vec::new(); replica::SNAPSHOT_LEVEL as usize + 1]);
            let end = levels.iter().flatten().map(|file| file.max_txid.0).max();
            let end = end.unwrap_or(0);
            let rows: Vec<_> = rows
                .into_iter()
                .filter(|row| row.located.row.txid > end)
                .collect();
            levels[0].extend(rows.iter().map(|row| FileInfo {
                level: 0,
                min_txid: row.located.row.txid(),
                max_txid: row.located.row.txid(),
                pre_apply_checksum: Default::default(),
                post_apply_checksum: Default::default(),
                size: row.located.row.len as i64,
                created_at: row.written,
            }));
            let rows = Rows {
                bucket: self.store.clone(),
                rows: rows.into_iter().map(|row| row.located).collect(),
            };
            self.bundled.insert(epoch, Arc::new(rows));
        }
    }

    fn client(&self, epoch: u64) -> Client {
        let rows = self.bundled.get(&epoch).cloned();
        let rows = rows.map(|rows| rows as Arc<dyn BundleFetcher>);
        BundleOverlayClient::new(client(self.store, self.scope, epoch), rows)
    }

    /// The chain that ends with transaction `last` of the newest epoch up to `upto`.
    pub(crate) async fn chain(
        &self,
        upto: u64,
        last: u64,
    ) -> celld_ltx::Result<EpochChain<Client>> {
        let epochs = self.epochs.range(..=upto);
        let epochs = epochs.map(|(epoch, levels)| {
            let client = self.client(*epoch);
            (*epoch, client, Some(levels.clone()))
        });
        EpochChain::build_listed(epochs.collect(), TXID(last)).await
    }

    /// The last transaction of the newest epoch.
    pub(crate) async fn end(&self) -> anyhow::Result<Point> {
        let whole = self.chain(u64::MAX, u64::MAX).await;
        let whole = whole.context("read the cell's history")?;
        Ok(Point {
            epoch: whole.spans().last().map_or(0, |(epoch, _)| *epoch),
            txid: whole.max_txid().0,
        })
    }

    /// Whether the newest epoch goes on with the objects of `epoch`.
    pub(crate) async fn goes_through(&self, epoch: u64) -> anyhow::Result<bool> {
        let whole = self.chain(u64::MAX, u64::MAX).await?;
        Ok(whole.spans().iter().any(|(span, _)| *span == epoch))
    }

    /// The last transaction of the epoch before this one.
    pub(crate) fn last_before(&self, epoch: u64) -> Option<Point> {
        let mut earlier = self.epochs.range(..epoch).rev();
        earlier.find_map(|(epoch, levels)| {
            let last = levels.iter().flatten().map(|file| file.max_txid.0).max()?;
            Some(Point {
                epoch: *epoch,
                txid: last,
            })
        })
    }

    /// The objects that end at the points of an epoch, the earliest first.
    fn ends(&self, epoch: u64) -> Vec<&FileInfo> {
        let Some(levels) = self.epochs.get(&epoch) else {
            return Vec::new();
        };
        // What an owner wrote after the next one went on from its cut was never
        // acknowledged. An epoch that began with the whole database counts from one again
        // and names no cut: there such a transaction can be a point. Its caller was told
        // that the outcome is unknown.
        let next = self.epochs.range(epoch + 1..).next();
        let cut = next.and_then(|(_, levels)| went_on_at(levels));
        let cut = cut.unwrap_or(u64::MAX);
        let files = levels.iter().flatten().filter(|file| file.max_txid.0 < cut);
        let mut ends = BTreeMap::new();
        for file in files {
            // The lowest level comes first. It has the time of the write, and a snapshot
            // that ends there has the time when it was made.
            ends.entry(file.max_txid).or_insert(file);
        }
        ends.into_values().collect()
    }

    async fn header(&self, epoch: u64, file: &FileInfo) -> anyhow::Result<Header> {
        let client = self.client(epoch);
        let (min, max) = (file.min_txid, file.max_txid);
        let bytes = client.read_range(file.level, min, max, 0, HEADER_SIZE as u64);
        Ok(Header::parse(&bytes.await?)?)
    }

    /// The last point of the history, or the last one that is not later than `at_ms`.
    pub(crate) async fn point(&self, at_ms: Option<i64>) -> anyhow::Result<Option<Found>> {
        let epochs: Vec<_> = self.epochs.keys().copied().collect();
        let mut at = epochs.len();
        if let Some(at_ms) = at_ms {
            // An object that was in the bucket by then is not later than that. The point
            // is in its epoch, or in one after it whose objects came later.
            let known = |epoch: &u64| {
                self.ends(*epoch).iter().any(|file| {
                    let written = file
                        .created_at
                        .and_then(|time| time.duration_since(std::time::UNIX_EPOCH).ok());
                    written.is_some_and(|written| written.as_millis() as i64 <= at_ms)
                })
            };
            at = epochs.iter().rposition(known).map_or(0, |known| known + 1);
            while let Some(epoch) = epochs.get(at) {
                if let Some(first) = self.ends(*epoch).first() {
                    if self.header(*epoch, first).await?.timestamp > at_ms {
                        break;
                    }
                }
                at += 1;
            }
        }
        for epoch in epochs[..at].iter().rev() {
            let ends = self.ends(*epoch);
            let mut upto = ends.len();
            if let Some(at_ms) = at_ms {
                let mut from = 0;
                while from < upto {
                    let middle = (from + upto) / 2;
                    match self.header(*epoch, ends[middle]).await?.timestamp <= at_ms {
                        true => from = middle + 1,
                        false => upto = middle,
                    }
                }
            }
            for end in ends[..upto].iter().rev() {
                if let Some(found) = self.found(*epoch, end).await? {
                    return Ok(Some(found));
                }
            }
        }
        Ok(None)
    }

    /// The first point that a cell can go back to.
    async fn earliest(&self) -> anyhow::Result<Option<Found>> {
        // Each plan begins with an object that begins with transaction 1. Epoch GC that has
        // not ended leaves objects before the first one, and to try each costs requests.
        let begins = self.epochs.iter().find_map(|(epoch, levels)| {
            let whole = levels.iter().flatten();
            let whole = whole.filter(|file| file.min_txid == TXID(1));
            Some((*epoch, whole.map(|file| file.max_txid).min()?))
        });
        let Some((first, begins)) = begins else {
            return Ok(None);
        };
        for epoch in self.epochs.range(first..).map(|(epoch, _)| epoch) {
            let ends = self.ends(*epoch).into_iter();
            for end in ends.filter(|end| *epoch > first || end.max_txid >= begins) {
                if let Some(found) = self.found(*epoch, end).await? {
                    return Ok(Some(found));
                }
            }
        }
        Ok(None)
    }

    /// The point at the end of an object, if the bucket still has all that is before it.
    async fn found(&self, epoch: u64, end: &FileInfo) -> anyhow::Result<Option<Found>> {
        let point = Point {
            epoch,
            txid: end.max_txid.0,
        };
        if self.plan(point).await?.is_none() {
            return Ok(None);
        }
        let header = self.header(epoch, end).await?;
        Ok(Some(Found {
            point,
            at_ms: header.timestamp,
            bytes: u64::from(header.commit) * u64::from(header.page_size),
        }))
    }

    /// The objects that make the database at a point, or none if some are gone.
    ///
    /// All listings are here, but the chain asks the bucket for the header of an object that
    /// went on from another epoch. If the bucket refuses that, the point can well be there.
    pub(crate) async fn plan(
        &self,
        to: Point,
    ) -> anyhow::Result<Option<(EpochChain<Client>, Vec<FileInfo>)>> {
        let planned = async {
            let chain = self.chain(to.epoch, to.txid).await?;
            let plan = replica::calc_restore_plan(&chain, TXID(to.txid)).await?;
            Ok((chain, plan))
        };
        let (chain, plan) = match planned.await {
            Ok(planned) => planned,
            Err(celld_ltx::Error::TxNotAvailable) => return Ok(None),
            Err(error) => {
                let error: celld_ltx::Error = error;
                return Err(anyhow::Error::new(error).context(format!("read what makes {to}")));
            }
        };
        let is_of_epoch = chain.spans().last().map(|(epoch, _)| *epoch) == Some(to.epoch);
        let from = plan.first().map(|file| file.min_txid);
        let end = plan.last().map(|file| file.max_txid);
        let is_whole = (from, end) == (Some(TXID(1)), Some(TXID(to.txid)));
        Ok((is_of_epoch && is_whole).then_some((chain, plan)))
    }

    fn bytes(&self) -> u64 {
        let files = self
            .epochs
            .values()
            .flat_map(|levels| levels.iter().flatten());
        files
            .map(|file| u64::try_from(file.size).unwrap_or(0))
            .sum()
    }
}

/// The first transaction of an epoch that goes on with the one before it.
///
/// The objects of several epochs begin further down, and do not count: a snapshot, and
/// the fold of a long chain.
fn went_on_at(levels: &Levels) -> Option<u64> {
    let own = levels.iter().flatten();
    let own = own.filter(|file| file.level < crate::chain_end::FOLD_LEVEL);
    let first = own.map(|file| file.min_txid.0).min();
    first.filter(|first| *first > 1)
}

pub(crate) fn client(store: &Bucket, scope: &str, epoch: u64) -> ObjectStoreClient {
    ObjectStoreClient::with_store(
        ObjectStoreConfig {
            bucket: store.name.clone(),
            path: format!("{}cells/{scope}/ltx/e{epoch}", store.prefix),
            ..Default::default()
        },
        store.store.clone(),
    )
}

/// A point that a cell can go back to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Found {
    pub point: Point,
    /// When its last transaction was made.
    pub at_ms: i64,
    /// The size of the database there.
    pub bytes: u64,
}

impl Found {
    fn json(&self) -> serde_json::Value {
        serde_json::json!({
            "bookmark": self.point.to_string(),
            "epoch": self.point.epoch,
            "txid": self.point.txid,
            "at": time(self.at_ms),
            "at_ms": self.at_ms,
            "bytes": self.bytes,
        })
    }
}

fn time(at_ms: i64) -> String {
    let time = chrono::DateTime::from_timestamp_millis(at_ms).unwrap_or_default();
    time.to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
}

/// What `celld cell history` says of a cell.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Answer {
    pub scope: String,
    /// None when the history begins after the time that was asked for.
    pub point: Option<Found>,
    pub earliest: Found,
    /// The size of all objects of the history, without those of facets.
    pub history_bytes: u64,
    pub has_facets: bool,
}

impl Record for Answer {
    fn json(&self) -> serde_json::Value {
        serde_json::json!({
            "scope": self.scope,
            "point": self.point.map(|found| found.json()),
            "earliest": self.earliest.json(),
            "history_bytes": self.history_bytes,
            "has_facets": self.has_facets,
        })
    }

    fn text(&self) -> std::borrow::Cow<'_, str> {
        let point = self.point.map(|found| {
            format!(
                "{} at {}, {} bytes",
                found.point,
                time(found.at_ms),
                found.bytes
            )
        });
        format!(
            "{}\nearliest: {} at {}\nhistory: {} bytes",
            point.unwrap_or_else(|| "no point: the history begins later".into()),
            self.earliest.point,
            time(self.earliest.at_ms),
            self.history_bytes
        )
        .into()
    }
}

/// How large the database of a cell and its history are, as the objects under the cell say
/// it. None: it has no object yet.
pub(crate) async fn sizes(store: &Bucket, scope: &str) -> anyhow::Result<Option<(u64, u64)>> {
    let history = History::read(store, scope).await?;
    if history.bytes() == 0 {
        return Ok(None);
    }
    let last = history.point(None).await?;
    Ok(last.map(|last| (last.bytes, history.bytes())))
}

/// The last point of a cell, or the last one that is not later than `at_ms`.
pub async fn history(store: &Bucket, scope: &str, at_ms: Option<i64>) -> anyhow::Result<Answer> {
    let reads = |bundles| {
        eprintln!("celld: reading the index of {bundles} bundles of the node that has the cell");
    };
    let history = History::read_all(store, scope, &reads).await?;
    history.answer(at_ms).await
}

/// [`history`] at the node that has the cell open at `epoch`, with all that is committed.
pub async fn of_open_cell(
    replication: &crate::ltx_replication::Replication,
    store: &Bucket,
    scope: &str,
    epoch: u64,
    at_ms: Option<i64>,
) -> anyhow::Result<Answer> {
    let ltx = replication.ltx();
    ltx.in_the_bucket(scope, epoch).await?;
    let history = History::read_open(store, scope, &ltx, epoch).await?;
    history.answer(at_ms).await
}

impl History<'_> {
    pub(crate) async fn answer(&self, at_ms: Option<i64>) -> anyhow::Result<Answer> {
        let (history, store, scope) = (self, self.store, self.scope);
        let earliest = history.earliest().await?;
        let earliest = earliest.with_context(|| format!("the bucket has no history of {scope}"))?;
        let facets = Path::from(format!("{}cells/{scope}/facets", store.prefix));
        let facets = store.store.list_with_delimiter(Some(&facets)).await?;
        Ok(Answer {
            scope: scope.to_string(),
            point: history.point(at_ms).await?,
            earliest,
            history_bytes: history.bytes(),
            has_facets: !facets.common_prefixes.is_empty(),
        })
    }
}

#[derive(Debug, PartialEq, Eq)]
struct Options {
    fleet: FleetFlags,
    scope: String,
    at_ms: Option<i64>,
    json: bool,
}

/// A time as wrangler takes it for D1 Time Travel: with a date, or as a Unix time, where ten
/// digits are seconds and other numbers milliseconds.
pub fn parse_time(text: &str) -> anyhow::Result<i64> {
    if let Ok(number) = text.parse::<i64>() {
        let seconds = text.len() == 10;
        return Ok(if seconds { number * 1000 } else { number });
    }
    let time = chrono::DateTime::parse_from_rfc3339(text);
    let time = time.with_context(|| {
        format!("a time is given such as 2026-01-31T12:00:00Z, or a Unix time, not {text:?}")
    })?;
    Ok(time.timestamp_millis())
}

fn options(arguments: Vec<String>) -> anyhow::Result<Option<Options>> {
    let (mut fleet, mut json) = (FleetFlags::default(), false);
    let (mut scope, mut at_ms) = (None, None);
    let mut arguments = arguments.into_iter();
    while let Some(argument) = arguments.next() {
        let mut value = |option: &str| {
            let value = arguments.next();
            value.with_context(|| format!("{option} requires a value"))
        };
        match argument.as_str() {
            "-h" | "--help" => return Ok(None),
            "--json" => json = true,
            "--timestamp" => at_ms = Some(parse_time(&value("--timestamp")?)?),
            other if fleet.consume(other, &mut value)? => {}
            other if other.starts_with('-') || scope.is_some() => {
                bail!("unknown cell history option: {other}")
            }
            other => {
                ensure!(
                    celld_logic::cell::valid_cell_scope(other),
                    "celld cell history takes a cell scope as `celld cell list` prints it, not {other:?}"
                );
                scope = Some(other.to_string());
            }
        }
    }
    Ok(Some(Options {
        fleet,
        scope: scope.context("celld cell history takes a cell scope")?,
        at_ms,
        json,
    }))
}

pub(crate) async fn run(arguments: Vec<String>) -> anyhow::Result<()> {
    let Some(options) = options(arguments)? else {
        return Output::new(Format::Text).help(&format!(
            r#"Print a point that a cell can go back to, with `celld cell restore`.

USAGE:
  celld cell history SCOPE [--timestamp TIME] --bucket [s3://|gs://|az://]NAME[/PREFIX] [OPTIONS]

Without --timestamp the point is the last one that the bucket has. The command reads the
bucket alone: no node has to run, and nothing is written.

OPTIONS:
  --timestamp TIME    The last point that is not later: 2026-01-31T12:00:00Z,
                      or a Unix time. Ten digits are seconds, other numbers
                      milliseconds, as wrangler reads them
  --json              Print one JSON object
{FLEET_HELP}
  -h, --help          Show this help"#
        ));
    };
    let store = options.fleet.resolve("celld cell history")?.open().await?;
    let answer = history(&store, &options.scope, options.at_ms).await?;
    let mut out = Output::new(match options.json {
        true => Format::Json,
        false => Format::Text,
    });
    out.row(&answer)?;
    out.finish()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_time_is_read_as_wrangler_does() {
        for (text, at_ms) in [
            ("2023-07-09T17:31:11Z", 1_688_923_871_000),
            ("2023-07-09T19:31:11.250+02:00", 1_688_923_871_250),
            ("1688923871", 1_688_923_871_000),
            ("1688923871250", 1_688_923_871_250),
        ] {
            assert_eq!(parse_time(text).unwrap(), at_ms, "{text}");
        }
        for text in ["", "yesterday", "2023-07-09"] {
            assert!(parse_time(text).is_err(), "{text}");
        }
    }

    #[test]
    fn only_the_own_objects_of_an_epoch_say_where_it_went_on() {
        let levels = |files: &[(i32, u64, u64)]| -> Levels {
            let mut levels = vec![Vec::new(); replica::SNAPSHOT_LEVEL as usize + 1];
            for (level, min, max) in files {
                levels[*level as usize].push(FileInfo {
                    level: *level,
                    min_txid: TXID(*min),
                    max_txid: TXID(*max),
                    pre_apply_checksum: Default::default(),
                    post_apply_checksum: Default::default(),
                    size: 1,
                    created_at: None,
                });
            }
            levels
        };
        let (snapshot, fold) = (replica::SNAPSHOT_LEVEL, crate::chain_end::FOLD_LEVEL);
        assert_eq!(went_on_at(&levels(&[(0, 8, 8), (1, 8, 20)])), Some(8));
        assert_eq!(
            went_on_at(&levels(&[(0, 8, 8), (snapshot, 1, 20)])),
            Some(8)
        );
        assert_eq!(went_on_at(&levels(&[(0, 8, 8), (fold, 3, 20)])), Some(8));
        assert_eq!(went_on_at(&levels(&[(0, 1, 1), (0, 2, 2)])), None);
        assert_eq!(went_on_at(&levels(&[(snapshot, 1, 20)])), None);
    }
}
