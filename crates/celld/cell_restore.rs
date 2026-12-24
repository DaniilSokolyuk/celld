// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! `celld cell restore` — put a cell's database back to one of its
//! transactions.
//!
//! The history stays as it is. The database at the point becomes one snapshot
//! that opens an epoch of its own above every other, so the next owner starts
//! from it, and what was there before stays below: the point before the
//! restore is a point to restore to.
//!
//! The command owns nothing while it works. It takes an epoch from the cell's
//! ownership record while nobody has the cell, and it reads the record again
//! after the snapshot is in the store. An owner that came between the two is
//! an epoch above, whatever it opened, so a restore that says it is done is
//! what the next request reads.

use anyhow::{bail, ensure, Context};
use celld_ltx::client::epochs::EpochChain;
use celld_ltx::client::object_store::ObjectStoreConfig;
use celld_ltx::object_store::path::Path;
use celld_ltx::{replica, LtxHost, ObjectStoreClient, ReplicaClient as _, TXID};

use crate::bucket::Bucket;
use crate::cli_options::{FleetFlags, FLEET_HELP};
use crate::cli_output::{Format, Output, Record};
use crate::ownership_store::{read_free_owner, take_free_epoch, FreeOwner};

/// How long the command waits for a record that a node is about to give up.
const RELEASE_LOOKS: u32 = 10;
const RELEASE_LOOK_EVERY: std::time::Duration = std::time::Duration::from_millis(200);

/// A transaction of a cell: `txid` in the chain that ends with `epoch`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Point {
    pub epoch: u64,
    pub txid: u64,
}

/// What a restore did.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Restored {
    pub scope: String,
    /// The cell from now on.
    pub now: Point,
    /// The cell as it was: restore to it to undo.
    pub before: Point,
    pub objects: usize,
    /// The size of the snapshot object.
    pub bytes: u64,
    /// The cell has facets, and they are as they were.
    pub facets_left: bool,
}

impl Record for Restored {
    fn json(&self) -> serde_json::Value {
        let point = |p: Point| serde_json::json!({ "epoch": p.epoch, "txid": p.txid });
        serde_json::json!({
            "scope": self.scope,
            "now": point(self.now),
            "before": point(self.before),
            "objects": self.objects,
            "bytes": self.bytes,
            "facets_left": self.facets_left,
        })
    }

    fn text(&self) -> std::borrow::Cow<'_, str> {
        let facets = match self.facets_left {
            true => "; its facets are as they were",
            false => "",
        };
        format!(
            "{} is restored: epoch {} transaction {}; before: epoch {} transaction {}{facets}",
            self.scope, self.now.epoch, self.now.txid, self.before.epoch, self.before.txid
        )
        .into()
    }
}

/// Restores `scope`, which no node may have open, to `to`. A cell with facets
/// is refused.
pub async fn restore(store: &Bucket, scope: &str, to: Point) -> anyhow::Result<Restored> {
    restore_with(store, scope, to, false).await
}

/// [`restore`], which with `root_only` leaves the facets of the cell as they
/// are.
///
/// A facet is a stream with transactions of its own, and the bucket does not
/// say which of them belong to one of its object: an object and its facets
/// commit apart, and a fold or a snapshot joins the transactions of one stream
/// alone. A deleted facet has no history at all. So no point of the object
/// names a state of the whole, and only the operator can know that the parts
/// still fit.
pub async fn restore_with(
    store: &Bucket,
    scope: &str,
    to: Point,
    root_only: bool,
) -> anyhow::Result<Restored> {
    let mut waited = 0;
    let free = loop {
        match read_free_owner(store, scope).await? {
            FreeOwner::Free { epoch, etag } => break (epoch, etag),
            // An eviction with `?release` answers before it writes the record.
            FreeOwner::Held { .. } if waited < RELEASE_LOOKS => {
                waited += 1;
                crate::asyncrt::sleep(RELEASE_LOOK_EVERY).await;
            }
            FreeOwner::Held { node } => {
                bail!("node {node} has {scope}: evict it with ?release first; nothing is changed")
            }
            FreeOwner::Absent => bail!("there is no cell {scope} in this bucket"),
        }
    };
    // The compare-and-swap below proves that no owner added one since.
    let facets = Path::from(format!("{}cells/{scope}/facets", store.prefix));
    let facets = store.store.list_with_delimiter(Some(&facets)).await?;
    let facets = facets.common_prefixes.len();
    ensure!(
        facets == 0 || root_only,
        "{scope} has {facets} facet(s), whose databases would stay as they are now; nothing is \
         changed. Pass --root-only if the object can live with that"
    );
    let client = |epoch: u64| {
        ObjectStoreClient::with_store(
            ObjectStoreConfig {
                bucket: store.name.clone(),
                path: format!("{}cells/{scope}/ltx/e{epoch}", store.prefix),
                ..Default::default()
            },
            store.store.clone(),
        )
    };
    let path = format!("{}cells/{scope}/ltx", store.prefix);
    let epochs = celld_ltx::client::object_store::list_stream(store.store.as_ref(), &path).await?;
    let chain = |upto: u64, last: u64| {
        let below = epochs.iter().filter(|(epoch, _)| *epoch <= upto);
        let below = below.map(|(epoch, files)| (*epoch, client(*epoch), files.clone()));
        EpochChain::build_listed(below.collect(), TXID(last))
    };
    let whole = chain(u64::MAX, u64::MAX)
        .await
        .context("read the cell's history")?;
    let last = whole.spans().last().map_or(0, |(epoch, _)| *epoch);
    let before = Point {
        epoch: last,
        txid: whole.max_txid().0,
    };
    ensure!(
        last <= free.0,
        "{scope} has transactions of epoch {last}, and its ownership record says {}",
        free.0
    );
    let no_point = || {
        anyhow::anyhow!(
            "{scope} has no transaction {} of epoch {} to restore to; nothing is changed",
            to.txid,
            to.epoch
        )
    };
    let history = chain(to.epoch, to.txid).await.map_err(|_| no_point())?;
    ensure!(
        history.spans().last().map(|(epoch, _)| *epoch) == Some(to.epoch),
        no_point()
    );
    let plan = replica::calc_restore_plan(&history, TXID(to.txid))
        .await
        .map_err(|_| no_point())?;
    ensure!(
        plan.first().is_some_and(|file| file.min_txid == TXID(1))
            && plan
                .last()
                .is_some_and(|file| file.max_txid == TXID(to.txid)),
        no_point()
    );

    // The restore is a transaction after the last one. An owner that opens the
    // cell before the snapshot is there continues the old chain with that
    // transaction, and a snapshot that ended one earlier would pass for the
    // chain it continued. An epoch that opened from a local file counts from
    // one again, so the point can have the higher number.
    let now = Point {
        epoch: free.0 + 1,
        txid: before.txid.max(to.txid) + 1,
    };
    let host = LtxHost::default();
    let snapshot = celld_ltx::point::snapshot_at(
        &history,
        &plan,
        TXID(now.txid),
        crate::asyncrt::wall_ms(),
        &host,
    )
    .await
    .context("build the database at that point; nothing is changed")?;

    // From here on the epoch is this command's: an owner takes the next one.
    if !take_free_epoch(store, scope, now.epoch, &free.1).await? {
        bail!("{scope} was opened meanwhile; nothing is changed, try again");
    }
    let written = client(now.epoch)
        .write_ltx_file_from_file(
            replica::SNAPSHOT_LEVEL,
            TXID(1),
            TXID(now.txid),
            snapshot,
            host,
        )
        .await
        .context("write the snapshot; the cell is as it was")?;
    match read_free_owner(store, scope).await? {
        FreeOwner::Free { epoch, .. } if epoch == now.epoch => {}
        _ => bail!(
            "{scope} was opened while its snapshot was written, before it or after; evict it and \
             restore again"
        ),
    }
    Ok(Restored {
        scope: scope.to_string(),
        now,
        before,
        objects: plan.len(),
        bytes: u64::try_from(written.size).unwrap_or(0),
        facets_left: facets > 0,
    })
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Options {
    fleet: FleetFlags,
    scope: String,
    to: Point,
    root_only: bool,
    json: bool,
}

pub(crate) fn options_from_arguments(arguments: Vec<String>) -> anyhow::Result<Option<Options>> {
    let mut fleet = FleetFlags::default();
    let (mut root_only, mut json) = (false, false);
    let (mut scope, mut epoch, mut txid) = (None, None, None);
    let mut arguments = arguments.into_iter();
    while let Some(argument) = arguments.next() {
        let mut value = |option: &str| {
            arguments
                .next()
                .ok_or_else(|| anyhow::anyhow!("{option} requires a value"))
        };
        let number = |option: &str, text: String| {
            text.parse::<u64>()
                .ok()
                .filter(|n| *n > 0)
                .with_context(|| format!("{option} takes a positive number, not {text:?}"))
        };
        match argument.as_str() {
            "-h" | "--help" => return Ok(None),
            "--json" => json = true,
            "--root-only" => root_only = true,
            "--epoch" => epoch = Some(number("--epoch", value("--epoch")?)?),
            "--txid" => txid = Some(number("--txid", value("--txid")?)?),
            other => {
                if fleet.consume(other, &mut value)? {
                    continue;
                }
                if other.starts_with('-') {
                    bail!(
                        "unknown cell restore option: {other}; run `celld cell restore --help` for usage"
                    );
                }
                ensure!(
                    scope.is_none(),
                    "celld cell restore takes one cell at a time"
                );
                ensure!(
                    celld_logic::cell::valid_cell_scope(other),
                    "celld cell restore takes a cell scope as `celld cell list` prints it, not {other:?}"
                );
                scope = Some(other.to_string());
            }
        }
    }
    let (Some(scope), Some(epoch), Some(txid)) = (scope, epoch, txid) else {
        bail!("celld cell restore takes a cell scope, --epoch, and --txid");
    };
    let to = Point { epoch, txid };
    Ok(Some(Options {
        fleet,
        scope,
        to,
        root_only,
        json,
    }))
}

pub(crate) fn help_text() -> String {
    format!(
        r#"Put a cell's database back to one of its transactions.

USAGE:
  celld cell restore SCOPE --epoch N --txid N --bucket [s3://|gs://|az://]NAME[/PREFIX] [OPTIONS]

No node may have the cell: evict it with its ownership record first
(POST /evict/SCOPE?release on the internal listener). The history stays, so the point that the command prints
as the one before undoes the restore. A point is an epoch and a transaction
whose objects the bucket still holds under cells/SCOPE/ltx/.

The command needs room for the compressed database twice in the temporary
directory; its memory does not depend on the size of the database.

The facets of an object have databases of their own, with other transactions.
The command does not restore them, so it refuses a cell that has any.

OPTIONS:
  --epoch N           The epoch of the point
  --txid N            The transaction of the point
  --root-only         Restore a cell that has facets, and leave them as they are
  --json              Print one JSON object
{FLEET_HELP}
  -h, --help          Show this help"#
    )
}

pub(crate) async fn run(arguments: Vec<String>) -> anyhow::Result<()> {
    let Some(options) = options_from_arguments(arguments)? else {
        return Output::new(Format::Text).help(&help_text());
    };
    let storage = options.fleet.resolve("celld cell restore")?;
    let store = storage.open().await?;
    let done = restore_with(&store, &options.scope, options.to, options.root_only).await?;
    let mut out = Output::new(match options.json {
        true => Format::Json,
        false => Format::Text,
    });
    out.row(&done)?;
    out.finish()
}
