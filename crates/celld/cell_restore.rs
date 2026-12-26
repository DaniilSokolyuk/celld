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
use celld_ltx::object_store::path::Path;
use celld_ltx::{replica, LtxHost, ReplicaClient as _, TXID};

use crate::bucket::Bucket;
use crate::cell_history::{client, History};
use crate::cli_options::{FleetFlags, FLEET_HELP};
use crate::cli_output::{Format, Output, Record};
use crate::ownership_store::{read_free_owner, take_free_epoch, FreeOwner};

/// How long the command waits for a record that a node is about to give up.
const RELEASE_LOOKS: u32 = 10;
const RELEASE_LOOK_EVERY: std::time::Duration = std::time::Duration::from_millis(200);

/// A transaction of a cell: `txid` in the chain that ends with `epoch`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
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
    /// The key of the snapshot object in the bucket.
    pub snapshot: String,
    /// The size of the snapshot object.
    pub bytes: u64,
    /// The cell has facets, and they are as they were.
    pub facets_left: bool,
}

impl Record for Restored {
    fn json(&self) -> serde_json::Value {
        let point = |p: Point| serde_json::json!({ "bookmark": p.to_string(), "epoch": p.epoch, "txid": p.txid });
        serde_json::json!({
            "scope": self.scope,
            "now": point(self.now),
            "before": point(self.before),
            "objects": self.objects,
            "snapshot": self.snapshot,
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
    // The compare-and-swap in `place` proves that no owner added one since.
    let facets = check_facets(store, scope, root_only).await?;
    let history = History::read(store, scope).await?;
    let before = history.end().await?;
    // An epoch that opened from a local file counts from one again, so the point can
    // have the higher number.
    let built = build(
        &history,
        scope,
        to,
        before.txid.max(to.txid) + GAP,
        Spare::Nothing,
    )
    .await?;
    let epoch = free.0 + 1;
    goes_above(scope, epoch, before, built.txid)?;
    // From here on the epoch is this restore's: an owner takes the next one.
    let taken = take_free_epoch(store, scope, "", epoch, &free.1).await?;
    ensure!(
        taken.is_some(),
        "{scope} was opened meanwhile; nothing is changed, try again"
    );
    let written = place(store, scope, epoch, before, built).await?;
    match read_free_owner(store, scope).await? {
        FreeOwner::Free { epoch, .. } if epoch == written.now.epoch => {}
        _ => bail!(
            "{scope} was opened while its snapshot was written, before it or after; evict it and \
             restore again"
        ),
    }
    Ok(Restored {
        facets_left: facets > 0,
        ..written
    })
}

/// How far the transaction of a restore is above the last one before it.
///
/// An owner that opens the cell before the snapshot is there continues the old chain with
/// the next transaction, and a snapshot that ended there would pass for the chain that it
/// continued. The gap also leaves room for what an owner writes while the snapshot is built.
pub(crate) const GAP: u64 = 1 << 20;

/// How many facets a cell has. An error if it has any and the caller did not allow it.
pub(crate) async fn check_facets(
    store: &Bucket,
    scope: &str,
    root_only: bool,
) -> anyhow::Result<usize> {
    let facets = Path::from(format!("{}cells/{scope}/facets", store.prefix));
    let facets = store.store.list_with_delimiter(Some(&facets)).await?;
    let facets = facets.common_prefixes.len();
    ensure!(
        facets == 0 || root_only,
        "{scope} has {facets} facet(s), whose databases would stay as they are now; nothing is \
         changed. Pass --root-only if the object can live with that"
    );
    Ok(facets)
}

impl Built {
    /// The transaction that the snapshot ends with.
    pub fn txid(&self) -> u64 {
        self.txid
    }
}

/// The database at a point, as one snapshot in a temporary file.
pub struct Built {
    snapshot: celld_ltx::UploadFile,
    host: LtxHost,
    pub(crate) txid: u64,
    objects: usize,
}

/// What of the disk stays free beside a restore.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Spare {
    /// The command has the machine for itself.
    Nothing,
    /// An eighth, as beside the cache: the other cells and the logs write meanwhile.
    OfANode,
}

/// Whether a restore of a plan with `bytes` fits on a disk. The objects are there once, and
/// the snapshot of them is not larger.
fn fits(disk: crate::node_log::scratch::Space, bytes: u64, spare: Spare) -> anyhow::Result<()> {
    let spare = match spare {
        Spare::Nothing => 0,
        Spare::OfANode => disk.total / 8,
    };
    let needed = bytes.saturating_mul(2);
    ensure!(
        needed.saturating_add(spare) <= disk.free,
        "the restore needs {needed} bytes in the temporary directory, where {} are free and \
         {spare} have to stay free; nothing is changed",
        disk.free
    );
    Ok(())
}

/// Build the database at `to` as a snapshot that ends with transaction `txid`.
pub(crate) async fn build(
    history: &History<'_>,
    scope: &str,
    to: Point,
    txid: u64,
    spare: Spare,
) -> anyhow::Result<Built> {
    let no_point = || {
        anyhow::anyhow!(
            "{scope} has no transaction {} of epoch {} to restore to; nothing is changed",
            to.txid,
            to.epoch
        )
    };
    let (chain, plan) = history.plan(to).await?.ok_or_else(no_point)?;
    let bytes = plan
        .iter()
        .map(|file| u64::try_from(file.size).unwrap_or(0));
    let bytes = bytes.sum();
    let disk = crate::node_log::scratch::space(&std::env::temp_dir());
    fits(disk.context("the temporary directory")?, bytes, spare)?;
    let host = LtxHost::default();
    let now = crate::asyncrt::wall_ms();
    let snapshot = celld_ltx::point::snapshot_at(&chain, &plan, TXID(txid), now, &host)
        .await
        .context("build the database at that point; nothing is changed")?;
    Ok(Built {
        snapshot,
        host,
        txid,
        objects: plan.len(),
    })
}

/// Whether a snapshot at `txid` can open `epoch`, after a history that ends at `before`.
pub(crate) fn goes_above(scope: &str, epoch: u64, before: Point, txid: u64) -> anyhow::Result<()> {
    ensure!(
        before.epoch < epoch,
        "{scope} has transactions of epoch {}, and its ownership record says {}",
        before.epoch,
        epoch - 1
    );
    ensure!(
        before.txid.saturating_add(GAP) <= txid,
        "{scope} was written too much meanwhile; nothing is changed, try again"
    );
    Ok(())
}

/// Write the snapshot as the first object of `epoch`, which the caller has taken.
pub(crate) async fn place(
    store: &Bucket,
    scope: &str,
    epoch: u64,
    before: Point,
    built: Built,
) -> anyhow::Result<Restored> {
    let now = Point {
        epoch,
        txid: built.txid,
    };
    let client = client(store, scope, epoch);
    let snapshot = celld_ltx::client::object_store::internal::ltx_key(
        &client,
        replica::SNAPSHOT_LEVEL,
        TXID(1),
        TXID(now.txid),
    );
    let written = client
        .write_ltx_file_from_file(
            replica::SNAPSHOT_LEVEL,
            TXID(1),
            TXID(now.txid),
            built.snapshot,
            built.host,
        )
        .await
        .context(
            "write the snapshot; the cell is as it was, or restored if only the answer was lost",
        )?;
    Ok(Restored {
        scope: scope.to_string(),
        now,
        before,
        objects: built.objects,
        snapshot,
        bytes: u64::try_from(written.size).unwrap_or(0),
        facets_left: false,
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
    let mut to = None;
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
            "--bookmark" => to = Some(value("--bookmark")?.parse::<Point>()?),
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
    let to = match (to, epoch, txid) {
        (Some(to), None, None) => Some(to),
        (None, Some(epoch), Some(txid)) => Some(Point { epoch, txid }),
        _ => None,
    };
    let (Some(scope), Some(to)) = (scope, to) else {
        bail!("celld cell restore takes a cell scope, and either --bookmark or --epoch and --txid");
    };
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
  celld cell restore SCOPE --bookmark BOOKMARK --bucket [s3://|gs://|az://]NAME[/PREFIX] [OPTIONS]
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
  --bookmark BOOKMARK The point, as `celld cell history` prints it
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_restore_leaves_an_eighth_of_the_disk_of_a_node() {
        let disk = |free| crate::node_log::scratch::Space { free, total: 800 };
        for (free, bytes, spare, is_enough) in [
            (300, 100, Spare::OfANode, true),
            (299, 100, Spare::OfANode, false),
            (200, 100, Spare::Nothing, true),
            (199, 100, Spare::Nothing, false),
            (800, u64::MAX, Spare::Nothing, false),
        ] {
            let fits = fits(disk(free), bytes, spare);
            assert_eq!(fits.is_ok(), is_enough, "{free} {bytes} {spare:?}");
        }
    }
}
