// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! v0 of the in-fleet replicated log tier (`CELLD_DURABILITY=fleet`).
//!
//! Each node streams the per-cell L0 LTX segments it has captured but not
//! yet uploaded to a small follower ensemble over the signed peer
//! transport. A write acknowledges when every member holds its segment on
//! disk — write-all, ack-all — or when the ordinary bucket upload proves
//! it first, whichever wins. The bucket upload path is unchanged and
//! remains the tiering mechanism, so node-log recovery re-creates exactly
//! the objects the dead leader would have uploaded and every per-cell
//! restore and compaction mechanism stays byte-for-byte as it is.
//!
//! `log/<node>.json` is the CAS-guarded root of truth for the ensemble and
//! the log epoch. It is created before the node's first fleet-durable ack
//! and never deleted, so a takeover that finds no record may treat the
//! bucket as complete. The decisions are `celld_logic::log_tier`; this
//! module is their executor.
//!
//! v0 limits, deliberate: entries travel as base64 JSON; a follower
//! failure degrades the node to bucket-proof acks until a periodic
//! re-recruit CASes a fresh ensemble; recovery gathers from every
//! reachable sealed member and requires at least one.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::path::Path;
use std::path::PathBuf;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::sync::Mutex;

use anyhow::anyhow;
use anyhow::Context;
use celld_logic::log_tier;
use celld_logic::log_tier::LogState;
use tracing::error;
use tracing::info;
use tracing::warn;

use futures_util::FutureExt;
use futures_util::StreamExt;

use crate::bucket::Bucket;
use crate::losses::{Certainty, Event, Reason};
use crate::ltx_repl::ShipEntry;
use crate::peer_auth::PeerAuth;
use bundle_reader::Footer;
use recovery_fold::{split_at_end, RecoveryFold, Sizes, TailCopy, TailSource};
use tail_reader::TailReader;

mod bundle_reader;
pub(crate) mod cell_rows;
mod disk;
mod fragment;
mod gate_logs;
mod last_copy;
mod lost_rows;
pub use disk::{disk_of, Disk};
mod own_disk;
mod recovery_fold;
mod recovery_progress;
mod recovery_spool;
pub(crate) mod scratch;
mod tail_reader;
#[cfg(test)]
mod tests;

pub use gate_logs::{GateLogs, OpenLog};
pub use last_copy::{LastCopies, SessionResp, SESSION_PATH};

/// The one peer-POST boundary used by the node log.
///
/// Production installs the signed `reqwest` implementation below. A
/// scheduler-controlled implementation can replace the transport while all
/// codecs and follower handlers remain the shipping ones.
pub trait LogTransport: Send + Sync + 'static {
    fn post<'a>(
        &'a self,
        node: &'a str,
        addr: &'a str,
        path: &'a str,
        body: Vec<u8>,
        deadline: Option<std::time::Duration>,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = anyhow::Result<bytes::Bytes>> + Send + 'a>,
    >;

    /// Whether a node answers at its address, within `deadline`. A test
    /// transport reaches everybody unless it says otherwise.
    fn answers<'a>(
        &'a self,
        node: &'a str,
        addr: &'a str,
        deadline: std::time::Duration,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = bool> + Send + 'a>> {
        let _ = (node, addr, deadline);
        Box::pin(async { true })
    }

    /// Open one long-lived ordered byte stream to a member
    /// (the ordered-transport design). The default refuses, so
    /// every test transport keeps its request-shaped world unless a test
    /// opts in.
    fn open_stream<'a>(
        &'a self,
        node: &'a str,
        addr: &'a str,
        path: &'a str,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = anyhow::Result<LogStreamIo>> + Send + 'a>>
    {
        let _ = (node, addr, path);
        Box::pin(async { anyhow::bail!("transport does not support ordered streams") })
    }
}

/// The duplex an ordered stream rides. Anything tokio-readable and
/// -writable serves: a reqwest upgrade in production, a `tokio::io::duplex`
/// in the twins.
pub trait LogStreamDuplex: tokio::io::AsyncRead + tokio::io::AsyncWrite + Send + Unpin {}
impl<T> LogStreamDuplex for T where T: tokio::io::AsyncRead + tokio::io::AsyncWrite + Send + Unpin {}
pub type LogStreamIo = Box<dyn LogStreamDuplex>;

/// One stream frame: a little-endian length prefix and the payload.
/// Leader-to-follower payloads are `encode_append` bodies; follower-to-
/// leader payloads are JSON `AppendResp`s, answered strictly in arrival
/// order. The cap bounds a corrupt or hostile length prefix.
const STREAM_FRAME_CAP: usize = 64 * 1024 * 1024;

#[doc(hidden)]
pub async fn read_frame<R>(io: &mut R) -> anyhow::Result<Option<Vec<u8>>>
where
    R: tokio::io::AsyncRead + Unpin,
{
    use tokio::io::AsyncReadExt;
    let mut len = [0_u8; 4];
    match io.read_exact(&mut len).await {
        Ok(_) => {}
        // EOF on a frame boundary is the peer closing; mid-frame EOF below
        // is an error, exactly like a torn append body.
        Err(error) if error.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(error) => return Err(error.into()),
    }
    let len = u32::from_le_bytes(len) as usize;
    if len > STREAM_FRAME_CAP {
        anyhow::bail!("stream frame of {len} bytes exceeds the cap");
    }
    let mut payload = vec![0_u8; len];
    io.read_exact(&mut payload).await?;
    Ok(Some(payload))
}

#[doc(hidden)]
pub async fn write_frame<W>(io: &mut W, payload: &[u8]) -> anyhow::Result<()>
where
    W: tokio::io::AsyncWrite + Unpin,
{
    use tokio::io::AsyncWriteExt;
    io.write_all(&u32::try_from(payload.len())?.to_le_bytes())
        .await?;
    io.write_all(payload).await?;
    io.flush().await?;
    Ok(())
}

/// Frames one commit may carry from one stream. The leader's window holds
/// eight frames per lane, so an honest burst is eight; the bound only keeps
/// a misbehaving peer from building an unbounded commit.
const SERVE_BATCH_FRAMES: usize = 64;

/// The bytes one serve read asks for: enough that a burst of small frames
/// arrives in one read rather than one read per frame.
const SERVE_READ_CHUNK: usize = 64 * 1024;

/// One complete frame from the front of `buf`, when it holds one. A partial
/// frame stays put for the next read; a header past the cap is the same
/// error `read_frame` reports.
fn take_buffered_frame(buf: &mut Vec<u8>) -> anyhow::Result<Option<Vec<u8>>> {
    if buf.len() < 4 {
        return Ok(None);
    }
    let len = u32::from_le_bytes([buf[0], buf[1], buf[2], buf[3]]) as usize;
    if len > STREAM_FRAME_CAP {
        anyhow::bail!("stream frame of {len} bytes exceeds the cap");
    }
    if buf.len() < 4 + len {
        return Ok(None);
    }
    let frame = buf[4..4 + len].to_vec();
    buf.drain(..4 + len);
    Ok(Some(frame))
}

/// Serve one ordered append stream as a group commit: block for the next
/// frame, take every further frame the socket has ALREADY delivered, commit
/// them as one batch, and answer each in order. Apply order equals arrival
/// order because this loop is the stream's only reader — that single fact
/// is what lets the leader keep several frames in flight without the
/// follower needing reorder state. Any error or EOF ends the stream with no
/// cleanup: the contiguity rule already treats a half-received stream
/// exactly like a half-delivered round, and the seal marks fence a zombie
/// leader's frames here just as they fence its one-shot appends.
///
/// Why the commit is grouped (the 2026-09-01 write-latency ledger, 131k
/// served frames): the leader pipelines up to eight frames per lane, this
/// loop served them one at a time, and each `store.append` paid its own
/// fsync chain — ~4 ms of a ~5.8 ms serial service interval. A burst of
/// eight rounds therefore drained at eight chains, and the leader billed
/// every frame behind the head its queue position times that interval.
/// The frames a burst leaves on the socket are exactly the ones that can
/// share a chain. Merging at the leader instead was tried and refuted: the
/// lane drains its queue into the socket immediately, so there is never a
/// backlog on that side to merge.
pub async fn serve_log_stream<IO>(mut io: IO, store: Arc<FollowerStore>) -> anyhow::Result<()>
where
    IO: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    use tokio::io::AsyncReadExt;
    let mut buf: Vec<u8> = Vec::new();
    // A delivered frame that belongs to another fragment: it could not ride
    // the batch it arrived with, so it opens the next one.
    let mut carried: Option<AppendReq> = None;
    let mut cycle_started = mono_us();
    loop {
        let head = match carried.take() {
            Some(req) => req,
            None => {
                let frame = loop {
                    if let Some(frame) = take_buffered_frame(&mut buf)? {
                        break frame;
                    }
                    buf.reserve(SERVE_READ_CHUNK);
                    if io.read_buf(&mut buf).await? == 0 {
                        // EOF on a frame boundary is the peer closing;
                        // mid-frame EOF is an error, exactly like a torn
                        // append body.
                        if buf.is_empty() {
                            return Ok(());
                        }
                        anyhow::bail!("stream closed mid-frame");
                    }
                };
                decode_append(&frame)?
            }
        };
        // The cycle split is the follower-side latency ledger: `read_ms`
        // is time waiting for (and reading) the batch head, and the rest
        // is this loop's serial service — the lane's throughput ceiling.
        let read_done = mono_us();
        // The reader-idle ledger: a long read wait is either no traffic or a
        // starved reader task; paired with the leader's head-stall event it
        // tells which. One second is far past any honest inter-frame gap on
        // a loaded lane.
        let idle_ms = read_done.saturating_sub(cycle_started) / 1000;
        if idle_ms >= 1_000 {
            warn!(
                event = "log_serve_idle",
                idle_ms, "stream reader idle past one second"
            );
        }
        let mut batch = AppendBatch::new(head);
        // The drain takes only what has already arrived. A single poll of
        // `read_buf` is cancel-safe — a pending read consumes nothing — so
        // the drain never waits on the wire and never tears a frame, which
        // `read_frame` (a `read_exact` of the header, then the body) could
        // not promise if it were polled once and dropped.
        while batch.frame_count() < SERVE_BATCH_FRAMES {
            let frame = match take_buffered_frame(&mut buf)? {
                Some(frame) => frame,
                None => {
                    buf.reserve(SERVE_READ_CHUNK);
                    match io.read_buf(&mut buf).now_or_never() {
                        // Nothing more delivered, or EOF: commit what is
                        // here. The blocking read above reports the EOF.
                        None | Some(Ok(0)) => break,
                        Some(Ok(_)) => continue,
                        Some(Err(error)) => return Err(error.into()),
                    }
                }
            };
            if let Err(other) = batch.try_push(decode_append(&frame)?) {
                carried = Some(other);
                break;
            }
        }
        let decode_done = mono_us();
        let frames = batch.frame_count();
        let entries = batch.entry_count();
        let answers = store.append_batch(batch).await;
        let append_done = mono_us();
        for resp in &answers {
            write_frame(&mut io, &serde_json::to_vec(resp)?).await?;
        }
        let ack_done = mono_us();
        info!(
            event = "log_serve_cycle",
            frames,
            entries,
            read_ms = read_done.saturating_sub(cycle_started) / 1000,
            decode_ms = decode_done.saturating_sub(read_done) / 1000,
            append_ms = append_done.saturating_sub(decode_done) / 1000,
            ack_ms = ack_done.saturating_sub(append_done) / 1000,
            "served one stream append commit"
        );
        cycle_started = ack_done;
    }
}

/// Followers a node recruits: three copies of an acknowledged write. The
/// ensemble keeps acknowledging on fewer (`NodeLogManager::healthy`), and
/// `maintain` grows it back to this width when peers allow.
const RECRUIT_FOLLOWERS: usize = 2;

/// How long a node may take to answer before it is recruited.
const RECRUIT_ANSWER: std::time::Duration = std::time::Duration::from_secs(1);
/// How many pairs of candidates one pass asks. A pass that finds nobody leaves
/// the posture at the bucket, and the next one asks again.
const RECRUIT_ROUNDS: usize = 4;

/// Concurrent per-cell upload lanes during node-log recovery. The
/// sequential version cost ~47 s for 180 entries on the lab fleet; more
/// than a few lanes multiplied across RACING recoverers (self-recovery
/// plus every survivor's eager sweep) tripped R2's same-object 429 rate
/// limit into a livelock, so the lanes are modest and each upload retries
/// 429-class refusals with backoff.
/// Recovery uploads one merged segment per cell epoch after one watermark
/// lookup each. A dead session on a loaded fleet holds thousands of cells,
/// and at eight in flight the 2026-09-03 restart spent 388 s of its 403 s
/// recovery in this phase; the bucket takes far more in flight than that.
const RECOVERY_UPLOAD_CONCURRENCY: usize = 32;
/// At most how many bytes one recovery gather window reads
/// before it folds that window's rows into the per-cell layout and releases
/// them. The whole-session gather held every row of every retained bundle
/// until the last bundle was read: about 0.95 GB of process memory per GB
/// of session, 7 GB for a ten-minute session at 2 MiB writes, and past 15 GB
/// the kernel OOM cascade of #964, where each killed gatherer became the
/// next dead session (#957). The fold holds at most about twice this budget
/// (the window's rows plus the per-cell merges in flight), whatever the
/// session's age. The cost is one L0 object per cell for each window the
/// cell has rows in, instead of one for the whole session; a session under
/// the budget folds exactly as before.
#[cfg(not(test))]
const RECOVERY_GATHER_WINDOW_BYTES: u64 = 512 * 1024 * 1024;
/// One bundle for each window, so that the unit tests cross windows.
#[cfg(test)]
const RECOVERY_GATHER_WINDOW_BYTES: u64 = 1;

/// The largest object that the flush of this release puts, unless it ends with a
/// large row: the rows, and as much as a fifth of that for their places.
#[cfg(not(test))]
const ORDINARY_BUNDLE_BYTES: u64 = crate::ltx_repl::BUNDLE_BYTES as u64 * 6 / 5;
/// Every bundle is a large one, so that the unit tests read them in ranges.
#[cfg(test)]
const ORDINARY_BUNDLE_BYTES: u64 = 0;

/// The gather window of this node: a pod of 256 MiB has no room for the largest.
fn recovery_window_bytes() -> u64 {
    let room = crate::machine::recovery_window_bytes();
    RECOVERY_GATHER_WINDOW_BYTES.min(room)
}

/// Per-cell coverage reads of the graceful seal and the uncovered-row scan
/// stay below a small fleet's cell count, so a close does not fan out one
/// listing per cell at once.
const COVERAGE_READ_CONCURRENCY: usize = 16;
const BUNDLE_ROW_INDEX_CAPACITY: usize = 512;
const BUNDLE_GC_EXAMINED_PER_TICK: usize = 512;

struct IndexedBundle {
    cells: BTreeSet<String>,
    rows: Option<Vec<celld_ltx::bundle::BundleRow>>,
}

#[derive(Default)]
struct BundleIndex {
    bundles: BTreeMap<String, IndexedBundle>,
    by_cell: BTreeMap<String, BTreeSet<String>>,
    recent: std::collections::VecDeque<String>,
    /// The highest txid whose row metadata left `recent`, per cell epoch. A
    /// cell needs its evicted bundles only until its per-cell coverage passes
    /// this cut, so a covered cell costs no bundle read.
    evicted: BTreeMap<(String, u64), u64>,
}

/// One cell epoch's view of the index. The rows, the evicted bundles, and
/// their cut come from one lock: an eviction between two reads could drop a
/// bundle from both the rows and the evicted set.
struct CellBundleRows {
    located: Vec<celld_ltx::LocatedRow>,
    evicted: Vec<String>,
    evicted_through: Option<u64>,
}

impl BundleIndex {
    fn insert(&mut self, key: String, rows: Vec<celld_ltx::bundle::BundleRow>) {
        let cells: BTreeSet<String> = rows.iter().map(|row| row.cell.clone()).collect();
        for cell in &cells {
            self.by_cell
                .entry(cell.clone())
                .or_default()
                .insert(key.clone());
        }
        self.recent.push_back(key.clone());
        let previous = self.bundles.insert(
            key.clone(),
            IndexedBundle {
                cells,
                rows: Some(rows),
            },
        );
        debug_assert!(
            previous.is_none(),
            "bundle keys are unique within a session"
        );
        while self.recent.len() > BUNDLE_ROW_INDEX_CAPACITY {
            let oldest = self
                .recent
                .pop_front()
                .expect("an over-capacity bundle row index is not empty");
            let rows = self
                .bundles
                .get_mut(&oldest)
                .and_then(|bundle| bundle.rows.take());
            for row in rows.into_iter().flatten() {
                let through = self.evicted.entry((row.cell, row.cell_epoch)).or_default();
                *through = (*through).max(row.txid);
            }
        }
    }

    fn rows(&self, key: &str) -> Option<Vec<celld_ltx::bundle::BundleRow>> {
        self.bundles.get(key).and_then(|bundle| bundle.rows.clone())
    }

    fn bundles_for(&self, cell: &str) -> Vec<(String, Option<Vec<celld_ltx::bundle::BundleRow>>)> {
        self.by_cell.get(cell).map_or_else(Vec::new, |keys| {
            keys.iter()
                .filter_map(|key| {
                    self.bundles
                        .get(key)
                        .map(|bundle| (key.clone(), bundle.rows.clone()))
                })
                .collect()
        })
    }

    fn cell_rows(&self, cell: &str, epoch: u64) -> CellBundleRows {
        let mut located = Vec::new();
        let mut evicted = Vec::new();
        for key in self.by_cell.get(cell).into_iter().flatten() {
            let Some(bundle) = self.bundles.get(key) else {
                continue;
            };
            match &bundle.rows {
                Some(rows) => located.extend(
                    rows.iter()
                        .filter(|row| row.cell == cell && row.cell_epoch == epoch)
                        .map(|row| celld_ltx::LocatedRow {
                            source: key.clone(),
                            row: row.clone(),
                        }),
                ),
                None => evicted.push(key.clone()),
            }
        }
        CellBundleRows {
            located,
            evicted,
            evicted_through: self.evicted.get(&(cell.to_string(), epoch)).copied(),
        }
    }

    fn remove(&mut self, keys: &[String]) {
        let removed: BTreeSet<&str> = keys.iter().map(String::as_str).collect();
        for key in &removed {
            let Some(bundle) = self.bundles.remove(*key) else {
                continue;
            };
            for cell in bundle.cells {
                let empty = self.by_cell.get_mut(&cell).is_some_and(|cell_keys| {
                    cell_keys.remove(*key);
                    cell_keys.is_empty()
                });
                if empty {
                    self.by_cell.remove(&cell);
                }
            }
        }
        self.recent.retain(|key| !removed.contains(key.as_str()));
    }
}

/// A contender observes a live recovery before it tries to replace it. The
/// node-log tail is bounded to the flush window, so thirty seconds is enough
/// for the elected reader in normal operation and still leaves ninety seconds
/// inside the default rollout readiness bound after a crashed recoverer.
/// A recovery claim whose heartbeat is older than this is stale and may be
/// taken over. The claimant beats every `RECOVERY_HEARTBEAT`, so a live
/// claimant is never mistaken for a dead one by a slow bucket round trip.
pub(crate) const RECOVERY_CLAIM_TTL: std::time::Duration = std::time::Duration::from_secs(30);
const RECOVERY_CLAIM_POLL: std::time::Duration = std::time::Duration::from_millis(250);
const RECOVERY_HEARTBEAT: std::time::Duration = std::time::Duration::from_secs(5);
/// How long a boot waits behind another node's live claim before it says
/// so again in the log.
const RECOVERY_WAIT_REPORT: std::time::Duration = std::time::Duration::from_secs(30);

/// What a recovery does when another node holds a live claim on the log.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RecoverMode {
    /// A maintenance sweep: another node is on it, so there is nothing to
    /// do here. Every peer used to take the claim over after a fixed wait
    /// and repeat the same gather.
    Sweep,
    /// A boot, or a cold route that needs the seal: this node cannot go on
    /// until the log is sealed, so it waits behind the claimant and takes
    /// the claim over only once its heartbeat is stale.
    Boot,
}

/// The claimant's heartbeat while it gathers, beaten cooperatively at each
/// step of the gather and the upload. A cooperative beat cannot race the
/// seal, and it is deterministic under the simulated clock.
struct ClaimBeat {
    due_mono_ms: u64,
}

impl ClaimBeat {
    /// The next beat after one that was written just now.
    fn new() -> Self {
        Self::left_at(Some(crate::ownership_store::now_ms()))
    }

    /// The next beat of a claim that an earlier pass of this node left. A
    /// clock that stepped back makes it due at once.
    fn left_at(claimed_ms: Option<u64>) -> Self {
        let now = crate::ownership_store::now_ms();
        let age = claimed_ms.and_then(|at| now.checked_sub(at));
        let interval = RECOVERY_HEARTBEAT.as_millis() as u64;
        let left = age.map_or(0, |age| interval.saturating_sub(age));
        Self {
            due_mono_ms: mono_ms().saturating_add(left),
        }
    }
}

/// Process-monotonic milliseconds for follower-health bookkeeping: latency
/// windows and quarantine arithmetic must not jump with the wall clock.
fn mono_ms() -> u64 {
    crate::asyncrt::mono_ms()
}

fn mono_us() -> u64 {
    crate::asyncrt::mono_us()
}

/// The eviction policy, defaults per the design doc, every constant an E8
/// target the lab can override. The `CELLD_LOG_EVICT_*` settings are for tests and
/// measurements and not for operators, so neither the documents nor `env_vars` name them.
pub fn eviction_policy_from_env() -> anyhow::Result<celld_logic::log_evict::EvictionPolicy> {
    let default = celld_logic::log_evict::EvictionPolicy::default();
    Ok(celld_logic::log_evict::EvictionPolicy {
        budget_ms: crate::env_vars::with_default("CELLD_LOG_EVICT_BUDGET_MS", default.budget_ms)?,
        sibling_factor: default.sibling_factor,
        sustain_ms: crate::env_vars::with_default(
            "CELLD_LOG_EVICT_SUSTAIN_MS",
            default.sustain_ms,
        )?,
        backstop_ms: crate::env_vars::with_default(
            "CELLD_LOG_EVICT_BACKSTOP_MS",
            default.backstop_ms,
        )?,
        quarantine_ms: crate::env_vars::with_default(
            "CELLD_LOG_EVICT_QUARANTINE_MS",
            default.quarantine_ms,
        )?,
        min_swap_interval_ms: default.min_swap_interval_ms,
        window_ms: default.window_ms,
        min_samples: default.min_samples,
        hedge_floor_ms: default.hedge_floor_ms,
        hedge_factor: default.hedge_factor,
    })
}

// ── The record ──────────────────────────────────────────────────────────────
//
// Since the lease-fold, the log record LIVES in the node lease record:
// nodes/<node>.json carries a folded `log` object
// beside its authority fields, and a session's identity is the record's
// generation. Reading "session X/G" means reading X's lease and answering
// None unless it still carries generation G — a replaced record is a
// recovered-then-superseded session, and absence keeps meaning complete.
// Writes here are for DEAD sessions only (recovery's fence and seal): they
// CAS the full wire record, carrying every authority field through
// unchanged and never touching expiry. A LIVE session's own writes go
// through the core's lease chain instead (write_own_log below), because
// the lease has exactly one writer per process and a second one would
// race the renewal guard.

fn lease_key(node: &str) -> String {
    format!("nodes/{node}.json")
}

/// Which path declared a log epoch's bounded loss (`declare_epoch_loss`).
#[derive(Clone, Copy)]
enum LossCause {
    /// A successor recovered a dead leader's log.
    Recovery,
    /// A live leader folded a cell's tail of its own log.
    Fold,
}

/// The file in the data directory that holds the [`FollowerAsks`] of the boot.
const FOLLOWER_ASKS_FILE: &str = "follower-asks.json";

/// The node of `<node>/<generation>`.
fn split_node(session: &str) -> &str {
    session.split('/').next().unwrap_or(session)
}

/// The pause of a node that asks the followers of a dead session again.
pub const FOLLOWER_ASK_PAUSE: std::time::Duration = std::time::Duration::from_secs(2);

/// The most that one interval between two asks counts, in milliseconds.
const FOLLOWER_ASK_GAP_MS: u64 = 5_000;

/// How long each follower of a dead session was silent while this node asked.
///
/// Only a node that runs, and only while the store answers, can expect a
/// follower: without the store no node starts. So the time does not count
/// from an expiry or from a start. It is the sum of the intervals between two
/// asks in a row that both found the follower silent. An interval in which a
/// pass failed before the ask counts nothing, and a long one counts as
/// [`FOLLOWER_ASK_GAP_MS`], because nobody looked in the middle of it.
#[derive(Clone, Debug, Default, serde::Serialize, serde::Deserialize)]
struct FollowerAsks {
    session: String,
    silent_ms: BTreeMap<String, u64>,
    /// Where each member was asked.
    #[serde(default)]
    asked_at: BTreeMap<String, String>,
    /// When each member was last asked, on this process's clock. A pass takes
    /// these out and puts them back only if it got to the end of the asking.
    #[serde(skip)]
    last: BTreeMap<String, u64>,
    /// The last pass left a silent member, so the maintenance loop asks again.
    #[serde(skip)]
    pending: bool,
}

impl FollowerAsks {
    fn new(session: &str) -> Self {
        Self {
            session: session.to_string(),
            ..Self::default()
        }
    }

    /// `member` did not answer at `now`, and was asked at `before` last.
    /// Returns what this adds to its silence.
    fn silent(&mut self, member: &str, before: Option<u64>, now: u64) -> u64 {
        let gap = before.map_or(0, |before| {
            now.saturating_sub(before).min(FOLLOWER_ASK_GAP_MS)
        });
        *self.silent_ms.entry(member.to_string()).or_default() += gap;
        self.last.insert(member.to_string(), now);
        gap
    }

    fn node(&self) -> &str {
        split_node(&self.session)
    }

    /// `member` lives, so its silence before proves nothing.
    fn heard(&mut self, member: &str) {
        self.silent_ms.remove(member);
    }

    fn asks_at(&self, member: &str, addr: &str) -> bool {
        self.asked_at.get(member).is_some_and(|at| at == addr)
    }

    /// `member` is asked at `addr` from now on. A node publishes a new address
    /// when it starts, so its silence at the one before proves nothing.
    fn ask_at(&mut self, member: &str, addr: &str) {
        if !self.asks_at(member, addr) {
            self.asked_at.insert(member.to_string(), addr.to_string());
            self.heard(member);
        }
    }

    fn silent_for(&self, member: &str) -> u64 {
        self.silent_ms.get(member).copied().unwrap_or(0)
    }
}

/// How long a member can be silent before a recovery gives up on it. The setting
/// only makes it longer: a shorter grace would give up rows for a follower that
/// just starts again.
fn member_grace_ms(lease_ttl_ms: u64) -> u64 {
    let grace_ms = (lease_ttl_ms * 3).max(20_000);
    grace_ms.max(follower_grace_setting_ms())
}

/// The record of what a session acknowledged at one log epoch and nobody has.
fn epoch_loss_key(session: &str, epoch: u64) -> String {
    format!("log/{session}.e{epoch}.loss.json")
}

fn follower_grace_setting_ms() -> u64 {
    // Startup reports a value that is not a number.
    crate::env_vars::with_default("CELLD_FOLLOWER_GRACE_S", 0_usize)
        .map_or(0, |seconds| (seconds as u64).saturating_mul(1_000))
}

/// The state file of a fragment is there, and the disk does not give it.
#[derive(Debug)]
struct StateUnreadable;

impl std::fmt::Display for StateUnreadable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("the state of the fragment cannot be read")
    }
}

/// Has a member's lease record been expired, or absent, for the whole grace?
/// The caller knows since when an absent record is absent. A failed read is
/// not an absent record: it says nothing.
fn lease_past_grace(
    lease: &anyhow::Result<Option<celld_logic::NodeLeaseRecord>>,
    now_ms: u64,
    grace_ms: u64,
    absent_is_gone: bool,
) -> bool {
    match lease {
        Ok(Some(lease)) => lease.expires_ms.saturating_add(grace_ms) < now_ms,
        Ok(None) => absent_is_gone,
        Err(_) => false,
    }
}

/// A peer answered a tail request with bytes that are no tail: an answer,
/// unlike transport silence.
#[derive(Debug)]
struct UndecodableTail;

impl std::fmt::Display for UndecodableTail {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("peer answered an undecodable tail")
    }
}

/// What `upload_gathered` did with the rows of a gather.
#[derive(Default)]
struct Uploaded {
    count: usize,
    stranded: Vec<Stranded>,
    /// How far each cell of these uploads is in the bucket now.
    cells: Vec<recovery_progress::CoveredCell>,
}

impl Uploaded {
    fn of(
        cell: String,
        epoch: u64,
        through: u64,
        count: usize,
        stranded: Option<Stranded>,
    ) -> Self {
        Self {
            count,
            stranded: stranded.into_iter().collect(),
            cells: vec![recovery_progress::CoveredCell {
                cell,
                epoch,
                through,
            }],
        }
    }

    fn add(&mut self, other: Self) {
        self.count += other.count;
        self.stranded.extend(other.stranded);
        self.cells.extend(other.cells);
    }
}

/// The rows of one cell epoch by transaction.
type CellRows = Vec<(u64, Vec<u8>)>;

/// Rows of one cell epoch past a hole in its chain, which runs through
/// `after`.
struct Stranded {
    cell: String,
    epoch: u64,
    after: u64,
    rows: Vec<(u64, Vec<u8>)>,
}

pub(crate) struct FoldedRead {
    pub(crate) record: log_tier::LogRecord,
    /// Persisted acknowledgement history for `record.epoch`, not liveness.
    /// The marker precedes the first fleet credit and survives bucket tiering.
    pub(crate) may_have_fleet_acks: bool,
    pub(crate) token: String,
    pub(crate) wire: crate::ownership_store::NodeLeaseWire,
}

fn log_from_wire(log: &crate::ownership_store::NodeLogWire) -> anyhow::Result<log_tier::LogRecord> {
    Ok(log_tier::LogRecord {
        epoch: log.epoch,
        ensemble: log.ensemble.iter().cloned().collect(),
        tiered: log.tiered,
        state: match log.state.as_str() {
            "open" => LogState::Open,
            "recovering" => LogState::Recovering,
            "sealed" => LogState::Sealed,
            other => return Err(anyhow!("unknown log record state {other:?}")),
        },
        claimant: log.claimant.clone(),
        claimed_ms: log.claimed_ms,
    })
}

pub(crate) fn log_to_wire(
    record: &log_tier::LogRecord,
    may_have_fleet_acks: bool,
) -> crate::ownership_store::NodeLogWire {
    crate::ownership_store::NodeLogWire {
        state: match record.state {
            LogState::Open => "open",
            LogState::Recovering => "recovering",
            LogState::Sealed => "sealed",
        }
        .to_string(),
        epoch: record.epoch,
        ensemble: record.ensemble.iter().cloned().collect(),
        tiered: record.tiered,
        may_have_fleet_acks,
        claimant: record.claimant.clone(),
        claimed_ms: record.claimed_ms,
    }
}

pub(crate) async fn read_record(
    bucket: &Bucket,
    session: &str,
) -> anyhow::Result<Option<FoldedRead>> {
    let (node, generation) = session.split_once('/').unwrap_or((session, ""));
    let Some((bytes, token)) = bucket.get(&lease_key(node)).await? else {
        return Ok(None);
    };
    let wire: crate::ownership_store::NodeLeaseWire = serde_json::from_slice(&bytes)?;
    // A bare node name reads whatever session the record carries; a full
    // <node>/<generation> pins it, and a superseded generation is a
    // recovered-then-replaced session whose absence means complete.
    if !generation.is_empty() && wire.generation != generation {
        return Ok(None);
    }
    let Some(log) = wire.log.as_ref() else {
        return Ok(None);
    };
    Ok(Some(FoldedRead {
        record: log_from_wire(log)?,
        may_have_fleet_acks: log.may_have_fleet_acks,
        token,
        wire,
    }))
}

/// CAS a DEAD session's folded log fields. Authority fields ride through
/// from the wire the caller read; expiry is never extended, so this write
/// can only fence, never revive.
pub(crate) async fn write_dead_record(
    bucket: &Bucket,
    session: &str,
    prior: &crate::ownership_store::NodeLeaseWire,
    record: &log_tier::LogRecord,
    may_have_fleet_acks: bool,
    token: &str,
) -> anyhow::Result<Option<String>> {
    let (node, _) = session.split_once('/').unwrap_or((session, ""));
    let mut wire = prior.clone();
    wire.log = Some(log_to_wire(record, may_have_fleet_acks));
    let body = serde_json::to_vec(&wire)?;
    bucket.put_cas(&lease_key(node), body, Some(token)).await
}

/// Settle a node whose lease record is gone before its cells are claimed or
/// its successor installs a lease.
///
/// No node deletes the record of another one. A record that an operator deleted
/// leaves the session's bundles and recovery checkpoints under `log/<node>/`,
/// and no record says whether they were recovered. Each such generation gets
/// a loss record, `log/<node>/<generation>.loss.json`, and keeps its objects.
/// A conditional create keeps the time and author of the first declaration.
async fn declare_absent_lease(
    ownership: &crate::ownership_store::BucketOwnership,
    node: &str,
    by: &str,
) -> anyhow::Result<()> {
    let bucket = ownership.bucket_ref();
    let prefix = format!("log/{node}/");
    let mut generations = BTreeSet::new();
    for meta in bucket.list(&prefix).await? {
        let rest = meta.location.as_ref().strip_prefix(&prefix);
        if let Some((generation, tail)) = rest.and_then(|rest| rest.split_once('/')) {
            if tail.starts_with("bundle/") || tail.starts_with("recovered/") {
                generations.insert(generation.to_string());
            }
        }
    }
    // The listing ran after the read that missed the lease. A session that
    // installed one in between is alive, not lost, and it installed it before
    // it wrote any bundle listed here.
    if generations.is_empty() || bucket.get(&lease_key(node)).await?.is_some() {
        return Ok(());
    }
    for generation in generations {
        let key = absent_loss_key(node, &generation);
        if bucket.get(&key).await?.is_some() {
            continue;
        }
        let session = format!("{node}/{generation}");
        // Before the record, which says that this is done.
        let lost = Event::loss(Reason::LeaseRecordMissing, session.clone(), by);
        lost.name_all(ownership).await;
        let loss = serde_json::json!({
            "leader": session,
            "declared_at_ms": crate::ownership_store::now_ms(),
            "declared_by": by,
            "note": "the lease record of this session is gone but its objects remain; \
                     nothing shows that they were recovered, so acked writes in them, \
                     or on its followers, may be unrecovered",
        });
        if bucket
            .put_cas(&key, serde_json::to_vec(&loss)?, None)
            .await?
            .is_some()
        {
            warn!(
                node,
                generation,
                "declared bounded loss: the session's lease record is gone but its objects \
                 remain; loss record written"
            );
        } else {
            // A refused create can also be a transient conflict.
            anyhow::ensure!(
                bucket.get(&key).await?.is_some(),
                "loss record {key} was refused but reads absent; retrying"
            );
        }
    }
    Ok(())
}

fn absent_loss_key(node: &str, generation: &str) -> String {
    format!("log/{node}/{generation}.loss.json")
}

/// The LIVE session's writer for its own folded log: publish the desired
/// object to the ownership store, nudge the core into an immediate
/// renewal, and wait until an APPLIED lease write carries it. The lease
/// chain stays single-writer — this is how open, activation, and the
/// graceful seal become durable without racing the renewal guard. A
/// fenced node's renewals stop applying, so the wait times out and the
/// caller refuses, which is the fence doing its job.
pub struct OwnLog {
    pub ownership: Arc<crate::ownership_store::BucketOwnership>,
    pub nudge: Box<dyn Fn() + Send + Sync>,
    /// One publish outstanding at a time: with the seq-tagged applied
    /// notification, "applied seq >= mine" then implies the applied body
    /// IS my object. The live transition capability holds its wider guard
    /// across this publication and the decision that produced it.
    pub write_lock: tokio::sync::Mutex<()>,
}

impl OwnLog {
    async fn write(&self, log: Option<crate::ownership_store::NodeLogWire>) -> anyhow::Result<()> {
        let _serialized = self.write_lock.lock().await;
        let mut rx = self.ownership.applied_log();
        let seq = self.ownership.set_own_log(log);
        (self.nudge)();
        let deadline = crate::asyncrt::mono_ms().saturating_add(10_000);
        loop {
            if rx.borrow_and_update().1 >= seq {
                return Ok(());
            }
            crate::asyncrt::select_biased! {
                "an applied-log change wins a tie so a completed write does not time out";
                changed = rx.changed() => {
                    anyhow::ensure!(changed.is_ok(), "the lease writer is gone");
                },
                _ = crate::asyncrt::sleep_until(deadline) => {
                    anyhow::bail!(
                        "no lease write carried the folded log within 10s;                          treating this session as fenced"
                    );
                }
            }
        }
    }

    fn current(&self) -> Option<crate::ownership_store::NodeLogWire> {
        self.ownership.own_log()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum NodeLogLifecycle {
    Running,
    Quiescing,
}

/// The one capability for a live session's record transitions. The guard
/// covers the current-record read, the transition decision, the durable
/// publication, and any in-memory value coupled to that publication. A
/// separate check before this guard cannot enforce shutdown because close
/// can start between that check and the record write.
struct LiveLogTransitions {
    own_log: Arc<OwnLog>,
    lifecycle: tokio::sync::Mutex<NodeLogLifecycle>,
}

struct LiveLogTransition<'a> {
    transitions: &'a LiveLogTransitions,
    lifecycle: tokio::sync::MutexGuard<'a, NodeLogLifecycle>,
}

impl LiveLogTransitions {
    fn new(own_log: Arc<OwnLog>) -> Self {
        Self {
            own_log,
            lifecycle: tokio::sync::Mutex::new(NodeLogLifecycle::Running),
        }
    }

    async fn lock(&self) -> LiveLogTransition<'_> {
        LiveLogTransition {
            transitions: self,
            lifecycle: self.lifecycle.lock().await,
        }
    }

    async fn activate(&self, expected: &log_tier::LogRecord) -> anyhow::Result<bool> {
        let transition = self.lock().await;
        if !transition.is_running() {
            return Ok(false);
        }
        let Some(current) = transition.current() else {
            return Ok(false);
        };
        let current_record = log_from_wire(&current)?;
        if current_record != *expected {
            return Ok(false);
        }
        transition.write(Some(log_to_wire(expected, true))).await?;
        Ok(true)
    }
}

impl LiveLogTransition<'_> {
    fn is_running(&self) -> bool {
        *self.lifecycle == NodeLogLifecycle::Running
    }

    fn begin_quiescing(&mut self) -> bool {
        if !self.is_running() {
            return false;
        }
        *self.lifecycle = NodeLogLifecycle::Quiescing;
        true
    }

    fn current(&self) -> Option<crate::ownership_store::NodeLogWire> {
        self.transitions.own_log.current()
    }

    async fn write(&self, log: Option<crate::ownership_store::NodeLogWire>) -> anyhow::Result<()> {
        self.transitions.own_log.write(log).await
    }
}

// ── Wire types for the peer endpoints ───────────────────────────────────────
//
// The two byte-dominated messages — the append request and the tail
// response — travel as a small binary framing; every control message
// (append response, seal, tail request) stays JSON. The same entry
// encoding is the follower's on-disk `<seq>.entry` format, so one decoder
// serves the wire and the disk. All integers little-endian:
//
//   append body:   "CLA1" u16 leader_len leader u64 epoch u64 truncate_to
//                  u32 count entry*
//   tail part:     "CLT3" u64 fragment_epoch u64 base u64 end
//                  u8 complete u64 through u8 more u32 count entry*
//   entry:         "CLE1" u64 seq u16 cell_len cell u64 cell_epoch
//                  u64 txid u32 len bytes

const APPEND_MAGIC: &[u8; 4] = b"CLA1";
const TAIL_PART_MAGIC: &[u8; 4] = b"CLT3";
const ENTRY_MAGIC: &[u8; 4] = b"CLE1";

#[derive(Clone)]
pub struct Entry {
    pub seq: u64,
    pub cell: String,
    pub cell_epoch: u64,
    pub txid: u64,
    pub bytes: Vec<u8>,
}

pub struct AppendReq {
    pub leader: String,
    pub epoch: u64,
    /// Follower may drop entries at or below this sequence; they are in the
    /// bucket.
    pub truncate_to: u64,
    pub entries: Vec<Entry>,
}

fn validate_log_leader(leader: &str) -> anyhow::Result<()> {
    let validate = |name| crate::machine::validate_node_name(name);
    match leader.split_once('/') {
        Some((node, generation)) => {
            validate(node)?;
            validate(generation)?;
        }
        None => validate(leader)?,
    }
    Ok(())
}

fn deserialize_log_leader<'de, D>(deserializer: D) -> Result<String, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let leader = <String as serde::Deserialize>::deserialize(deserializer)?;
    validate_log_leader(&leader).map_err(|error| {
        serde::de::Error::custom(format!("invalid log leader identity: {error}"))
    })?;
    Ok(leader)
}

fn take<'a>(buf: &mut &'a [u8], n: usize, what: &str) -> anyhow::Result<&'a [u8]> {
    if buf.len() < n {
        return Err(anyhow!("log wire: truncated {what}"));
    }
    let (head, rest) = buf.split_at(n);
    *buf = rest;
    Ok(head)
}

fn take_u16(buf: &mut &[u8], what: &str) -> anyhow::Result<u16> {
    Ok(u16::from_le_bytes(take(buf, 2, what)?.try_into().unwrap()))
}

fn take_u32(buf: &mut &[u8], what: &str) -> anyhow::Result<u32> {
    Ok(u32::from_le_bytes(take(buf, 4, what)?.try_into().unwrap()))
}

fn take_u64(buf: &mut &[u8], what: &str) -> anyhow::Result<u64> {
    Ok(u64::from_le_bytes(take(buf, 8, what)?.try_into().unwrap()))
}

fn take_string(buf: &mut &[u8], what: &str) -> anyhow::Result<String> {
    let len = take_u16(buf, what)? as usize;
    Ok(std::str::from_utf8(take(buf, len, what)?)
        .map_err(|_| anyhow!("log wire: {what} not utf-8"))?
        .to_string())
}

#[doc(hidden)]
pub fn encode_entry(entry: &Entry, out: &mut Vec<u8>) {
    out.extend_from_slice(ENTRY_MAGIC);
    out.extend_from_slice(&entry.seq.to_le_bytes());
    out.extend_from_slice(&(entry.cell.len() as u16).to_le_bytes());
    out.extend_from_slice(entry.cell.as_bytes());
    out.extend_from_slice(&entry.cell_epoch.to_le_bytes());
    out.extend_from_slice(&entry.txid.to_le_bytes());
    out.extend_from_slice(&(entry.bytes.len() as u32).to_le_bytes());
    out.extend_from_slice(&entry.bytes);
}

/// The size of these entries on the wire. A buffer that grows instead holds a
/// large batch twice while it moves.
fn encoded_len(entries: &[Entry]) -> usize {
    let one = |entry: &Entry| 34 + entry.cell.len() + entry.bytes.len();
    entries.iter().map(one).sum()
}

fn decode_entry(buf: &mut &[u8]) -> anyhow::Result<Entry> {
    if take(buf, 4, "entry magic")? != ENTRY_MAGIC {
        return Err(anyhow!("log wire: bad entry magic"));
    }
    let seq = take_u64(buf, "entry seq")?;
    let cell = take_string(buf, "entry cell")?;
    let cell_epoch = take_u64(buf, "entry cell_epoch")?;
    let txid = take_u64(buf, "entry txid")?;
    let len = take_u32(buf, "entry len")? as usize;
    let bytes = take(buf, len, "entry bytes")?.to_vec();
    Ok(Entry {
        seq,
        cell,
        cell_epoch,
        txid,
        bytes,
    })
}

pub fn encode_append(req: &AppendReq) -> Vec<u8> {
    let mut out = Vec::with_capacity(encoded_len(&req.entries) + 64 + req.leader.len());
    out.extend_from_slice(APPEND_MAGIC);
    out.extend_from_slice(&(req.leader.len() as u16).to_le_bytes());
    out.extend_from_slice(req.leader.as_bytes());
    out.extend_from_slice(&req.epoch.to_le_bytes());
    out.extend_from_slice(&req.truncate_to.to_le_bytes());
    out.extend_from_slice(&(req.entries.len() as u32).to_le_bytes());
    for entry in &req.entries {
        encode_entry(entry, &mut out);
    }
    out
}

pub fn decode_append(mut body: &[u8]) -> anyhow::Result<AppendReq> {
    let buf = &mut body;
    if take(buf, 4, "append magic")? != APPEND_MAGIC {
        return Err(anyhow!("log wire: bad append magic"));
    }
    let leader = take_string(buf, "append leader")?;
    validate_log_leader(&leader).context("invalid log leader identity")?;
    let epoch = take_u64(buf, "append epoch")?;
    let truncate_to = take_u64(buf, "append truncate_to")?;
    let entries = decode_entries(buf, "append")?;
    Ok(AppendReq {
        leader,
        epoch,
        truncate_to,
        entries,
    })
}

/// The shared tail of both framed bodies: a count, that many entries,
/// and nothing after them.
fn decode_entries(buf: &mut &[u8], what: &str) -> anyhow::Result<Vec<Entry>> {
    let count = take_u32(buf, what)? as usize;
    let mut entries = Vec::with_capacity(count.min(4096));
    for _ in 0..count {
        entries.push(decode_entry(buf)?);
    }
    if !buf.is_empty() {
        return Err(anyhow!("log wire: trailing bytes after {what}"));
    }
    Ok(entries)
}

pub fn decode_tail_part(mut body: &[u8]) -> anyhow::Result<TailPart> {
    let buf = &mut body;
    if take(buf, 4, "tail magic")? != TAIL_PART_MAGIC {
        return Err(anyhow!("log wire: bad tail magic"));
    }
    let fragment_epoch = take_u64(buf, "tail fragment_epoch")?;
    let base = take_u64(buf, "tail base")?;
    let end = take_u64(buf, "tail end")?;
    anyhow::ensure!(base <= end, "log wire: tail base is above its end");
    let complete = match take(buf, 1, "tail completeness")?[0] {
        0 => false,
        1 => true,
        _ => anyhow::bail!("log wire: invalid tail completeness"),
    };
    let range = TailRange {
        fragment_epoch,
        base,
        end,
        complete,
    };
    let through = take_u64(buf, "tail part through")?;
    let more = take(buf, 1, "tail part more")?[0] != 0;
    Ok(TailPart {
        range,
        through,
        more,
        entries: decode_entries(buf, "tail part")?,
    })
}

/// The frames one commit may carry: consecutive stream frames of ONE
/// fragment. Growing a batch is the only way to build one, and it hands
/// back a frame for another leader or epoch, so `append_batch` never has to
/// decide what a mixed batch means — the caller keeps the refused frame and
/// opens the next batch with it.
pub struct AppendBatch {
    frames: Vec<AppendReq>,
}

impl AppendBatch {
    pub fn new(first: AppendReq) -> Self {
        Self {
            frames: vec![first],
        }
    }

    /// Add a frame of the same fragment, or hand it back untouched.
    pub fn try_push(&mut self, req: AppendReq) -> Result<(), AppendReq> {
        let head = &self.frames[0];
        if req.leader != head.leader || req.epoch != head.epoch {
            return Err(req);
        }
        self.frames.push(req);
        Ok(())
    }

    pub fn frame_count(&self) -> usize {
        self.frames.len()
    }

    pub fn entry_count(&self) -> usize {
        self.frames.iter().map(|frame| frame.entries.len()).sum()
    }
}

#[derive(serde::Serialize, serde::Deserialize)]
pub struct AppendResp {
    pub ok: bool,
    pub end: u64,
    /// The fragment epoch the reported `end` belongs to. A refusal whose
    /// echo matches the request epoch and whose end covers the batch still
    /// confirms durability — the retransmission case — while a refusal
    /// from another fragment says nothing about these sequences. Absent
    /// from binaries that predate hedging, which reads as unconfirmable.
    #[serde(default)]
    pub epoch: Option<u64>,
}

#[derive(serde::Serialize, serde::Deserialize)]
pub struct SealReq {
    #[serde(deserialize_with = "deserialize_log_leader")]
    pub leader: String,
    pub epoch: u64,
}

#[derive(serde::Serialize, serde::Deserialize)]
pub struct SealResp {
    pub end: u64,
    /// The highest sequence that this follower already removed after the
    /// bucket covered it. Recovery must receive every sequence in
    /// `(base, end]` before this follower is complete evidence. An older
    /// follower omits this field, so it cannot certify a recovery pass.
    #[serde(default)]
    pub base: Option<u64>,
    /// The fragment epoch that this response can certify. A name-reused
    /// machine with a fresh disk answers 0. A follower with an incomplete
    /// retained range also answers 0, so an older recovery caller cannot
    /// count a successful-looking response with a gap.
    #[serde(default)]
    pub fragment_epoch: u64,
    /// The fragment epoch that this follower actually holds. Recovery uses
    /// this field to distinguish an incomplete current fragment from a
    /// different fragment. An older follower omits it.
    #[serde(default)]
    pub held_fragment_epoch: Option<u64>,
}

/// Ask for the rows after a sequence, and not more than some bytes of them.
#[derive(Clone, serde::Serialize, serde::Deserialize)]
pub struct TailReq {
    #[serde(deserialize_with = "deserialize_log_leader")]
    pub leader: String,
    after: u64,
    /// The end of the range that the first part named.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    end: Option<u64>,
    max_bytes: u64,
}

impl TailReq {
    fn new(leader: String, after: u64, end: Option<u64>) -> Self {
        Self {
            leader,
            after,
            end,
            max_bytes: fragment::TAIL_PART_BYTES as u64,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TailRange {
    pub fragment_epoch: u64,
    pub base: u64,
    pub end: u64,
    /// True only when the response contains every retained sequence and no
    /// unreadable batch can hide a sequence that the process forgot on restart.
    pub complete: bool,
}

/// Some of the rows of `range`, in order. Each part says again what the follower
/// holds, so a reader sees when that changed between two of them.
pub struct TailPart {
    pub range: TailRange,
    /// The last sequence that this part speaks for.
    pub through: u64,
    pub more: bool,
    pub entries: Vec<Entry>,
}

// ── The follower side ───────────────────────────────────────────────────────

#[derive(serde::Serialize, serde::Deserialize, Clone, Copy, Default, PartialEq, Eq)]
#[doc(hidden)]
pub struct FollowerState {
    pub fragment_epoch: u64,
    pub base: u64,
    pub end: u64,
    pub sealed_to: u64,
    /// A seal has proved every row up to `end`, which no later append moves. A
    /// batch above it was never acknowledged, so after a restart a torn one says
    /// nothing about the rows below. Only the state file carries this.
    #[serde(default)]
    pub proven: bool,
}

// A committed follower batch carries the state transition that its entries
// make durable. The SHA-256 footer distinguishes a complete fsynced batch from
// a crash-torn direct write, so the batch itself can be the recovery commit
// point without a second state-file fsync and rename.
//
//   batch: "CLB1" fragment_epoch base end sealed_to count entry* sha256
const COMMITTED_BATCH_MAGIC: &[u8; 4] = b"CLB1";
const COMMITTED_BATCH_DIGEST_LEN: usize = 32;

#[derive(Clone, Copy)]
enum SuspectEnd {
    Known(u64),
    Unknown,
}

#[derive(Clone, Copy)]
struct DiskRecoveryGap {
    fragment_epoch: u64,
    suspect_end: SuspectEnd,
}

#[derive(Clone, Copy)]
struct LoadedFollowerState {
    state: FollowerState,
    disk_recovery_gap: Option<DiskRecoveryGap>,
}

fn encode_committed_batch(state: FollowerState, entries: &[Entry]) -> Vec<u8> {
    use sha2::Digest as _;

    let mut out = Vec::with_capacity(encoded_len(entries) + 40 + COMMITTED_BATCH_DIGEST_LEN);
    out.extend_from_slice(COMMITTED_BATCH_MAGIC);
    out.extend_from_slice(&state.fragment_epoch.to_le_bytes());
    out.extend_from_slice(&state.base.to_le_bytes());
    out.extend_from_slice(&state.end.to_le_bytes());
    out.extend_from_slice(&state.sealed_to.to_le_bytes());
    out.extend_from_slice(&(entries.len() as u32).to_le_bytes());
    for entry in entries {
        encode_entry(entry, &mut out);
    }
    let digest = sha2::Sha256::digest(&out);
    out.extend_from_slice(&digest);
    out
}

fn follower_batch_range(name: &str, suffix: &str) -> Option<(u64, u64)> {
    let stem = name.strip_suffix(suffix)?;
    let (first, last) = stem.split_once('-')?;
    Some((first.parse().ok()?, last.parse().ok()?))
}

#[cfg(celld_internal_tests)]
#[doc(hidden)]
pub fn sync_directory(path: &Path) -> std::io::Result<()> {
    let filesystem = celld_ltx::DirectFileSystem;
    celld_ltx::FileSystem::sync_all(&filesystem, path)
}

#[cfg(celld_internal_tests)]
type DirectorySyncForTest = dyn Fn(&Path) -> std::io::Result<()> + Send + Sync;

#[derive(Default)]
struct FollowerPersistTiming {
    write_us: u64,
    fsync_us: u64,
    rename_us: u64,
    directory_us: u64,
}

/// A seal has read a whole fragment, which can take longer than the node that
/// asked for it waits.
#[derive(Clone, Copy)]
struct Proof {
    ended_ms: u64,
    /// Nobody waited for the answer.
    unheard: bool,
}

/// One node's store of the log fragments that it follows.
///
/// Each follower session uses `<root>/peerlog/<node>/<generation>/`. The store
/// persists the seal mark before it sends the response, so the mark survives a
/// follower restart. The store also reads the former flat layout during an
/// upgrade.
pub struct FollowerStore {
    root: PathBuf,
    filesystem: Arc<dyn celld_ltx::FileSystem>,
    bucket: Option<Arc<Bucket>>,
    node: String,
    /// A fresh process can recover a smaller end after it finds a damaged
    /// batch or a gap between valid batches. Keep that evidence beside the
    /// recovered state, so an empty recovered range cannot certify completeness.
    logs: Mutex<HashMap<String, LoadedFollowerState>>,
    /// Where the rows of a fragment lie, for the followers that a tail or a
    /// seal has read.
    fragments: Mutex<HashMap<String, Arc<fragment::Fragment>>>,
    /// The last proof of each leader that a seal has asked for.
    proofs: Mutex<HashMap<String, Proof>>,
    /// The most that one part of a tail holds, unless it is one row.
    part_bytes: usize,
    /// Per-leader mutual exclusion over the whole read-modify-write of a
    /// fragment. Without it, an append that loaded state before a seal
    /// persists writes the stale `sealed_to` back afterwards — the seal
    /// mark is atomic in the model and must be atomic here.
    guards: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    /// Leaders whose directory chain this process has already fsynced to
    /// the data root. Ancestor directory entries only change when the
    /// leader directory is created, so re-syncing them on every state
    /// persist was one serial fsync chain per append — the write-latency
    /// floor the 2026-08-25 gate decomposition landed on. A restart
    /// starts empty and conservatively re-syncs each chain once.
    synced_namespaces: Mutex<std::collections::BTreeSet<String>>,
    /// The followers of this node that leave.
    leaving: Arc<last_copy::Leaving>,
    /// The ensemble of this node, once it has one.
    shipper: std::sync::OnceLock<LiveShipper>,
    /// This node has left and follows nobody ([`Self::follow_nobody`]).
    follows_nobody: std::sync::atomic::AtomicBool,
    /// The leaders whose files cannot be read, and since when.
    unreadable: Mutex<HashMap<(String, fragment::Part), u64>>,
    /// How long this node takes a failed read for a disk that will answer again.
    disk_grace_ms: std::sync::atomic::AtomicU64,
    /// The session that this process runs, `<node>/<generation>`.
    session: std::sync::OnceLock<String>,
    /// The sessions that a later one replaced and whose files this process has
    /// judged, so that each costs one read of the bucket at most.
    replaced: Mutex<BTreeSet<String>>,
    #[cfg(celld_internal_tests)]
    directory_sync_for_test: Arc<DirectorySyncForTest>,
}

impl FollowerStore {
    pub fn new(root: &Path, bucket: Option<Arc<Bucket>>, node: &str) -> Self {
        let filesystem = crate::asyncrt::fs();
        #[cfg(celld_internal_tests)]
        let directory_filesystem = filesystem.clone();
        Self {
            root: root.join("peerlog"),
            filesystem,
            bucket,
            node: node.to_string(),
            logs: Mutex::new(HashMap::new()),
            fragments: Default::default(),
            proofs: Default::default(),
            // One row for each part, so that the unit tests cross parts.
            part_bytes: if cfg!(test) {
                1
            } else {
                fragment::TAIL_PART_BYTES
            },
            guards: Mutex::new(HashMap::new()),
            synced_namespaces: Mutex::new(std::collections::BTreeSet::new()),
            leaving: Default::default(),
            shipper: Default::default(),
            follows_nobody: Default::default(),
            replaced: Default::default(),
            unreadable: Default::default(),
            disk_grace_ms: std::sync::atomic::AtomicU64::new(member_grace_ms(0)),
            session: Default::default(),
            #[cfg(celld_internal_tests)]
            directory_sync_for_test: Arc::new(move |path| directory_filesystem.sync_all(path)),
        }
    }

    #[cfg(celld_internal_tests)]
    #[doc(hidden)]
    pub fn new_with_directory_sync_for_test(
        root: &Path,
        bucket: Option<Arc<Bucket>>,
        node: &str,
        directory_sync: impl Fn(&Path) -> std::io::Result<()> + Send + Sync + 'static,
    ) -> Self {
        let mut store = Self::new(root, bucket, node);
        store.directory_sync_for_test = Arc::new(directory_sync);
        store
    }

    /// A store over an injected filesystem, so a test can count every
    /// fsync the serve path issues — the directory sync included, which is
    /// why the directory seam is wired to the same filesystem here.
    #[cfg(celld_internal_tests)]
    #[doc(hidden)]
    pub fn new_with_filesystem_for_test(
        root: &Path,
        bucket: Option<Arc<Bucket>>,
        node: &str,
        filesystem: Arc<dyn celld_ltx::FileSystem>,
    ) -> Self {
        let mut store = Self::new(root, bucket, node);
        let directory_filesystem = filesystem.clone();
        store.filesystem = filesystem;
        store.directory_sync_for_test = Arc::new(move |path| directory_filesystem.sync_all(path));
        store
    }

    #[cfg(celld_internal_tests)]
    fn sync_directory(&self, path: &Path) -> std::io::Result<()> {
        (self.directory_sync_for_test)(path)
    }

    #[cfg(not(celld_internal_tests))]
    fn sync_directory(&self, path: &Path) -> std::io::Result<()> {
        self.filesystem.sync_all(path)
    }

    /// Barrier every directory entry from the session leaf through the data
    /// root. A follower session is `<node>/<generation>`, so the chain is
    /// four directories deep, and a leaf-only fsync leaves the two
    /// intermediate entries outside the barrier the acknowledgment claims.
    ///
    /// The chain is walked on every persist, not only when `create_dir_all`
    /// reports a fresh directory. A predecessor process can create the
    /// chain and die before its own barrier completes; this process would
    /// then find the directories present, skip the fsync, and acknowledge
    /// over a chain that was never durable. The price is four directory
    /// fsyncs for each persist — nine for a steady-state append, which
    /// persists twice for the truncate and syncs the leaf once more for the
    /// entry files.
    fn sync_namespace_to_data_root(&self, leaf: &Path) -> anyhow::Result<()> {
        let data_root = self
            .root
            .parent()
            .ok_or_else(|| anyhow!("peerlog root has no data-root parent"))?;
        for directory in leaf.ancestors() {
            self.sync_directory(directory)?;
            if directory == data_root {
                return Ok(());
            }
        }
        Err(anyhow!(
            "follower directory {} is outside data root {}",
            leaf.display(),
            data_root.display()
        ))
    }

    /// Make the leader directory durable, and the first time this process
    /// commits anything for `leader`, its ancestor chain as well. The leaf
    /// sync makes a rename or a new batch file durable on every commit; the
    /// ancestor chain only holds the directory's creation, so it is synced
    /// once per (process, leader) rather than on every append serve cycle,
    /// and a failed chain sync re-arms so the next commit retries it. A
    /// predecessor can create the chain and die before its own barrier
    /// completes, so a directory that already exists proves nothing. Both
    /// the state chain and the batch commit go through here: a batch
    /// acknowledged over a chain this process never synced would claim a
    /// durability its directory entries do not have.
    fn sync_leader_directory(&self, leader: &str, dir: &Path) -> anyhow::Result<()> {
        let first_commit = self
            .synced_namespaces
            .lock()
            .unwrap()
            .insert(leader.to_string());
        if first_commit {
            if let Err(error) = self.sync_namespace_to_data_root(dir) {
                self.synced_namespaces.lock().unwrap().remove(leader);
                return Err(error);
            }
            return Ok(());
        }
        self.sync_directory(dir)?;
        Ok(())
    }

    fn guard(&self, leader: &str) -> Arc<tokio::sync::Mutex<()>> {
        self.guards
            .lock()
            .unwrap()
            .entry(leader.to_string())
            .or_default()
            .clone()
    }

    fn dir(&self, leader: &str) -> PathBuf {
        self.root.join(leader)
    }

    /// Name the session of this process, for a peer that asks for it.
    pub fn set_session(&self, session: String) {
        let _ = self.session.set(session);
    }

    pub fn session(&self) -> Option<&str> {
        self.session.get().map(String::as_str)
    }

    /// Wait for a disk that fails as long as for a follower that is silent.
    pub fn set_lease_ttl_ms(&self, ttl_ms: u64) {
        let grace_ms = member_grace_ms(ttl_ms);
        self.disk_grace_ms.store(grace_ms, Ordering::SeqCst);
    }

    /// The sessions of which this disk holds something. An error says that nobody
    /// could look, and not that there is none.
    fn followed_sessions(&self) -> std::io::Result<Vec<String>> {
        let list = |path: &Path| match self.filesystem.read_dir(path) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(Vec::new()),
            listed => listed,
        };
        let has_state = |path: &Path| match self.filesystem.metadata(&path.join("state.json")) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
            metadata => metadata.map(|metadata| metadata.is_file),
        };
        let mut sessions = Vec::new();
        let nodes = list(&self.root)?;
        for node in nodes.into_iter().filter(|item| item.is_dir) {
            let Some(node_name) = node.file_name.to_str().map(str::to_string) else {
                continue;
            };
            if has_state(&node.path)? {
                // Keep fragments written by the former flat leader identity
                // reachable during an upgrade.
                sessions.push(node_name.clone());
            }
            let generations = list(&node.path)?;
            for generation in generations.into_iter().filter(|item| item.is_dir) {
                let Some(generation_name) = generation.file_name.to_str().map(str::to_string)
                else {
                    continue;
                };
                if has_state(&generation.path)? {
                    sessions.push(format!("{node_name}/{generation_name}"));
                }
            }
        }
        sessions.sort();
        sessions.dedup();
        Ok(sessions)
    }

    /// The followed sessions whose fragment is not known to be closed. This asks
    /// the disk alone, so a log that was sealed since the last fragment GC is
    /// still among them. A state that cannot be read counts as open.
    ///
    /// Only the state files are read. The batches of a fragment can be larger
    /// than the memory, and they cannot change the answer: no batch follows a
    /// seal, and the GC writes the state of an empty fragment.
    pub fn open_sessions(&self) -> std::io::Result<Vec<String>> {
        let mut sessions = self.followed_sessions()?;
        sessions.retain(|session| {
            self.stored_state(session).map_or(true, |state| {
                let closed = state.sealed_to >= state.fragment_epoch;
                state.fragment_epoch != 0 && !(closed && state.base == state.end)
            })
        });
        Ok(sessions)
    }

    /// The state file of a fragment, without the batches after it.
    fn stored_state(&self, leader: &str) -> anyhow::Result<FollowerState> {
        let bytes = (self.filesystem).read(&self.dir(leader).join("state.json"))?;
        Ok(serde_json::from_slice(&bytes)?)
    }

    #[doc(hidden)]
    pub fn load(&self, leader: &str) -> anyhow::Result<FollowerState> {
        if let Some(loaded) = self.logs.lock().unwrap().get(leader) {
            return Ok(loaded.state);
        }
        let seed = match self.stored_state(leader) {
            // Without its state a fragment looks like none at all, and the next
            // seal would write that down over the file. Only an absent file says
            // that there is none.
            Err(error)
                if error
                    .downcast_ref::<std::io::Error>()
                    .is_some_and(|error| error.kind() != std::io::ErrorKind::NotFound) =>
            {
                return Err(error.context(StateUnreadable))
            }
            state => state.unwrap_or_default(),
        };
        self.is_readable(leader, fragment::Part::State);
        let loaded = self.recover_from_disk(leader, seed)?;
        self.logs.lock().unwrap().insert(leader.to_string(), loaded);
        Ok(loaded.state)
    }

    /// The state to answer a recovery with, or `None` when the disk has failed to
    /// give it for the whole grace. This follower then has nothing to say, and
    /// its files stay as they are.
    ///
    /// A process that has no descriptor or memory left says nothing about its disk,
    /// however long that lasts, and the recovery asks again.
    fn load_to_answer(&self, leader: &str) -> anyhow::Result<Option<FollowerState>> {
        match self.load(leader) {
            Err(error)
                if error.is::<StateUnreadable>()
                    && !error
                        .downcast_ref::<std::io::Error>()
                        .is_some_and(fragment::is_short_of_resources)
                    && self.gives_up_on_disk(leader, fragment::Part::State, &error) =>
            {
                Ok(None)
            }
            state => state.map(Some),
        }
    }

    fn cache_state(&self, leader: &str, state: FollowerState) {
        if state.base == state.end {
            self.fragments.lock().unwrap().remove(leader);
        }
        let mut logs = self.logs.lock().unwrap();
        let disk_recovery_gap = logs.get(leader).and_then(|loaded| {
            let gap = loaded.disk_recovery_gap?;
            (gap.fragment_epoch == state.fragment_epoch
                && !matches!(gap.suspect_end, SuspectEnd::Known(end) if state.end >= end))
            .then_some(gap)
        });
        logs.insert(
            leader.to_string(),
            LoadedFollowerState {
                state,
                disk_recovery_gap,
            },
        );
    }

    fn recovered_disk_range_complete(&self, leader: &str) -> bool {
        self.logs
            .lock()
            .unwrap()
            .get(leader)
            .is_none_or(|loaded| loaded.disk_recovery_gap.is_none())
    }

    #[doc(hidden)]
    pub fn persist(&self, leader: &str, state: FollowerState) -> anyhow::Result<()> {
        self.persist_timed(leader, state).map(|_| ())
    }

    fn persist_timed(
        &self,
        leader: &str,
        state: FollowerState,
    ) -> anyhow::Result<FollowerPersistTiming> {
        let dir = self.dir(leader);
        self.filesystem.create_dir_all(&dir)?;
        let path = dir.join("state.json");
        let tmp = dir.join("state.json.tmp");
        let write_started = mono_us();
        self.filesystem.write(&tmp, &serde_json::to_vec(&state)?)?;
        let write_us = mono_us().saturating_sub(write_started);
        let fsync_started = mono_us();
        self.filesystem.sync_all(&tmp)?;
        let fsync_us = mono_us().saturating_sub(fsync_started);
        let rename_started = mono_us();
        self.filesystem.rename(&tmp, &path)?;
        let rename_us = mono_us().saturating_sub(rename_started);
        let dir_started = mono_us();
        self.sync_leader_directory(leader, &dir)?;
        let directory_us = mono_us().saturating_sub(dir_started);
        self.cache_state(leader, state);
        Ok(FollowerPersistTiming {
            write_us,
            fsync_us,
            rename_us,
            directory_us,
        })
    }

    /// Adopt a new fragment epoch — only against the record. A leader's
    /// stream announcing an epoch is not authority: a fenced leader could
    /// invent one above our seal mark and talk past the fence, so the view
    /// change is verified against `log/<leader>.json` before any entry at
    /// the new epoch is accepted.
    async fn adopt(&self, leader: &str, epoch: u64, first_seq: u64) -> bool {
        let Some(bucket) = &self.bucket else {
            return false;
        };
        let record = match read_record(bucket, leader).await {
            Ok(Some(folded)) => folded.record,
            _ => return false,
        };
        let member = record.ensemble.contains(&self.node);
        let Ok(state) = self.load(leader) else {
            return false;
        };
        if record.epoch != epoch
            || record.state != LogState::Open
            || !member
            || state.sealed_to >= epoch
            || first_seq != 1
        {
            return false;
        }
        // A new fragment has no durable records before its first append.
        // Starting above sequence 1 would let its seal response certify an
        // epoch whose missing prefix cannot be gathered during recovery.
        // Old-fragment entries are garbage the record no longer references.
        // A damaged old batch has no readable epoch. If cleanup fails, its
        // range can poison the new fragment's completeness evidence. Refuse
        // adoption until cleanup succeeds; persist also syncs these deletions.
        if let Err(error) = self.retire_rows(bucket, leader, state).await {
            warn!(leader, epoch, %error, "fragment adoption could not remove the old files");
            return false;
        }
        self.persist(
            leader,
            FollowerState {
                fragment_epoch: epoch,
                base: first_seq.saturating_sub(1),
                end: first_seq.saturating_sub(1),
                sealed_to: state.sealed_to,
                proven: false,
            },
        )
        .is_ok()
    }

    fn remove_entries_below(&self, leader: &str, seq: u64) -> anyhow::Result<()> {
        let dir = self.dir(leader);
        let read = match self.filesystem.read_dir(&dir) {
            Ok(read) => read,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(error) => return Err(error.into()),
        };
        for item in read {
            let name = item.file_name;
            let Some(name) = name.to_str() else { continue };
            if let Some(stem) = name.strip_suffix(".entry") {
                if stem.parse::<u64>().is_ok_and(|s| s <= seq) {
                    self.filesystem.remove_file(&item.path)?;
                }
            } else if let Some(stem) = name.strip_suffix(".entries") {
                // A batch file goes only when its WHOLE range is behind the
                // watermark. A straddling batch keeps its covered entries:
                // truncation is space reclamation, not a correctness
                // boundary, so retaining them is free.
                if stem
                    .split_once('-')
                    .and_then(|(_, last)| last.parse::<u64>().ok())
                    .is_some_and(|last| last <= seq)
                {
                    self.filesystem.remove_file(&item.path)?;
                }
            } else if follower_batch_range(name, ".batch").is_some_and(|(_, last)| last <= seq) {
                self.filesystem.remove_file(&item.path)?;
            }
        }
        Ok(())
    }

    /// One frame through the batch commit: the stream and the one-shot
    /// `/peer/log/append` share a single implementation, so an answer
    /// means the same thing on both transports.
    pub async fn append(&self, req: AppendReq) -> AppendResp {
        let mut answers = self.append_batch(AppendBatch::new(req)).await;
        debug_assert_eq!(answers.len(), 1, "one frame in, one answer out");
        answers.pop().expect("append_batch answers every frame")
    }

    /// Commit a batch of consecutive frames of one fragment as ONE
    /// durability chain and answer every frame from the committed end.
    ///
    /// Each frame's answer is its own: confirmed when the committed end
    /// reaches its last sequence, refused otherwise — exactly what it
    /// would have received alone, because the contiguity rule accepts the
    /// batch's entries in the order the frames arrived and a refusal stops
    /// the batch where a lone frame would have been refused. The cost this
    /// removes is one fsync chain per frame; see `serve_log_stream`.
    pub async fn append_batch(&self, batch: AppendBatch) -> Vec<AppendResp> {
        fn refusals(count: usize, state: FollowerState) -> Vec<AppendResp> {
            (0..count)
                .map(|_| AppendResp {
                    ok: false,
                    end: state.end,
                    epoch: Some(state.fragment_epoch),
                })
                .collect()
        }
        let frames = batch.frames;
        let leader = frames[0].leader.clone();
        let epoch = frames[0].epoch;
        let total_entries: usize = frames.iter().map(|frame| frame.entries.len()).sum();
        let handled = mono_us();
        let guard = self.guard(&leader);
        let guard_started = mono_us();
        let _held = guard.lock().await;
        let guard_us = mono_us().saturating_sub(guard_started);
        let _emit = HandleTiming {
            handled,
            guard_us,
            entries: total_entries,
        };
        let mut state = match self.load(&leader) {
            Ok(state) => state,
            Err(error) => {
                warn!(leader, %error, "append could not recover the follower state");
                return refusals(frames.len(), FollowerState::default());
            }
        };
        if total_entries > 0 && self.follows_nobody.load(Ordering::SeqCst) {
            // The leader goes on with the bucket and finds another follower.
            return refusals(frames.len(), state);
        }
        if state.fragment_epoch != epoch {
            if total_entries == 0 {
                // An idle probe at an epoch we do not hold: adopting here
                // would fix the fragment base at zero and poison the next
                // real append, so refuse — the probe measured the guard
                // lock and nothing else.
                return refusals(frames.len(), state);
            }
            let first = frames
                .iter()
                .flat_map(|frame| frame.entries.first())
                .map(|entry| entry.seq)
                .next()
                .unwrap_or(0);
            if !self.adopt(&leader, epoch, first).await {
                // A refusal here degrades the leader to bucket acks; the
                // silent version cost the lab an unattributed 85 s window.
                warn!(
                    leader,
                    epoch,
                    held_epoch = state.fragment_epoch,
                    sealed_to = state.sealed_to,
                    "append refused: fragment adoption failed against the record"
                );
                return refusals(frames.len(), state);
            }
            // Successful adoption installed its state in the cache.
            state = match self.load(&leader) {
                Ok(state) => state,
                Err(_) => return refusals(frames.len(), state),
            };
        }
        // The shipping decision is celld_logic::log_tier::FollowerLog; drive
        // it entry by entry so the seal and contiguity refusals are exactly
        // the modeled ones.
        let mut log = log_tier::FollowerLog {
            fragment_epoch: state.fragment_epoch,
            base: state.base,
            end: state.end,
            sealed_to: state.sealed_to,
        };
        let dir = self.dir(&leader);
        if self.filesystem.create_dir_all(&dir).is_err() {
            return refusals(frames.len(), state);
        }
        // The accepted prefix of every frame in the burst persists as ONE
        // checksum-protected commit file. It carries the entries and their
        // resulting follower state, so one file fsync plus the directory
        // barrier makes the whole transition recoverable — per burst, not
        // per frame. A crash-torn direct write has no valid digest and is
        // ignored; a later state-file rewrite is not on the hot append path.
        let persist_started = mono_ms();
        let mut entry_write_us = 0_u64;
        let mut entry_fsync_us = 0_u64;
        let mut entry_directory_us = 0_u64;
        // Each frame's answer needs its own last sequence after the frames
        // have given up their entries to the commit below.
        let frame_count = frames.len();
        let lasts: Vec<Option<u64>> = frames
            .iter()
            .map(|frame| frame.entries.last().map(|entry| entry.seq))
            .collect();
        let truncate_to = frames
            .iter()
            .map(|frame| frame.truncate_to)
            .max()
            .unwrap_or(0);
        let mut accepted: Vec<Entry> = Vec::new();
        'accept: for frame in frames {
            // A frame the fragment already covers confirms from the end
            // without reapplying — the resume rule's follower half. The
            // model refuses a covered sequence as a contiguity break, and
            // alone that refusal is harmless because the frame's answer is
            // read off the end anyway; in a batch it must not stop the
            // frames behind it, which a retransmission delivers in the same
            // burst as the duplicate. Only a real gap or seal stops the
            // batch, where it would have refused the lone frame too.
            if frame
                .entries
                .last()
                .is_none_or(|entry| entry.seq <= log.end)
            {
                continue;
            }
            for entry in frame.entries {
                if !log.accept_append(epoch, entry.seq) {
                    warn!(
                        leader,
                        epoch,
                        seq = entry.seq,
                        end = log.end,
                        sealed_to = log.sealed_to,
                        "append refused: seal or contiguity"
                    );
                    break 'accept;
                }
                accepted.push(entry);
            }
        }
        let mut new_state = FollowerState {
            fragment_epoch: log.fragment_epoch,
            base: log.base,
            end: log.end,
            sealed_to: log.sealed_to,
            proven: state.proven,
        };
        // The truncate folds into the commit file's state. The watermark is
        // monotone per lane, so the burst's newest value is what applying
        // each frame's in turn would leave — capped below the burst's first
        // accepted sequence, because `read_batch` rejects a
        // file whose first entry is at or below its base, and a later
        // frame's watermark can cover an earlier frame's range once the
        // bucket proves it mid-burst. The rest of the truncation arrives
        // with the next round's watermark.
        let truncate_to = match accepted.first() {
            Some(first) => truncate_to.min(first.seq.saturating_sub(1)),
            None => truncate_to,
        };
        if truncate_to > 0 {
            let mut truncated = log_tier::FollowerLog {
                fragment_epoch: new_state.fragment_epoch,
                base: new_state.base,
                end: new_state.end,
                sealed_to: new_state.sealed_to,
            };
            truncated.truncate(truncate_to.min(new_state.end));
            new_state.base = truncated.base;
        }

        let mut commit_ok = true;
        if !accepted.is_empty() {
            let first = accepted
                .first()
                .expect("an accepted batch has a first entry")
                .seq;
            let last = accepted
                .last()
                .expect("an accepted batch has a last entry")
                .seq;
            let path = dir.join(format!("{first}-{last}.batch"));
            let encoded = encode_committed_batch(new_state, &accepted);
            let write_started = mono_us();
            let write = self.filesystem.write(&path, &encoded);
            // The body of the request, its entries, and this copy.
            crate::memory::large_buffers_freed(3 * encoded.len());
            drop(encoded);
            entry_write_us = mono_us().saturating_sub(write_started);
            let write = write.and_then(|()| {
                let fsync_started = mono_us();
                let result = self.filesystem.sync_all(&path);
                entry_fsync_us = mono_us().saturating_sub(fsync_started);
                result
            });
            if write.is_err() {
                commit_ok = false;
            } else {
                let directory_started = mono_us();
                if let Err(error) = self.sync_leader_directory(&leader, &dir) {
                    // The complete file can survive despite a failed barrier.
                    // Recovering it is safe because its own fsync finished; if
                    // its name disappears, the failed append was never acked.
                    warn!(
                        leader,
                        epoch,
                        end = state.end,
                        %error,
                        "append refused: batch directory sync failed"
                    );
                    commit_ok = false;
                }
                crate::memory::drop_file_cache(&path);
                entry_directory_us = mono_us().saturating_sub(directory_started);
            }
        }
        let handle_ms = mono_us().saturating_sub(_emit.handled) / 1000;
        let persist_ms = mono_ms().saturating_sub(persist_started);
        let state_started = mono_ms();
        let state_persist = if !commit_ok {
            Err(anyhow!("the follower batch did not reach its commit point"))
        } else if !accepted.is_empty() {
            self.cache_state(&leader, new_state);
            // Reclaim committed ranges only after the new base is durable.
            // The deletion is best-effort and needs no second directory sync:
            // a crash can retain covered files, which `tail` already hides.
            // While the bucket takes nothing the base stays, and the directory
            // grows: reading it for each append would cost ever more.
            if new_state.base > state.base {
                let _ = self.remove_entries_below(&leader, new_state.base);
            }
            Ok(FollowerPersistTiming::default())
        } else if new_state != state {
            // A duplicate append can still advance only the bucket watermark.
            // With no new batch to carry it, retain the ordinary state chain.
            self.persist_timed(&leader, new_state)
        } else {
            Ok(FollowerPersistTiming::default())
        };
        let state_ok = state_persist.is_ok();
        let state_timing = state_persist.unwrap_or_default();
        info!(
            event = "log_append_serve",
            leader,
            frames = frame_count,
            entries = total_entries,
            guard_ms = _emit.guard_us / 1000,
            handle_ms,
            persist_ms,
            state_ms = mono_ms().saturating_sub(state_started),
            entry_write_us,
            entry_fsync_us,
            entry_directory_us,
            state_write_us = state_timing.write_us,
            state_fsync_us = state_timing.fsync_us,
            state_rename_us = state_timing.rename_us,
            state_directory_us = state_timing.directory_us,
            "follower persisted an append batch"
        );
        if !state_ok {
            return refusals(frame_count, state);
        }
        lasts
            .into_iter()
            .map(|last| {
                let last = last.unwrap_or(new_state.end);
                AppendResp {
                    ok: new_state.end >= last,
                    end: new_state.end,
                    epoch: Some(new_state.fragment_epoch),
                }
            })
            .collect()
    }

    /// Persist the seal mark BEFORE answering: once the response leaves,
    /// this follower must refuse the sealed epoch forever, including across
    /// a restart.
    pub async fn seal(&self, req: &SealReq) -> anyhow::Result<SealResp> {
        let arrived_ms = mono_ms();
        let guard = self.guard(&req.leader);
        let _held = guard.lock().await;
        // A proof that ended while this one waited for it, or whose answer came too
        // late, is the answer. To start over would be too late again, for ever.
        // After any other one the disk can have failed, so it is read again.
        let known = self.proofs.lock().unwrap().remove(&req.leader);
        let known = known.filter(|proof| proof.unheard || proof.ended_ms > arrived_ms);
        let just_read = known.is_some() || !self.logs.lock().unwrap().contains_key(&req.leader);
        let Some(state) = self.load_to_answer(&req.leader)? else {
            return Ok(SealResp {
                end: 0,
                base: Some(0),
                fragment_epoch: 0,
                held_fragment_epoch: Some(0),
            });
        };
        let mut log = log_tier::FollowerLog {
            fragment_epoch: state.fragment_epoch,
            base: state.base,
            end: state.end,
            sealed_to: state.sealed_to,
        };
        let end = log.seal(req.epoch);
        let sealed = FollowerState {
            sealed_to: log.sealed_to,
            ..state
        };
        self.persist(&req.leader, sealed)?;
        // `fragment_epoch` is the field that older recovery callers already
        // use as their certificate. Inspect the frozen tail before returning
        // it, so a torn current fragment fails closed even when the caller
        // ignores the newer range fields. The actual epoch travels
        // separately so a new caller can still gather the readable prefix
        // and classify the incomplete fragment conclusively.
        let retained_complete = end == state.end && self.prove(&req.leader, state, just_read)?;
        let now = mono_ms();
        let proof = Proof {
            ended_ms: known.map_or(now, |proof| proof.ended_ms),
            unheard: now - arrived_ms >= PEER_ANSWER_TIMEOUT.as_millis() as u64,
        };
        (self.proofs.lock().unwrap()).insert(req.leader.clone(), proof);
        if !retained_complete {
            warn!(
                leader = req.leader,
                fragment_epoch = state.fragment_epoch,
                base = state.base,
                end,
                "sealed follower cannot certify its incomplete retained range"
            );
        } else if !sealed.proven && sealed.sealed_to >= sealed.fragment_epoch {
            let proven = FollowerState {
                proven: true,
                ..sealed
            };
            self.persist(&req.leader, proven)?;
        }
        Ok(SealResp {
            end,
            base: Some(state.base),
            fragment_epoch: if retained_complete {
                state.fragment_epoch
            } else {
                0
            },
            held_fragment_epoch: Some(state.fragment_epoch),
        })
    }

    /// One fragment-GC pass over every leader this node follows. A
    /// fragment is garbage when its epoch is closed: the record moved past
    /// it (reconfiguration or a reopened incarnation force-tiered or
    /// recovered it away), or the record at its epoch is Sealed (recovery
    /// certified and uploaded the tail, so this copy is redundant by
    /// write-all). After a recorded loss the files are set aside instead
    /// (`retire_rows`). The deletion runs under the per-leader guard, keeps the
    /// state file, and extends the seal mark over the closed epoch, so a
    /// straggling append at it is refused rather than resurrected.
    pub async fn gc_fragments(&self) {
        let Some(bucket) = &self.bucket else { return };
        let leaders = match self.followed_sessions() {
            Ok(leaders) => leaders,
            Err(error) => {
                warn!(%error, "cannot look for the logs that this node follows");
                return;
            }
        };
        for leader in leaders {
            let record = match read_record(bucket, &leader).await {
                Ok(Some(folded)) => folded.record,
                Ok(None) => {
                    if let Err(error) = self.retire_replaced(bucket, &leader).await {
                        warn!(leader, %error, "cannot judge the rows of a replaced session");
                    }
                    continue;
                }
                Err(_) => continue,
            };
            let guard = self.guard(&leader);
            let _held = guard.lock().await;
            let Ok(state) = self.load(&leader) else {
                continue;
            };
            if state.fragment_epoch == 0 {
                continue;
            }
            let closed = log_tier::fragment_closed(&record, state.fragment_epoch);
            if !closed {
                continue;
            }
            if state.base == state.end
                && self
                    .filesystem
                    .metadata(&self.dir(&leader).join("state.json"))
                    .is_ok_and(|metadata| metadata.is_file)
            {
                // Already empty; nothing to remove, and the state file
                // stays as the seal-mark carrier.
                let _ = self.persist(
                    &leader,
                    FollowerState {
                        sealed_to: state.sealed_to.max(state.fragment_epoch),
                        ..state
                    },
                );
                continue;
            }
            if let Err(error) = self.retire_rows(bucket, &leader, state).await {
                warn!(leader, %error, "fragment GC could not remove the files; trying again");
                continue;
            }
            if self
                .persist(
                    &leader,
                    FollowerState {
                        fragment_epoch: state.fragment_epoch,
                        base: state.end,
                        end: state.end,
                        sealed_to: state.sealed_to.max(state.fragment_epoch),
                        proven: state.proven,
                    },
                )
                .is_ok()
            {
                info!(
                    leader,
                    epoch = state.fragment_epoch,
                    "fragment GC: closed epoch's fragments removed"
                );
            }
        }
    }
}

/// Flush order of a retained bundle key, `log/<session>/bundle/e<epoch>-<seq>.ltxb`,
/// as the numeric (epoch, seq) pair: the shipper's sequence counter is
/// monotonic for the session and the epoch only rises, so this is the order
/// the rows were captured in. A key sort is not: `e10-` sorts before `e9-`.
/// A key that does not parse sorts last, after every bundle the shipper
/// named, so a foreign object under the prefix cannot move a real bundle.
fn bundle_flush_order(key: &str) -> (u64, u64, String) {
    let parsed = key
        .rsplit('/')
        .next()
        .and_then(|name| name.strip_prefix('e'))
        .and_then(|name| name.strip_suffix(".ltxb"))
        .and_then(|name| name.split_once('-'))
        .and_then(|(epoch, seq)| Some((epoch.parse::<u64>().ok()?, seq.parse::<u64>().ok()?)));
    match parsed {
        Some((epoch, seq)) => (epoch, seq, String::new()),
        None => (u64::MAX, u64::MAX, key.to_string()),
    }
}

/// Split the listed bundles, `(key, size)`, into the gather windows of a
/// recovery: consecutive bundles in flush order whose sizes sum to at most
/// `budget`. A bundle larger than the budget is a window of its own, so the
/// fold always advances, and an empty listing is one empty window, so the
/// follower tails still fold. The listing's size is the bound on the rows a
/// window's bundles can carry, so the plan needs no read.
fn gather_windows(mut bundles: Vec<(String, u64)>, budget: u64) -> Vec<Vec<String>> {
    bundles.sort_by_cached_key(|(key, _)| bundle_flush_order(key));
    let mut windows: Vec<Vec<String>> = vec![Vec::new()];
    let mut held = 0_u64;
    for (key, size) in bundles {
        let open = windows.last_mut().expect("a gather window is always open");
        if !open.is_empty() && held.saturating_add(size) > budget {
            windows.push(vec![key]);
            held = size;
        } else {
            open.push(key);
            held = held.saturating_add(size);
        }
    }
    windows
}

/// How long a follower may take before the first byte of an answer. After a
/// restart it reads all that it holds before it answers a seal, and it does so
/// for each tail. A follower that is not there refuses the connection, or
/// fails the connect timeout.
const PEER_ANSWER_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(60);

/// How long the next bytes of an answer may take. The whole answer has no
/// limit: a tail holds every row that the bucket has not, which after an
/// outage of the store is all that was written in it.
const PEER_PROGRESS_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

/// The signed production implementation. It preserves the previous request
/// construction, authentication and response validation. A request without a
/// deadline of its own lasts as long as the answer makes progress.
struct SignedPeerTransport {
    http: reqwest::Client,
    auth: Arc<PeerAuth>,
}

impl SignedPeerTransport {
    fn new(auth: Arc<PeerAuth>) -> Self {
        Self {
            http: reqwest::Client::builder()
                .connect_timeout(std::time::Duration::from_secs(5))
                .tcp_nodelay(true)
                .build()
                .expect("build log peer client"),
            auth,
        }
    }
}

impl LogTransport for SignedPeerTransport {
    fn post<'a>(
        &'a self,
        node: &'a str,
        addr: &'a str,
        path: &'a str,
        body: Vec<u8>,
        deadline: Option<std::time::Duration>,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = anyhow::Result<bytes::Bytes>> + Send + 'a>,
    > {
        Box::pin(async move {
            let mut builder = self.http.post(format!("http://{addr}{path}"));
            if let Some(deadline) = deadline {
                builder = builder.timeout(deadline);
            }
            let request = self.auth.sign(builder, "POST", path, &body, node)?;
            let answer = request.body(body).send();
            let mut response = crate::asyncrt::timeout(PEER_ANSWER_TIMEOUT, answer)
                .await
                .map_err(|_| anyhow!("no answer for {PEER_ANSWER_TIMEOUT:?}"))??;
            // Status before response-auth: an older peer can answer an
            // unsigned route error, and callers need that status to classify
            // a protocol-incapable member separately from transport failure.
            if !response.status().is_success() {
                let status = response.status();
                let error = PeerHttpError::read(response);
                let error = crate::asyncrt::timeout(PEER_PROGRESS_TIMEOUT, error)
                    .await
                    .map_err(|_| anyhow!("peer {node} answered {status} and stalled"))?;
                return Err(
                    anyhow::Error::new(error).context(format!("peer {node} answered {status}"))
                );
            }
            crate::peer_auth::validate_response(response.headers())?;
            let mut answer = Vec::new();
            // A buffer that grows holds a large answer twice while it moves.
            let _ = answer.try_reserve_exact(response.content_length().unwrap_or(0) as usize);
            while let Some(bytes) = crate::asyncrt::timeout(PEER_PROGRESS_TIMEOUT, response.chunk())
                .await
                .map_err(|_| anyhow!("the answer stalled after {} bytes", answer.len()))??
            {
                answer.extend_from_slice(&bytes);
            }
            Ok(answer.into())
        })
    }

    fn answers<'a>(
        &'a self,
        node: &'a str,
        addr: &'a str,
        deadline: std::time::Duration,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = bool> + Send + 'a>> {
        Box::pin(async move {
            crate::peer_probe::answers(&self.http, &self.auth, node, addr, deadline).await
        })
    }

    fn open_stream<'a>(
        &'a self,
        node: &'a str,
        addr: &'a str,
        path: &'a str,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = anyhow::Result<LogStreamIo>> + Send + 'a>>
    {
        Box::pin(async move {
            // A dedicated client, for one long-lived stream. The
            // handshake is authenticated both ways — the request by the
            // peer HMAC, the 101 by the response validation — and the
            // upgraded byte channel inherits that establishment, which is
            // the same trust shape as every other authenticated connection.
            let client = reqwest::Client::builder()
                .connect_timeout(std::time::Duration::from_secs(5))
                .tcp_nodelay(true)
                .build()?;
            let builder = client
                .post(format!("http://{addr}{path}"))
                .header(hyper::header::CONNECTION, "upgrade")
                .header(hyper::header::UPGRADE, "celld-log-stream");
            let request = self.auth.sign(builder, "POST", path, &[], node)?;
            let response = request.send().await?;
            if response.status() != reqwest::StatusCode::SWITCHING_PROTOCOLS {
                let status = response.status();
                return Err(anyhow::Error::new(PeerHttpError::read(response).await)
                    .context(format!("peer {node} refused the stream: {status}")));
            }
            crate::peer_auth::validate_response(response.headers())?;
            Ok(Box::new(response.upgrade().await?) as LogStreamIo)
        })
    }
}

/// A peer answered with an HTTP error status: typed so callers can tell
/// "the route is not there" from transport silence.
#[derive(Debug)]
struct PeerHttpError {
    status: reqwest::StatusCode,
    speaker: Speaker,
}

/// Who an HTTP error at a member's address can come from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Speaker {
    /// The member, as far as the answer tells.
    Member,
    /// Not known to be the member: another node that refused a request which
    /// names the member, a node that does not know the fleet key, or a service
    /// that does not speak the peer protocol.
    Stranger,
}

impl PeerHttpError {
    async fn read(mut response: reqwest::Response) -> Self {
        let status = response.status();
        // celld marks every answer on its peer routes, errors included.
        let celld = response
            .headers()
            .contains_key(crate::peer_auth::RESPONSE_VERSION_HEADER);
        let speaker = match status {
            _ if !celld => Speaker::Stranger,
            reqwest::StatusCode::UNAUTHORIZED => Speaker::Stranger,
            // The member itself refuses a replay with the same status, so the
            // text decides. Every release writes it.
            reqwest::StatusCode::CONFLICT => {
                let refusal = crate::peer_auth::VerifyError::WrongTarget.message();
                let mut body = Vec::new();
                while body.len() <= refusal.len() {
                    match response.chunk().await {
                        Ok(Some(chunk)) => body.extend_from_slice(&chunk),
                        Ok(None) | Err(_) => break,
                    }
                }
                if body == refusal.as_bytes() {
                    Speaker::Stranger
                } else {
                    Speaker::Member
                }
            }
            _ => Speaker::Member,
        };
        Self { status, speaker }
    }
}

/// Did the member itself answer the request that failed with `error`? Its
/// rows can then become readable, so a gather waits for it however old its
/// lease is. An answer of a stranger only proves that the member is not at
/// this address now. A replaced pod is gone, but a member that moved with its
/// disk is not, so the member then counts as unreachable: a gather gives up
/// on it after the ordinary grace of its lease, neither earlier nor later.
/// A member that restarted at its address under the same node name accepts
/// the request, whatever its session, and answers from its disk.
fn member_answered(error: &anyhow::Error) -> bool {
    error
        .downcast_ref::<PeerHttpError>()
        .is_some_and(|http| http.speaker == Speaker::Member)
        || error.downcast_ref::<serde_json::Error>().is_some()
        || error.downcast_ref::<UndecodableTail>().is_some()
}

impl std::fmt::Display for PeerHttpError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "peer answered {}", self.status)
    }
}

impl std::error::Error for PeerHttpError {}

// ── The leader side ─────────────────────────────────────────────────────────

#[derive(Clone, PartialEq, Eq)]
#[doc(hidden)]
pub struct Member {
    pub node: String,
    pub addr: String,
}

/// One round's work for one member lane: the shared request and the slot
/// its answer lands in.
#[doc(hidden)]
pub struct LaneJob {
    pub req: Arc<AppendReq>,
    /// Submission time, for the lane-wait split in the rtt event.
    pub enqueued: u64,
    /// The request's entry bytes, released from the stream window when the
    /// member answers.
    pub bytes: u64,
    pub resp: tokio::sync::oneshot::Sender<Option<(String, u64)>>,
}

/// One outstanding round, counted from submission until its completion is
/// applied or discarded. The completion owns this guard after the network
/// future resolves, so cancellation releases every reservation exactly once.
/// Follower-side handler timing carrier for the serve event.
struct HandleTiming {
    handled: u64,
    guard_us: u64,
    #[allow(dead_code)]
    entries: usize,
}

struct OutstandingRound(Arc<std::sync::atomic::AtomicU64>);

impl Drop for OutstandingRound {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

/// The fleet shipper for ONE ensemble at one epoch: assigns sequence
/// numbers, POSTs pipelined batches to every member, and reports all-acked.
/// Each member's ordered lane keeps its fragment contiguous. Membership and
/// epoch are immutable, so an ensemble change builds and swaps a new shipper.
/// The stream window (the stream-window design): per-member
/// append accounting and the fleet watermark. Each ordered lane keeps the
/// contiguous acked end its follower reports, the watermark is the minimum
/// across members, and admission is bounded per lane by appends and bytes,
/// so a slow member becomes bounded backpressure instead of unbounded
/// queueing. `CELLD_LOG_WINDOW=0` (the default) disables the stream and
/// the ship loop keeps today's round bound.
#[doc(hidden)]
pub struct StreamWindow {
    /// Appends one lane may hold in flight.
    window: u64,
    /// Request bytes one lane may hold in flight.
    byte_cap: u64,
    lanes: Vec<StreamLane>,
    /// The fleet watermark: the minimum contiguous acked end across
    /// members. Monotone by `fetch_max`; a concurrent stale minimum can
    /// only be conservative, never ahead.
    watermark: std::sync::atomic::AtomicU64,
}

struct StreamLane {
    inflight: std::sync::atomic::AtomicU64,
    bytes: std::sync::atomic::AtomicU64,
    /// This member's contiguous acked end. Monotone because the lane is
    /// one ordered worker and `append_confirms` only accepts an end that
    /// covers the batch at the leader's fragment epoch.
    acked: std::sync::atomic::AtomicU64,
}

impl StreamWindow {
    #[doc(hidden)]
    pub fn new(window: u64, byte_cap: u64, members: usize) -> Self {
        Self {
            window,
            byte_cap,
            lanes: (0..members)
                .map(|_| StreamLane {
                    inflight: std::sync::atomic::AtomicU64::new(0),
                    bytes: std::sync::atomic::AtomicU64::new(0),
                    acked: std::sync::atomic::AtomicU64::new(0),
                })
                .collect(),
            watermark: std::sync::atomic::AtomicU64::new(0),
        }
    }

    /// True while every lane has room for one more append. The slowest
    /// member closes the window; its lane refilling is what reopens it.
    #[doc(hidden)]
    pub fn admit(&self) -> bool {
        self.lanes.iter().all(|lane| {
            lane.inflight.load(Ordering::SeqCst) < self.window
                && lane.bytes.load(Ordering::SeqCst) < self.byte_cap
        })
    }

    #[doc(hidden)]
    pub fn submitted(&self, lane: usize, bytes: u64) {
        self.lanes[lane].inflight.fetch_add(1, Ordering::SeqCst);
        self.lanes[lane].bytes.fetch_add(bytes, Ordering::SeqCst);
    }

    #[doc(hidden)]
    pub fn answered(&self, lane: usize, bytes: u64) {
        self.lanes[lane].inflight.fetch_sub(1, Ordering::SeqCst);
        self.lanes[lane].bytes.fetch_sub(bytes, Ordering::SeqCst);
    }

    /// A confirmed append: advance the lane's acked end to what its
    /// follower reported and recompute the watermark. Returns the new
    /// watermark when it moved. A refusal or failure never reaches here,
    /// so a lagging or refusing member pins the watermark in place.
    #[doc(hidden)]
    pub fn confirmed(&self, lane: usize, end: u64) -> Option<u64> {
        self.lanes[lane].acked.fetch_max(end, Ordering::SeqCst);
        let minimum = self
            .lanes
            .iter()
            .map(|lane| lane.acked.load(Ordering::SeqCst))
            .min()
            .unwrap_or(0);
        let prior = self.watermark.fetch_max(minimum, Ordering::SeqCst);
        (minimum > prior).then_some(minimum)
    }

    #[cfg(celld_internal_tests)]
    #[doc(hidden)]
    pub fn watermark(&self) -> u64 {
        self.watermark.load(Ordering::SeqCst)
    }
}

/// The fleet shipper for ONE ensemble at one epoch: assigns sequence
/// numbers, POSTs one in-flight batch to every member, and reports
/// all-acked. One batch at a time is what keeps each follower's fragment
/// contiguous. Membership and epoch are immutable — an ensemble change
/// builds a new shipper and the manager swaps it.
pub struct FleetShipper {
    node: String,
    transport: Arc<dyn LogTransport>,
    live_log: Arc<LiveLogTransitions>,
    record: log_tier::LogRecord,
    /// True only after the authoritative record applies `may_have_fleet_acks`
    /// for this epoch. The first eligible batch publishes the marker before
    /// its acknowledgements are credited; a failed publication permanently
    /// degrades the shipper. Recovery uses the marker to distinguish an epoch
    /// without fleet credits from an all-amnesiac ensemble with possible acks.
    activated: Arc<std::sync::atomic::AtomicBool>,
    epoch: u64,
    members: Vec<Member>,
    /// One ordered lane per member: a single worker serves that member's
    /// rounds strictly in submission order, so pipelining across rounds
    /// can never reorder appends at a follower — contiguity holds by
    /// construction and the follower needs no reorder state.
    lanes: Vec<tokio::sync::mpsc::UnboundedSender<LaneJob>>,
    /// Rounds the ship loop may keep in flight at once.
    pipeline: usize,
    seq: std::sync::atomic::AtomicU64,
    /// The batches that no answer has confirmed, by their first sequence. A
    /// follower takes no batch behind a gap, so a resume sends these again.
    unconfirmed: Arc<Mutex<BTreeMap<u64, Arc<AppendReq>>>>,
    /// A failed member degrades the shipper: fleet proofs stop and every ack
    /// rides the bucket, which is always safe, until the maintenance loop
    /// CASes a fresh ensemble or resumes this one (see `resume`).
    degraded: Arc<std::sync::atomic::AtomicBool>,
    /// This epoch never ships again: a fold decided about its followers, or
    /// its record has moved.
    retired: std::sync::atomic::AtomicBool,
    /// Batches between capture and credit, one count per round. The
    /// reconfigure barrier cannot see such a batch in the shipped/tiered
    /// counters — its frames credit only after the round completes — so
    /// `maintain` must refuse to step epochs while any is out, or a frame
    /// covered only by the old ensemble could ack under a record that no
    /// longer names its holders.
    outstanding: Arc<std::sync::atomic::AtomicU64>,
    /// The gray-follower ledger lives with the member lanes now: append
    /// timings feed it from each lane worker, and it outlives this shipper
    /// so quarantine survives the swap.
    policy: Arc<celld_logic::log_evict::EvictionPolicy>,
    /// The stream window, when `CELLD_LOG_WINDOW` enables it. `None` keeps
    /// the round-bounded ship loop unchanged.
    stream: Option<Arc<StreamWindow>>,
}

impl crate::ltx_repl::Shipper for FleetShipper {
    fn ship(
        &self,
        batch: Vec<ShipEntry>,
        covered_seq: u64,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = crate::ltx_repl::ShipCompletion> + Send + 'static>,
    > {
        self.ship_batch(batch, covered_seq)
    }

    fn active(&self) -> bool {
        self.is_active()
    }

    fn epoch(&self) -> u64 {
        self.epoch
    }

    fn pipeline(&self) -> usize {
        self.pipeline
    }

    fn admit(&self) -> bool {
        self.stream.as_ref().is_none_or(|stream| stream.admit())
    }
}

impl FleetShipper {
    fn degrade(&self, why: &str) {
        degrade_shared(&self.degraded, self.epoch, why);
    }

    /// Degrade for good.
    fn retire(&self, why: &str) {
        self.retired.store(true, Ordering::SeqCst);
        self.degrade(why);
    }

    /// Hand a batch to the lane of every member.
    fn send(
        &self,
        req: Arc<AppendReq>,
    ) -> Vec<tokio::sync::oneshot::Receiver<Option<(String, u64)>>> {
        let bytes = req
            .entries
            .iter()
            .map(|entry| entry.bytes.len() as u64)
            .sum::<u64>();
        self.lanes
            .iter()
            .enumerate()
            .map(|(index, lane)| {
                if let Some(stream) = &self.stream {
                    stream.submitted(index, bytes);
                }
                let (resp, receive) = tokio::sync::oneshot::channel();
                let _ = lane.send(LaneJob {
                    req: req.clone(),
                    enqueued: mono_ms(),
                    bytes,
                    resp,
                });
                receive
            })
            .collect()
    }

    /// Ship again at the same epoch, to the same followers. Their fragments
    /// still hold every row that this epoch acknowledged, and the ship loop
    /// sends the later rows again. First come the batches that nobody
    /// confirmed, with their old sequences: a follower that has one of them
    /// takes it for a duplicate, and one that has not gets no gap.
    ///
    /// The epoch stays out of service until every follower has confirmed all of
    /// them. So an attempt that fails sends one batch and keeps no more rows
    /// than before. The caller saw no round outstanding.
    async fn resume(&self) -> bool {
        let view = self.view();
        loop {
            let next = self.unconfirmed.lock().unwrap().values().next().cloned();
            let Some(req) = next else { break };
            let (Some(first), Some(last)) = (req.entries.first(), req.entries.last()) else {
                return false;
            };
            let (first, last) = (first.seq, last.seq);
            if !log_tier::ack_fleet_allowed(&view, &answers(self.send(req)).await, last) {
                return false;
            }
            self.unconfirmed.lock().unwrap().remove(&first);
        }
        self.degraded.store(false, Ordering::SeqCst);
        // A fold can end the epoch meanwhile.
        if self.retired.load(Ordering::SeqCst) {
            self.degraded.store(true, Ordering::SeqCst);
        }
        self.is_active()
    }

    fn view(&self) -> log_tier::LeaderView {
        log_tier::LeaderView {
            epoch: self.epoch,
            ensemble: self.record.ensemble.clone(),
        }
    }

    /// End the epoch when the batches that nobody confirmed are too large to
    /// keep. It cannot resume without them.
    fn retire_if_too_large(&self) {
        let mut unconfirmed = self.unconfirmed.lock().unwrap();
        let entries = unconfirmed.values().flat_map(|req| &req.entries);
        let bytes: usize = entries.map(|entry| entry.bytes.len()).sum();
        if bytes > MAX_UNCONFIRMED_BYTES {
            unconfirmed.clear();
            self.retired.store(true, Ordering::SeqCst);
            warn!(
                epoch = self.epoch,
                bytes,
                "too many unconfirmed rows to keep; no fleet acks until the bucket takes rows"
            );
        }
    }

    async fn post_append(&self, member: &Member, req: &AppendReq) -> AppendSend {
        post_append_to(&self.transport, &self.policy, member, req).await
    }

    fn is_active(&self) -> bool {
        !self.degraded.load(Ordering::SeqCst)
    }
}

/// How long a degraded ensemble waits for the bucket to take its rows before
/// it resumes instead. A healthy bucket takes them within a flush or two, and
/// a write waits ten seconds for its proof.
const RESUME_AFTER_MS: u64 = 3_000;

/// The most that a degraded ensemble keeps of the batches that nobody confirmed,
/// for the whole outage. They come from the few rounds that were in flight, but
/// one round can hold everything that waited for it.
const MAX_UNCONFIRMED_BYTES: usize = 64 << 20;

/// What each follower confirmed of one batch.
async fn answers(
    receivers: Vec<tokio::sync::oneshot::Receiver<Option<(String, u64)>>>,
) -> BTreeMap<String, u64> {
    let answers = futures_util::future::join_all(receivers).await;
    answers.into_iter().flatten().flatten().collect()
}

/// One member's answer to one append POST, classified for the health
/// ledger: a parsed response, a protocol-level incapability (route
/// missing or body unparseable — quarantine), or a transient transport
/// failure (retry).
enum AppendSend {
    Answered(AppendResp),
    Incapable(anyhow::Error),
    Failed(#[allow(dead_code)] anyhow::Error),
}

/// Whether one member's answer confirms this append. Direct acceptance
/// confirms; a refusal still confirms when the follower echoes the same
/// fragment epoch and its contiguous end covers the batch — the entries are
/// durable there, which is all write-all needs, and it is exactly the shape
/// a hedged retransmission produces when the original landed first. The
/// epoch echo is what makes the refusal reading sound: a follower on
/// another fragment reports an end that says nothing about these sequences.
#[doc(hidden)]
pub fn append_confirms(req_epoch: u64, last: u64, resp: &AppendResp) -> bool {
    resp.ok || (resp.epoch == Some(req_epoch) && resp.end >= last)
}

/// Whether one ATTEMPT confirms this append. Only a well-formed answer can:
/// a transport failure and a protocol-level incapability report on the
/// attempt, not on what the follower holds.
fn send_confirms(req_epoch: u64, last: u64, send: &AppendSend) -> bool {
    matches!(send, AppendSend::Answered(resp) if append_confirms(req_epoch, last, resp))
}

fn degrade_shared(degraded: &std::sync::atomic::AtomicBool, epoch: u64, why: &str) {
    if !degraded.swap(true, Ordering::SeqCst) {
        warn!(epoch, why, "log ensemble degraded; acks ride the bucket");
    }
}

/// The append POST: a binary body (the entries dominate it), a JSON
/// response. Bounded by the eviction backstop, not the generic client
/// timeout: an append slower than the backstop triggers the evict
/// regardless, and a gray follower must not pin the in-flight batch
/// (and with it the reconfigure barrier) for ten seconds.
async fn post_append_to(
    transport: &Arc<dyn LogTransport>,
    policy: &celld_logic::log_evict::EvictionPolicy,
    member: &Member,
    req: &AppendReq,
) -> AppendSend {
    let deadline = std::time::Duration::from_millis(policy.backstop_ms + 100);
    let encode_started = mono_us();
    let body = encode_append(req);
    let encode_us = mono_us().saturating_sub(encode_started);
    let body_len = body.len();
    let bytes = match transport
        .post(
            &member.node,
            &member.addr,
            "/peer/log/append",
            body,
            Some(deadline),
        )
        .await
    {
        Ok(bytes) => bytes,
        // A missing or unimplemented route is a binary that does not
        // speak the log tier — the mixed-version seam. Everything
        // else (timeouts, resets, 5xx) stays a transient failure.
        Err(error) => {
            let incapable = error
                .downcast_ref::<PeerHttpError>()
                .is_some_and(|http| matches!(http.status.as_u16(), 404 | 405 | 501));
            return if incapable {
                AppendSend::Incapable(error)
            } else {
                AppendSend::Failed(error)
            };
        }
    };
    tracing::debug!(
        target: "timing",
        event = "log_append_encode",
        encode_us,
        body_len,
        "append body encoded"
    );
    crate::memory::large_buffers_freed(2 * body_len);
    match serde_json::from_slice(&bytes) {
        Ok(resp) => AppendSend::Answered(resp),
        // A 200 whose body is not an AppendResp is no celld follower.
        Err(error) => AppendSend::Incapable(error.into()),
    }
}

/// How the lane arms its hedge deadline. `Fixed` is the lab override
/// (`CELLD_LOG_HEDGE_MS`; 0 disables hedging); `Adaptive` derives the
/// deadline from the follower-health ledger per arming, so the deadline
/// tracks the fleet's measured honest tail instead of a constant that a
/// loaded fleet's tail can cross (the log-hedge-deadline design).
#[derive(Clone, Copy)]
#[doc(hidden)]
pub enum HedgeMode {
    Fixed(u64),
    Adaptive,
}

impl HedgeMode {
    fn resolve(
        self,
        policy: &celld_logic::log_evict::EvictionPolicy,
        health: &Arc<Mutex<celld_logic::log_evict::FollowerHealth>>,
    ) -> u64 {
        match self {
            HedgeMode::Fixed(ms) => ms,
            HedgeMode::Adaptive => health.lock().unwrap().hedge_deadline_ms(policy, mono_ms()),
        }
    }
}

/// The per-lane knobs that ride beside the transport handles: the hedge
/// deadline, this lane's slot in the stream window when the window is on,
/// and whether the lane speaks the ordered stream transport.
#[doc(hidden)]
pub struct LaneTuning {
    pub hedge: HedgeMode,
    pub stream: Option<(Arc<StreamWindow>, usize)>,
    pub stream_transport: bool,
    pub early_flush: EarlyFlush,
}

/// When an append without an answer asks for the bucket at once.
///
/// The bucket is the other proof of a round, and the bundle loop comes by every
/// `CELLD_LOG_FLUSH_MS`. A follower that went silent held each write for as long,
/// until the backstop ended the epoch. The follower keeps its place meanwhile.
///
/// The wait counts from when the lane sends the append, and not from the round: behind
/// a follower that is only slow the rounds queue, and it is not silent.
#[derive(Clone)]
#[doc(hidden)]
pub struct EarlyFlush {
    /// The wait before the first flush, and between two of them while the append is
    /// still out. 0 is never.
    after: HedgeMode,
    /// A follower that takes a large transaction needs long and lives.
    max_bytes: u64,
    /// Wakes the bundle loop.
    wake: Arc<tokio::sync::Notify>,
}

/// So many appends in a row that asked and were answered then are a follower that is
/// slow and not silent. It would cost an upload each, for good, so none asks until one
/// is in time again. A silence is over with the epoch, at the backstop.
const LATE_APPENDS: u32 = 5;

impl EarlyFlush {
    fn from_env(wake: &Arc<tokio::sync::Notify>) -> Self {
        // Startup refuses a value that is no number.
        let after = crate::env_vars::optional("CELLD_LOG_EARLY_FLUSH_MS");
        let max_kb = crate::env_vars::with_default("CELLD_LOG_EARLY_FLUSH_MAX_KB", 1024_u64);
        Self {
            after: (after.ok().flatten()).map_or(HedgeMode::Adaptive, HedgeMode::Fixed),
            max_bytes: max_kb.unwrap_or(1024).saturating_mul(1024),
            wake: wake.clone(),
        }
    }

    /// Ask for the bucket each `wait_ms` until the future is dropped. `late` counts
    /// the appends in a row that asked.
    async fn ask(&self, wait_ms: u64, bytes: u64, late: &mut u32) {
        if wait_ms == 0 || bytes > self.max_bytes {
            return std::future::pending().await;
        }
        let before = std::mem::take(late);
        loop {
            crate::asyncrt::sleep(std::time::Duration::from_millis(wait_ms)).await;
            *late = before.saturating_add(1);
            if before < LATE_APPENDS {
                self.wake.notify_one();
            }
        }
    }
}

/// Resolve one append's answer: the health sample, the rtt event, the
/// confirmation reading, the window accounting, and the caller's oneshot.
/// Shared by the serial lane, the stream lane, and the stream lane's
/// hedge and fallback paths, so every transport reads an answer the same
/// way.
#[allow(clippy::too_many_arguments)]
fn resolve_append(
    member: &Member,
    policy: &celld_logic::log_evict::EvictionPolicy,
    health: &Arc<Mutex<celld_logic::log_evict::FollowerHealth>>,
    tuning: &LaneTuning,
    job: LaneJob,
    started: u64,
    write_ms: u64,
    resp: AppendSend,
) {
    let done = mono_ms();
    health
        .lock()
        .unwrap()
        .append_completed(&member.node, done, done.saturating_sub(started));
    info!(
        event = "log_append_rtt",
        member = member.node,
        entries = job.req.entries.len(),
        lane_wait_ms = started.saturating_sub(job.enqueued),
        rtt_ms = done.saturating_sub(started),
        write_ms,
        "append round trip completed"
    );
    let last = job.req.entries.last().map_or(0, |entry| entry.seq);
    let outcome = match resp {
        AppendSend::Answered(resp) if append_confirms(job.req.epoch, last, &resp) => {
            Some((member.node.clone(), resp.end))
        }
        AppendSend::Incapable(error) => {
            // Fast rejections read as healthy latency samples, so
            // the gray verdicts never fire on this member and the
            // rebuild re-picks it forever (#95): quarantine it
            // here and the next rebuild recruits around it.
            warn!(
                member = member.node,
                %error,
                "follower cannot serve log appends; quarantined from recruitment"
            );
            health
                .lock()
                .unwrap()
                .append_incapable(policy, &member.node, done);
            None
        }
        AppendSend::Answered(_) | AppendSend::Failed(_) => None,
    };
    // The window accounting settles BEFORE the round future can
    // resolve: by the time the ship loop sees a completed round, every
    // one of its lane slots is already released.
    if let Some((window, index)) = &tuning.stream {
        window.answered(*index, job.bytes);
        if let Some((_, end)) = &outcome {
            if let Some(watermark) = window.confirmed(*index, *end) {
                info!(
                    event = "log_watermark_advance",
                    watermark,
                    member = member.node,
                    "fleet watermark advanced"
                );
            }
        }
    }
    let _ = job.resp.send(outcome);
}

/// One job through the one-shot HTTP path, hedged: the serial lane's whole
/// step, also the stream lane's fallback for an old follower.
async fn http_append_job(
    member: &Member,
    transport: &Arc<dyn LogTransport>,
    policy: &celld_logic::log_evict::EvictionPolicy,
    health: &Arc<Mutex<celld_logic::log_evict::FollowerHealth>>,
    tuning: &LaneTuning,
    job: LaneJob,
) {
    let started = mono_ms();
    health.lock().unwrap().append_started(&member.node, started);
    let last = job.req.entries.last().map_or(0, |entry| entry.seq);
    // The hedge: appends are idempotent per sequence — a duplicate of a
    // persisted range refuses with an end that covers it, which
    // `append_confirms` reads as the ack — so a round trip stuck in a
    // platform tail is raced by a second copy. This is what keeps one
    // slow append from stalling its round and every round behind it
    // (#140).
    //
    // The race is for the first CONFIRMING answer, never for the first
    // answer: a duplicate may only ever turn a non-confirmation into a
    // confirmation, so in every other case the round's verdict and the
    // health-ledger classification are the ORIGINAL attempt's, exactly
    // as if no duplicate had been sent. Returning whichever attempt
    // merely resolved first instead lets a hedge that fails fast cancel
    // a healthy original — failing a round the original was about to
    // confirm, degrading the whole shipper onto bucket acks for a tail
    // it had already absorbed, and quarantining a live member for
    // `quarantine_ms` when the duplicate's answer is an `Incapable` one.
    // The lane therefore waits the loser out whenever the winner does
    // not confirm. That wait is bounded and small: both attempts carry
    // the same eviction-backstop deadline, so the lane holds a job for
    // at most `hedge_ms` longer than the un-hedged path did.
    let hedge_ms = tuning.hedge.resolve(policy, health);
    let resp = if hedge_ms == 0 {
        post_append_to(transport, policy, member, &job.req).await
    } else {
        let mut original = std::pin::pin!(post_append_to(transport, policy, member, &job.req));
        let inside_deadline = crate::asyncrt::select_biased! {
            "the original response wins a tie with the hedge deadline so no duplicate is sent";
            resp = &mut original => Some(resp),
            _ = crate::asyncrt::sleep(std::time::Duration::from_millis(hedge_ms)) => None,
        };
        match inside_deadline {
            // Answered before the deadline: no duplicate is sent, and
            // the answer stands whether or not it confirms.
            Some(resp) => resp,
            None => {
                info!(
                    event = "log_append_hedge",
                    member = member.node,
                    entries = job.req.entries.len(),
                    hedge_ms,
                    "append hedged after the deadline"
                );
                let mut hedged =
                    std::pin::pin!(post_append_to(transport, policy, member, &job.req));
                let (winner, winner_is_original) = crate::asyncrt::select_biased! {
                    "the original attempt wins simultaneous replies so it retains the verdict";
                    resp = &mut original => (resp, true),
                    resp = &mut hedged => (resp, false),
                };
                if send_confirms(job.req.epoch, last, &winner) {
                    winner
                } else if winner_is_original {
                    // Give the duplicate the rest of its deadline, and
                    // take it only to upgrade a non-confirmation.
                    let late = hedged.await;
                    if send_confirms(job.req.epoch, last, &late) {
                        late
                    } else {
                        winner
                    }
                } else {
                    // The duplicate answered first and did not confirm:
                    // whatever it said, the original owns the verdict.
                    original.await
                }
            }
        }
    };
    resolve_append(member, policy, health, tuning, job, started, 0, resp);
}

/// One member's ordered append lane. A single worker serves the member's
/// rounds strictly in submission order, so several rounds in flight can
/// never reorder appends at this follower; the worker exits when its
/// shipper is dropped and the channel closes. With the stream transport
/// the same worker pumps one long-lived duplex instead of awaiting each
/// request round trip.
#[doc(hidden)]
pub async fn member_lane(
    member: Member,
    transport: Arc<dyn LogTransport>,
    policy: Arc<celld_logic::log_evict::EvictionPolicy>,
    health: Arc<Mutex<celld_logic::log_evict::FollowerHealth>>,
    tuning: LaneTuning,
    mut jobs: tokio::sync::mpsc::UnboundedReceiver<LaneJob>,
    stop: crate::ltx_repl::StopToken,
) {
    if tuning.stream_transport {
        stream_lane(
            &member, &transport, &policy, &health, &tuning, &mut jobs, &stop,
        )
        .await;
        return;
    }
    let mut late = 0;
    loop {
        let job = crate::asyncrt::select_biased! {
            "a stop signal that ties queued work prevents the lane from taking another job";
            _ = stop.stopped() => break,
            job = jobs.recv() => job,
        };
        let Some(job) = job else { break };
        let wait_ms = tuning.early_flush.after.resolve(&policy, &health);
        let hurry = tuning.early_flush.ask(wait_ms, job.bytes, &mut late);
        let work = http_append_job(&member, &transport, &policy, &health, &tuning, job);
        tokio::pin!(work, hurry);
        crate::asyncrt::select_biased! {
            "a stop signal that ties one-shot completion ends the lane before more work";
            _ = stop.stopped() => break,
            _ = &mut work => {},
            // It never ends.
            _ = &mut hurry => {},
        }
    }
}

/// One frame the stream lane has written and not yet matched to a
/// response. `job` empties when the hedge answers first; the entry then
/// only holds the FIFO slot for the stream's late duplicate answer.
struct StreamInFlight {
    job: Option<LaneJob>,
    frame: Vec<u8>,
    /// When the frame was written — queue residency starts here.
    started: u64,
    /// How long the socket write itself blocked the lane worker. Nonzero
    /// values mean TCP backpressure paces the lane; ~zero means the lane
    /// waits on the follower's serve cycle, not on the wire.
    write_ms: u64,
    /// The head-stall event fired for this frame (once per frame).
    stall_reported: bool,
    /// When the frame became the pipeline head — the follower's service
    /// clock. The health ledger and the hedge run on THIS, not on the
    /// write time: with W frames queued, write-to-resolve includes up to
    /// W round trips of residency, and a ledger built for one-in-flight
    /// lanes reads that as grayness and evicts a healthy member (the
    /// 2026-08-21 stall attribution).
    head_started: Option<u64>,
    hedged: bool,
}

#[derive(Clone, Copy)]
enum StreamProgress {
    AwaitingFirstResponse,
    ReceivedResponse,
}

impl StreamProgress {
    fn after_response(self) -> Self {
        match self {
            Self::AwaitingFirstResponse => Self::ReceivedResponse,
            Self::ReceivedResponse => self,
        }
    }

    fn permits_replay(self) -> bool {
        matches!(self, Self::ReceivedResponse)
    }
}

/// The progress recovered by consuming and fully retiring one connection.
/// Replay code cannot carry progress away from a live connection.
struct RetiredStream {
    progress: StreamProgress,
}

impl RetiredStream {
    fn permits_replay(&self) -> bool {
        self.progress.permits_replay()
    }
}

/// One physical append stream, its reader, and the progress observed on that
/// stream. A new connection always starts without progress. Only a response
/// matched to a frame advances its state, so a one-shot answer cannot permit a
/// replay on a silent stream. Dropping `responses` closes the reader's sender;
/// `retire` then joins the reader before a replacement stream can start.
struct StreamConnection {
    write: tokio::io::WriteHalf<LogStreamIo>,
    responses: tokio::sync::mpsc::UnboundedReceiver<Vec<u8>>,
    reader: crate::asyncrt::TaskHandle<()>,
    progress: StreamProgress,
}

impl StreamConnection {
    fn new(
        write: tokio::io::WriteHalf<LogStreamIo>,
        responses: tokio::sync::mpsc::UnboundedReceiver<Vec<u8>>,
        reader: crate::asyncrt::TaskHandle<()>,
    ) -> Self {
        Self {
            write,
            responses,
            reader,
            progress: StreamProgress::AwaitingFirstResponse,
        }
    }

    fn record_matched_response(&mut self) {
        self.progress = self.progress.after_response();
    }

    async fn retire(self) -> RetiredStream {
        let Self {
            write,
            responses,
            reader,
            progress,
        } = self;
        drop(write);
        drop(responses);
        let _ = reader.await;
        RetiredStream { progress }
    }
}

/// Arm the service clock on the current head — the first unresolved
/// frame — and give the health ledger its start sample.
fn arm_head(
    member: &Member,
    health: &Arc<Mutex<celld_logic::log_evict::FollowerHealth>>,
    inflight: &mut std::collections::VecDeque<StreamInFlight>,
) {
    if let Some(head) = inflight.iter_mut().find(|entry| entry.job.is_some()) {
        if head.head_started.is_none() {
            let now = mono_ms();
            head.head_started = Some(now);
            health.lock().unwrap().append_started(&member.node, now);
        }
    }
}

/// The stream lane (the ordered-transport design): pump queued
/// jobs down one ordered duplex and match responses strictly FIFO, so W
/// frames ride the wire while the follower's single reader keeps apply
/// order equal to submission order. The resume rule: on a broken stream,
/// redial once and retransmit every unanswered frame in order — the
/// follower's covering-end reading turns duplicates into acks, so the
/// follower's own state decides what was persisted, never the leader's
/// sent count (BrokenStreamResumeBlind is the model tooth). A break with
/// no progress since the last dial fails every outstanding job instead,
/// which degrades the shipper exactly as a failed append does today. A
/// head frame stalled past the hedge deadline is raced by a one-shot
/// duplicate; an old follower without the route drops the lane to the
/// one-shot path for its lifetime.
async fn stream_lane(
    member: &Member,
    transport: &Arc<dyn LogTransport>,
    policy: &celld_logic::log_evict::EvictionPolicy,
    health: &Arc<Mutex<celld_logic::log_evict::FollowerHealth>>,
    tuning: &LaneTuning,
    jobs: &mut tokio::sync::mpsc::UnboundedReceiver<LaneJob>,
    stop: &crate::ltx_repl::StopToken,
) {
    let mut conn: Option<StreamConnection> = None;
    let mut inflight: std::collections::VecDeque<StreamInFlight> =
        std::collections::VecDeque::new();
    let mut hedge_rx: Option<tokio::sync::oneshot::Receiver<AppendSend>> = None;

    fn spawn_reader(
        read: tokio::io::ReadHalf<LogStreamIo>,
    ) -> (
        tokio::sync::mpsc::UnboundedReceiver<Vec<u8>>,
        crate::asyncrt::TaskHandle<()>,
    ) {
        let (send, receive) = tokio::sync::mpsc::unbounded_channel();
        let reader = crate::asyncrt::spawn(async move {
            let mut read = read;
            loop {
                let frame = crate::asyncrt::select_biased! {
                    "reader cancellation wins a tie with a frame from the retired connection";
                    _ = send.closed() => return,
                    frame = read_frame(&mut read) => frame,
                };
                match frame {
                    Ok(Some(frame)) => {
                        if send.send(frame).is_err() {
                            return;
                        }
                    }
                    Ok(None) | Err(_) => return,
                }
            }
        });
        (receive, reader)
    }

    async fn dial(
        member: &Member,
        transport: &Arc<dyn LogTransport>,
    ) -> anyhow::Result<StreamConnection> {
        let io = transport
            .open_stream(&member.node, &member.addr, "/peer/log/stream")
            .await?;
        let (read, write) = tokio::io::split(io);
        let (responses, reader) = spawn_reader(read);
        Ok(StreamConnection::new(write, responses, reader))
    }

    async fn retire_connection(conn: &mut Option<StreamConnection>) {
        if let Some(conn) = conn.take() {
            let _ = conn.retire().await;
        }
    }

    /// Fail every unanswered frame; the round futures then fail and the
    /// shipper degrades through the existing path.
    fn fail_all(
        member: &Member,
        policy: &celld_logic::log_evict::EvictionPolicy,
        health: &Arc<Mutex<celld_logic::log_evict::FollowerHealth>>,
        tuning: &LaneTuning,
        inflight: &mut std::collections::VecDeque<StreamInFlight>,
    ) {
        for entry in inflight.drain(..) {
            if let Some(job) = entry.job {
                resolve_append(
                    member,
                    policy,
                    health,
                    tuning,
                    job,
                    entry.started,
                    entry.write_ms,
                    AppendSend::Failed(anyhow::anyhow!("append stream failed")),
                );
            }
        }
    }

    loop {
        // Disconnected: wait for work, then establish.
        if conn.is_none() {
            let job = crate::asyncrt::select_biased! {
                "a stop signal that ties queued work prevents a new stream connection";
                _ = stop.stopped() => None,
                job = jobs.recv() => job,
            };
            let Some(job) = job else { return };
            match dial(member, transport).await {
                Ok(established) => conn = Some(established),
                Err(error) => {
                    let incapable = error
                        .downcast_ref::<PeerHttpError>()
                        .is_some_and(|http| matches!(http.status.as_u16(), 404 | 405 | 501));
                    if incapable {
                        // An old follower: this lane speaks one-shot HTTP for
                        // its lifetime. The mixed fleet is safe and merely
                        // slow on this member.
                        info!(
                            member = member.node,
                            "follower has no stream route; lane falls back to one-shot appends"
                        );
                        http_append_job(member, transport, policy, health, tuning, job).await;
                        while let Some(job) = jobs.recv().await {
                            http_append_job(member, transport, policy, health, tuning, job).await;
                        }
                        return;
                    }
                    let started = mono_ms();
                    health.lock().unwrap().append_started(&member.node, started);
                    resolve_append(
                        member,
                        policy,
                        health,
                        tuning,
                        job,
                        started,
                        0,
                        AppendSend::Failed(error),
                    );
                    continue;
                }
            }
            // Fall through with the job still to write.
            let write = &mut conn.as_mut().expect("just established").write;
            let frame = encode_append(&job.req);
            let started = mono_ms();
            if write_frame(write, &frame).await.is_err() {
                retire_connection(&mut conn).await;
                health.lock().unwrap().append_started(&member.node, started);
                resolve_append(
                    member,
                    policy,
                    health,
                    tuning,
                    job,
                    started,
                    mono_ms().saturating_sub(started),
                    AppendSend::Failed(anyhow::anyhow!("append stream write failed")),
                );
                continue;
            }
            inflight.push_back(StreamInFlight {
                job: Some(job),
                frame,
                started,
                write_ms: mono_ms().saturating_sub(started),
                stall_reported: false,
                head_started: None,
                hedged: false,
            });
            arm_head(member, health, &mut inflight);
            continue;
        }

        // The hedge deadline for the head frame, when one is eligible.
        let armed_hedge_ms = if hedge_rx.is_none() {
            tuning.hedge.resolve(policy, health)
        } else {
            0
        };
        let hedge_deadline = if armed_hedge_ms > 0 {
            inflight
                .iter()
                .find(|entry| entry.job.is_some())
                .filter(|entry| !entry.hedged)
                .and_then(|entry| Some(entry.head_started? + armed_hedge_ms))
        } else {
            None
        };
        // The head-stall ledger (the overload-stability design): a head
        // outstanding past half the backstop is on its way to evicting a
        // member, and this is the leader's only view of WHERE the frame
        // sat — write_ms says whether the socket write drained; a frame
        // that wrote in ~0 ms yet goes unanswered was not read.
        {
            let now = mono_ms();
            let queued = inflight.len();
            if let Some(head) = inflight.iter_mut().find(|entry| entry.job.is_some()) {
                if let Some(head_started) = head.head_started {
                    let age_ms = now.saturating_sub(head_started);
                    if !head.stall_reported && age_ms >= policy.backstop_ms / 2 {
                        head.stall_reported = true;
                        warn!(
                            event = "log_head_stall",
                            member = member.node,
                            age_ms,
                            queue_residency_ms = head_started.saturating_sub(head.started),
                            write_ms = head.write_ms,
                            entries = head.job.as_ref().map_or(0, |job| job.req.entries.len()),
                            bytes = head.frame.len(),
                            queued,
                            "stream head outstanding past half the backstop"
                        );
                    }
                }
            }
        }

        let responses = &mut conn.as_mut().expect("connected").responses;
        enum LaneEvent {
            Job(Option<LaneJob>),
            Response(Option<Vec<u8>>),
            HedgeFire,
            HedgeAnswer(AppendSend),
            Stopped,
        }
        let hedge_side = async {
            crate::asyncrt::select_biased! {
                "an armed hedge deadline wins a tie with the preceding hedge answer";
                fired = async {
                    match hedge_deadline {
                        Some(deadline) => {
                            let wait = deadline.saturating_sub(mono_ms());
                            crate::asyncrt::sleep(std::time::Duration::from_millis(wait)).await
                        }
                        None => std::future::pending().await,
                    }
                } => {
                    let () = fired;
                    LaneEvent::HedgeFire
                },
                answer = async {
                    match &mut hedge_rx {
                        Some(receiver) => match receiver.await {
                            Ok(answer) => answer,
                            Err(_) => AppendSend::Failed(anyhow::anyhow!("hedge task dropped")),
                        },
                        None => std::future::pending().await,
                    }
                } => LaneEvent::HedgeAnswer(answer),
            }
        };
        let event = crate::asyncrt::select_biased! {
            "a lane event wins a tie with hedge work so ordered stream progress runs first";
            event = async {
                crate::asyncrt::select_biased! {
                    "a stop signal that ties stream activity closes the lane first";
                    stopped = async {
                        stop.stopped().await;
                        LaneEvent::Stopped
                    } => stopped,
                    event = async {
                        crate::asyncrt::select_biased! {
                            "a queued append wins a tie with a response to preserve legacy lane order";
                            job = jobs.recv() => LaneEvent::Job(job),
                            response = responses.recv() => LaneEvent::Response(response),
                        }
                    } => event,
                }
            } => event,
            event = hedge_side => event,
        };

        match event {
            LaneEvent::Stopped => {
                fail_all(member, policy, health, tuning, &mut inflight);
                retire_connection(&mut conn).await;
                return;
            }
            LaneEvent::Job(None) => {
                retire_connection(&mut conn).await;
                return;
            }
            LaneEvent::Job(Some(job)) => {
                let write = &mut conn.as_mut().expect("connected").write;
                let frame = encode_append(&job.req);
                let started = mono_ms();
                let written = write_frame(write, &frame).await;
                let write_ms = mono_ms().saturating_sub(started);
                match written {
                    Ok(()) => {
                        inflight.push_back(StreamInFlight {
                            job: Some(job),
                            frame,
                            started,
                            write_ms,
                            stall_reported: false,
                            head_started: None,
                            hedged: false,
                        });
                        arm_head(member, health, &mut inflight);
                    }
                    Err(_) => {
                        inflight.push_back(StreamInFlight {
                            job: Some(job),
                            frame,
                            started,
                            write_ms,
                            stall_reported: false,
                            head_started: None,
                            hedged: false,
                        });
                        conn = reconnect(
                            conn.take().expect("connected"),
                            member,
                            transport,
                            policy,
                            health,
                            tuning,
                            &mut inflight,
                        )
                        .await;
                    }
                }
            }
            LaneEvent::Response(Some(payload)) => {
                let Some(mut entry) = inflight.pop_front() else {
                    // A response with no frame outstanding is a protocol
                    // violation; drop the stream and let redial sort it out.
                    conn = reconnect(
                        conn.take().expect("connected"),
                        member,
                        transport,
                        policy,
                        health,
                        tuning,
                        &mut inflight,
                    )
                    .await;
                    continue;
                };
                conn.as_mut().expect("connected").record_matched_response();
                let Some(job) = entry.job.take() else {
                    // The hedge already answered this frame; the stream's
                    // duplicate only frees the FIFO slot.
                    arm_head(member, health, &mut inflight);
                    continue;
                };
                let service_started = entry.head_started.unwrap_or(entry.started);
                match serde_json::from_slice::<AppendResp>(&payload) {
                    Ok(resp) => {
                        resolve_append(
                            member,
                            policy,
                            health,
                            tuning,
                            job,
                            service_started,
                            entry.write_ms,
                            AppendSend::Answered(resp),
                        );
                        arm_head(member, health, &mut inflight);
                    }
                    Err(error) => {
                        resolve_append(
                            member,
                            policy,
                            health,
                            tuning,
                            job,
                            service_started,
                            entry.write_ms,
                            AppendSend::Failed(error.into()),
                        );
                        conn = reconnect(
                            conn.take().expect("connected"),
                            member,
                            transport,
                            policy,
                            health,
                            tuning,
                            &mut inflight,
                        )
                        .await;
                    }
                }
            }
            LaneEvent::Response(None) => {
                conn = reconnect(
                    conn.take().expect("connected"),
                    member,
                    transport,
                    policy,
                    health,
                    tuning,
                    &mut inflight,
                )
                .await;
            }
            LaneEvent::HedgeFire => {
                if let Some(entry) = inflight
                    .iter_mut()
                    .find(|entry| entry.job.is_some())
                    .filter(|entry| !entry.hedged)
                {
                    entry.hedged = true;
                    info!(
                        event = "log_append_hedge",
                        member = member.node,
                        hedge_ms = armed_hedge_ms,
                        "stream head hedged after the deadline"
                    );
                    let (send, receive) = tokio::sync::oneshot::channel();
                    hedge_rx = Some(receive);
                    let transport = transport.clone();
                    let policy_owned = policy.clone();
                    let member_owned = member.clone();
                    let req = entry
                        .job
                        .as_ref()
                        .map(|job| job.req.clone())
                        .expect("checked job.is_some");
                    crate::asyncrt::spawn(async move {
                        let resp =
                            post_append_to(&transport, &policy_owned, &member_owned, &req).await;
                        let _ = send.send(resp);
                    })
                    .detach();
                }
            }
            LaneEvent::HedgeAnswer(resp) => {
                hedge_rx = None;
                let mut confirmed = None;
                if let Some(entry) = inflight
                    .iter_mut()
                    .find(|entry| entry.hedged && entry.job.is_some())
                {
                    // The one-shot duplicate may only ever turn a
                    // non-confirmation into a confirmation (the #199 race
                    // rule): a duplicate that failed fast or answered
                    // Incapable proves nothing about what the follower
                    // holds, and the stream's own answer — bounded by the
                    // reconnect deadline — owns the verdict.
                    let last = entry
                        .job
                        .as_ref()
                        .map(|job| job.req.entries.last().map_or(0, |entry| entry.seq))
                        .unwrap_or(0);
                    let epoch = entry.job.as_ref().map(|job| job.req.epoch).unwrap_or(0);
                    if send_confirms(epoch, last, &resp) {
                        if let Some(job) = entry.job.take() {
                            let service_started = entry.head_started.unwrap_or(entry.started);
                            confirmed = Some((job, service_started, entry.write_ms));
                        }
                    }
                }
                if let Some((job, service_started, write_ms)) = confirmed {
                    // A one-shot answer proves that the follower is reachable,
                    // but it is not progress on this stream connection. Retire
                    // the stalled connection now, so its complete unresolved
                    // queue shares one deadline. `reconnect` permits one ordered
                    // replay only when this stream previously returned a frame.
                    let retired = conn.take().expect("connected").retire().await;
                    resolve_append(
                        member,
                        policy,
                        health,
                        tuning,
                        job,
                        service_started,
                        write_ms,
                        resp,
                    );
                    conn = redial_after_retire(
                        retired,
                        member,
                        transport,
                        policy,
                        health,
                        tuning,
                        &mut inflight,
                    )
                    .await;
                } else {
                    arm_head(member, health, &mut inflight);
                }
            }
        }
    }

    /// Redial once and retransmit every unanswered frame in order. The
    /// follower's reported state decides what those retransmissions mean:
    /// a persisted range refuses with a covering end, which reads as the
    /// ack. A break with no answer since the last dial fails everything
    /// instead of looping.
    async fn reconnect(
        established: StreamConnection,
        member: &Member,
        transport: &Arc<dyn LogTransport>,
        policy: &celld_logic::log_evict::EvictionPolicy,
        health: &Arc<Mutex<celld_logic::log_evict::FollowerHealth>>,
        tuning: &LaneTuning,
        inflight: &mut std::collections::VecDeque<StreamInFlight>,
    ) -> Option<StreamConnection> {
        let retired = established.retire().await;
        redial_after_retire(retired, member, transport, policy, health, tuning, inflight).await
    }

    async fn redial_after_retire(
        retired: RetiredStream,
        member: &Member,
        transport: &Arc<dyn LogTransport>,
        policy: &celld_logic::log_evict::EvictionPolicy,
        health: &Arc<Mutex<celld_logic::log_evict::FollowerHealth>>,
        tuning: &LaneTuning,
        inflight: &mut std::collections::VecDeque<StreamInFlight>,
    ) -> Option<StreamConnection> {
        if !retired.permits_replay() {
            fail_all(member, policy, health, tuning, inflight);
            return None;
        }
        // Hedge-resolved slots have no response coming on the new stream.
        inflight.retain(|entry| entry.job.is_some());
        // The retransmission restarts every frame's service; a stale head
        // clock would bill the outage to the follower's health.
        for entry in inflight.iter_mut() {
            entry.head_started = None;
        }
        match dial(member, transport).await {
            Ok(mut conn) => {
                for entry in inflight.iter() {
                    if write_frame(&mut conn.write, &entry.frame).await.is_err() {
                        conn.retire().await;
                        fail_all(member, policy, health, tuning, inflight);
                        return None;
                    }
                }
                arm_head(member, health, inflight);
                Some(conn)
            }
            Err(_) => {
                fail_all(member, policy, health, tuning, inflight);
                None
            }
        }
    }
}

impl FleetShipper {
    /// Ship one batch to every member through its ordered lane.
    ///
    /// The synchronous prefix allocates the sequence range and enqueues the
    /// round on every member lane BEFORE returning the future, so submission
    /// order — not poll order — fixes the per-member append order. The
    /// returned future only collects the answers: `Some(last_seq)` when
    /// every member confirmed every entry fsync'd — the ack-all rule. Any
    /// failure degrades the shipper: fleet proofs stop and the gate rides
    /// the bucket upload, which is always safe. `covered_seq` rides along
    /// as the followers' truncate_to.
    fn ship_batch(
        &self,
        batch: Vec<ShipEntry>,
        covered_seq: u64,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = crate::ltx_repl::ShipCompletion> + Send + 'static>,
    > {
        if self.members.is_empty() || batch.is_empty() {
            return Box::pin(std::future::ready(
                crate::ltx_repl::ShipCompletion::unreserved(None),
            ));
        }
        // The count rises BEFORE the degraded check:
        // maintain sets degraded and then reads the outstanding count as
        // its drain barrier, so the old order let a batch slip past a
        // reconfiguration's decision and fleet-ack frames on the retired
        // ensemble that the barrier never counted.
        self.outstanding.fetch_add(1, Ordering::SeqCst);
        let outstanding = OutstandingRound(self.outstanding.clone());
        if self.degraded.load(Ordering::SeqCst) {
            return Box::pin(async move {
                crate::ltx_repl::ShipCompletion::reserved(None, outstanding)
            });
        }
        let first = self.seq.fetch_add(batch.len() as u64, Ordering::SeqCst) + 1;
        let entries: Vec<Entry> = batch
            .into_iter()
            .enumerate()
            .map(|(index, entry)| Entry {
                seq: first + index as u64,
                cell: entry.cell,
                cell_epoch: entry.epoch,
                txid: entry.txid,
                bytes: entry.bytes,
            })
            .collect();
        let last = first + entries.len() as u64 - 1;
        let req = Arc::new(AppendReq {
            leader: self.node.clone(),
            epoch: self.epoch,
            truncate_to: covered_seq,
            entries,
        });
        let unconfirmed = self.unconfirmed.clone();
        unconfirmed.lock().unwrap().insert(first, req.clone());
        let receivers = self.send(req);
        let view = self.view();
        let activated = self.activated.clone();
        let degraded = self.degraded.clone();
        let live_log = self.live_log.clone();
        let record = self.record.clone();
        let epoch = self.epoch;
        Box::pin(async move {
            // Write-all, ack-all is the core's decision: every ensemble
            // member must confirm a contiguous end at or past the batch — a
            // member that refused, errored, or answered short is a failed
            // batch.
            let ends = answers(receivers).await;
            if log_tier::ack_fleet_allowed(&view, &ends, last) {
                unconfirmed.lock().unwrap().remove(&first);
                // The activation fence: before the epoch's first fleet ack
                // is credited, the record must set `may_have_fleet_acks`, or
                // recovery meeting only amnesiac members would seal an empty
                // gather as if nothing had ever been acked.
                if !activated.load(Ordering::SeqCst) {
                    let activation_applied = live_log.activate(&record).await.unwrap_or(false);
                    // Through the core's lease chain (lease-fold): a fenced
                    // session's renewals stop applying, so the wait fails
                    // and the ack must not credit.
                    if activation_applied {
                        activated.store(true, Ordering::SeqCst);
                    } else {
                        degrade_shared(&degraded, epoch, "activation transition not applied");
                        return crate::ltx_repl::ShipCompletion::reserved(None, outstanding);
                    }
                }
                return crate::ltx_repl::ShipCompletion::reserved(Some(last), outstanding);
            }
            degrade_shared(&degraded, epoch, "member append failed");
            crate::ltx_repl::ShipCompletion::reserved(None, outstanding)
        })
    }
}

// ── Recovery and the takeover interlock ─────────────────────────────────────

/// The wait before epoch GC retries a cell whose last pass decided nothing
/// or left an epoch inside the grace.
pub(crate) const EPOCH_GC_RETRY_MS: u64 = 5 * 60 * 1000;

/// The passes over one activation that may decide nothing and still be
/// followed by another after [`EPOCH_GC_EARLY_RETRY_MS`]. The first pass finds that the epoch
/// of the activation is not listed and queues the fold that lists it, so only
/// a later pass can delete. A cell that every visit wakes for a minute or two
/// was gone before [`EPOCH_GC_RETRY_MS`] was over, and kept each epoch it ever
/// had.
const EPOCH_GC_EARLY_PASSES: u32 = 2;
const EPOCH_GC_EARLY_RETRY_MS: u64 = 30 * 1000;

/// How long a pass waits for the folds that it has queued, all together. A cell
/// that sleeps after seconds is gone at the next pass, and the pass after its
/// next wake would find another epoch that is not listed.
const EPOCH_GC_OPENERS_WITHIN_MS: u64 = 2_000;

/// The period of the node-log maintenance loop.
pub(crate) const LOG_MAINTENANCE_TICK_MS: u64 = 30 * 1000;

/// The pause between two passes of epoch GC. A pass sees only the cells that are
/// awake, and looking for them costs no request. An object that sleeps after ten
/// seconds, the least that is of use, is awake at one pass at least each time. At an
/// even 30 seconds one that an alarm wakes every minute was awake at every pass or at
/// none.
const EPOCH_GC_PAUSE: std::time::Duration = std::time::Duration::from_secs(5);

/// The wait before epoch GC looks again at a cell whose last pass deleted
/// everything it could.
const EPOCH_GC_SETTLED_RETRY_MS: u64 = 60 * 60 * 1000;

/// The most cells one pass of epoch GC examines, some 70 in a minute. Each costs a
/// few bucket listings, so the bound keeps a node with thousands of cells from
/// listing the bucket thousands of times at once.
pub(crate) const EPOCH_GC_CELLS_PER_PASS: usize = 6;

/// When epoch GC looks at an activation again.
#[derive(Clone, Copy)]
struct EpochGcDue {
    at_ms: u64,
    /// The same for a later activation, which can have left more to delete.
    next_epoch_at_ms: u64,
    /// The passes in a row that decided nothing.
    undecided: u32,
    /// The activation that the last pass looked at.
    epoch: u64,
    /// When a pass last found the cell awake.
    awake_ms: u64,
}

/// Everything node-log recovery needs from the node: the bucket, the signed
/// peer client, address resolution, and the raw per-cell upload.
type LiveShipper = Arc<Mutex<Option<Arc<FleetShipper>>>>;

pub struct NodeLogManager {
    node: String,
    /// The single-writer path for our own folded log state: publishes to
    /// the ownership store and rides the core's immediate renewal.
    live_log: Arc<LiveLogTransitions>,
    /// This process session's log identity: `<node>/<generation>`, the
    /// generation from the node lease record. Every self record, bundle,
    /// fragment, and loss key hangs off it.
    session: String,
    unanswered: last_copy::Unanswered,
    leaving: Arc<last_copy::Leaving>,
    /// The stop has said that it leaves the log of this node open.
    reported_open: std::sync::atomic::AtomicBool,
    /// When a blocked epoch went on, and when the bucket took a bundle last.
    resumed_ms: std::sync::atomic::AtomicU64,
    bundled_ms: std::sync::atomic::AtomicU64,
    /// What the recoveries of dead sessions learned about silent followers.
    follower_asks: Mutex<BTreeMap<String, FollowerAsks>>,
    /// Where the other nodes reach this process, until the lease record of
    /// its predecessor says so (see `publish_boot_address`).
    boot_address: Mutex<Option<String>>,
    /// Where the boot keeps those of its predecessor.
    follower_asks_file: Option<PathBuf>,
    /// See [`Self::with_own_address`].
    own_address: Option<String>,
    /// `CELLD_FOLLOWER_GRACE_S`, or 0.
    follower_grace_ms: u64,
    /// What the disk of this node holds of its last session.
    own_disk: Mutex<Option<(String, Arc<own_disk::OwnDisk>)>>,
    /// The tails that a pass has copied whole, by session, until the log is
    /// sealed or another node recovers it. They count against `scratch`.
    tail_copies: Mutex<HashMap<String, Arc<TailCopy>>>,
    /// The disk that the recoveries of this node may use.
    scratch: Arc<scratch::Budget>,
    /// All silence that this process has counted. A boot that still counts
    /// comes to a decision.
    silence_counted_ms: std::sync::atomic::AtomicU64,
    /// Since when rows that the bucket has not taken hold back a new epoch.
    epoch_blocked_since: Mutex<Option<u64>>,
    /// Silence that a test counts for every follower from the start.
    #[cfg(test)]
    assumed_silence_ms: u64,
    bucket: Arc<Bucket>,
    ownership: Arc<crate::ownership_store::BucketOwnership>,
    ltx: Arc<crate::ltx_repl::LtxRepl>,
    transport: Arc<dyn LogTransport>,
    /// The current ensemble's shipper, swapped whole by the maintenance
    /// loop. The manager itself is the installed `Shipper`, delegating here.
    inner: LiveShipper,
    /// This node has left ([`Self::needs_no_follower`]), so no new epoch opens.
    left: std::sync::atomic::AtomicBool,
    bundle_seq: std::sync::atomic::AtomicU64,
    /// The leader's own index of the bundles it wrote this run. Cell
    /// membership stays complete for the process session, while full row
    /// metadata stays bounded. A restart loses the index safely because it
    /// creates a new session and recovers the previous session as one unit.
    bundle_index: Mutex<BundleIndex>,
    /// Resume after examined bundles, including those not yet covered.
    /// Serialize passes so overlapping callers cannot move the cursor back.
    bundle_gc_cursor: tokio::sync::Mutex<Option<String>>,
    /// Sessions whose bundle subtree one sweep pass confirmed empty:
    /// a permanent tombstone (dead-lease GC never deletes a folded
    /// record) must not cost a bundle LIST on every sweep tick forever
    /// Process-local; a restart re-confirms once.
    gc_confirmed_empty: Mutex<std::collections::HashSet<String>>,
    /// The node records that the sweep has nothing to do with any more, by
    /// node, each with the ETag that the listing gave it: dead, sealed, and
    /// its subtree confirmed empty. The same ETag is the same content, so the
    /// record is not read again. A node whose disk goes with it leaves one
    /// such record per start, for good, and a sweep that read them all cost
    /// a GET each on every tick of every node.
    over: Mutex<HashMap<String, String>>,
    /// When each cell is next due for an epoch-GC
    /// attempt, in monotonic milliseconds. A pair enters at the time a pass
    /// first sees it, so it waits behind the overdue pairs. A
    /// pass that decides nothing (an idle cell whose opener is not listed
    /// yet, a paged cell still filling, an epoch inside the grace) waits
    /// [`EPOCH_GC_RETRY_MS`] instead of listing the bucket every tick, but
    /// for the first [`EPOCH_GC_EARLY_PASSES`].
    epoch_gc_due: Mutex<BTreeMap<String, EpochGcDue>>,
    /// Retained bundles this process has already declared unreadable. The
    /// record is the durable one; this only keeps one process from
    /// rewriting the same declaration on every scan.
    declared_bundle_losses: Mutex<BTreeSet<String>>,
    /// When a fold may give up on a follower without a lease record, in
    /// monotonic milliseconds, by log epoch and member. The first fold that
    /// finds the record absent sets it, and a retry only reads it. Process
    /// memory is enough: a fold reads this session's own log, and a restart
    /// ends the session and leaves its log to node-log recovery.
    absent_followers: Mutex<BTreeMap<(u64, String), u64>>,
    /// One-slot cache for the compactor's fetches: bundles are read many
    /// rows at a time, and re-GETting per row would refund the savings.
    bundle_cache: tokio::sync::Mutex<Option<(String, Arc<Vec<u8>>)>>,
    /// The gray-follower ledger: append timings in, eviction verdicts and
    /// the quarantine out. Outlives every shipper swap.
    health: Arc<Mutex<celld_logic::log_evict::FollowerHealth>>,
    policy: Arc<celld_logic::log_evict::EvictionPolicy>,
    /// A correlated member stall latched self-suspicion: every ensemble
    /// member stuck at once means our own connectivity is the suspect,
    /// so recruitment parks — no reopen CAS churn into a partition —
    /// until any peer answers anything successfully. Cleared by a probe
    /// or append Ok; 37 doomed epochs in one 45 s partition taught the
    /// alternative.
    suspect_self: Arc<std::sync::atomic::AtomicBool>,
    /// The followers whose last probe failed. A refused connection fails at
    /// once, so neither the backstop nor the latency rule sees it.
    silent: Arc<Mutex<BTreeSet<String>>>,
    /// When we last said that the fleet posture is requested and not
    /// achieved. `maintain` runs on a ticker and used to return silently
    /// whenever it found no peer to recruit, so a fleet that never formed an
    /// ensemble logged nothing at all — only a fleet that formed one and lost
    /// it did. A single node then paid the bucket for every write with no
    /// line anywhere saying why, or that a second node changes it.
    shortfall_logged_ms: Arc<std::sync::atomic::AtomicU64>,
    /// The shutdown latch: once set, the bundle sink refuses new flushes
    /// so the graceful seal's uncovered-scan cannot go stale between the
    /// LIST and the seal CAS.
    closing: std::sync::atomic::AtomicBool,
    /// A bundle flush between its PUT and its credit; the graceful seal
    /// waits this out after latching `closing`.
    flush_in_flight: std::sync::atomic::AtomicBool,
    /// The bundle loop reads the rows of a flush, uploads them or credits them
    /// ([`Self::begin_flush`]).
    flush_begun: std::sync::atomic::AtomicBool,
    #[cfg(all(test, celld_internal_tests))]
    close_transition_pause: Mutex<Option<Arc<NodeLogTransitionPause>>>,
    #[cfg(all(test, celld_internal_tests))]
    maintenance_install_pause: Mutex<Option<Arc<NodeLogTransitionPause>>>,
    #[cfg(all(test, celld_internal_tests))]
    maintenance_publish_pause: Mutex<Option<Arc<NodeLogTransitionPause>>>,
    #[cfg(all(test, celld_internal_tests))]
    shipper_injection_calls: std::sync::atomic::AtomicU64,
    /// The gather window budget. A test override lowers it to fold a
    /// small session in several windows.
    #[cfg(all(test, celld_internal_tests))]
    recovery_gather_window_bytes: std::sync::atomic::AtomicU64,
    /// The most row bytes one gather window held at once, the measure of
    /// the memory a recovery costs.
    #[cfg(all(test, celld_internal_tests))]
    recovery_gather_peak_bytes: std::sync::atomic::AtomicU64,
    /// Every predecessor session's log is proven recovered; see
    /// `ensure_predecessors_recovered` for why this can latch.
    predecessors_clean: std::sync::atomic::AtomicBool,
    /// Process-local single-flight locks for dead-session recovery. The map
    /// stores weak values, so observing many historical sessions does not
    /// retain one allocation per session for the process lifetime.
    recovery_locks: Mutex<BTreeMap<String, std::sync::Weak<tokio::sync::Mutex<()>>>>,
    /// Sessions for which this process won the Open -> Recovering CAS. A
    /// failed elected pass can retry immediately; other processes wait for
    /// the bounded claim before they compete to replace it.
    task_stop: crate::ltx_repl::StopToken,
    child_tasks: crate::ltx_repl::TaskGroup,
}

struct NodeLogTaskOwner {
    stop: crate::ltx_repl::StopToken,
    roots: crate::ltx_repl::TaskGroup,
    children: crate::ltx_repl::TaskGroup,
}

struct FollowerTaskOwner {
    store: Option<Arc<FollowerStore>>,
    follower_stop: crate::ltx_repl::StopToken,
    follower_tasks: crate::ltx_repl::TaskGroup,
}

struct OwnedDurabilityStack {
    ltx: Arc<crate::ltx_repl::LtxRepl>,
    manager: Arc<NodeLogManager>,
    registration: Option<crate::ltx_repl::DurabilityRegistration>,
    ltx_tasks: Option<crate::ltx_repl::LtxTaskOwner>,
    replica_close_task: Option<crate::asyncrt::TaskHandle<()>>,
    node_log_tasks: NodeLogTaskOwner,
    fleet: bool,
}

/// The daemon's unique owner for one local durability stack.
///
/// Cloneable runtime handles can borrow the replicator and the manager, but
/// only this value controls their coupled registration and background tasks.
/// A drop requests the local fallback but does not join tasks. Call
/// [`Self::shutdown_local`] to prove that all admitted tasks completed.
pub struct DurabilityOwner {
    stack: Option<OwnedDurabilityStack>,
    follower_tasks: FollowerTaskOwner,
}

impl DurabilityOwner {
    /// Creates the unique owner for a runtime durability stack.
    ///
    /// Set `fleet` to install the coupled node-log registration.
    /// The fleet shipper and bundle sink are always installed together.
    ///
    /// # Panics
    ///
    /// The function panics if another owner controls the LTX task set. It also
    /// panics if a fleet registration targets a stopped LTX service.
    pub fn new(manager: Arc<NodeLogManager>, fleet: bool) -> Self {
        let ltx = manager.ltx.clone();
        // Claim the unique lifecycle capability before changing the coupled
        // registration. A duplicate construction fails here, so its unwind
        // cannot supersede and then clear the live owner's generation.
        let ltx_tasks = ltx.take_task_owner();
        let registration = fleet.then(|| {
            ltx.register_durability(manager.clone())
                .expect("a new durability owner cannot install on a stopped LTX service")
        });
        Self::from_claimed_registration(manager, fleet, ltx, ltx_tasks, registration)
    }

    /// Installs a gated shipper decorator at the shipping registration seam.
    /// The lifecycle owner still retains the real manager, so the decorator
    /// cannot replace its maintenance, shutdown, or bundle ownership.
    #[cfg(all(test, celld_internal_tests))]
    pub(crate) fn new_with_shipper_for_world(
        manager: Arc<NodeLogManager>,
        fleet: bool,
        shipper: Arc<dyn crate::ltx_repl::Shipper>,
    ) -> Self {
        manager
            .shipper_injection_calls
            .fetch_add(1, Ordering::SeqCst);
        let ltx = manager.ltx.clone();
        let ltx_tasks = ltx.take_task_owner();
        let registration = fleet.then(|| {
            ltx.register_durability_for_world(manager.clone(), shipper)
                .expect("a new durability owner cannot install on a stopped LTX service")
        });
        Self::from_claimed_registration(manager, fleet, ltx, ltx_tasks, registration)
    }

    fn from_claimed_registration(
        manager: Arc<NodeLogManager>,
        fleet: bool,
        ltx: Arc<crate::ltx_repl::LtxRepl>,
        ltx_tasks: crate::ltx_repl::LtxTaskOwner,
        registration: Option<crate::ltx_repl::DurabilityRegistration>,
    ) -> Self {
        let follower_stop = crate::ltx_repl::StopToken::new();
        let node_log_stop = manager.task_stop.clone();
        let child_tasks = manager.child_tasks.clone();
        Self {
            stack: Some(OwnedDurabilityStack {
                ltx,
                manager,
                registration,
                ltx_tasks: Some(ltx_tasks),
                replica_close_task: None,
                node_log_tasks: NodeLogTaskOwner {
                    stop: node_log_stop.clone(),
                    roots: crate::ltx_repl::TaskGroup::new(node_log_stop),
                    children: child_tasks,
                },
                fleet,
            }),
            follower_tasks: FollowerTaskOwner {
                store: None,
                follower_stop: follower_stop.clone(),
                follower_tasks: crate::ltx_repl::TaskGroup::new(follower_stop),
            },
        }
    }

    /// Creates an owner for a follower store without a runtime durability stack.
    ///
    /// The owner starts and retains the follower fragment collector.
    ///
    /// # Panics
    ///
    /// The function panics outside the asynchronous runtime.
    pub fn new_follower(follower: Arc<FollowerStore>) -> Self {
        let follower_stop = crate::ltx_repl::StopToken::new();
        let follower_tasks = crate::ltx_repl::TaskGroup::new(follower_stop.clone());
        spawn_fragment_gc(follower.clone(), follower_stop.clone(), &follower_tasks);
        Self {
            stack: None,
            follower_tasks: FollowerTaskOwner {
                store: Some(follower),
                follower_stop,
                follower_tasks,
            },
        }
    }

    /// Starts the background tasks for a runtime durability stack.
    ///
    /// The optional follower store adds the follower fragment collector.
    ///
    /// # Panics
    ///
    /// The function panics for a follower-only owner or outside the asynchronous
    /// runtime. It also panics while node-log roots are active or when a
    /// follower store is already installed.
    pub fn start_background(&mut self, follower: Option<Arc<FollowerStore>>) {
        let stack = self
            .stack
            .as_ref()
            .expect("the durability stack must be installed");
        assert!(
            stack.node_log_tasks.roots.is_empty(),
            "node-log background tasks were already started"
        );
        // Every posture runs the maintenance loop, because epoch GC
        // (denoland/celld#240) does not depend on the posture: every
        // activation adds a whole-database image in either one. The loop
        // runs the fleet phases only on a fleet node.
        spawn_maintenance(
            stack.manager.clone(),
            stack.node_log_tasks.stop.clone(),
            &stack.node_log_tasks.roots,
            stack.fleet,
        );
        if let Some(follower) = follower {
            assert!(
                self.follower_tasks.store.is_none(),
                "follower background tasks were already started"
            );
            self.follower_tasks.store = Some(follower.clone());
            spawn_fragment_gc(
                follower,
                self.follower_tasks.follower_stop.clone(),
                &self.follower_tasks.follower_tasks,
            );
        }
    }

    /// Stops the node-log roots, seals covered data, and joins the roots.
    ///
    /// This method has no deadline. Use [`Self::quiesce_and_seal_within`] during
    /// a bounded process shutdown.
    pub async fn quiesce_and_seal(&mut self) {
        let Some(stack) = &self.stack else {
            return;
        };
        stack.node_log_tasks.stop.request_stop();
        stack.manager.close_gracefully().await;
        stack.manager.report_open_log();
        stack.node_log_tasks.roots.join().await;
    }

    /// Quiesces the durability stack within the specified remaining time.
    ///
    /// The method returns `true` after a complete quiesce. It runs the local
    /// fallback and returns `false` after a timeout.
    #[must_use]
    pub async fn quiesce_and_seal_within(&mut self, remaining: std::time::Duration) -> bool {
        if crate::asyncrt::timeout(remaining, self.quiesce_and_seal())
            .await
            .is_ok()
        {
            true
        } else {
            // Cancellation can drop a join while it holds an admitted task
            // handle. Publish the local stop state immediately, so no task or
            // registration can recreate a durability resource after the
            // process deadline. The process exits without requiring a join.
            self.stop_local_now();
            false
        }
    }

    /// Stops local admission and joins all admitted durability tasks.
    ///
    /// The caller must await this method to prove that all tasks completed and
    /// all registered managed replicas are closed. The caller must first stop
    /// and join the runtime operations that can open a replica. This method has
    /// no deadline. Use [`Self::shutdown_local_within`] during a bounded process
    /// shutdown.
    pub async fn shutdown_local(&mut self) {
        self.follower_tasks.follower_stop.request_stop();
        if let Some(stack) = &mut self.stack {
            stack.node_log_tasks.stop.request_stop();
            if let Some(tasks) = &stack.ltx_tasks {
                tasks.request_stop();
            }
            stack.registration.take();
            stack.manager.shutdown_local_fallback();
            stack.ltx.shutdown_local_fallback();
            stack.node_log_tasks.roots.join().await;
            if let Some(tasks) = &stack.ltx_tasks {
                tasks.join().await;
            }
            // Keep the owner installed until its join completes. A deadline
            // can cancel this future while one handle is claimed, and the
            // task group returns that handle for a later shutdown attempt.
            stack.ltx_tasks.take();
            stack.node_log_tasks.children.join().await;
            // A direct durability pass is not in an owned task group and can
            // still hold a replica mutex. Every admitted release close has
            // joined now. Snapshot the remaining registered replicas, run the
            // close loop off the executor, and retain its handle before await.
            if stack.replica_close_task.is_none() {
                stack.replica_close_task = stack.ltx.start_close_local_replicas();
            }
            if let Some(close) = &mut stack.replica_close_task {
                if let Err(error) = close.await {
                    warn!(%error, "managed replica close task stopped with an error");
                }
            }
            stack.replica_close_task.take();
        }
        self.follower_tasks.follower_tasks.join().await;
        self.follower_tasks.store.take();
    }

    /// Stops local admission and joins tasks within the specified remaining time.
    ///
    /// The method returns `true` after all admitted tasks complete and all
    /// registered managed replicas are closed. The caller must first stop and
    /// join the runtime operations that can open a replica. It runs the local
    /// fallback and returns `false` after a timeout.
    #[must_use]
    pub async fn shutdown_local_within(&mut self, remaining: std::time::Duration) -> bool {
        if crate::asyncrt::timeout(remaining, self.shutdown_local())
            .await
            .is_ok()
        {
            true
        } else {
            // A cancelled group join returns its claimed handle, and the owner
            // retains every admitted release close plus the final snapshot
            // close. Publish fallback without taking a replica mutex, so a
            // blocked capture cannot extend the process deadline a second time.
            self.stop_local_now();
            false
        }
    }

    /// Stops local admission and breaks component cycles without waiting.
    ///
    /// The daemon uses this fallback after its shutdown deadline. A completed
    /// [`Self::shutdown_local`] call proves that all admitted tasks completed
    /// and all registered managed replicas are closed. A `true` result from
    /// [`Self::shutdown_local_within`] gives the same proof.
    pub fn stop_local_now(&mut self) {
        self.shutdown_local_fallback();
    }

    fn shutdown_local_fallback(&mut self) {
        self.follower_tasks.follower_stop.request_stop();
        self.follower_tasks.store.take();
        if let Some(stack) = &mut self.stack {
            stack.node_log_tasks.stop.request_stop();
            stack.registration.take();
            // The rest forgets the cells, whose rows this counts.
            stack.manager.report_open_log();
            stack.manager.shutdown_local_fallback();
            stack.ltx.shutdown_local_fallback();
        }
    }
}

impl Drop for DurabilityOwner {
    fn drop(&mut self) {
        self.shutdown_local_fallback();
    }
}

impl crate::ltx_repl::Shipper for NodeLogManager {
    fn ship(
        &self,
        batch: Vec<ShipEntry>,
        covered_seq: u64,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = crate::ltx_repl::ShipCompletion> + Send + 'static>,
    > {
        let epoch = self.epoch();
        self.ship_at_epoch(epoch, batch, covered_seq)
    }

    fn ship_at_epoch(
        &self,
        expected_epoch: u64,
        batch: Vec<ShipEntry>,
        covered_seq: u64,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = crate::ltx_repl::ShipCompletion> + Send + 'static>,
    > {
        // Select the delegate and reserve its round under the same manager
        // lock that maintenance uses to replace it. A capture that finishes
        // after an epoch swap cannot reach the new followers with the old
        // epoch's truncation watermark.
        let round = self
            .inner
            .lock()
            .unwrap()
            .as_ref()
            .filter(|shipper| shipper.epoch == expected_epoch)
            .map(|shipper| shipper.ship_batch(batch, covered_seq));
        let suspect_self = self.suspect_self.clone();
        Box::pin(async move {
            let shipped = match round {
                Some(round) => round.await,
                None => crate::ltx_repl::ShipCompletion::unreserved(None),
            };
            if shipped.last_seq().is_some() {
                suspect_self.store(false, Ordering::SeqCst);
            }
            shipped
        })
    }

    fn pipeline(&self) -> usize {
        self.inner
            .lock()
            .unwrap()
            .as_ref()
            .map_or(1, |shipper| shipper.pipeline)
    }

    fn active(&self) -> bool {
        self.inner
            .lock()
            .unwrap()
            .as_ref()
            .is_some_and(|shipper| shipper.is_active())
    }

    fn epoch(&self) -> u64 {
        self.inner
            .lock()
            .unwrap()
            .as_ref()
            .map_or(0, |shipper| shipper.epoch)
    }

    fn admit(&self) -> bool {
        self.inner
            .lock()
            .unwrap()
            .as_ref()
            .is_none_or(|shipper| shipper.stream.as_ref().is_none_or(|stream| stream.admit()))
    }
}

impl NodeLogManager {
    #[cfg(all(test, celld_internal_tests))]
    pub fn reset_shipper_injection_calls_for_world(&self) {
        self.shipper_injection_calls.store(0, Ordering::SeqCst);
    }

    #[cfg(all(test, celld_internal_tests))]
    pub fn shipper_injection_calls_for_world(&self) -> u64 {
        self.shipper_injection_calls.load(Ordering::SeqCst)
    }

    /// `session` is the process's full log identity, `<node>/<generation>`,
    /// with the generation taken from the node lease record.
    pub fn new(
        session: &str,
        bucket: Arc<Bucket>,
        own_log: Arc<OwnLog>,
        ltx: Arc<crate::ltx_repl::LtxRepl>,
        auth: Arc<PeerAuth>,
        policy: celld_logic::log_evict::EvictionPolicy,
    ) -> Self {
        Self::new_with_log_transport(
            session,
            bucket,
            own_log,
            ltx,
            Arc::new(SignedPeerTransport::new(auth)),
            policy,
        )
    }

    #[cfg(all(test, celld_internal_tests))]
    pub(crate) fn new_with_transport(
        session: &str,
        bucket: Arc<Bucket>,
        own_log: Arc<OwnLog>,
        ltx: Arc<crate::ltx_repl::LtxRepl>,
        transport: Arc<dyn LogTransport>,
        policy: celld_logic::log_evict::EvictionPolicy,
    ) -> Self {
        Self::new_with_log_transport(session, bucket, own_log, ltx, transport, policy)
    }

    fn new_with_log_transport(
        session: &str,
        bucket: Arc<Bucket>,
        own_log: Arc<OwnLog>,
        ltx: Arc<crate::ltx_repl::LtxRepl>,
        transport: Arc<dyn LogTransport>,
        policy: celld_logic::log_evict::EvictionPolicy,
    ) -> Self {
        let ownership = own_log.ownership.clone();
        let live_log = Arc::new(LiveLogTransitions::new(own_log));
        let task_stop = crate::ltx_repl::StopToken::new();
        let child_tasks = crate::ltx_repl::TaskGroup::new(task_stop.clone());
        Self {
            node: session.split('/').next().unwrap_or(session).to_string(),
            session: session.to_string(),
            unanswered: Default::default(),
            leaving: Default::default(),
            left: Default::default(),
            reported_open: Default::default(),
            resumed_ms: Default::default(),
            bundled_ms: Default::default(),
            follower_asks: Mutex::default(),
            boot_address: Mutex::default(),
            follower_asks_file: None,
            own_address: None,
            follower_grace_ms: follower_grace_setting_ms(),
            own_disk: Mutex::default(),
            tail_copies: Mutex::default(),
            scratch: ltx.scratch_budget.clone(),
            silence_counted_ms: std::sync::atomic::AtomicU64::new(0),
            epoch_blocked_since: Mutex::default(),
            #[cfg(test)]
            assumed_silence_ms: 0,
            live_log,
            bucket,
            ownership,
            ltx,
            transport,
            inner: Default::default(),
            bundle_seq: std::sync::atomic::AtomicU64::new(0),
            bundle_index: Mutex::new(BundleIndex::default()),
            bundle_gc_cursor: tokio::sync::Mutex::new(None),
            bundle_cache: tokio::sync::Mutex::new(None),
            health: Arc::new(Mutex::new(celld_logic::log_evict::FollowerHealth::default())),
            policy: Arc::new(policy),
            suspect_self: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            silent: Arc::default(),
            shortfall_logged_ms: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            closing: std::sync::atomic::AtomicBool::new(false),
            flush_in_flight: std::sync::atomic::AtomicBool::new(false),
            flush_begun: std::sync::atomic::AtomicBool::new(false),
            #[cfg(all(test, celld_internal_tests))]
            close_transition_pause: Mutex::new(None),
            #[cfg(all(test, celld_internal_tests))]
            maintenance_install_pause: Mutex::new(None),
            #[cfg(all(test, celld_internal_tests))]
            maintenance_publish_pause: Mutex::new(None),
            #[cfg(all(test, celld_internal_tests))]
            shipper_injection_calls: std::sync::atomic::AtomicU64::new(0),
            #[cfg(all(test, celld_internal_tests))]
            recovery_gather_window_bytes: std::sync::atomic::AtomicU64::new(recovery_window_bytes()),
            #[cfg(all(test, celld_internal_tests))]
            recovery_gather_peak_bytes: std::sync::atomic::AtomicU64::new(0),
            predecessors_clean: std::sync::atomic::AtomicBool::new(false),
            recovery_locks: Mutex::new(BTreeMap::new()),
            gc_confirmed_empty: Mutex::new(std::collections::HashSet::new()),
            over: Mutex::new(HashMap::new()),
            epoch_gc_due: Mutex::new(BTreeMap::new()),
            declared_bundle_losses: Mutex::new(BTreeSet::new()),
            absent_followers: Mutex::new(BTreeMap::new()),
            task_stop,
            child_tasks,
        }
    }

    /// Write the address of this process into the lease record of its
    /// predecessor, once that lease is over.
    ///
    /// A node publishes a lease only after it has recovered its predecessor,
    /// and for that it can need the disk of a node that starts at the same
    /// time. If both have new addresses, each would ask the other one where
    /// nobody listens, and declare the loss of rows that are intact.
    ///
    /// The record stays the one of the dead session: its expiry, generation
    /// and log do not change, so it gives this process no right. Every release
    /// asks a follower at the address in this record, and signs the request
    /// for its name, so it takes no other node there for it. A process that
    /// ends before it has a lease leaves an address where nobody answers, like
    /// the one before, and the next one replaces it.
    async fn publish_boot_address(&self) -> anyhow::Result<()> {
        let Some(address) = self.boot_address.lock().unwrap().clone() else {
            return Ok(());
        };
        let key = lease_key(&self.node);
        for _ in 0..5 {
            let Some((bytes, token)) = self.bucket.get(&key).await? else {
                return Ok(());
            };
            let mut wire: crate::ownership_store::NodeLeaseWire = serde_json::from_slice(&bytes)?;
            let session = format!("{}/{}", self.node, wire.generation);
            // A clean reload goes on with its own lease.
            if session == self.session {
                return Ok(());
            }
            let left_ms = (wire.expires_ms).saturating_sub(crate::ownership_store::now_ms());
            if left_ms > 0 {
                // Nobody gives up on a node with a live lease, and the process
                // that holds it can still renew it. An open log keeps this one
                // from a lease of its own, so it comes here again.
                anyhow::ensure!(
                    wire.log.as_ref().is_none_or(|log| log.state == "sealed"),
                    "refusing to fence {session}: its lease is live (expires in {left_ms}ms)"
                );
                return Ok(());
            }
            let published = wire.addr == address || {
                let before = std::mem::replace(&mut wire.addr, address.clone());
                info!(
                    session,
                    before, address, "publishing the address of this boot"
                );
                let body = serde_json::to_vec(&wire)?;
                // Without a token another node has just written, to recover the log.
                (self.bucket.put_cas(&key, body, Some(&token)).await?).is_some()
            };
            if published {
                *self.boot_address.lock().unwrap() = None;
                return Ok(());
            }
        }
        anyhow::bail!("the address of {} lost every CAS race", self.node)
    }

    /// Recover the predecessor session's log, read from this NODE's own
    /// lease record: until our install replaces it, the record carries the
    /// predecessor's generation and folded state, and recovery-before-
    /// install is the invariant that lets a successor write log: None.
    /// DONE-ONCE per process: after one clean pass the latch holds — a
    /// predecessor state can only reappear if another process supersedes
    /// our lease, and then we are fenced regardless. The latch sets only
    /// on success; a failed pass retries on the next cold path.
    async fn ensure_predecessors_recovered(&self) -> anyhow::Result<()> {
        if self.predecessors_clean.load(Ordering::SeqCst) {
            return Ok(());
        }
        let folded = async {
            self.publish_boot_address().await?;
            read_record(&self.bucket, &self.node).await
        };
        let folded = folded.await;
        if folded.is_err() {
            self.break_follower_asks(&self.node);
        }
        if let Some(folded) = folded? {
            let session = format!("{}/{}", self.node, folded.wire.generation);
            if session != self.session
                && log_tier::takeover_gate(Some(&folded.record))
                    == log_tier::TakeoverGate::RecoverFirst
            {
                info!(session, "recovering a predecessor session's node log");
                self.load_follower_asks(&session).await;
                self.recover_as(&session, RecoverMode::Boot).await?;
            }
            if session != self.session {
                self.offer_own_disk(&session).await?;
            }
        } else if self.bucket.get(&lease_key(&self.node)).await?.is_none() {
            declare_absent_lease(&self.ownership, &self.node, &self.node).await?;
        }
        // A node that got another name keeps its disk, and that disk can prove what
        // the session under the old name acknowledged. Only until this process
        // writes to it.
        if let Some(last) = self.ltx.session_disk.read() {
            if split_node(&last.session) != self.node {
                info!(
                    session = last.session,
                    "recovering the last session of this disk"
                );
                self.recover_as(&last.session, RecoverMode::Boot).await?;
                self.offer_own_disk(&last.session).await?;
            }
        }
        // The install about to follow erases the record's only pointer to
        // the predecessor generation, and no GC path can rediscover a
        // sealed subtree with no pointer: the boot is
        // the one moment that knows every stale generation, so it sweeps
        // them here. Non-fatal — the leak is storage cost, not safety,
        // and the next restart retries.
        if let Err(error) = self.gc_stale_generation_bundles().await {
            warn!(%error, "stale-generation bundle GC failed; retried at the next restart");
        }
        *self.own_disk.lock().unwrap() = None;
        // The rows of the last session are in the bucket, and this one has
        // opened no cell yet.
        self.ltx.session_disk.begin(&self.session);
        self.predecessors_clean.store(true, Ordering::SeqCst);
        Ok(())
    }

    /// Delete every bundle and recovery checkpoint under this node from a
    /// generation other than the running session's. Recovery-before-
    /// install has already sealed the predecessor by the time this runs,
    /// and a sealed session's bundles are garbage (recovery folded every
    /// acked row per-cell first). Its recovery checkpoints are obsolete too.
    /// Loss declarations and all other keys stay untouched, and so do the
    /// objects of a generation that `declare_absent_lease` declared lost:
    /// they can be the only copy of its acknowledged writes.
    async fn gc_stale_generation_bundles(&self) -> anyhow::Result<()> {
        let prefix = format!("log/{}/", self.node);
        let mut stale: Vec<String> = Vec::new();
        let keys: BTreeSet<String> = self
            .bucket
            .list(&prefix)
            .await?
            .into_iter()
            .map(|meta| meta.location.as_ref().to_string())
            .collect();
        for key in &keys {
            let Some(rest) = key.strip_prefix(&prefix) else {
                continue;
            };
            let Some((generation, tail)) = rest.split_once('/') else {
                continue;
            };
            if !tail.starts_with("bundle/") && !tail.starts_with("recovered/") {
                continue;
            }
            if format!("{}/{generation}", self.node) == self.session
                || keys.contains(&absent_loss_key(&self.node, generation))
            {
                continue;
            }
            stale.push(key.clone());
        }
        if stale.is_empty() {
            return Ok(());
        }
        let count = stale.len();
        let gone = self.bucket.delete_many(&stale).await;
        if gone.len() != count {
            anyhow::bail!(
                "{} of {count} stale-generation recovery objects survived the delete",
                count - gone.len()
            );
        }
        info!(
            objects = count,
            "stale predecessor generations' recovery objects retired"
        );
        Ok(())
    }

    /// The fast eviction watch, one poll: any member the policy says to
    /// evict degrades the shipper now (acks fall to the bucket, which is
    /// always safe) and joins the quarantine; the caller runs `maintain`
    /// immediately so the swap costs detection plus flush plus CAS, not a
    /// maintenance tick. Returns whether anything was evicted.
    pub fn evict_gray_followers(&self) -> bool {
        let inner = self.inner.lock().unwrap().clone();
        let Some(shipper) = inner else { return false };
        if !shipper.is_active() {
            return false;
        }
        let now = mono_ms();
        let members: Vec<String> = shipper
            .members
            .iter()
            .map(|member| member.node.clone())
            .collect();
        let mut health = self.health.lock().unwrap();
        // Every member stuck at once is OUR fault, not theirs: degrade
        // without quarantining anyone, so the pool is intact the moment
        // connectivity returns.
        if health.correlated_stall(&self.policy, &members, now) {
            drop(health);
            self.suspect_self.store(true, Ordering::SeqCst);
            shipper.degrade("correlated member stall; suspecting ourselves");
            return true;
        }
        if !health.swap_allowed(&self.policy, now) {
            return false;
        }
        for member in &members {
            if health.verdict(&self.policy, member, &members, now)
                == celld_logic::log_evict::Verdict::Evict
            {
                // The evidence is a second, idempotent read of the same
                // ledger at the same instant: the eviction path is rare,
                // and the decision entry stays the one the DST drives.
                let (_, detail) = health.verdict_detailed(&self.policy, member, &members, now);
                health.evicted(&self.policy, member, now);
                drop(health);
                // The evidence, not just the sentence: which rule, and the
                // numbers it saw. Reconstructing this after the fact from
                // completed appends is impossible for the backstop, whose
                // evidence is the append that never completed.
                warn!(
                    event = "log_evict_verdict",
                    member,
                    rule = detail.rule,
                    outstanding_ms = detail.outstanding_ms,
                    own_median_ms = detail.own_median_ms,
                    samples = detail.samples,
                    sibling_median_ms = detail.sibling_median_ms,
                    threshold_ms = detail.threshold_ms,
                    suspect_ms = detail.suspect_ms,
                    backstop_ms = self.policy.backstop_ms,
                    budget_ms = self.policy.budget_ms,
                    "gray follower evicted"
                );
                shipper.degrade(&format!("gray follower {member} evicted"));
                return true;
            }
        }
        false
    }

    /// Idle disk probes: an empty append still persists (and fsyncs) the
    /// follower's state file, so a quiet fleet finds a dying follower disk
    /// before load does. One owned probe runs per quiet member per interval.
    /// A hanging probe marks the member outstanding and the backstop acts.
    pub fn probe_followers(&self) {
        const PROBE_QUIET_MS: u64 = 2_000;
        let inner = self.inner.lock().unwrap().clone();
        let Some(shipper) = inner else { return };
        // Probes run DEGRADED too — a degraded shipper is exactly when
        // connectivity evidence matters: the probe's signed 200 is what
        // lifts self-suspicion after a partition heals, and gating probes
        // on health once parked recruitment forever.
        let now = mono_ms();
        for member in &shipper.members {
            if !self
                .health
                .lock()
                .unwrap()
                .probe_due(&member.node, now, PROBE_QUIET_MS)
            {
                continue;
            }
            let shipper = shipper.clone();
            let node = member.node.clone();
            let health = self.health.clone();
            let suspect_self = self.suspect_self.clone();
            let silent = self.silent.clone();
            let stop = self.task_stop.clone();
            self.child_tasks
                .spawn_owned("node_log_follower_probe", async move {
                    let member = shipper
                        .members
                        .iter()
                        .find(|member| member.node == node)
                        .expect("probed member is in the ensemble");
                    let req = AppendReq {
                        leader: shipper.node.clone(),
                        epoch: shipper.epoch,
                        truncate_to: 0,
                        entries: Vec::new(),
                    };
                    let started = mono_ms();
                    health.lock().unwrap().append_started(&node, started);
                    let outcome = crate::asyncrt::select_biased! {
                        "a stop signal that ties a probe response prevents recording stale health";
                        _ = stop.stopped() => return,
                        outcome = shipper.post_append(member, &req) => outcome,
                    };
                    let done = mono_ms();
                    health.lock().unwrap().append_completed(
                        &node,
                        done,
                        done.saturating_sub(started),
                    );
                    // ANY well-formed peer response — even an append refusal,
                    // which is still a signed HTTP 200 — proves connectivity
                    // and lifts self-suspicion. An incapable answer proves
                    // the peer is the wrong binary, not that we are cut off,
                    // and it quarantines here exactly as a shipped batch
                    // would — an idle ensemble must not keep a 0.2.x member
                    // recruit-eligible just because no writes arrive.
                    match outcome {
                        AppendSend::Answered(_) => {
                            suspect_self.store(false, Ordering::SeqCst);
                            silent.lock().unwrap().remove(&node);
                        }
                        AppendSend::Incapable(error) => {
                            warn!(
                                member = node,
                                %error,
                                "follower cannot serve log appends; quarantined from recruitment"
                            );
                            health
                                .lock()
                                .unwrap()
                                .append_incapable(&shipper.policy, &node, done);
                        }
                        AppendSend::Failed(_) => {
                            silent.lock().unwrap().insert(node);
                        }
                    }
                });
        }
    }

    async fn post<Req: serde::Serialize, Resp: serde::de::DeserializeOwned>(
        &self,
        node: &str,
        addr: &str,
        path: &str,
        req: &Req,
    ) -> anyhow::Result<Resp> {
        let bytes = self
            .transport
            .post(node, addr, path, serde_json::to_vec(req)?, None)
            .await?;
        Ok(serde_json::from_slice(&bytes)?)
    }

    /// Node-log recovery, the model's StartRecovery/SealFollower/
    /// FinishRecovery in one pass: fence via CAS, seal every reachable
    /// member, gather their tails, require one matching member to return its
    /// complete retained range, upload each entry to the exact per-cell key
    /// the dead leader would have used, and CAS the record sealed. Every step
    /// is a CAS or an idempotent PUT, so racing recoverers re-run harmlessly.
    /// Upload gathered rows into the per-cell layout: grouped per
    /// (cell, epoch), the rows that continue the bucket's chain
    /// (`LtxRepl::chain_rows`) merged into ONE L0 segment (per-row
    /// fallback when they do not merge). Rows past a hole in the chain are
    /// handed back: only the caller knows whether its gather is complete.
    /// Shared by recovery's gather and `fold_cell`. Any failure propagates —
    /// callers must not seal past an incomplete fold. A recovery passes
    /// its claim and its progress record, which carries the watermarks
    /// from one gather window to the next.
    async fn upload_gathered(
        &self,
        gathered: BTreeMap<(String, u64, u64), Vec<u8>>,
        mut claim: Option<(&str, &mut ClaimBeat, &mut recovery_progress::Progress)>,
    ) -> anyhow::Result<Uploaded> {
        if gathered.is_empty() {
            return Ok(Uploaded::default());
        }
        let mut groups: BTreeMap<(String, u64), CellRows> = BTreeMap::new();
        for ((cell, cell_epoch, txid), bytes) in gathered {
            groups
                .entry((cell, cell_epoch))
                .or_default()
                .push((txid, bytes));
        }
        if let Some((_, _, progress)) = claim.as_ref() {
            groups.retain(|(cell, epoch), rows| {
                if let Some(through) = progress.through(cell, *epoch) {
                    rows.retain(|(txid, _)| *txid > through);
                }
                !rows.is_empty()
            });
        }
        let uploads = groups
            .into_iter()
            .map(|((cell, epoch), rows)| self.upload_cell(cell, epoch, rows));
        let mut total = Uploaded::default();
        let mut uploads =
            futures_util::stream::iter(uploads).buffer_unordered(RECOVERY_UPLOAD_CONCURRENCY);
        loop {
            let next = futures_util::StreamExt::next(&mut uploads);
            // One object of a slow store can outlast the claim.
            let next = match claim.as_mut() {
                Some((dead, beat, _)) => self.under_claim(dead, beat, next).await?,
                None => next.await,
            };
            let Some(uploaded) = next else { break };
            total.add(uploaded?);
            if let Some((dead, beat, progress)) = claim.as_mut() {
                for cell in total.cells.drain(..) {
                    progress.completed(&self.bucket, cell).await;
                }
                self.beat_claim(dead, beat).await?;
            }
        }
        Ok(total)
    }

    /// Upload the rows of one cell epoch, in the order of their transactions.
    async fn upload_cell(
        &self,
        cell: String,
        cell_epoch: u64,
        rows: CellRows,
    ) -> anyhow::Result<Uploaded> {
        let ltx = &self.ltx;
        let crate::ltx_repl::Chain {
            rows,
            through,
            hole,
        } = ltx.chain_rows(&cell, cell_epoch, rows).await?;
        let stranded = hole.map(|hole| Stranded {
            cell: cell.clone(),
            epoch: cell_epoch,
            after: hole.after,
            rows: hole.rows,
        });
        if rows.is_empty() {
            return Ok(Uploaded::of(cell, cell_epoch, through, 0, stranded));
        }
        let uploaded = rows.len();
        let puts: Vec<(u64, u64, Vec<u8>)> = match crate::ltx_repl::LtxRepl::merge_l0_rows(&rows) {
            Some(merged) => {
                let range = (rows[0].0, rows[uploaded - 1].0);
                // An upload can take long, and needs only one copy.
                drop(rows);
                vec![(range.0, range.1, merged)]
            }
            None => rows
                .into_iter()
                .map(|(txid, bytes)| (txid, txid, bytes))
                .collect(),
        };
        for (min_txid, max_txid, bytes) in puts {
            // Racing recoverers PUT the same idempotent keys, and
            // the object store answers the collision with a
            // retryable refusal, not corruption — one recoverer
            // backing off is all it takes to converge.
            let mut attempt = 0_u32;
            loop {
                match ltx
                    .upload_raw_l0(&cell, cell_epoch, min_txid, max_txid, &bytes)
                    .await
                {
                    Ok(()) => break,
                    Err(error) if attempt < 4 => {
                        attempt += 1;
                        let jitter = (min_txid.wrapping_mul(2654435761) >> 27) % 97;
                        let wait = 150_u64 * (1 << attempt) + jitter;
                        warn!(%error, cell, min_txid, attempt, "recovery upload refused; backing off");
                        crate::asyncrt::sleep(std::time::Duration::from_millis(wait)).await;
                    }
                    Err(error) => {
                        return Err(error).with_context(|| {
                            format!(
                                "recovery upload {cell} e{cell_epoch} \
                                         t{min_txid}-{max_txid}"
                            )
                        });
                    }
                }
            }
        }
        Ok(Uploaded::of(cell, cell_epoch, through, uploaded, stranded))
    }

    /// Did `session` record a loss, of a log epoch or of a bundle?
    async fn loss_recorded(&self, session: &str) -> anyhow::Result<bool> {
        let (node, generation) = session.split_once('/').unwrap_or((session, ""));
        Ok(self
            .bucket
            .children(&format!("log/{node}/"))
            .await?
            .iter()
            .filter_map(|key| key.rsplit('/').next()?.strip_prefix(generation))
            .any(|rest| rest.starts_with('.') && rest.ends_with(".loss.json")))
    }

    /// Set aside the rows of one stream that lie past a hole in its chain, so
    /// that they hold back no other cell. No restore can apply them, and a
    /// row past a hole, uploaded, would fail every restore of the stream.
    /// The caller proves that its gather is complete: a source that it did
    /// not read could still fill the hole.
    ///
    /// The bytes go to `log/<session>.hole-<id>.ltxb`, a bundle, and then a
    /// loss record beside it names them. Both are durable before the caller
    /// seals or opens anything, and they lie outside `log/<session>/`, whose
    /// bundles a sealed session loses to GC, so no cleanup deletes them. The
    /// id names the stream and its epoch, so a repeated or a racing pass
    /// meets the same object. It adds the rows that the object lacks and
    /// never removes one, because two passes can have read other followers.
    async fn set_aside(&self, session: &str, stranded: &Stranded) -> anyhow::Result<()> {
        use sha2::Digest as _;
        let Stranded {
            cell,
            epoch,
            after,
            rows,
        } = stranded;
        let id = format!("{:x}", sha2::Sha256::digest(format!("{cell}\0{epoch}")));
        let name = format!("log/{session}.hole-{}", &id[..16]);
        let key = format!("{name}.ltxb");
        let mut stored = false;
        for _ in 0..5 {
            let mut kept: BTreeMap<u64, Vec<u8>> = rows.iter().cloned().collect();
            let current = self.bucket.get(&key).await?;
            let token = match &current {
                None => None,
                Some((bytes, token)) => {
                    let held = celld_ltx::bundle::decode_rows(bytes)
                        .with_context(|| format!("read the kept rows {key}"))?;
                    let held_count = held.len();
                    for row in held {
                        let payload = celld_ltx::bundle::slice(bytes, &row)
                            .with_context(|| format!("read the kept rows {key}"))?;
                        kept.insert(row.txid, payload.to_vec());
                    }
                    if kept.len() == held_count {
                        stored = true;
                        break;
                    }
                    Some(token.as_str())
                }
            };
            let entries: Vec<_> = kept
                .into_iter()
                .map(|(txid, bytes)| celld_ltx::bundle::BundleEntry {
                    cell: cell.clone(),
                    cell_epoch: *epoch,
                    txid,
                    bytes,
                })
                .collect();
            let body = celld_ltx::bundle::encode(&entries)?;
            if self.bucket.put_cas(&key, body, token).await?.is_some() {
                stored = true;
                break;
            }
        }
        anyhow::ensure!(stored, "the kept rows {key} lost every CAS race");

        let next = rows.first().map_or(0, |(txid, _)| *txid);
        let last = rows.last().map_or(0, |(txid, _)| *txid);
        let facet = crate::engine_api::is_facet_cell(cell);
        let cause = if facet {
            "this stream is a facet; if the application deleted it, these are rows of the \
             deleted facet and nothing is lost"
        } else {
            "this stream is not a facet, so acknowledged writes are missing"
        };
        let loss = serde_json::json!({
            "leader": session,
            "cell": cell,
            "cell_epoch": epoch,
            "chain_ends_at_txid": after,
            "first_kept_txid": next,
            "last_kept_txid": last,
            "kept_rows": key,
            "facet": facet,
            "declared_at_ms": crate::ownership_store::now_ms(),
            "declared_by": self.node,
            "note": format!(
                "no source holds the rows between chain_ends_at_txid and first_kept_txid, so \
                 no restore can apply the rows from there on; kept_rows holds them; {cause}"
            ),
        });
        self.create_loss_record(&format!("{name}.loss.json"), &loss)
            .await?;
        if !facet {
            let source = format!("{session}.e{epoch}");
            let lost = Event::loss(Reason::RowsBehindAGap, source, &self.node);
            let (at, kept) = ((cell.as_str(), *epoch), Some(key.clone()));
            let row = lost.lacking(at, (*after, last), Certainty::Proven, kept);
            lost.lacks(&self.ownership, vec![row]).await;
        }
        tracing::error!(
            session,
            cell,
            epoch,
            facet,
            chain_ends_at_txid = after,
            first_kept_txid = next,
            last_kept_txid = last,
            kept_rows = key,
            "recovered rows lie past a hole in the stream's chain and cannot be restored; \
             kept them aside. {cause}"
        );
        Ok(())
    }

    /// Create a permanent loss record, or keep the one that exists. True when
    /// this call created it.
    async fn create_loss_record(
        &self,
        key: &str,
        loss: &serde_json::Value,
    ) -> anyhow::Result<bool> {
        let created = self
            .bucket
            .put_cas(key, serde_json::to_vec(loss)?, None)
            .await?
            .is_some();
        // A refused create can also be a transient conflict.
        anyhow::ensure!(
            created || self.bucket.get(key).await?.is_some(),
            "loss record {key} was refused but reads absent; retrying"
        );
        Ok(created)
    }

    /// Recover one dead SESSION's log: `dead` is `<node>/<generation>`.
    pub async fn recover(&self, dead: &str) -> anyhow::Result<()> {
        self.recover_as(dead, RecoverMode::Sweep).await
    }

    pub(crate) async fn recover_as(&self, dead: &str, mode: RecoverMode) -> anyhow::Result<()> {
        let recovery_lock = {
            let mut locks = self.recovery_locks.lock().unwrap();
            locks.retain(|_, lock| lock.strong_count() > 0);
            match locks.get(dead).and_then(std::sync::Weak::upgrade) {
                Some(lock) => lock,
                None => {
                    let lock = Arc::new(tokio::sync::Mutex::new(()));
                    locks.insert(dead.to_string(), Arc::downgrade(&lock));
                    lock
                }
            }
        };
        // A sweep that finds this process already recovering the session,
        // for a boot or a cold route, has nothing to add; waiting here held
        // the maintenance ticker for the length of the recovery.
        let _single_flight = match mode {
            RecoverMode::Boot => recovery_lock.lock().await,
            RecoverMode::Sweep => match recovery_lock.try_lock() {
                Ok(guard) => guard,
                Err(_) => {
                    info!(dead, "this node is already recovering the log");
                    return Ok(());
                }
            },
        };
        self.recover_serial(dead, mode).await?;
        // The log is sealed, or another node recovers it.
        self.forget_tail_copy(dead);
        Ok(())
    }

    /// Whether a task of this node recovers the log of `dead` now.
    fn recovers(&self, dead: &str) -> bool {
        let lock = self.recovery_locks.lock().unwrap().get(dead).cloned();
        let lock = lock.as_ref().and_then(std::sync::Weak::upgrade);
        lock.is_some_and(|lock| lock.try_lock().is_err())
    }

    fn forget_tail_copy(&self, dead: &str) {
        self.tail_copies.lock().unwrap().remove(dead);
    }

    /// Drop the copies of logs that this node does not recover any more. No pass
    /// comes back to a log that another node has sealed.
    async fn drop_old_tail_copies(&self) {
        let sessions: Vec<_> = self.tail_copies.lock().unwrap().keys().cloned().collect();
        for dead in sessions {
            // A store that does not answer says nothing.
            let Ok(folded) = read_record(&self.bucket, &dead).await else {
                continue;
            };
            let ours = folded.is_some_and(|folded| {
                folded.record.state == LogState::Recovering
                    && log_tier::recovery_claimed_by(&folded.record, &self.node)
            });
            if !ours {
                self.forget_tail_copy(&dead);
            }
        }
    }

    /// The last step of a recovery that this node has the claim of. False when
    /// every write lost to another one.
    async fn seal_claimed(&self, dead: &str, tiered: u64) -> anyhow::Result<bool> {
        for _ in 0..3 {
            // The record is read again for the token that the beats moved.
            let Some(current) = read_record(&self.bucket, dead).await? else {
                return Ok(true);
            };
            if current.record.state == LogState::Sealed {
                return Ok(true);
            }
            anyhow::ensure!(
                log_tier::recovery_claimed_by(&current.record, &self.node),
                "node-log recovery for {dead} was taken over by another node"
            );
            let Some(done) = log_tier::finish_recovery(&current.record, tiered) else {
                break;
            };
            let written = write_dead_record(
                &self.bucket,
                dead,
                &current.wire,
                &done,
                current.may_have_fleet_acks,
                &current.token,
            );
            if written.await?.is_some() {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Refresh the claim's heartbeat once `RECOVERY_HEARTBEAT` has passed.
    /// An error means another node took the claim over because this one
    /// looked stale; the gather stops and the caller re-resolves.
    async fn beat_claim(&self, dead: &str, beat: &mut ClaimBeat) -> anyhow::Result<()> {
        if mono_ms() < beat.due_mono_ms {
            return Ok(());
        }
        let Some(folded) = read_record(&self.bucket, dead).await? else {
            return Ok(());
        };
        let now = crate::ownership_store::now_ms();
        let Some(refreshed) = log_tier::refresh_recovery(&folded.record, &self.node, now) else {
            self.forget_tail_copy(dead);
            anyhow::bail!("node-log recovery for {dead} was taken over by another node");
        };
        // A lost CAS is a concurrent record write, not a lost claim; the
        // next beat re-reads and refreshes again.
        let _ = write_dead_record(
            &self.bucket,
            dead,
            &folded.wire,
            &refreshed,
            folded.may_have_fleet_acks,
            &folded.token,
        )
        .await?;
        *beat = ClaimBeat::new();
        Ok(())
    }

    /// Wait for a request to a follower, which can take minutes, and hold the
    /// claim meanwhile. Another node would else take the claim over, and ask
    /// the same follower for the same answer.
    async fn under_claim<T>(
        &self,
        dead: &str,
        beat: &mut ClaimBeat,
        request: impl std::future::Future<Output = T>,
    ) -> anyhow::Result<T> {
        tokio::pin!(request);
        loop {
            crate::asyncrt::select_biased! {
                "an answer that arrives with the heartbeat is taken; the next step beats";
                answer = &mut request => return Ok(answer),
                _ = crate::asyncrt::sleep(RECOVERY_HEARTBEAT) => {}
            }
            self.beat_claim(dead, beat).await?;
        }
    }

    async fn recover_serial(&self, dead: &str, mode: RecoverMode) -> anyhow::Result<()> {
        let stale_after_ms = RECOVERY_CLAIM_TTL.as_millis() as u64;
        // Only a pass that gets to the end of the asking puts these back.
        let mut asked_before = self.break_follower_asks(split_node(dead));
        for _attempt in 0..5 {
            let Some(folded) = read_record(&self.bucket, dead).await? else {
                self.follower_asks.lock().unwrap().remove(dead);
                return Ok(());
            };
            let FoldedRead {
                record,
                may_have_fleet_acks,
                token,
                wire,
            } = folded;
            // Re-judge deadness on the record actually being fenced: the
            // caller's verdict may be stale — an owner
            // can restart between the read that justified this call and
            // now, and the spec's RecoverLog is enabled only past expiry
            // AT the step. A live lease is an error, not a skip: the
            // caller's claim must refuse and re-resolve to routing.
            let now = crate::ownership_store::now_ms();
            anyhow::ensure!(
                wire.expires_ms <= now,
                "refusing to fence {dead}: its lease is live again (expires in {}ms)",
                wire.expires_ms.saturating_sub(now)
            );
            // No justification pin: the record is keyed by session, so a
            // revived process writes a NEW key and can never step this one.
            // The only concurrent writer is a rival recoverer, and every
            // recovery step is a CAS or an idempotent upload — a lost CAS
            // re-reads and converges on the rival's outcome.
            match record.state {
                LogState::Sealed => {
                    self.follower_asks.lock().unwrap().remove(dead);
                    return Ok(());
                }
                LogState::Open => {
                    let Some(recovering) = log_tier::start_recovery(&record, &self.node, now)
                    else {
                        continue;
                    };
                    if write_dead_record(
                        &self.bucket,
                        dead,
                        &wire,
                        &recovering,
                        may_have_fleet_acks,
                        &token,
                    )
                    .await?
                    .is_none()
                    {
                        continue; // lost the CAS; re-read
                    }
                }
                LogState::Recovering if log_tier::recovery_claimed_by(&record, &self.node) => {}
                LogState::Recovering
                    if log_tier::recovery_claim_live(&record, now, stale_after_ms) =>
                {
                    // The Open -> Recovering CAS elects one reader, and its
                    // heartbeat is the proof it is still reading. A sweep
                    // leaves it alone. A boot cannot go on without the seal,
                    // so it waits; the wait ends when the log seals or the
                    // heartbeat goes stale, and the next pass takes over.
                    // Nobody here asks the followers meanwhile.
                    asked_before.clear();
                    let claimant = record.claimant.clone().unwrap_or_default();
                    if mode == RecoverMode::Sweep {
                        info!(dead, claimant, "another node is recovering this log");
                        return Ok(());
                    }
                    let waited_from = mono_ms();
                    let mut reported = waited_from;
                    loop {
                        crate::asyncrt::sleep(RECOVERY_CLAIM_POLL).await;
                        let Some(current) = read_record(&self.bucket, dead).await? else {
                            return Ok(());
                        };
                        let now = crate::ownership_store::now_ms();
                        if current.record.state == LogState::Sealed {
                            return Ok(());
                        }
                        if !log_tier::recovery_claim_live(&current.record, now, stale_after_ms) {
                            break;
                        }
                        if mono_ms().saturating_sub(reported)
                            >= RECOVERY_WAIT_REPORT.as_millis() as u64
                        {
                            reported = mono_ms();
                            info!(
                                dead,
                                claimant,
                                waited_ms = mono_ms().saturating_sub(waited_from),
                                "waiting behind another node's live recovery"
                            );
                        }
                    }
                    continue;
                }
                LogState::Recovering => {
                    let Some(taken) =
                        log_tier::take_over_recovery(&record, &self.node, now, stale_after_ms)
                    else {
                        continue;
                    };
                    warn!(
                        dead,
                        stale_claimant = record.claimant.as_deref().unwrap_or("none"),
                        "taking over a stale recovery claim"
                    );
                    if write_dead_record(
                        &self.bucket,
                        dead,
                        &wire,
                        &taken,
                        may_have_fleet_acks,
                        &token,
                    )
                    .await?
                    .is_none()
                    {
                        continue; // lost the CAS; re-read
                    }
                }
            }
            let mut beat = ClaimBeat::new();
            let Some(folded) = read_record(&self.bucket, dead).await? else {
                return Ok(());
            };
            let FoldedRead {
                record,
                may_have_fleet_acks,
                token: _,
                wire: dead_wire,
            } = folded;
            if record.state == LogState::Sealed {
                return Ok(());
            }

            let now = crate::ownership_store::now_ms();
            let pass_started = mono_ms();
            let mut complete_witnesses = 0_usize;
            // A member is CONCLUSIVE when its fate is known: lease provably
            // expired and unreachable, lease record absent, reachable with a different fragment
            // epoch, or reachable with an explicitly incomplete retained
            // range. A failed tail or an old response without that range is
            // inconclusive. Only a fully conclusive, witness-free epoch with
            // possible fleet acknowledgements may declare bounded loss.
            let mut inconclusive = 0_usize;
            let mut sources: Vec<TailSource> = Vec::new();
            // "A blink is not death" applies to loss declaration too: a
            // member whose lease merely lapsed (a restart, a fleet-wide
            // power cycle) is NOT conclusively gone — its fsync'd fragments
            // boot back in seconds, and declaring loss against boot order
            // would discard acked writes sitting intact on disk — so a
            // 3x-TTL grace applies to MEMBER fate here, unrelated to the
            // sweep (which, under the fold, judges the record's own
            // published expiry with no grace).
            let grace_ms = self.member_grace_ms();
            // When the store fails for longer than a lease and the grace,
            // every node fences itself, and the grace of each of them is over
            // before the store is back: the first one up would declare the
            // loss of rows that are intact on the disk of the next. So the
            // expiry alone proves nothing. This node must also have asked the
            // member, and found it silent, for the whole grace (see
            // `FollowerAsks`), for its own log and for that of another node.
            // Whoever waits for this asks again: the boot, a cold route, and
            // the maintenance loop.
            //
            // A member without a lease record has no expiry to count from:
            // an operator can delete it, as an older celld did for a node that
            // never opened a log, and a replaced pod never writes it again. Its
            // grace counts from the expiry of the dead session itself. That
            // instant is in the bucket and no recovery write moves it, so a
            // takeover of the claim by another node does not move it.
            let absent_is_gone = dead_wire.expires_ms.saturating_add(grace_ms) < now;
            let mut asks = self.follower_asks_of(dead);
            // A member whose silence this node still counts.
            let mut counting = false;
            let copy = self.tail_copies.lock().unwrap().get(dead).cloned();
            let copy = copy.filter(|copy| copy.epoch == record.epoch);
            if copy.is_none() {
                self.forget_tail_copy(dead);
            }
            for member in &record.ensemble {
                self.beat_claim(dead, &mut beat).await?;
                if let Some(copy) = copy.as_ref().filter(|copy| copy.member == *member) {
                    info!(member, dead, "the tail of this follower is here already");
                    complete_witnesses += 1;
                    sources.push(TailSource::of_copy(dead, copy.clone()));
                    continue;
                }
                let lease = self.ownership.read_node_lease(member).await;
                let lease_live = matches!(&lease, Ok(Some(lease)) if lease.expires_ms > now);
                let expired_long_ago = lease_past_grace(&lease, now, grace_ms, absent_is_gone);
                let moved = matches!(&lease, Ok(Some(lease)) if !asks.asks_at(member, &lease.addr));
                let before = asked_before.get(member).copied().filter(|_| !moved);
                // Silence: the store answered, and the member did not.
                let mut silent = |asks: &mut FollowerAsks| {
                    let counted = asks.silent(member, before, mono_ms());
                    self.silence_counted_ms.fetch_add(counted, Ordering::SeqCst);
                    let gone = expired_long_ago && self.silence_of(asks, member) >= grace_ms;
                    counting |= !gone;
                    gone
                };
                if lease_live {
                    asks.heard(member);
                }
                let absent = matches!(&lease, Ok(None));
                let addr = self.address_of(member, lease);
                let Some(addr) = addr else {
                    if absent && silent(&mut asks) {
                        warn!(
                            member,
                            dead,
                            epoch = record.epoch,
                            "follower has no lease record past the grace; treating it as gone"
                        );
                    } else {
                        inconclusive += 1;
                    }
                    continue;
                };
                asks.ask_at(member, &addr);
                let seal = SealReq {
                    leader: dead.to_string(),
                    epoch: record.epoch,
                };
                let request = self.post::<_, SealResp>(member, &addr, "/peer/log/seal", &seal);
                let sealed = match self.under_claim(dead, &mut beat, request).await? {
                    Ok(sealed) => {
                        asks.heard(member);
                        sealed
                    }
                    Err(error) => {
                        // Startup serves follower requests before it renews
                        // the lease. An HTTP error proves a response, not a
                        // missing fragment: a transient scan failure on an
                        // expired member must not seal away its intact rows.
                        let answered = member_answered(&error);
                        if answered {
                            asks.heard(member);
                        }
                        let undecided = answered || lease_live || !silent(&mut asks);
                        warn!(
                            member,
                            dead,
                            epoch = record.epoch,
                            given_up = !undecided,
                            %error,
                            "recovery could not seal a member"
                        );
                        if undecided {
                            inconclusive += 1;
                        }
                        continue;
                    }
                };
                let held_fragment_epoch =
                    sealed.held_fragment_epoch.unwrap_or(sealed.fragment_epoch);
                let mut reader = TailReader::new(member, &addr, dead, true);
                let first = reader.next(self, Some(&mut beat)).await?;
                let rows = match first {
                    Ok(rows) => rows.unwrap_or_default(),
                    Err(error) => {
                        // The seal answer and the fragment are TWO requests,
                        // and only the second carries the data. Counting the
                        // witness on the first let a fragment this pass never
                        // read satisfy the certify guard: recovery sealed the
                        // record as "the bucket is complete" while the acked
                        // frames sat fsync'd on a member that had just
                        // answered, and the fragment GC then deleted the last
                        // copy. A member that sealed has a live disk, so its
                        // fate is open, not conclusive — it joins the loud
                        // retry instead.
                        warn!(
                            member,
                            dead,
                            epoch = record.epoch,
                            %error,
                            "recovery could not read a sealed member's tail"
                        );
                        // An answer in another form tells nothing about its
                        // fragment, whatever epoch the seal has named.
                        let undecodable = error.is::<UndecodableTail>();
                        if undecodable || held_fragment_epoch == record.epoch {
                            inconclusive += 1;
                        }
                        continue;
                    }
                };
                // A matching fragment epoch identifies the right fragment,
                // but it does not prove that every retained sequence is still
                // readable. The seal and tail responses must describe the same
                // range, and the ranged tail must certify its own complete read.
                // This is what the first part says; the reader holds each later
                // one to it, and the record is not sealed before the last.
                let range = reader.range().unwrap_or_default();
                let mut witness = false;
                if held_fragment_epoch == record.epoch {
                    let agreed = range.fragment_epoch == held_fragment_epoch
                        && sealed.base == Some(range.base)
                        && range.end == sealed.end;
                    if agreed && range.complete && sealed.fragment_epoch == held_fragment_epoch {
                        witness = true;
                        complete_witnesses += 1;
                    } else if agreed && !range.complete {
                        warn!(
                            dead,
                            member,
                            base = range.base,
                            end = sealed.end,
                            "sealed follower returned an incomplete tail"
                        );
                    } else {
                        inconclusive += 1;
                        warn!(
                            dead,
                            member,
                            base = sealed.base,
                            end = sealed.end,
                            tail_epoch = range.fragment_epoch,
                            tail_base = range.base,
                            tail_end = range.end,
                            tail_complete = range.complete,
                            "sealed follower returned inconsistent tail metadata"
                        );
                    }
                }
                let epoch = held_fragment_epoch;
                sources.push(TailSource::new(member, reader, rows, epoch, witness));
            }
            self.keep_follower_asks(asks).await;
            // The tails come to this node before anything else is folded. What
            // lies on the own disk is here already, so it is taken first. One
            // complete witness is enough, and a second one is only read when the
            // first stops. A follower that is no witness can hold a row that is
            // missing.
            sources.sort_by_key(|source| (*source.member != self.node, !source.witness));
            let mut unread = None;
            let mut witnessed = false;
            for source in &mut sources {
                if source.witness && witnessed {
                    continue;
                }
                let copied = if source.member == self.node {
                    Ok(())
                } else {
                    let spare = recovery_fold::SPOOL_BYTES;
                    source.copy(self, &mut beat, spare).await?
                };
                let Err(error) = copied else {
                    if source.witness {
                        witnessed = true;
                        unread = None;
                    }
                    continue;
                };
                warn!(
                    member = source.member,
                    dead,
                    epoch = record.epoch,
                    %error,
                    "recovery could not read a tail to its end"
                );
                if source.held_fragment_epoch == record.epoch {
                    inconclusive += 1;
                    complete_witnesses -= usize::from(source.witness);
                    if !witnessed {
                        unread = Some(error);
                    }
                }
                source.witness = false;
            }
            let copied_bytes: u64 = sources.iter().map(TailSource::copied_bytes).sum();
            // What fails from here on is no reason to need the follower again.
            let away = sources.iter_mut().filter(|source| {
                source.held_fragment_epoch == record.epoch && source.member != self.node
            });
            if let Some(copy) = away.filter_map(TailSource::share).next() {
                let mut copies = self.tail_copies.lock().unwrap();
                copies.insert(dead.to_string(), copy);
            }
            // Without a complete follower this disk decides, when the session ran
            // on it. Then nobody has to come back.
            let mut own_disk = None;
            if may_have_fleet_acks && !record.ensemble.is_empty() && complete_witnesses == 0 {
                own_disk = self.own_disk(dead, &mut beat).await?;
                if own_disk.as_ref().is_some_and(|disk| disk.complete) {
                    complete_witnesses += 1;
                    unread = None;
                }
            }
            let members_ms = mono_ms().saturating_sub(pass_started);
            let mut lost = None;
            // `may_have_fleet_acks` was CASed before the epoch's first fleet
            // credit, so this marker without a complete witness means that
            // acked frames can be missing. If any member's state remains
            // inconclusive, keep failing loudly because its data can still
            // become readable. If every member is conclusive, declare the
            // bounded loss AS A RECORD: a permanent object beside the log
            // record stating what was unrecoverable, then proceed to the
            // drain and the seal. "Loss is a record, never a prompt." The
            // verdict rests on the members alone, so it is reached before
            // the bundle drain: a pass that must refuse to seal refuses
            // before it reads the session, not after.
            match log_tier::fold_verdict(
                may_have_fleet_acks && !record.ensemble.is_empty(),
                complete_witnesses > 0,
                inconclusive > 0,
                false,
            ) {
                log_tier::FoldVerdict::Fold => {}
                // The rows that a follower returned before it stopped are here,
                // and may be nowhere else soon. They are folded, and then the
                // pass fails: a chain that goes on is right under any verdict.
                log_tier::FoldVerdict::Refuse if unread.is_some() => {}
                log_tier::FoldVerdict::Refuse => {
                    // The count of a silence takes about as long as a claim
                    // lives without a heartbeat, and the next pass goes on with
                    // it. Another node that took the claim over would count
                    // from the start. Only a count ends by itself: a node that
                    // waits for anything else lets the claim go stale, because
                    // another one may reach what it cannot.
                    if counting {
                        let mut left = ClaimBeat::left_at(record.claimed_ms);
                        self.beat_claim(dead, &mut left).await?;
                    }
                    anyhow::bail!(
                        "node-log recovery for {dead}: no complete true witness among {:?} and \
                         {inconclusive} member(s) undecided; refusing to seal while \
                         member state remains unverified",
                        record.ensemble
                    )
                }
                log_tier::FoldVerdict::DeclareLoss => {
                    let disk = own_disk.as_deref();
                    self.declare_epoch_loss(dead, &record, LossCause::Recovery, disk)
                        .await?;
                    lost = Some(Event::log_epoch(dead, record.epoch, &self.node));
                }
            }
            // The dead leader's un-drained bundles are bucket-durable
            // coverage that recovery folds into the per-cell prefixes —
            // one GET per bundle, sliced locally, the same idempotent
            // per-cell PUTs as the follower gather. This runs regardless
            // of the witness outcome: even a declared loss drains what
            // the bucket already holds. EVERY retained bundle, not only
            // the record epoch's: a live reconfiguration steps the epoch
            // behind a barrier that counts bundle coverage as tiered, so
            // rows can be durable only in a prior epoch's bundle — an
            // epoch filter here sealed them out of the per-cell layout
            // forever (the RecoveryEpochFilter tooth). What bounds this
            // gather to the true un-drained window is bundle GC deleting
            // covered bundles, not a filter that can orphan acked rows;
            // the covered-txid check in the upload still bounds the
            // uploads. Concurrent GETs: the profiling round measured the
            // serial gather at 89-112 s over ~1,300 bundles — the whole
            // outage.
            //
            // The bundles fold in WINDOWS of `recovery_window_bytes`,
            // each read, uploaded per cell, and released before the next is
            // read, so the process holds one window of the session and not
            // the session (#957: the whole-session gather cost 0.95 GB of
            // process memory per GB of session and OOM-killed a 16 GB node
            // past a 40-minute session). Windows make the fold ORDER-
            // DEPENDENT where the whole-session gather was not: a window
            // raises the per-cell watermark to the last txid it uploads,
            // and every later window skips rows at or below it, which is
            // correct only if every later window's rows for a cell epoch
            // lie at or above that txid. Flush order guarantees this: the
            // shipper reads each cell from its durable txid upward, so
            // consecutive bundles carry adjacent ranges (a credited flush)
            // or a repeat that extends the earlier one (an uncredited
            // flush re-read from the same durable txid), and never a lower
            // range. Flush order is numeric (epoch, seq) order — a key sort
            // puts `e10-` before `e9-` — and the follower tails, the newest
            // acked rows of the current epoch, fold with the LAST window and
            // in windows after it; folded first, their txids would have raised
            // the watermark over every bundled row behind them and orphaned
            // the session.
            let bundle_metas = self
                .bucket
                .list(&format!("log/{dead}/bundle/"))
                .await
                .with_context(|| format!("list retained recovery bundles for {dead}"))?;
            let bundles_read = bundle_metas.len();
            #[cfg(all(test, celld_internal_tests))]
            let window_bytes = self.recovery_gather_window_bytes.load(Ordering::SeqCst);
            #[cfg(not(all(test, celld_internal_tests)))]
            let window_bytes = recovery_window_bytes();
            // One of these was flushed whole by a leader of before the bounded
            // flush. It is read in ranges. A bundle of today is read at once, also
            // when it is a little larger than the window of a small node.
            #[cfg_attr(test, allow(clippy::unnecessary_min_or_max))] // It is 0 there.
            let at_once = window_bytes.max(ORDINARY_BUNDLE_BYTES);
            let large: BTreeSet<String> = bundle_metas
                .iter()
                .filter(|meta| meta.size > at_once)
                .map(|meta| meta.location.as_ref().to_string())
                .collect();
            let windows = gather_windows(
                bundle_metas
                    .into_iter()
                    .map(|meta| (meta.location.as_ref().to_string(), meta.size))
                    .collect(),
                window_bytes,
            );
            let window_count = windows.len();
            let mut fold =
                RecoveryFold::new(self, Some((dead, beat)), Sizes::of_window(window_bytes));
            let mut bundles_ms = 0_u64;
            for (index, window) in windows.into_iter().enumerate() {
                if index > 0 {
                    fold.next_window().await?;
                }
                let fetch_started = mono_ms();
                let (large, window): (Vec<_>, Vec<_>) =
                    window.into_iter().partition(|key| large.contains(key));
                for key in large {
                    let mut footer = bundle_reader::FooterReader::open(&self.bucket, &key)
                        .await
                        .with_context(|| format!("read retained recovery bundle {key}"))?
                        .ok_or_else(|| anyhow!("listed recovery bundle {key} disappeared"))?
                        .map_err(|error| {
                            anyhow!("decode retained recovery bundle {key}: {error}")
                        })?;
                    let piece = bundle_reader::FOOTER_PIECE_BYTES;
                    while let Some(rows) = footer.next(&self.bucket, piece).await? {
                        let lost = fold
                            .take_bundle(&key, rows, footer.data_len)
                            .await?
                            .ok_or_else(|| anyhow!("listed recovery bundle {key} disappeared"))?;
                        anyhow::ensure!(
                            lost.is_empty(),
                            "read a row from recovery bundle {key}: it overruns the data section"
                        );
                    }
                }
                let fetches = window.into_iter().map(|key| {
                    let bucket = self.bucket.clone();
                    async move {
                        let fetched = bucket
                            .get(&key)
                            .await
                            .with_context(|| format!("read retained recovery bundle {key}"))?;
                        let (bytes, _) = fetched
                            .ok_or_else(|| anyhow!("listed recovery bundle {key} disappeared"))?;
                        anyhow::Ok((key, bytes))
                    }
                });
                let mut fetches = futures_util::stream::iter(fetches)
                    .buffer_unordered(RECOVERY_UPLOAD_CONCURRENCY);
                while let Some(fetched) = futures_util::StreamExt::next(&mut fetches).await {
                    fold.beat().await?;
                    let (key, bytes) = fetched?;
                    let rows = celld_ltx::bundle::decode_rows(&bytes)
                        .with_context(|| format!("decode retained recovery bundle {key}"))?;
                    for row in rows {
                        let payload = celld_ltx::bundle::slice(&bytes, &row)
                            .with_context(|| format!("read a row from recovery bundle {key}"))?
                            .to_vec();
                        fold.add(row.cell, row.cell_epoch, row.txid, payload);
                    }
                }
                bundles_ms += mono_ms().saturating_sub(fetch_started);
            }
            // The last bundles and the first rows of the tails share a window,
            // so a small session still folds at once. One complete witness holds
            // every acknowledged row, and a second one stands in when the first
            // stops answering. Without a witness every follower gives what it
            // has left.
            let tails_started = mono_ms();
            let has_witness = complete_witnesses > 0;
            let mut tail_parts = 0_u64;
            let mut witnessed = false;
            if let Some(disk) = &own_disk {
                fold.take_own_disk(disk).await?;
                witnessed = disk.complete;
            }
            let mut skipped = Vec::new();
            for mut source in sources {
                if witnessed || has_witness && !source.witness {
                    skipped.push(source);
                    continue;
                }
                let read = fold.take_tail(&mut source).await?;
                tail_parts += source.reader.parts;
                let Err(error) = read else {
                    if has_witness {
                        unread = None;
                        witnessed = true;
                    }
                    continue;
                };
                warn!(
                    member = source.member,
                    dead,
                    epoch = record.epoch,
                    %error,
                    "recovery could not read a tail to its end"
                );
                if source.held_fragment_epoch == record.epoch {
                    inconclusive += 1;
                    complete_witnesses -= usize::from(source.witness);
                    unread = Some(error);
                }
            }
            // What was uploaded stays, and the next pass skips it. That includes
            // the rows that are still in memory and on the disk.
            if let Some(error) = unread {
                if may_have_fleet_acks {
                    fold.finish().await?;
                    return Err(error.context(format!(
                        "node-log recovery for {dead}: a follower stopped in the middle of its \
                         tail, so its state is undecided; refusing to seal"
                    )));
                }
            }
            let mut stranded = fold.finish().await?;
            // A follower that is no witness, of an earlier log epoch for example,
            // can still hold the row that is missing. After the seal its copy is
            // garbage. It answered in this pass, so a failure now is a reason to
            // come back and not to go on without it.
            if !stranded.is_empty() && !skipped.is_empty() {
                fold.wait_for_a_later_row(stranded);
                for mut source in skipped {
                    let read = fold.take_tail(&mut source).await?;
                    let read = read.and_then(|()| source.is_whole());
                    read.with_context(|| {
                        format!(
                            "node-log recovery for {dead}: {} could hold a missing row",
                            source.member
                        )
                    })?;
                    tail_parts += source.reader.parts;
                }
                stranded = fold.finish().await?;
            }
            for stranded in stranded {
                // Every bundle was read. A witness holds every row that
                // the bucket does not; without one, each follower must
                // have a final fate, or its rows could fill the hole.
                anyhow::ensure!(
                    complete_witnesses > 0 || inconclusive == 0,
                    "node-log recovery for {dead}: {} e{} has no row after t{}, and \
                     {inconclusive} member(s) undecided can still hold it",
                    stranded.cell,
                    stranded.epoch,
                    stranded.after,
                );
                self.set_aside(dead, &stranded).await?;
                fold.beat().await?;
            }
            let tails_ms = mono_ms().saturating_sub(tails_started);
            // The rows that are left are in the bucket now, and no cell can open
            // before the seal.
            if let Some(lost) = lost {
                let named = lost.name_all(&self.ownership);
                self.under_claim(dead, &mut ClaimBeat::new(), named).await?;
            }
            if self.seal_claimed(dead, record.tiered).await? {
                info!(
                    dead,
                    entries = fold.count,
                    pass = _attempt,
                    members_ms,
                    bundles_read,
                    windows = window_count,
                    tail_parts,
                    copied_bytes,
                    own_disk_rows = own_disk.map_or(0, |disk| disk.rows()),
                    gathered_bytes = fold.gathered_bytes,
                    spooled_bytes = fold.spooled_bytes,
                    bundles_ms,
                    tails_ms,
                    upload_ms = fold.upload_ms,
                    total_ms = mono_ms().saturating_sub(pass_started),
                    "node log recovered and sealed"
                );
                return Ok(());
            }
        }
        Err(anyhow!("node-log recovery for {dead} lost every CAS race"))
    }

    /// The takeover interlock: may this cell's takeover treat the bucket as
    /// complete? Runs before the restore reads or seals anything. `prior`
    /// arrives through the decision core's Claim, so an acquire confirmed by
    /// reconciliation names the displaced owner exactly like one confirmed
    /// by the CAS response — the v0 ambiguous-CAS window is closed. `None`
    /// means the consumed record was released or absent, which the release
    /// path already proved durable. A lease without a log record is a proof
    /// (the node never acked past the bucket); an absent lease is one only
    /// when the node left no session objects, and is otherwise declared as a
    /// loss (`declare_absent_lease`); a sealed record means recovery
    /// already ran; anything else runs it now.
    pub async fn ensure_recovered(&self, prior: Option<&str>) -> anyhow::Result<()> {
        self.ensure_predecessors_recovered().await?;
        let Some(prior) = prior else {
            return Ok(());
        };
        if prior == self.node {
            return Ok(());
        }
        // ONE rule for every cold path, at the cost of ONE read the core
        // usually already performed: before restoring a cell last owned
        // by node X, X's folded log state must be sealed or absent. The
        // lease record holds at most one session's state — recovery-
        // before-install is what keeps a predecessor's Open state from
        // being replaced unrecovered — so a single GET decides.
        let folded = read_record(&self.bucket, prior).await;
        if folded.is_err() {
            self.break_follower_asks(prior);
        }
        let folded = folded?;
        if folded.is_none() {
            declare_absent_lease(&self.ownership, prior, &self.node).await?;
        }
        let session = folded
            .as_ref()
            .map(|folded| format!("{prior}/{}", folded.wire.generation));
        match log_tier::takeover_gate(folded.as_ref().map(|folded| &folded.record)) {
            log_tier::TakeoverGate::BucketComplete => {}
            log_tier::TakeoverGate::RecoverFirst => {
                self.recover_as(
                    &session.expect("a record implies a session"),
                    RecoverMode::Boot,
                )
                .await?
            }
        }
        Ok(())
    }

    fn shipper_batch_in_flight(shipper: &FleetShipper) -> bool {
        shipper.outstanding.load(Ordering::SeqCst) > 0
    }

    /// The graceful-shutdown drain point: stop fleet acks, wait for the
    /// ticking bundle loop to tier what was shipped, then seal our own
    /// record. The next incarnation finds Sealed and opens a fresh epoch
    /// with no gather at all — without this, a routine restart hands
    /// recovery a whole epoch of already-drained bundles to re-fold.
    /// Best-effort: any failure leaves the record Open, and recovery
    /// does what it always does.
    pub async fn close_gracefully(&self) {
        let shipper = {
            let mut transition = self.live_log.lock().await;
            if !transition.begin_quiescing() {
                return;
            }
            // Quiesce the sink before degrading the shipper. The lifecycle
            // guard makes both decisions visible before any maintenance or
            // first-ack transition can enter its publication section.
            self.closing.store(true, Ordering::SeqCst);
            self.inner.lock().unwrap().clone()
        };
        let Some(shipper) = shipper else { return };
        shipper.degrade("graceful shutdown");
        for _ in 0..50 {
            if self.ltx.all_shipped_tiered() {
                break;
            }
            crate::asyncrt::sleep(std::time::Duration::from_millis(200)).await;
        }
        for _ in 0..30 {
            if !self.flush_begun.load(Ordering::SeqCst) {
                break;
            }
            crate::asyncrt::sleep(std::time::Duration::from_millis(100)).await;
        }
        // Its bundle can land after the scan below and still be credited, because
        // the bucket says Open until the lease write with the seal is there. No
        // flush begins any more, so one look is enough.
        if self.flush_begun.load(Ordering::SeqCst) {
            eprintln!("node-log close: a bundle flush is still out; record left open");
            return;
        }
        #[cfg(all(test, celld_internal_tests))]
        {
            // Capture the real folded record before the test pause. The
            // final transition deliberately re-reads it under a fresh guard.
            let transition = self.live_log.lock().await;
            let _captured = transition.current();
            drop(transition);
            self.pause_close_transition_for_world().await;
        }
        let transition = self.live_log.lock().await;
        debug_assert!(!transition.is_running());
        // eprintln, not tracing: this runs on the way out of the process,
        // and buffered stdout may never flush before exit.
        let Some(current) = transition.current() else {
            eprintln!("node-log close: no folded log; nothing to seal");
            return;
        };
        let Ok(record) = log_from_wire(&current) else {
            eprintln!("node-log close: folded log unreadable; left as is");
            return;
        };
        let may_have_fleet_acks = current.may_have_fleet_acks;
        // "Tiered" includes bundle coverage, but a sealed
        // record tells every future recovery there is nothing to gather —
        // so the seal requires every acked row as a per-cell object. The
        // barrier is the RETAINED BUNDLE SCAN, not a cell counter: the
        // gate's synced_seq is advanced by bundle credits (it must be —
        // it is the ack counter), so the old all_synced_per_cell check
        // never actually demanded the per-cell layout, and the class-A
        // hour sealed 1,300 acked rows into orphanhood behind epoch 156.
        // An Open record is always safe: the next incarnation's recovery
        // drains the bundles.
        let per_cell_complete = self.ltx.all_tails_tiered()
            && matches!(self.has_uncovered_bundle_rows().await, Ok(false));
        if !log_tier::graceful_seal_allowed(
            &record,
            shipper.epoch,
            Self::shipper_batch_in_flight(&shipper),
            per_cell_complete,
        ) {
            eprintln!(
                "node-log close: not sealable (record epoch {} state {:?}, shipper epoch {}); record left open",
                record.epoch, record.state, shipper.epoch
            );
            return;
        }
        let sealed = log_tier::LogRecord {
            state: LogState::Sealed,
            ..record
        };
        match transition
            .write(Some(log_to_wire(&sealed, may_have_fleet_acks)))
            .await
        {
            Ok(()) => eprintln!("node-log close: sealed epoch {}", sealed.epoch),
            Err(error) => eprintln!("node-log close: seal not durable: {error:#}"),
        }
    }

    /// Startup: recover every predecessor session's open log — their
    /// acked tails may sit on our old followers or our own staged files,
    /// and nothing may ack against a fresh ensemble until those tails are
    /// in the bucket. Our own session's record cannot exist yet, so this
    /// is ordinary dead-session recovery under other keys.
    pub async fn recover_self(&self) -> anyhow::Result<()> {
        self.ensure_predecessors_recovered().await
    }

    /// Keep the silence of the followers of a predecessor in `data_dir`, so a
    /// boot that a supervisor or a probe kills goes on with it at the next
    /// start. Otherwise a node whose follower is gone for good would never run.
    pub fn with_follower_asks_in(mut self, data_dir: &std::path::Path) -> Self {
        self.follower_asks_file = Some(data_dir.join(FOLLOWER_ASKS_FILE));
        self
    }

    /// Hear of the followers that leave, which tell the store of this node.
    pub fn with_followers_of(mut self, store: &FollowerStore) -> Self {
        self.leaving = store.leaving.clone();
        let _ = store.shipper.set(self.inner.clone());
        self
    }

    /// Tell the other nodes during the boot that this one listens at `address`.
    pub fn with_boot_address(self, address: &str) -> Self {
        *self.boot_address.lock().unwrap() = Some(address.to_string());
        self
    }

    /// Where this process answers for its own disk. The lease record names the
    /// address of the last process until this one renews it, and a process that
    /// finds nobody there would give up the rows on its own disk.
    pub fn with_own_address(mut self, address: &str) -> Self {
        self.own_address = Some(address.to_string());
        self
    }

    /// Where to ask `member`, whose lease record is `lease`.
    fn address_of(
        &self,
        member: &str,
        lease: anyhow::Result<Option<celld_logic::NodeLeaseRecord>>,
    ) -> Option<String> {
        match lease {
            _ if member == self.node && self.own_address.is_some() => self.own_address.clone(),
            Ok(Some(lease)) => Some(lease.addr),
            _ => None,
        }
    }

    /// All silence of followers that this process has counted.
    pub fn silence_counted_ms(&self) -> u64 {
        self.silence_counted_ms.load(Ordering::SeqCst)
    }

    fn silence_of(&self, asks: &FollowerAsks, member: &str) -> u64 {
        #[cfg(test)]
        let assumed = self.assumed_silence_ms;
        #[cfg(not(test))]
        let assumed = 0;
        asks.silent_for(member).saturating_add(assumed)
    }

    /// End every interval between two asks for the sessions of `node`: the
    /// store failed, or a pass begins. Returns when each member was asked last.
    fn break_follower_asks(&self, node: &str) -> BTreeMap<String, u64> {
        let mut asks = self.follower_asks.lock().unwrap();
        asks.values_mut()
            .filter(|asks| asks.node() == node)
            .flat_map(|asks| std::mem::take(&mut asks.last))
            .collect()
    }

    fn follower_asks_of(&self, dead: &str) -> FollowerAsks {
        let asks = self.follower_asks.lock().unwrap().get(dead).cloned();
        asks.unwrap_or_else(|| FollowerAsks::new(dead))
    }

    async fn keep_follower_asks(&self, mut asks: FollowerAsks) {
        asks.pending = !asks.last.is_empty();
        let own = asks.node() == self.node;
        self.follower_asks
            .lock()
            .unwrap()
            .insert(asks.session.clone(), asks.clone());
        if own {
            self.save_follower_asks(asks).await;
        }
    }

    /// The sessions of other nodes that wait for a silent follower.
    fn sessions_to_ask_again(&self) -> Vec<String> {
        let asks = self.follower_asks.lock().unwrap();
        asks.values()
            .filter(|asks| asks.pending && asks.node() != self.node)
            .map(|asks| asks.session.clone())
            .collect()
    }

    /// Ask the silent followers of dead sessions again. The sweep comes every
    /// 30 seconds, and an interval that long hardly counts.
    async fn ask_silent_followers(&self) {
        for session in self.sessions_to_ask_again() {
            if let Err(error) = self.recover(&session).await {
                tracing::debug!(session, %error, "a dead session still waits for a follower");
            }
        }
    }

    /// A file that is absent, damaged or about another session counts as no
    /// silence, which only makes the wait longer.
    #[allow(clippy::disallowed_methods)] // The data directory of a real node.
    async fn load_follower_asks(&self, session: &str) {
        let Some(path) = self.follower_asks_file.clone() else {
            return;
        };
        if self.follower_asks.lock().unwrap().contains_key(session) {
            return;
        }
        let bytes = crate::asyncrt::blocking(move || std::fs::read(path)).await;
        let asks = bytes
            .ok()
            .and_then(|bytes| serde_json::from_slice::<FollowerAsks>(&bytes.ok()?).ok())
            .filter(|asks| asks.session == session);
        if let Some(asks) = asks {
            self.follower_asks
                .lock()
                .unwrap()
                .insert(session.to_string(), asks);
        }
    }

    #[allow(clippy::disallowed_methods)] // The data directory of a real node.
    async fn save_follower_asks(&self, asks: FollowerAsks) {
        let Some(path) = self.follower_asks_file.clone() else {
            return;
        };
        let written = crate::asyncrt::blocking(move || {
            let tmp = path.with_extension("tmp");
            std::fs::write(&tmp, serde_json::to_vec(&asks)?)?;
            std::fs::rename(&tmp, &path)
        })
        .await;
        if let Ok(Err(error)) = written {
            warn!(%error, "cannot write down the silence of a follower; a restart starts it again");
        }
    }

    /// Is the fleet tier serving acknowledgements?
    ///
    /// One follower is the floor, not two. Recruitment still takes two, so a
    /// healthy fleet holds three copies; the floor is what the ensemble may
    /// shrink to and keep acknowledging, which is the shape an in-sync replica
    /// set has: Kafka recruits a replication factor and serves while at least
    /// `min.insync.replicas` are in sync, canonically three and two.
    ///
    /// Two copies is where surviving the loss of the leader begins, and the
    /// bucket upload races every fleet acknowledgement regardless. Requiring
    /// two followers put the fast tier one node past the guarantee that
    /// matters, and made a single eviction on a three-node fleet drop every
    /// acknowledgement to the bucket, because the ensemble fell under the
    /// floor with nothing left to recruit.
    /// Say that the fleet posture is requested and not achieved, at most
    /// once every five minutes.
    ///
    /// Silence is the failure that costs the most here. `log ensemble
    /// degraded` fires only when an ensemble that existed was lost, so a node
    /// that never formed one said nothing, and a single-node fleet ran the
    /// default fleet posture on bucket acknowledgements forever with no line
    /// explaining the latency or naming the fix.
    ///
    /// The two cases differ. No live peer is an ordinary single-node fleet and
    /// the message is an invitation: a second node acknowledges from a
    /// follower's disk instead of a storage round trip. Live peers that are
    /// all ineligible is a fault the operator can act on.
    fn report_fleet_shortfall(&self, live_peers: usize, now_ms: u64) {
        const REPORT_INTERVAL_MS: u64 = 300_000;
        let last = match self.shortfall_logged_ms.load(Ordering::SeqCst) {
            0 => None,
            stamp => Some(stamp),
        };
        let Some(shortfall) =
            log_tier::fleet_shortfall(live_peers, now_ms, last, REPORT_INTERVAL_MS)
        else {
            return;
        };
        self.shortfall_logged_ms.store(now_ms, Ordering::SeqCst);
        match shortfall {
            log_tier::Shortfall::NoPeer => info!(
                live_peers,
                "fleet durability requested and no peer is available; writes \
                 wait for the bucket. A second node acknowledges a write when \
                 its follower holds it on disk, which is much faster"
            ),
            log_tier::Shortfall::NoEligiblePeer => warn!(
                live_peers,
                "fleet durability requested and no peer is eligible; writes \
                 wait for the bucket. Every live peer is quarantined for \
                 incapability or has not been recruited yet"
            ),
        }
    }

    /// Followers in the installed ensemble, whether or not it is active.
    fn ensemble_width(&self) -> usize {
        self.inner
            .lock()
            .unwrap()
            .as_ref()
            .map_or(0, |shipper| shipper.members.len())
    }

    pub fn healthy(&self) -> bool {
        self.inner
            .lock()
            .unwrap()
            .as_ref()
            .is_some_and(|shipper| shipper.is_active() && !shipper.members.is_empty())
    }

    fn shutdown_local_fallback(&self) {
        self.task_stop.request_stop();
        self.closing.store(true, Ordering::SeqCst);
        if let Some(shipper) = self.inner.lock().unwrap().take() {
            shipper.degrade("local durability shutdown");
        }
    }

    /// Let a degraded ensemble ship again at its own epoch when the bucket
    /// does not take the rows that a new epoch has to wait for.
    ///
    /// While the store refuses rows, the followers are the only proof there
    /// is. An ensemble that one slow follower degraded, for four seconds, then
    /// failed every write until the store was back. The old epoch needs no
    /// barrier: nothing of its fragments is abandoned. The followers must be at
    /// the same addresses, and the record must still name this epoch, because a
    /// failed write of a newer one can be under way.
    async fn resume_blocked_epoch(
        &self,
        current: &FleetShipper,
        live: &BTreeSet<(String, String)>,
        transition: &LiveLogTransition<'_>,
    ) {
        let now = mono_ms();
        let since = *self.epoch_blocked_since.lock().unwrap().get_or_insert(now);
        if now.saturating_sub(since) < RESUME_AFTER_MS
            || current.outstanding.load(Ordering::SeqCst) > 0
            || current.retired.load(Ordering::SeqCst)
        {
            return;
        }
        current.retire_if_too_large();
        if current.retired.load(Ordering::SeqCst) {
            return;
        }
        let recorded = transition
            .current()
            .and_then(|wire| log_from_wire(&wire).ok())
            .is_some_and(|record| {
                record.state == LogState::Open
                    && record.epoch == current.epoch
                    && record.ensemble == current.record.ensemble
            });
        let same = current.members.iter().all(|member| {
            live.contains(&(member.node.clone(), member.addr.clone()))
                && !self.health.lock().unwrap().quarantined(&member.node, now)
        });
        if !recorded || !same {
            return;
        }
        *self.epoch_blocked_since.lock().unwrap() = None;
        self.health.lock().unwrap().reset();
        if !current.resume().await {
            warn!(
                epoch = current.epoch,
                "a follower does not take the rows of the log epoch; trying again"
            );
            return;
        }
        self.resumed_ms.store(mono_ms().max(1), Ordering::SeqCst);
        warn!(
            event = "log_ensemble_resumed",
            epoch = current.epoch,
            members = ?current.record.ensemble,
            "the bucket does not take rows; fleet acks go on at the same log epoch"
        );
    }

    fn a_member_is_silent(&self) -> bool {
        let inner = self.inner.lock().unwrap().clone();
        let silent = self.silent.lock().unwrap();
        inner.is_some_and(|shipper| {
            (shipper.members.iter()).any(|member| silent.contains(&member.node))
        })
    }

    /// Whether a follower of the current epoch leaves, so that the log has to go on
    /// without it. Each try stops the fleet acks, so there is none while the bucket
    /// still lacks the rows that ended the last one.
    fn a_member_leaves(&self) -> bool {
        if self.waits_for_a_bundle() && !self.ltx.all_fragment_rows_tiered() {
            return false;
        }
        let inner = self.inner.lock().unwrap().clone();
        inner.is_some_and(|shipper| {
            (shipper.members.iter()).any(|member| self.leaving.has(&member.node))
        })
    }

    /// Whether a blocked epoch went on, and no bundle has landed since.
    fn waits_for_a_bundle(&self) -> bool {
        let resumed = self.resumed_ms.load(Ordering::SeqCst);
        resumed != 0 && self.bundled_ms.load(Ordering::SeqCst) <= resumed
    }

    /// Take back that the epoch may have fleet acks. The caller is behind the
    /// reconfiguration barrier: no round is out, and the bucket has every row that
    /// a follower acknowledged. Without a new ensemble the record would name the
    /// lost followers until this session ends, and its recovery would wait for
    /// them and then declare a loss of nothing.
    ///
    /// The epoch must not ship again, because nobody would set the mark a second
    /// time. A follower that comes back gets a new epoch.
    async fn nothing_left_to_lose(&self, transition: &LiveLogTransition<'_>) -> anyhow::Result<()> {
        let Some(shipper) = self.inner.lock().unwrap().clone() else {
            return Ok(());
        };
        let current = transition.current();
        let Some(mut log) = current.filter(|log| log.epoch == shipper.epoch && log.state == "open")
        else {
            return Ok(());
        };
        shipper.retired.store(true, Ordering::SeqCst);
        if !log.may_have_fleet_acks {
            return Ok(());
        }
        log.may_have_fleet_acks = false;
        transition.write(Some(log)).await?;
        info!(
            epoch = shipper.epoch,
            "no follower is left, and the bucket has all that they acknowledged"
        );
        Ok(())
    }

    /// This node leaves, and nothing of it runs any more. Bring the log to where
    /// nobody has to rescue anything of it: the bucket has every row, no follower
    /// acknowledges another one, and the record says so, in this order. `false` if
    /// the bucket does not have them yet: ask again. Until [`Self::follow_again`]
    /// no epoch opens.
    ///
    /// The log stays open. A stop seals it, and a node that is killed leaves a
    /// record in which a recovery finds nothing to do.
    pub async fn needs_no_follower(&self) -> anyhow::Result<bool> {
        self.left.store(true, Ordering::SeqCst);
        let transition = self.live_log.lock().await;
        let Some(current) = self.inner.lock().unwrap().clone() else {
            return Ok(true);
        };
        if !transition.is_running() {
            return Ok(false);
        }
        current.degraded.store(true, Ordering::SeqCst);
        self.ltx.flush_soon.notify_one();
        if !log_tier::may_reconfigure(
            current.outstanding.load(Ordering::SeqCst) > 0,
            self.ltx.all_fragment_rows_tiered(),
        ) {
            return Ok(false);
        }
        self.nothing_left_to_lose(&transition).await?;
        if !self.ownership.own_log_applied() {
            // The record is ahead of the bucket, after a write that failed.
            transition.write(transition.current()).await?;
        }
        Ok(true)
    }

    /// The node stays. The posture watch opens the next epoch, as after any other
    /// loss of the followers.
    pub fn follow_again(&self) {
        self.left.store(false, Ordering::SeqCst);
    }

    /// The first `RECRUIT_FOLLOWERS` of the candidates that answer.
    ///
    /// A lease says that a node lived a moment ago, not that it can be reached.
    /// The host of a node that was removed answers nothing, not even a refusal,
    /// and neither does one that the network does not let through yet. As a
    /// follower such a node holds every write until its first append runs into
    /// the backstop: the bucket proves them meanwhile, one flush of a bundle at
    /// a time. Without a follower each write is proven at once by its own PUT.
    async fn reachable(&self, candidates: Vec<Member>) -> Vec<Member> {
        let current: BTreeSet<String> = {
            let inner = self.inner.lock().unwrap();
            (inner.iter().filter(|shipper| shipper.is_active()))
                .flat_map(|shipper| shipper.members.iter().map(|member| member.node.clone()))
                .collect()
        };
        let mut members = Vec::new();
        for some in candidates.chunks(RECRUIT_FOLLOWERS).take(RECRUIT_ROUNDS) {
            let answers = futures_util::future::join_all(some.iter().map(|member| async {
                // The lane of a member at work judges it.
                let answers = current.contains(&member.node)
                    || self
                        .transport
                        .answers(&member.node, &member.addr, RECRUIT_ANSWER)
                        .await;
                answers.then(|| member.clone())
            }))
            .await;
            members.extend(answers.into_iter().flatten());
            if members.len() >= RECRUIT_FOLLOWERS {
                members.truncate(RECRUIT_FOLLOWERS);
                break;
            }
        }
        members
    }

    /// One ensemble-maintenance pass: if the shipper is absent, degraded,
    /// or under-strength while better peers exist, rebuild it. The order is
    /// the model's reconfiguration discipline, enforced against live
    /// uploads: deactivate (acks fall to the bucket), drain until every
    /// shipped frame is tiered (the force-tier barrier — old fragments
    /// become garbage), CAS the record at the next epoch, then install the
    /// new shipper. A lost CAS leaves us at bucket posture; the next pass
    /// re-reads and retries.
    pub async fn maintain(&self) -> anyhow::Result<()> {
        // Avoid every remote read after local ownership has ended. Shutdown
        // can still race a pass after this check, so publication has a second
        // check under the lifecycle transition below.
        if self.task_stop.is_stopped() || self.left.load(Ordering::SeqCst) {
            return Ok(());
        }
        // A healthy ensemble below the recruitment target still reads peers.
        // Returning on `healthy` alone kept a one-follower ensemble at one
        // forever, because one follower is healthy: a third node that was not
        // live when the ensemble formed never joined, and the acknowledged
        // tail had one witness on a three-node fleet (denoland/celld#245).
        // The width check below returns before any change when no further
        // peer is eligible, so the cost is one peer listing per tick.
        // A full ensemble reads them only when a probe of a member has failed.
        if self.healthy()
            && self.ensemble_width() >= RECRUIT_FOLLOWERS
            && !self.a_member_is_silent()
            && !self.a_member_leaves()
        {
            return Ok(());
        }
        let peers = self.ownership.read_capacity_peers().await?;
        let now = crate::ownership_store::now_ms();
        // Self-suspicion parks recruitment: opening epochs into our own
        // partition churns records and proves nothing. Any successful
        // peer response lifts it, and so do the leases when every suspect
        // is gone for good.
        if self.suspect_self.load(Ordering::SeqCst) {
            let suspects: Vec<String> = (self.inner.lock().unwrap().as_ref())
                .map(|shipper| shipper.record.ensemble.iter().cloned().collect())
                .unwrap_or_default();
            let live: Vec<String> = peers
                .iter()
                .filter(|peer| peer.node != self.node && peer.expires_ms > now)
                .map(|peer| peer.node.clone())
                .collect();
            if celld_logic::log_evict::FollowerHealth::suspicion_stands(&suspects, &live) {
                return Ok(());
            }
            info!(
                ?suspects,
                "every stalled follower is gone; recruiting again"
            );
            self.suspect_self.store(false, Ordering::SeqCst);
        }
        let mono = mono_ms();
        // Kept before the filters consume the vector: a fleet with no peer at
        // all is a different message from a fleet whose peers are all
        // ineligible, and an operator needs to be told which one they have.
        let live_peers = peers
            .iter()
            .filter(|peer| peer.node != self.node && peer.expires_ms > now)
            .count();
        let live: BTreeSet<(String, String)> = peers
            .iter()
            .filter(|peer| peer.expires_ms > now)
            .map(|peer| (peer.node.clone(), peer.addr.clone()))
            .collect();
        let mut candidates: Vec<Member> = peers
            .into_iter()
            .filter(|peer| peer.node != self.node && peer.expires_ms > now)
            // A node that leaves is gone before its lease is.
            .filter(|peer| !peer.draining && !self.leaving.has(&peer.node))
            // Only a follower that cannot serve appends at all sits out a
            // term. A gray one is recruitable again at once, because the
            // latency rule can judge it again and the swap rate cap is what
            // bounds flapping.
            .filter(|peer| !self.health.lock().unwrap().quarantined(&peer.node, mono))
            .map(|peer| Member {
                node: peer.node,
                addr: peer.addr,
            })
            .collect();
        // A member at work keeps its place, whatever the order of the listing.
        let current: Vec<Member> = (self.inner.lock().unwrap().iter())
            .flat_map(|shipper| shipper.members.clone())
            .collect();
        candidates.sort_by_key(|peer| !current.contains(peer));
        // Replication factor and the in-sync floor are separate numbers:
        // recruit to the target, serve on one.
        let members = self.reachable(candidates).await;
        // Peer discovery is intentionally outside the transition guard.
        // Recheck the lifecycle after that await, then keep the snapshot,
        // publication, and successor installation in one critical section.
        let transition = self.live_log.lock().await;
        if !transition.is_running() || self.left.load(Ordering::SeqCst) {
            return Ok(());
        }
        {
            let inner = self.inner.lock().unwrap().clone();
            if let Some(current) = inner {
                // A member that answers no probe and has no lease at its address
                // is gone, and maybe its disk too. The name is not enough: a pod
                // can come back under it at another address and with an empty disk.
                // One that serves and cannot renew its lease stays.
                let gone = {
                    let silent = self.silent.lock().unwrap();
                    current.members.iter().any(|member| {
                        silent.contains(&member.node)
                            && !live.contains(&(member.node.clone(), member.addr.clone()))
                    })
                };
                let leaves = self.a_member_leaves();
                // Same strength available: nothing to improve.
                if current.is_active() && !gone && !leaves && members.len() <= current.members.len()
                {
                    return Ok(());
                }
                // Deactivate first: acks fall to the bucket and pacing
                // stops, so the drain below converges.
                let why = match (gone, leaves) {
                    (true, _) => "a member is gone",
                    (_, true) => "a member leaves",
                    _ => "more members are there",
                };
                degrade_shared(&current.degraded, current.epoch, why);
                self.ltx.flush_soon.notify_one();
                // The reconfiguration barrier is a core decision: a batch
                // between capture and credit is invisible to the coverage
                // counters, and every fleet-shipped frame must be
                // bucket-covered before the old fragments become
                // abandonable. Wait it out; the next tick retries.
                if !log_tier::may_reconfigure(
                    current.outstanding.load(Ordering::SeqCst) > 0,
                    self.ltx.all_fragment_rows_tiered(),
                ) {
                    self.resume_blocked_epoch(&current, &live, &transition)
                        .await;
                    return Ok(());
                }
                *self.epoch_blocked_since.lock().unwrap() = None;
            }
        }
        if members.is_empty() {
            self.report_fleet_shortfall(live_peers, mono);
            return self.nothing_left_to_lose(&transition).await;
        }
        if !self.ltx.all_fragment_rows_tiered() {
            return Ok(()); // re-checked: the drain may regress between locks
        }
        let ensemble: BTreeSet<String> = members.iter().map(|member| member.node.clone()).collect();
        // The in-process folded state IS the record (single lease writer):
        // no bucket read, and no CAS-lost re-read loop — the only
        // concurrent mutation is a peer's recovery of our EXPIRED lease,
        // and then our renewals stop applying and write_own_log fails.
        let prior = transition
            .current()
            .as_ref()
            .map(log_from_wire)
            .transpose()?;
        let step = log_tier::maintain_step(prior.as_ref());
        let record = match step {
            log_tier::MaintainStep::CreateFresh => log_tier::create_record(ensemble.clone(), 0)
                .ok_or_else(|| anyhow!("empty ensemble"))?,
            log_tier::MaintainStep::Wait => return Ok(()),
            // v0 tiers per cell, so the record's tiered offset stays 0
            // and the drain barrier above is what makes the old
            // fragments abandonable — the same precondition
            // plan_reconfigure encodes for the bundle tier. The reopen
            // healing pass is deleted with the per-session key: a
            // within-session reopen sits behind the drain barrier (every
            // shipped row tiered), and a new session recovers its
            // predecessors before its first open, so no reopen can strand
            // bundle rows behind a record it never owned.
            log_tier::MaintainStep::Reopen(epoch) => log_tier::LogRecord {
                epoch,
                ensemble: ensemble.clone(),
                tiered: 0,
                state: LogState::Open,
                claimant: None,
                claimed_ms: None,
            },
        };
        // A fresh epoch has no fleet acknowledgements: `may_have_fleet_acks`
        // flips through the lease chain before its first fleet credit. The
        // open itself rides an immediate renewal; a failure means our lease
        // is not applying and the posture stays bucket.
        #[cfg(all(test, celld_internal_tests))]
        self.pause_maintenance_publish_for_world().await;
        // Keep this check under the transition guard and immediately before
        // the remote write. A pass stopped before this point cannot publish.
        // A write admitted here can finish after fallback, so dead-session
        // recovery remains responsible for that remote Open record.
        if self.task_stop.is_stopped() {
            return Ok(());
        }
        transition.write(Some(log_to_wire(&record, false))).await?;
        #[cfg(all(test, celld_internal_tests))]
        self.pause_maintenance_install_for_world().await;
        info!(
            epoch = record.epoch,
            members = ?record.ensemble,
            "log ensemble open; fleet acks enabled"
        );
        self.health.lock().unwrap().reset();
        self.silent.lock().unwrap().clear();
        // An unset override selects the adaptive deadline; a set value is
        // the lab's fixed override, and 0 disables hedging entirely.
        let hedge = match crate::env_vars::optional::<u64>("CELLD_LOG_HEDGE_MS")
            .ok()
            .flatten()
        {
            Some(ms) => HedgeMode::Fixed(ms),
            None => HedgeMode::Adaptive,
        };
        // Local shutdown publishes stop before it takes `inner`. Keep the
        // stop recheck and successor installation under that same mutex: an
        // install that wins is removed by shutdown, and an install that loses
        // cannot resurrect a shipper or its member lanes afterward.
        let mut installed = self.inner.lock().unwrap();
        if self.task_stop.is_stopped() {
            return Ok(());
        }
        // The stream window (the stream-window design): a nonzero
        // CELLD_LOG_WINDOW is the appends-per-lane bound and takes over the
        // ship loop's depth; zero keeps the round pipeline unchanged.
        let window = crate::env_vars::optional::<u64>("CELLD_LOG_WINDOW")
            .ok()
            .flatten()
            .unwrap_or(0);
        let byte_cap = crate::env_vars::optional::<u64>("CELLD_LOG_WINDOW_BYTES")
            .ok()
            .flatten()
            .unwrap_or(8 * 1024 * 1024);
        let stream = (window > 0)
            .then(|| Arc::new(StreamWindow::new(window, byte_cap.max(1), members.len())));
        // The ordered stream transport (the ordered-transport design)
        // ships dark: an unset or "http" value keeps the one-shot lanes.
        let stream_transport = crate::env_vars::value("CELLD_LOG_TRANSPORT")
            .ok()
            .flatten()
            .is_some_and(|value| value == "stream");
        let pipeline = if window > 0 {
            window as usize
        } else {
            crate::env_vars::positive_or("CELLD_LOG_PIPELINE", 4_usize).unwrap_or(4)
        };
        let early_flush = EarlyFlush::from_env(&self.ltx.flush_soon);
        let mut lanes = Vec::with_capacity(members.len());
        for (index, member) in members.iter().enumerate() {
            let (send, receive) = tokio::sync::mpsc::unbounded_channel();
            self.child_tasks.spawn_owned(
                "node_log_member_lane",
                member_lane(
                    member.clone(),
                    self.transport.clone(),
                    self.policy.clone(),
                    self.health.clone(),
                    LaneTuning {
                        hedge,
                        stream: stream.clone().map(|window| (window, index)),
                        stream_transport,
                        early_flush: early_flush.clone(),
                    },
                    receive,
                    self.task_stop.clone(),
                ),
            );
            lanes.push(send);
        }
        *installed = Some(Arc::new(FleetShipper {
            // The wire leader identity IS the session string: followers key
            // fragments and seal marks by it, so a restarted process's
            // appends can never collide with its predecessor's fragments.
            node: self.session.clone(),
            transport: self.transport.clone(),
            record: record.clone(),
            live_log: self.live_log.clone(),
            activated: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            epoch: record.epoch,
            members,
            lanes,
            pipeline,
            seq: std::sync::atomic::AtomicU64::new(0),
            unconfirmed: Arc::default(),
            degraded: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            retired: std::sync::atomic::AtomicBool::new(false),
            outstanding: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            policy: self.policy.clone(),
            stream,
        }));
        // The successor record and its in-memory shipper form one state
        // transition. Keep shutdown excluded until both values are visible.
        drop(transition);
        Ok(())
    }
}

impl NodeLogManager {
    /// Bundle GC: delete a bundle object once every row it carries is
    /// covered by the per-cell layout. The watermark is what keeps
    /// recovery's whole-prefix gather bounded to the true un-drained
    /// window without an epoch filter that could orphan acked rows — a
    /// bundle is deletable exactly when nothing could ever need to gather
    /// it. Bounded per tick; rows come from the in-memory index when this
    /// incarnation wrote the bundle, one GET otherwise. An unreadable
    /// bundle is never deleted on a guess: it stays, and stays cheap.
    /// Is there a retained bundle row above its (cell, epoch) per-cell
    /// covered watermark — a row a sealed record would ORPHAN? The
    /// graceful seal refuses while any exists, and the reopen path folds
    /// them per-cell first (the healing pass). The previous barrier sealed
    /// over exactly this set: `all_synced_per_cell` counted
    /// bundle credits (the gate's counter must), so the old barrier
    /// never actually demanded the per-cell layout.
    pub async fn has_uncovered_bundle_rows(&self) -> anyhow::Result<bool> {
        for (key, rows, data_len) in self.uncovered_bundle_rows(None).await? {
            // A row that cannot be read is declared as a loss, and holds
            // nothing back.
            let (inside, lost) = split_at_end(rows, data_len);
            self.declare_overrun(&key, &lost).await?;
            let Some(row) = inside.first() else { continue };
            // Its first row is enough to tell that the bundle is still there.
            let read = bundle_reader::read_range(&self.bucket, &key, row.offset, row.len).await;
            let read = read
                .with_context(|| format!("read retained bundle {key} for the uncovered-row scan"));
            if read?.is_some() {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// The uncovered rows of each retained bundle, in flush order, without
    /// their bytes: after an outage they can be more than fits in memory. The
    /// number is where the data of the bundle ends. A scan
    /// bounded to one cell uses the complete process-session membership index,
    /// so it does not list the bundle prefix or read a bundle that cannot
    /// contain the named cell.
    async fn uncovered_bundle_rows(
        &self,
        only_cell: Option<&str>,
    ) -> anyhow::Result<Vec<(String, Vec<celld_ltx::bundle::BundleRow>, u64)>> {
        let prefix = format!("log/{}/bundle/", self.session);
        // The index first, GETs only for the misses, and those
        // concurrently: the first cut GET every retained bundle serially
        // and blew systemd's stop budget — the graceful close timed out
        // into SIGKILL and the seal never happened at all.
        type Rows = Vec<celld_ltx::bundle::BundleRow>;
        let candidates = match only_cell {
            Some(cell) => self.bundle_index.lock().unwrap().bundles_for(cell),
            None => self
                .bucket
                .list(&prefix)
                .await?
                .into_iter()
                .map(|meta| {
                    let key = meta.location.as_ref().to_string();
                    let rows = self.bundle_index.lock().unwrap().rows(&key);
                    (key, rows)
                })
                .collect(),
        };
        let fetches = candidates.into_iter().map(|(key, indexed)| {
            let bucket = self.bucket.clone();
            async move {
                // The rows travel WITH the index hit. Looking them up again
                // after the fetch let a rotation out of the bounded row index
                // drop the bundle from the scan between the two lookups, and a
                // dropped bundle reads as a bundle with no rows -- the same
                // silent gap a failed read used to leave.
                if let Some(rows) = indexed {
                    // This process wrote these rows, so they lie in the bundle.
                    let data_len = u64::MAX;
                    return anyhow::Ok(Some((key, Ok(Footer { rows, data_len }))));
                }
                match bundle_reader::read_footer(&bucket, &key).await {
                    Ok(Some(footer)) => Ok(Some((key, footer))),
                    // Absent IS an answer: bundle GC deletes a bundle only
                    // once the per-cell layout covers every row it carries,
                    // so a listed-then-absent bundle carries nothing this
                    // scan must report. A read FAILURE is not an answer.
                    // Reporting one as a bundle with no rows is what let the
                    // graceful seal call an unread bundle drained and orphan
                    // its acked rows behind a record that says the bucket is
                    // complete; the callers both fail closed on an error, so
                    // the error has to reach them.
                    Ok(None) => Ok(None),
                    Err(error) => Err(error.context(format!(
                        "read retained bundle {key} for the uncovered-row scan"
                    ))),
                }
            }
        });
        let mut fetched = Vec::new();
        let mut fetches =
            futures_util::stream::iter(fetches).buffer_unordered(COVERAGE_READ_CONCURRENCY);
        while let Some(item) = futures_util::StreamExt::next(&mut fetches).await {
            if let Some(item) = item? {
                fetched.push(item);
            }
        }
        drop(fetches);
        // The order of the flushes is the order in which each cell wrote its
        // rows, so that a fold can release one bundle before it reads the next.
        fetched.sort_by_cached_key(|(key, _)| bundle_flush_order(key));
        let mut bundles: Vec<(String, Rows, u64)> = Vec::new();
        for (key, footer) in fetched {
            match footer {
                Ok(Footer { rows, data_len }) => bundles.push((key, rows, data_len)),
                // The envelope is unreadable, so the object no longer
                // says what it held and the declaration cannot name a
                // row. Skipping it instead reported a bundle with no
                // rows, which seals over whatever it carried. Declare
                // before answering. A caller that seals or restores on
                // this answer must do it against a durable record of what
                // was lost.
                Err(reason) => self.declare_bundle_loss(&key, &[], &reason).await?,
            }
        }

        // A coverage watermark for a cell this node does not hold costs at
        // most one object-store listing of the epoch's prefix, and a
        // retired-mark read for a row it does not cover. Awaiting every
        // distinct cell here serialized hundreds of pairs on the process-exit
        // path, after the handoff itself had completed. Collect the exact
        // unique set first and overlap it under the same bound recovery uses. An unbounded fan-out would trade the
        // shutdown delay for a store burst and recreate the recovery storm
        // this barrier exists to avoid.
        // Each key's highest row is what its coverage must reach.
        let mut cells: BTreeMap<(String, u64), u64> = BTreeMap::new();
        for row in bundles.iter().flat_map(|(_, rows, _)| rows.iter()) {
            if only_cell.is_some_and(|only| only != row.cell) {
                continue;
            }
            let needed = cells.entry((row.cell.clone(), row.cell_epoch)).or_insert(0);
            *needed = (*needed).max(row.txid);
        }
        let ltx = &self.ltx;
        let lookups = cells.into_iter().map(|((cell, epoch), needed)| async move {
            let watermark = ltx.covered_txid(&cell, epoch, needed).await;
            ((cell, epoch), watermark)
        });
        let mut lookups =
            futures_util::stream::iter(lookups).buffer_unordered(COVERAGE_READ_CONCURRENCY);
        let mut covered: HashMap<(String, u64), u64> = HashMap::new();
        while let Some((cell, watermark)) = lookups.next().await {
            covered.insert(cell, watermark);
        }
        drop(lookups);

        for (_, rows, _) in &mut bundles {
            rows.retain(|row| {
                let watermark = covered.get(&(row.cell.clone(), row.cell_epoch));
                // The twin-gated decision IS the predicate: a row the
                // per-cell layout covers is deletable; anything else is
                // exactly what a seal would orphan. Routing through
                // bundle_deletable keeps this barrier inside the ratchet
                // instead of an inline comparison free to drift again.
                only_cell.is_none_or(|only| only == row.cell)
                    && !log_tier::bundle_deletable([(
                        row.txid,
                        watermark.copied().unwrap_or_default(),
                    )])
            });
        }
        bundles.retain(|(_, rows, _)| !rows.is_empty());
        Ok(bundles)
    }

    /// Declare rows that their envelope places outside the data of the object.
    /// They are here only because the per-cell layout does not cover them, so
    /// each is an acknowledged row with no remaining bucket copy, and the
    /// declaration can name it.
    async fn declare_overrun(
        &self,
        key: &str,
        lost: &[celld_ltx::bundle::BundleRow],
    ) -> anyhow::Result<()> {
        if lost.is_empty() {
            return Ok(());
        }
        let reason = "bundle: row overruns the data section";
        self.declare_bundle_loss(key, lost, reason).await
    }

    /// Record a retained bundle that this session wrote and cannot read
    /// back.
    ///
    /// The scan reads `log/<session>/bundle/` only, so the writer is this
    /// process running this binary. Bytes that do not decode are therefore
    /// corruption, not a newer envelope this reader does not know, and no
    /// retry and no other reader can do better. That leaves a permanent
    /// refusal or a record. A refusal wedges every activation waiting on
    /// the fold, so the loss becomes a record and the scan continues --
    /// the shape the amnesiac ensemble already uses, and the reason "loss
    /// is a record, never a prompt" is a rule here.
    ///
    /// `rows` names what was lost when one row failed to slice out of an
    /// envelope that decoded. It is empty when the envelope itself was
    /// unreadable, because the object then no longer says what it held.
    ///
    /// The record sits beside `log/<session>/`, never inside its `bundle/`
    /// subtree, so no bundle listing tries to decode a declaration.
    async fn declare_bundle_loss(
        &self,
        key: &str,
        rows: &[celld_ltx::bundle::BundleRow],
        reason: &str,
    ) -> anyhow::Result<()> {
        if !self
            .declared_bundle_losses
            .lock()
            .unwrap()
            .insert(key.to_string())
        {
            return Ok(());
        }
        let name = key.rsplit('/').next().unwrap_or(key);
        let record = format!("log/{}.bundle-{name}.loss.json", self.session);
        let body = serde_json::json!({
            "session": self.session,
            "bundle": key,
            "declared_at_ms": crate::ownership_store::now_ms(),
            "declared_by": self.node,
            "reason": reason,
            "rows": rows
                .iter()
                .map(|row| {
                    serde_json::json!({
                        "cell": row.cell,
                        "cell_epoch": row.cell_epoch,
                        "txid": row.txid,
                    })
                })
                .collect::<Vec<_>>(),
            "note": "a retained bundle this session wrote could not be read \
                     back; an acknowledged row it carried that the per-cell \
                     layout does not cover is unrecovered",
        });
        // Before the record, which says that this is done: the next process does not read
        // the bundles of this session again.
        let cells = rows.iter().map(|row| row.cell.as_str());
        let lost = Event::loss(Reason::BundleUnreadable, key.to_string(), &self.node);
        lost.name_some(&self.ownership, cells).await;
        if let Err(error) = self.bucket.put(&record, serde_json::to_vec(&body)?).await {
            // The scan must not answer until the record is durable, so a
            // failed declaration un-latches and the next pass retries it.
            self.declared_bundle_losses.lock().unwrap().remove(key);
            return Err(error.context(format!("declare the unreadable bundle {key}")));
        }
        warn!(
            bundle = key,
            reason,
            rows = rows.len(),
            "declared a retained bundle this session cannot read back"
        );
        Ok(())
    }

    /// Does the ownership record still name this node at `epoch`? Epoch GC
    /// reads it only after the owner's own opener is listed; see
    /// [`crate::ltx_repl::LtxRepl::gc_superseded_epochs`] for why that order
    /// is the fence.
    ///
    /// A facet has no record of its own. It runs only inside its root and at the
    /// epoch of that, so whoever opens it next has changed the record of the root.
    async fn owns_epoch(&self, cell: &str, epoch: u64) -> anyhow::Result<bool> {
        let root = cell.split_once("/facets/").map_or(cell, |(root, _)| root);
        Ok(matches!(
            self.ownership.read_owner(root).await?,
            Some(record)
                if record.node.as_deref() == Some(self.node.as_str()) && record.epoch == epoch
        ))
    }

    /// The maintenance pass of epoch GC (denoland/celld#240): for each cell this
    /// node holds, and each facet that is open, delete the epochs that no restore
    /// reads. Off unless `CELLD_LTX_RETENTION_SECS` is positive. A facet has a
    /// chain and a turn of its own, so an object without facets costs nothing more.
    /// A per-cell failure does not stop the pass.
    pub async fn gc_superseded_epochs(&self) -> anyhow::Result<()> {
        let Some(grace_ms) = self.ltx.epoch_gc_grace_ms() else {
            return Ok(());
        };
        let resident: BTreeSet<(String, u64)> = self.ltx.resident_epochs().into_iter().collect();
        let now = mono_ms();
        // The cells that have been due longest go first. A cell this pass
        // sees for the first time is due from now, so it queues behind every
        // overdue cell and ages like them. Due time 0 for an unseen cell put
        // a node that gains more than `EPOCH_GC_CELLS_PER_PASS` cells per
        // tick ahead of every overdue cell for as long as the arrivals lasted.
        // Stamping `now` without recording it would restart the
        // wait of an unexamined cell on every pass, so the stamp is kept.
        //
        // A cell keeps its place and its wait while it sleeps. Many cells sleep
        // between two passes, and each would else be new every time: the wait
        // would never apply, and of more than a pass takes the first by name
        // would always win.
        let due: Vec<((String, u64), u32)> = {
            let mut schedule = self.epoch_gc_due.lock().unwrap();
            let mut due: Vec<(u64, (String, u64), u32)> = resident
                .into_iter()
                .map(|(cell, epoch)| {
                    let due = schedule.entry(cell.clone()).or_insert(EpochGcDue {
                        at_ms: now,
                        next_epoch_at_ms: now,
                        undecided: 0,
                        epoch,
                        awake_ms: now,
                    });
                    due.awake_ms = now;
                    if due.epoch != epoch {
                        due.at_ms = due.at_ms.min(due.next_epoch_at_ms);
                    }
                    // After the long wait a new activation has its early passes again.
                    let again = due.epoch != epoch && due.undecided > EPOCH_GC_EARLY_PASSES;
                    let undecided = if again { 0 } else { due.undecided };
                    (due.at_ms, (cell, epoch), undecided)
                })
                .filter(|(at, ..)| *at <= now)
                .collect();
            // No wait is longer, so a cell that slept for all of it is due anyway.
            schedule.retain(|_, due| now - due.awake_ms < EPOCH_GC_SETTLED_RETRY_MS);
            due.sort();
            due.into_iter()
                .take(EPOCH_GC_CELLS_PER_PASS)
                .map(|(_, key, undecided)| (key, undecided))
                .collect()
        };
        // The cells whose fold was queued get a second look at the end of the pass.
        let mut due: std::collections::VecDeque<_> = due.into();
        let mut folding = Vec::new();
        let mut folds_end_ms = None;
        loop {
            let Some(((cell, epoch), before)) = due.pop_front() else {
                let end_ms = *folds_end_ms
                    .get_or_insert_with(|| mono_ms().saturating_add(EPOCH_GC_OPENERS_WITHIN_MS));
                // One that went to sleep meanwhile is not looked at.
                let resident = self.ltx.resident_epochs();
                folding.retain(|(key, _)| resident.contains(key));
                let (waiting, folded): (Vec<_>, Vec<_>) = folding
                    .into_iter()
                    .partition(|((cell, epoch), _)| self.ltx.waits_for_opener(cell, *epoch));
                due.extend(folded);
                folding = waiting;
                if due.is_empty() {
                    if folding.is_empty() || mono_ms() >= end_ms {
                        break;
                    }
                    crate::asyncrt::sleep(std::time::Duration::from_millis(50)).await;
                }
                continue;
            };
            let mut undecided = 0;
            let wait_ms = match self
                .ltx
                .gc_superseded_epochs(&cell, epoch, grace_ms, || self.owns_epoch(&cell, epoch))
                .await
            {
                Ok(Some(outcome)) => {
                    if !outcome.deleted.is_empty() {
                        info!(
                            event = "ltx_epoch_gc",
                            cell = %cell,
                            epoch,
                            retired_below = outcome.retired_below,
                            deleted = ?outcome.deleted,
                            "deleted superseded epoch prefixes"
                        );
                    }
                    // A settled cell is looked at again later, because a
                    // recovery upload issued before the retirement can still
                    // recreate a deleted prefix.
                    if outcome.settled {
                        EPOCH_GC_SETTLED_RETRY_MS
                    } else {
                        EPOCH_GC_RETRY_MS
                    }
                }
                Ok(None) => {
                    if folds_end_ms.is_none() && self.ltx.waits_for_opener(&cell, epoch) {
                        folding.push(((cell.clone(), epoch), before));
                    }
                    undecided = before + 1;
                    if undecided <= EPOCH_GC_EARLY_PASSES {
                        EPOCH_GC_EARLY_RETRY_MS
                    } else {
                        EPOCH_GC_RETRY_MS
                    }
                }
                Err(error) => {
                    warn!(
                        event = "ltx_epoch_gc",
                        cell = %cell,
                        epoch,
                        %error,
                        "epoch GC pass failed"
                    );
                    EPOCH_GC_RETRY_MS
                }
            };
            let looked_ms = mono_ms();
            let due = EpochGcDue {
                at_ms: looked_ms.saturating_add(wait_ms),
                next_epoch_at_ms: looked_ms.saturating_add(wait_ms.min(EPOCH_GC_RETRY_MS)),
                undecided,
                epoch,
                awake_ms: now,
            };
            self.epoch_gc_due.lock().unwrap().insert(cell, due);
        }
        Ok(())
    }

    pub async fn gc_bundles(&self) -> anyhow::Result<()> {
        // Bound both the listing and the work. Restarting at the prefix
        // every tick starved newer, covered bundles behind an undrained
        // prefix forever. Advance after every examination, even a failed GET,
        // and wrap only when the page reaches the end of the session.
        const TICK_BUDGET: std::time::Duration = std::time::Duration::from_secs(2);
        let mut cursor = self.bundle_gc_cursor.lock().await;
        let started = mono_ms();
        let prefix = format!("log/{}/bundle/", self.session);
        let page = self
            .bucket
            .list_page(
                &prefix,
                cursor.as_deref(),
                BUNDLE_GC_EXAMINED_PER_TICK,
                None,
            )
            .await?;
        let mut covered: HashMap<(String, u64), u64> = HashMap::new();
        let mut deletable: Vec<(String, usize)> = Vec::new();
        let mut exhausted = true;
        for (examined, meta) in page.objects.into_iter().enumerate() {
            // Always examine one object so a slow listing cannot prevent
            // progress. The budget can stop the remainder of the page.
            if examined > 0 && mono_ms().saturating_sub(started) > TICK_BUDGET.as_millis() as u64 {
                exhausted = false;
                break;
            }
            let key = meta.key;
            *cursor = Some(key.clone());
            let indexed = {
                let index = self.bundle_index.lock().unwrap();
                index.rows(&key)
            };
            let rows = match indexed {
                Some(rows) => rows,
                None => {
                    let Ok(Some((bytes, _))) = self.bucket.get(&key).await else {
                        continue;
                    };
                    match celld_ltx::bundle::decode_rows(&bytes) {
                        Ok(rows) => rows,
                        Err(_) => continue,
                    }
                }
            };
            let mut paired = Vec::with_capacity(rows.len());
            for row in &rows {
                let cache_key = (row.cell.clone(), row.cell_epoch);
                // A cached watermark answers only the rows it reaches; a
                // higher row asks again, because only that question may read
                // the retired mark.
                let watermark = match covered.get(&cache_key) {
                    Some(watermark) if *watermark >= row.txid => *watermark,
                    cached => {
                        let cached = cached.copied().unwrap_or(0);
                        let watermark = self
                            .ltx
                            .covered_txid(&row.cell, row.cell_epoch, row.txid)
                            .await
                            .max(cached);
                        covered.insert(cache_key, watermark);
                        watermark
                    }
                };
                paired.push((row.txid, watermark));
                // One uncovered row retains the whole bundle. Do not pay
                // for every other cell before reaching the same answer.
                if !log_tier::bundle_deletable([(row.txid, watermark)]) {
                    break;
                }
            }
            if !log_tier::bundle_deletable(paired) {
                continue;
            }
            deletable.push((key, rows.len()));
        }
        if exhausted && !page.truncated {
            *cursor = None;
        }
        if deletable.is_empty() {
            return Ok(());
        }
        // One DeleteObjects request instead of one DELETE per bundle: the
        // lab priced the per-key path at 9k class A operations an hour.
        let keys: Vec<String> = deletable.iter().map(|(key, _)| key.clone()).collect();
        let gone = self.bucket.delete_many(&keys).await;
        if !gone.is_empty() {
            let rows: usize = deletable
                .iter()
                .filter(|(key, _)| gone.contains(key))
                .map(|(_, rows)| rows)
                .sum();
            self.bundle_index.lock().unwrap().remove(&gone);
            info!(
                bundles = gone.len(),
                rows, "bundle GC: drained bundles deleted in one batch"
            );
        }
        Ok(())
    }

    /// Eager recovery ("Recovery is one verb"): every maintenance tick,
    /// sweep `log/` for a foreign, unsealed record whose owner's lease has
    /// expired, and recover it — traffic or none. Lazy-only recovery left
    /// an idle dead owner's un-tiered tail on two follower disks for an
    /// unbounded time; the sweep bounds that exposure at roughly one tick
    /// past lease expiry. Every survivor sweeps; racing recoverers collapse
    /// onto the CAS like every other recovery race.
    pub async fn sweep_dead_leaders(&self) -> anyhow::Result<()> {
        self.drop_old_tail_copies().await;
        let now = crate::ownership_store::now_ms();
        let records = self.bucket.list("nodes/").await?;
        let mut over = std::mem::take(&mut *self.over.lock().unwrap());
        let mut still_over = HashMap::new();
        for meta in records {
            let Some(node) = meta
                .location
                .as_ref()
                .strip_prefix("nodes/")
                .and_then(|name| name.strip_suffix(".json"))
                .filter(|name| !name.contains('/'))
                .map(str::to_string)
            else {
                continue;
            };
            if node == self.node {
                continue;
            }
            if let Some(etag) = over.remove(&node) {
                if meta.e_tag.as_ref() == Some(&etag) {
                    still_over.insert(node, etag);
                    continue;
                }
            }
            // One unreadable record must not end the sweep for every node
            // sorted after it.
            let folded = match read_record(&self.bucket, &node).await {
                Ok(Some(folded)) => folded,
                // It never opened a log: it had no follower, or its writes wait for the
                // bucket, or it died early. Its record stays.
                Ok(None) => {
                    let lease = self.ownership.read_node_lease(&node).await;
                    let died = lease.is_ok_and(|lease| {
                        lease.is_some_and(|lease| {
                            lease.log_state.is_none() && lease.expires_ms <= now
                        })
                    });
                    still_over.extend(meta.e_tag.filter(|_| died).map(|etag| (node, etag)));
                    continue;
                }
                Err(_) => continue,
            };
            let session = format!("{node}/{}", folded.wire.generation);
            let record = folded.record;
            // Under the fold, the lease we just read IS the record: a
            // session is dead the moment its published expiry passed. A
            // restarted node replaces the record (generation and all)
            // through recovery-before-install, so the sweep never
            // contends with a returning leader; an expired same-
            // generation lease is a process that self-fenced or is about
            // to, and recovery's CAS fences its remaining renewals.
            let dead = folded.wire.expires_ms <= now;
            if record.state == LogState::Sealed {
                // A dead session's sealed subtree is one GC unit: recovery
                // folded every acked row per-cell before the seal, so the
                // retained bundles are garbage, and deleting the record
                // afterwards keeps the invariant — absence means complete,
                // exactly as sealed did. Bundles go FIRST so a session
                // record never vanishes while its subtree still holds
                // objects; loss records are declarations and stay forever.
                // Racing sweepers double-delete idempotently. Without this,
                // log/ grows one record per restart for the fleet's
                // lifetime, and every sweep and takeover LIST scales with
                // restart history.
                let confirmed = self.gc_confirmed_empty.lock().unwrap().contains(&session);
                if dead && !confirmed {
                    match self.gc_sealed_session(&session).await {
                        Ok(empty) => {
                            if empty {
                                self.gc_confirmed_empty.lock().unwrap().insert(session);
                            }
                        }
                        Err(error) => warn!(session, %error, "sealed-session GC failed"),
                    }
                } else if let (true, Some(etag)) = (dead, meta.e_tag) {
                    // The ETag is older than the read. A write between the
                    // two gives the next listing another one.
                    still_over.insert(node, etag);
                }
                continue;
            }
            if !dead {
                continue;
            }
            info!(session, "eager recovery: dead session with an open log");
            if let Err(error) = self.recover(&session).await {
                warn!(session, %error, "eager node-log recovery failed");
            }
        }
        *self.over.lock().unwrap() = still_over;
        Ok(())
    }

    /// Delete a dead, sealed session's retained bundles. Under the fold
    /// the record itself lives in the lease and is retired by dead-lease
    /// GC; a sealed session leaves bundles and recovery checkpoints behind.
    /// Recovery folded every acked row per-cell before the seal, so both
    /// subtrees are garbage. Batched: a session can retain hundreds, and
    /// the lab priced one-key-at-a-time GC at 9k class A operations an
    /// hour. A key that fails stays for the next sweep tick.
    async fn gc_sealed_session(&self, session: &str) -> anyhow::Result<bool> {
        let prefix = format!("log/{session}/");
        let keys: Vec<String> = self
            .bucket
            .list(&prefix)
            .await?
            .into_iter()
            .map(|meta| meta.location.as_ref().to_string())
            .filter(|key| {
                key.strip_prefix(&prefix).is_some_and(|tail| {
                    tail.starts_with("bundle/") || tail.starts_with("recovered/")
                })
            })
            .collect();
        if keys.is_empty() {
            return Ok(true);
        }
        let count = keys.len();
        let gone = self.bucket.delete_many(&keys).await;
        if gone.len() != count {
            anyhow::bail!(
                "{} of {count} recovery objects survived the delete; retrying next tick",
                count - gone.len()
            );
        }
        info!(
            session,
            objects = count,
            "sealed session's recovery objects retired"
        );
        Ok(true)
    }
}

/// The watchdog for #490: on the 2026-08-28 fleet the maintenance loop's
/// heartbeat stopped mid-pass and never returned — no error, no
/// panic, no recovery line — and the silence cost the diagnosis.
/// Every phase must end; a phase that outlives the warning
/// budget names itself while it is still stuck, so the next
/// occurrence is a one-line diagnosis plus a stack, not an
/// archaeology session. The pass still runs to completion —
/// this observes, it does not cancel: an aborted maintenance
/// phase could orphan a half-installed ensemble.
async fn run_phase(
    phase: &'static str,
    mut work: futures_util::future::BoxFuture<'_, anyhow::Result<()>>,
) {
    let started = mono_ms();
    loop {
        match crate::asyncrt::timeout(std::time::Duration::from_secs(60), &mut work).await {
            Ok(Ok(())) => return,
            Ok(Err(error)) => {
                warn!(%error, phase, "log maintenance phase failed");
                return;
            }
            Err(_) => {
                warn!(
                    phase,
                    stuck_ms = mono_ms().saturating_sub(started),
                    "log maintenance phase has not returned; \
                     its loop is blocked behind it (#490)"
                );
            }
        }
    }
}

/// The maintenance cadence: recruit at startup, repair forever after, and
/// sweep for dead leaders' open logs. Beside it, the fast eviction watch:
/// gray-follower detection cannot wait thirty seconds when one slow fsync
/// tail is every ack's tail, so verdicts poll at a sub-second cadence and
/// an eviction repairs the ensemble immediately.
///
/// Epoch GC has a loop of its own. Without `fleet` it is the only one. A bucket node installs no registration, so it has no ensemble
/// to recruit or repair, no bundles to collect, and no posture to watch.
/// Its acks wait for per-cell uploads, so its restore chain base already
/// holds every acknowledged row when epoch GC deletes below it. A fleet
/// predecessor's follower-only rows reach the bucket before this node can
/// hold the cell: the boot runs `recover_self` before it builds the owner
/// and starts this loop, and a takeover runs `ensure_recovered` before the
/// restore. The actor reaches that interlock through the manager in every
/// posture, so neither step depends on the fleet phases here.
fn spawn_maintenance(
    manager: Arc<NodeLogManager>,
    stop: crate::ltx_repl::StopToken,
    roots: &crate::ltx_repl::TaskGroup,
    fleet: bool,
) {
    let maintenance_manager = Arc::downgrade(&manager);
    let watcher = Arc::downgrade(&manager);
    let asker = Arc::downgrade(&manager);
    let collector = Arc::downgrade(&manager);
    let maintenance_stop = stop.clone();
    let collector_stop = stop.clone();
    let asker_stop = stop.clone();
    roots.spawn_owned("epoch_gc", async move {
        loop {
            crate::asyncrt::select_biased! {
                "a stop signal that ties the pause prevents another epoch-GC pass";
                _ = collector_stop.stopped() => break,
                _ = crate::asyncrt::sleep(EPOCH_GC_PAUSE) => {},
            }
            let Some(manager) = collector.upgrade() else {
                break;
            };
            run_phase("epoch GC", manager.gc_superseded_epochs().boxed()).await;
        }
    });
    if !fleet {
        return;
    }
    roots.spawn_owned("node_log_maintenance", async move {
        let mut tick =
            crate::asyncrt::interval(std::time::Duration::from_millis(LOG_MAINTENANCE_TICK_MS));
        tick.set_missed_tick_behavior(crate::asyncrt::MissedTickBehavior::Delay);
        loop {
            crate::asyncrt::select_biased! {
                "a stop signal that ties the maintenance tick prevents another maintenance pass";
                _ = maintenance_stop.stopped() => break,
                _ = tick.tick() => {},
            }
            let Some(manager) = maintenance_manager.upgrade() else {
                break;
            };
            run_phase("maintain", manager.maintain().boxed()).await;
            run_phase("dead-leader sweep", manager.sweep_dead_leaders().boxed()).await;
            run_phase("bundle GC", manager.gc_bundles().boxed()).await;
        }
    });
    roots.spawn_owned("node_log_follower_asks", async move {
        loop {
            crate::asyncrt::select_biased! {
                "a stop signal that ties the pause prevents another recovery pass";
                _ = asker_stop.stopped() => break,
                _ = crate::asyncrt::sleep(FOLLOWER_ASK_PAUSE) => {},
            }
            let Some(manager) = asker.upgrade() else {
                break;
            };
            manager.ask_silent_followers().await;
        }
    });
    roots.spawn_owned("node_log_posture_watch", async move {
        let mut tick = crate::asyncrt::interval(std::time::Duration::from_millis(250));
        tick.set_missed_tick_behavior(crate::asyncrt::MissedTickBehavior::Delay);
        let mut repair_since: Option<u64> = None;
        let mut last_repair_try = mono_ms().saturating_sub(2_000);
        let mut repair_interval = std::time::Duration::from_secs(1);
        loop {
            crate::asyncrt::select_biased! {
                "a stop signal that ties the posture tick prevents another repair attempt";
                _ = stop.stopped() => break,
                _ = tick.tick() => {},
            }
            let Some(watcher) = watcher.upgrade() else {
                break;
            };
            watcher.probe_followers();
            watcher.evict_gray_followers();
            // Posture repair does not wait for the 30 s maintenance tick:
            // while the shipper is absent or degraded, retry about once a
            // second — the first attempt after an eviction usually loses
            // to the drain barrier, and E8's first light measured a 22 s
            // hole where nothing retried until the tick. The repair
            // latency line is the E8 recruit-repair metric.
            if watcher.healthy() && !watcher.a_member_leaves() {
                if let Some(since) = repair_since.take() {
                    info!(
                        event = "posture_repair",
                        degraded_ms = mono_ms().saturating_sub(since),
                        "fleet posture repaired"
                    );
                }
                repair_interval = std::time::Duration::from_secs(1);
                continue;
            }
            repair_since.get_or_insert_with(mono_ms);
            // The first repair after a degrade is immediate — that is the
            // 0.7s swap — but successive failed repairs back off to the
            // swap rate cap: a full peer partition once opened seventeen
            // doomed epochs in twenty seconds at the flat retry rate.
            if mono_ms().saturating_sub(last_repair_try) >= repair_interval.as_millis() as u64 {
                last_repair_try = mono_ms();
                let epoch_before = crate::ltx_repl::Shipper::epoch(&*watcher);
                if let Err(error) = watcher.maintain().await {
                    warn!(%error, "posture repair failed");
                }
                let stepped = crate::ltx_repl::Shipper::epoch(&*watcher) != epoch_before;
                repair_interval = if watcher.healthy() {
                    std::time::Duration::from_secs(1)
                } else if stepped {
                    (repair_interval * 2).min(std::time::Duration::from_secs(10))
                } else {
                    std::time::Duration::from_secs(1)
                };
            }
        }
    });
}

/// The follower-side fragment GC: a fragment whose epoch the record has
/// moved past (a reconfiguration or a reopened incarnation), or whose
/// epoch's record is Sealed (recovery certified and uploaded the tail), is
/// garbage no gather will ever consult — without this sweep a follower
/// that is never re-recruited keeps one closed epoch's fragments per
/// leader forever. The seal mark is preserved and extended: a closed
/// epoch is refused from here on, which is also what makes the deletion
/// safe against any straggling append.
fn spawn_fragment_gc(
    store: Arc<FollowerStore>,
    stop: crate::ltx_repl::StopToken,
    tasks: &crate::ltx_repl::TaskGroup,
) {
    tasks.spawn_owned("follower_fragment_gc", async move {
        let mut tick = crate::asyncrt::interval(std::time::Duration::from_secs(60));
        let mut ticks = 0_u64;
        tick.set_missed_tick_behavior(crate::asyncrt::MissedTickBehavior::Delay);
        loop {
            crate::asyncrt::select_biased! {
                "a stop signal that ties the fragment-GC tick prevents another deletion pass";
                _ = stop.stopped() => break,
                _ = tick.tick() => {},
            }
            if ticks.is_multiple_of(10) {
                store.gc_fragments().await;
            }
            ticks += 1;
            // Without such rows this asks only the disk. A stop does not wait for
            // the copy, which goes on when a process has the disk again.
            crate::asyncrt::select_biased! {
                "a stop signal that ties the end of a copy is not delayed by it";
                _ = stop.stopped() => break,
                copied = store.copy_lost_rows() => {
                    if let Err(error) = copied {
                        warn!(error = format!("{error:#}"), "lost rows are not in the bucket yet; trying again");
                    }
                }
            }
        }
    });
}

/// A flush of the bundle loop, from before it reads its rows until they are
/// credited.
pub(crate) struct BegunFlush<'a>(&'a std::sync::atomic::AtomicBool);

impl Drop for BegunFlush<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::SeqCst);
    }
}

impl NodeLogManager {
    /// One object per node-flush: `log/<node>/bundle/e<epoch>-<seq>.ltxb`,
    /// verbatim L0 segments plus the footer (`crate::bundle`). Keys are
    /// unique per (epoch, seq), so the PUT needs no condition; the epoch in
    /// the key scopes recovery's gather and the eventual GC sweep.
    pub(crate) async fn put_bundle(&self, entries: Vec<celld_ltx::bundle::BundleEntry>) -> bool {
        struct FlushGuard<'a>(&'a std::sync::atomic::AtomicBool);
        impl Drop for FlushGuard<'_> {
            fn drop(&mut self) {
                self.0.store(false, Ordering::SeqCst);
            }
        }
        self.flush_in_flight.store(true, Ordering::SeqCst);
        let _flush = FlushGuard(&self.flush_in_flight);
        let (epoch, flusher) = {
            let inner = self.inner.lock().unwrap();
            match inner.as_ref() {
                Some(shipper) => (shipper.epoch, shipper.clone()),
                None => return false,
            }
        };
        let seq = self.bundle_seq.fetch_add(1, Ordering::SeqCst);
        let body = match celld_ltx::bundle::encode(&entries) {
            Ok(body) => body,
            Err(error) => {
                warn!(%error, "bundle encode failed");
                return false;
            }
        };
        drop(entries);
        let rows = match celld_ltx::bundle::decode_rows(&body) {
            Ok(rows) => rows,
            Err(error) => {
                warn!(%error, "bundle self-decode failed");
                return false;
            }
        };
        let key = format!("log/{}/bundle/e{epoch}-{seq:08}.ltxb", self.session);
        let bytes = body.len();
        let put = self.bucket.put(&key, body).await;
        self.ltx.direct.note_upload(put.is_ok());
        // The rows and the bundle.
        crate::memory::large_buffers_freed(2 * bytes);
        match put {
            Ok(()) => {
                self.bundled_ms.store(mono_ms(), Ordering::SeqCst);
                // The credit check: the PUT is unconditional, so by
                // itself it proves nothing to the ack path — a healed
                // zombie whose record a recoverer already sealed can
                // still land bundle objects, and crediting them would
                // ack rows no future takeover reads (the sealed record
                // says the bucket is complete, and takeovers read
                // per-cell prefixes). Durability credits only if the
                // record is still Open at this shipper's epoch AFTER
                // the PUT: any recovery that fences later must list
                // after this PUT completed and therefore gathers it.
                // A BUCKET read on purpose: the hazard is a peer's
                // recovery CAS fencing this record, which the
                // in-process copy cannot see.
                let credit = log_tier::bundle_credit_allowed(
                    read_record(&self.bucket, &self.session)
                        .await
                        .ok()
                        .flatten()
                        .as_ref()
                        .map(|folded| &folded.record),
                    epoch,
                );
                if !credit {
                    // Degrade the shipper that OWNED this flush's
                    // epoch, not whichever is installed now: a flush
                    // racing a legitimate reconfiguration must not
                    // poison the successor ensemble it knows nothing
                    // about. For a true zombie the flusher IS the
                    // installed shipper and stops exactly as before;
                    // for a swap race this degrades a retired object,
                    // which is the correct no-op — the lab measured
                    // the alternative as an epoch-churn loop.
                    flusher.retire("record moved under a bundle flush");
                    warn!(key, "bundle flush not credited: record moved");
                    return false;
                }
                self.bundle_index.lock().unwrap().insert(key, rows);
                true
            }
            Err(error) => {
                warn!(%error, key, "bundle put failed");
                false
            }
        }
    }

    /// Begin a flush of the bundle loop, unless the log closes. The rows are read
    /// and credited under what this returns. It registers first and looks at
    /// `closing` after that, and the close does the reverse, so the close sees
    /// each flush that it did not stop.
    pub(crate) fn begin_flush(&self) -> Option<BegunFlush<'_>> {
        self.flush_begun.store(true, Ordering::SeqCst);
        let flush = BegunFlush(&self.flush_begun);
        self.bundle_active().then_some(flush)
    }

    pub(crate) fn bundle_active(&self) -> bool {
        // Draining rides the bundle path even while the shipper is
        // DEGRADED: degrade stops fleet proofs, not tiering. The credit
        // check against the record is the safety gate (a sealed or
        // stepped record refuses the credit), and demoting the
        // post-eviction drain to sequential per-cell PUTs was measured at
        // 57 s of bucket-posture acks under load — where the design
        // promised one flush. The one exception is the shutdown latch:
        // once the graceful close begins its seal scan, a new flush could
        // credit rows the scan never saw, so `closing` quiesces the sink
        // and late writes ride per-cell acks instead.
        !self.closing.load(Ordering::SeqCst) && self.inner.lock().unwrap().is_some()
    }

    /// One cell epoch's retained bundle rows, for the compaction overlay.
    /// A slow cell can outlive the bounded row index, so a row that left the
    /// index is read from the persisted bundles that the membership names.
    pub(crate) async fn rows_for(
        &self,
        cell: &str,
        epoch: u64,
    ) -> anyhow::Result<Vec<celld_ltx::LocatedRow>> {
        let CellBundleRows {
            mut located,
            evicted,
            evicted_through,
        } = self.bundle_index.lock().unwrap().cell_rows(cell, epoch);
        // The cell is normally resident for the whole compaction, so the
        // answer is its per-cell watermark; see `LtxRepl::covered_txid`.
        let covered = self
            .ltx
            .covered_txid(cell, epoch, evicted_through.unwrap_or(0))
            .await;
        if evicted_through.is_some_and(|through| covered < through) {
            // A cache is not the source of truth. A slow cell can lose its
            // first row long before it reaches the compaction threshold.
            // Fetch only the evicted bundles that contain the cell, with
            // bounded concurrency. A failed read must fail the compaction;
            // treating it as no rows would hide a gap or report false
            // completion.
            let fetches = evicted.into_iter().map(|key| async move {
                let rows = match self.bucket.get(&key).await? {
                    Some((bytes, _)) => celld_ltx::bundle::decode_rows(&bytes)?,
                    // GC removes only rows covered by the per-cell layout.
                    // A concurrent deletion is safe to omit.
                    None => Vec::new(),
                };
                anyhow::Ok((key, rows))
            });
            let mut fetches =
                futures_util::stream::iter(fetches).buffer_unordered(COVERAGE_READ_CONCURRENCY);
            while let Some(fetched) = fetches.next().await {
                let (key, rows) = fetched?;
                located.extend(
                    rows.into_iter()
                        .filter(|row| row.cell == cell && row.cell_epoch == epoch)
                        .map(|row| celld_ltx::LocatedRow {
                            source: key.clone(),
                            row,
                        }),
                );
            }
        }
        // A folded L0 can cover several rows still in the index. The
        // overlay deduplicates file starts, not interior transactions;
        // returning those rows merges the same transaction twice.
        located.retain(|located| located.row.txid > covered);
        Ok(located)
    }

    pub(crate) async fn fetch_bundle(&self, source: &str) -> anyhow::Result<Vec<u8>> {
        {
            let cache = self.bundle_cache.lock().await;
            if let Some((key, bytes)) = cache.as_ref() {
                if key == source {
                    return Ok(bytes.as_ref().clone());
                }
            }
        }
        let Some((bytes, _)) = self.bucket.get(source).await? else {
            anyhow::bail!("bundle {source} vanished");
        };
        let bytes: Vec<u8> = bytes.to_vec();
        *self.bundle_cache.lock().await = Some((source.to_string(), Arc::new(bytes.clone())));
        Ok(bytes)
    }

    /// Compaction can encounter a snapshot row larger than its input budget.
    /// Read only that row's requested bytes, without cloning or caching its
    /// complete bundle. The compactor validates the assembled LTX checksum.
    pub(crate) async fn fetch_bundle_range(
        &self,
        located: &celld_ltx::LocatedRow,
        offset: u64,
        len: u64,
    ) -> anyhow::Result<Vec<u8>> {
        let len = len.min(located.row.len.saturating_sub(offset));
        if len == 0 {
            return Ok(Vec::new());
        }
        let offset = located
            .row
            .offset
            .checked_add(offset)
            .ok_or_else(|| anyhow!("bundle row range overflows"))?;
        bundle_reader::read_range(&self.bucket, &located.source, offset, len)
            .await?
            .ok_or_else(|| anyhow!("bundle {} vanished", located.source))
    }

    /// How long a member that does not answer keeps a gather waiting, counted
    /// from the expiry of its lease.
    fn member_grace_ms(&self) -> u64 {
        member_grace_ms(self.ownership.lease_ttl_ms()).max(self.follower_grace_ms)
    }

    /// Declare that `leader`'s log epoch `record.epoch` lost acknowledged
    /// writes no member holds whole: a permanent record beside the log
    /// record, "loss is a record, never a prompt". Recovery declares it for
    /// a dead leader, and a live leader's fold for its own session. Created
    /// once: a later declaration of the same epoch, by a retry or by the
    /// other path, finds it and keeps the first one's time and cause.
    async fn declare_epoch_loss(
        &self,
        leader: &str,
        record: &log_tier::LogRecord,
        cause: LossCause,
        own_disk: Option<&own_disk::OwnDisk>,
    ) -> anyhow::Result<()> {
        let (cause, note) = match cause {
            LossCause::Recovery => (
                "recovery",
                "no complete true witness survived; acked writes within the \
                 final flush window may be unrecovered",
            ),
            LossCause::Fold => (
                "fold",
                "no follower holds the whole fragment of a log epoch that this \
                 leader no longer ships; acked writes it held may be unrecovered",
            ),
        };
        let mut loss = serde_json::json!({
            "leader": leader,
            "epoch": record.epoch,
            "declared_at_ms": crate::ownership_store::now_ms(),
            "declared_by": self.node,
            "ensemble": record.ensemble.iter().collect::<Vec<_>>(),
            "cause": cause,
            "note": note,
            // A follower that comes back later puts its rows there.
            "late_rows": lost_rows::late_rows_prefix(leader, record.epoch),
        });
        // Nothing proves that these rows were the last ones.
        if let Some(disk) = own_disk {
            disk.note_in(&mut loss);
        }
        let key = epoch_loss_key(leader, record.epoch);
        if !self.create_loss_record(&key, &loss).await? {
            // An earlier pass has recorded it, and perhaps without this disk.
            if let Some(disk) = own_disk.filter(|disk| disk.rows() > 0) {
                self.amend_loss(leader, record.epoch, disk).await?;
            }
            return Ok(());
        }
        warn!(
            leader,
            epoch = record.epoch,
            cause,
            "declared bounded loss: no complete true witness for an active log; \
             loss record written"
        );
        Ok(())
    }

    /// May a fold stop waiting for `member`, which did not answer? As in
    /// recovery, only after the grace: from the expiry in its lease record,
    /// or, without a record, from the first fold of this log epoch that
    /// found it absent.
    fn fold_gives_up_on(
        &self,
        epoch: u64,
        member: &str,
        lease: &anyhow::Result<Option<celld_logic::NodeLeaseRecord>>,
    ) -> bool {
        let grace_ms = self.member_grace_ms();
        let absent_is_gone = {
            let mut absent = self.absent_followers.lock().unwrap();
            absent.retain(|(seen, _), _| *seen == epoch);
            let key = (epoch, member.to_string());
            match lease {
                Ok(None) => {
                    let now = mono_ms();
                    now >= *absent
                        .entry(key)
                        .or_insert_with(|| now.saturating_add(grace_ms))
                }
                Ok(Some(_)) => {
                    absent.remove(&key);
                    false
                }
                Err(_) => false,
            }
        };
        let now = crate::ownership_store::now_ms();
        lease_past_grace(lease, now, grace_ms, absent_is_gone)
    }

    /// Wait out a bundle flush between its PUT and its index entry, so the
    /// gather that follows reads its rows.
    async fn settle_bundle_flush(&self) -> anyhow::Result<()> {
        for _ in 0..100 {
            if !self.flush_in_flight.load(Ordering::SeqCst) {
                return Ok(());
            }
            crate::asyncrt::sleep(std::time::Duration::from_millis(100)).await;
        }
        anyhow::bail!("a bundle flush is still in flight")
    }

    /// Recovery's gather for one cell, run by the successor of a quiet
    /// ending before its restore. The tail can live in two places: this
    /// node's own retained bundles, and the live members' fragments — a
    /// fleet ack proves follower fsync, not a bundle flush, so the member
    /// gather is the one the field incident needed. No seal: the leader
    /// is alive, the cell's epoch is closed, and rows at or below the ack
    /// are immutable. An epoch with possible fleet acknowledgements needs a
    /// ranged tail proving that a current member returned every retained
    /// sequence. Without that proof, activation fails rather than exposing a
    /// database that is missing acknowledged data, while any member's answer
    /// may still change. A member that does not answer is given up after the
    /// same grace as in recovery (`fold_gives_up_on`): a replaced pod never
    /// returns, and this leader keeps its lease, so no recovery would ever
    /// declare the loss. Once no member is undecided and this process no
    /// longer ships at the record's epoch, the fold declares the bounded
    /// loss and folds what is left.
    /// `upload_gathered` skips rows the per-cell watermark covers and
    /// merges the contiguous tail into one object, so a re-run after a
    /// partial failure repeats no upload.
    pub(crate) async fn fold_cell(&self, cell: &str) -> anyhow::Result<()> {
        if !self.fold_cell_once(cell).await? {
            // The first pass only stopped the shipper. The followers are read
            // again, because a round that was out can have reached them.
            anyhow::ensure!(
                self.fold_cell_once(cell).await?,
                "fold session {} has no complete follower tail for {cell}: \
                 its log epoch is still being shipped",
                self.session
            );
        }
        Ok(())
    }

    /// Read the whole tail of a follower and keep the rows of `cell`.
    ///
    /// A cell that was written during an outage of the store can have more of
    /// them than fit in memory. Its epoch is closed and nothing writes it, so a
    /// full window goes to the bucket at once, behind the rows of the bundles.
    /// That is right under every verdict: these are the objects that the cell
    /// itself would have written.
    async fn gather_cell(
        &self,
        cell: &str,
        epoch: u64,
        reader: &mut TailReader,
        fold: &mut RecoveryFold<'_>,
    ) -> anyhow::Result<anyhow::Result<()>> {
        loop {
            let rows = match reader.next(self, None).await? {
                Ok(Some(rows)) => rows,
                Ok(None) => return Ok(Ok(())),
                Err(error) => return Ok(Err(error)),
            };
            if reader.range().unwrap_or_default().fragment_epoch != epoch {
                return Ok(Ok(()));
            }
            for entry in rows.into_iter().filter(|entry| entry.cell == cell) {
                fold.add(entry.cell, entry.cell_epoch, entry.txid, entry.bytes);
                if fold.is_full() {
                    if fold.count == 0 {
                        self.gather_bundles(cell, fold).await?;
                    }
                    fold.next_window().await?;
                }
            }
        }
    }

    /// Add the rows of `cell` that only the bundles of this session hold.
    async fn gather_bundles(&self, cell: &str, fold: &mut RecoveryFold<'_>) -> anyhow::Result<()> {
        for (key, rows, data_len) in self.uncovered_bundle_rows(Some(cell)).await? {
            // A bundle that is gone holds none of them: absence is an answer, a
            // failed read is not.
            let lost = fold.take_bundle(&key, rows, data_len).await?;
            self.declare_overrun(&key, &lost.unwrap_or_default())
                .await?;
        }
        Ok(())
    }

    /// One pass of `fold_cell`. False when the only thing in the way was
    /// this process's own shipper, or a log epoch that moved meanwhile.
    async fn fold_cell_once(&self, cell: &str) -> anyhow::Result<bool> {
        let mut fold = RecoveryFold::new(self, None, Sizes::of_window(recovery_window_bytes()));
        // Sampled before the followers are read: with no round out, their
        // answers are final unless the shipper resumes, which a declaration
        // checks again.
        let shipper = self.inner.lock().unwrap().clone();
        let shipping = shipper.as_ref().is_some_and(|shipper| {
            shipper.is_active() || shipper.outstanding.load(Ordering::SeqCst) > 0
        });
        let folded = read_record(&self.bucket, &self.session)
            .await?
            .ok_or_else(|| anyhow!("fold session {} has no log record", self.session))?;
        let record = folded.record;
        let mut complete_witnesses = 0_usize;
        // Members whose fragment this pass did not read and that can still
        // hold rows.
        let mut undecided = Vec::new();
        for member in &record.ensemble {
            let lease = self.ownership.read_node_lease(member).await;
            let given_up = self.fold_gives_up_on(record.epoch, member, &lease);
            let addr = match lease {
                Ok(Some(lease)) => lease.addr,
                Ok(None) => {
                    warn!(
                        cell,
                        member, given_up, "live-session fold member has no lease"
                    );
                    if !given_up {
                        undecided.push(member);
                    }
                    continue;
                }
                Err(error) => {
                    warn!(cell, member, %error, "live-session fold could not read a member lease");
                    undecided.push(member);
                    continue;
                }
            };
            // The leader lives, so its fragments are not sealed.
            let mut reader = TailReader::new(member, &addr, &self.session, false);
            let read = self
                .gather_cell(cell, record.epoch, &mut reader, &mut fold)
                .await?;
            match read {
                Ok(()) => {}
                Err(error) => {
                    let given_up = given_up && !member_answered(&error);
                    warn!(
                        cell,
                        member,
                        given_up,
                        %error,
                        "live-session fold could not read a follower tail"
                    );
                    if !given_up {
                        undecided.push(member);
                    }
                    continue;
                }
            }
            let range = reader.range().unwrap_or_default();
            if range.fragment_epoch != record.epoch {
                warn!(
                    cell,
                    member,
                    record_epoch = record.epoch,
                    tail_epoch = range.fragment_epoch,
                    "live-session fold received a different fragment epoch"
                );
                continue;
            }
            if range.complete {
                complete_witnesses += 1;
            } else {
                warn!(
                    cell,
                    member,
                    base = range.base,
                    end = range.end,
                    tail_complete = range.complete,
                    "live-session fold rejected an incomplete follower tail"
                );
            }
        }
        // Activation is durable before the epoch's first fleet credit. An
        // epoch without fleet acknowledgements can credit a bundle PUT without
        // appending to any follower, so requiring a follower would strand a
        // bucket-only tail. Possible fleet acknowledgements need the proof.
        let mut lost = None;
        match log_tier::fold_verdict(
            folded.may_have_fleet_acks,
            complete_witnesses > 0,
            !undecided.is_empty(),
            shipping,
        ) {
            log_tier::FoldVerdict::Fold => {}
            log_tier::FoldVerdict::Refuse => {
                anyhow::ensure!(
                    undecided.is_empty(),
                    "fold session {} has no complete follower tail for {cell}, \
                     and no final answer from {undecided:?}",
                    self.session
                );
                // Without a write, nothing tells an idle shipper that its
                // followers are gone. Stopping it is always safe: acks fall
                // to the bucket, and maintenance opens the next epoch.
                if let Some(shipper) = &shipper {
                    shipper.retire("a fold found no follower that holds the log epoch");
                }
                return Ok(false);
            }
            log_tier::FoldVerdict::DeclareLoss => {
                self.settle_bundle_flush().await?;
                // Under the transition guard no epoch can open or close. An
                // epoch that closed since the read above had every row in the
                // bucket, and its followers drop their fragments.
                let transition = self.live_log.lock().await;
                let current = transition
                    .current()
                    .as_ref()
                    .map(log_from_wire)
                    .transpose()?;
                if record.state != LogState::Open
                    || current.is_none_or(|current| {
                        current.epoch != record.epoch || current.state != LogState::Open
                    })
                {
                    return Ok(false);
                }
                // A resume takes the same guard, so none can follow.
                if let Some(shipper) = &shipper {
                    if shipper.is_active() {
                        return Ok(false);
                    }
                    shipper.retire("a fold declares the loss of the log epoch");
                }
                // Before the record: another try can find a new log epoch, and then nothing
                // says any more that this cell has lost rows.
                let loss = Event::log_epoch(&self.session, record.epoch, &self.node);
                loss.name_some(&self.ownership, [cell].into_iter()).await;
                lost = Some(loss);
                self.declare_epoch_loss(&self.session, &record, LossCause::Fold, None)
                    .await?;
            }
        }
        // Read the bundle index after the epoch and follower observations.
        // Publishing a bundle can permit epoch replacement or truncation of
        // the old fragments. An earlier snapshot could miss that bundle and
        // then accept a newer inactive epoch or already-truncated tail as
        // empty, losing the acknowledged rows that enabled the transition.
        self.gather_bundles(cell, &mut fold).await?;
        let stranded = fold.finish().await?;
        // Now with the rows that the followers still had. The other cells of this node
        // have their rows on its disk, and one that stopped comes here itself.
        if let Some(lost) = lost {
            lost.name_some(&self.ownership, [cell].into_iter()).await;
        }
        if fold.gathered_bytes == 0 {
            return Ok(true);
        }
        for stranded in &stranded {
            // This process is alive, so a hole can be a source that this pass
            // did not see. Only a loss that the session recorded explains one,
            // and only when no follower is undecided and no flush is out;
            // otherwise the cell stays closed and the next restore tries again.
            anyhow::ensure!(
                undecided.is_empty()
                    && !self.flush_in_flight.load(Ordering::SeqCst)
                    && self.loss_recorded(&self.session).await?,
                "fold of {cell} e{} has no row after t{} but {} from t{}, and {} recorded no \
                 loss that explains it",
                stranded.epoch,
                stranded.after,
                stranded.rows.len(),
                stranded.rows.first().map_or(0, |(txid, _)| *txid),
                self.session,
            );
            self.set_aside(&self.session, stranded).await?;
        }
        info!(
            cell,
            uploaded = fold.count,
            "folded a quietly stranded tail before reactivation"
        );
        Ok(true)
    }
}

#[cfg(all(test, celld_internal_tests))]
include!(env!("CELLD_INTERNAL_NODE_LOG_OBSERVERS"));
