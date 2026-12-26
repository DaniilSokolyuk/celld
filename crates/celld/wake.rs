// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! Immutable alarm discovery publications and restart-safe reclamation.
//!
//! SQLite assigns each installation a writer epoch and sequence. A foreground
//! PUT proves discovery before acknowledgment. Background work proves SQLite
//! replication and ownership before it advances a monotone retirement record.
//! Paginated, repeated LIST passes reclaim older objects, including mutations
//! whose caller stopped waiting before their remote effect.
use crate::bucket::Bucket;
use crate::ownership_store::BucketOwnership;
use celld_logic::wake::elected_hint_needed;
use celld_logic::wake::parse_entry_key;
use celld_logic::wake::WakeCore;
use celld_logic::wake::{AlarmSnapshot, PublicationId, Retirement, ENTRY_PREFIX};
use futures_util::stream::{self, StreamExt as _};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Mutex;
use std::time::Duration;
use tracing::warn;

/// Stay-resident threshold: alarms due sooner than this keep their cell
/// resident when residency is cheaper than a wake cycle. Alarms further out
/// are evicted behind an entry.
pub fn resident_ms() -> i64 {
    static MS: std::sync::OnceLock<i64> = std::sync::OnceLock::new();
    *MS.get_or_init(|| {
        crate::env_vars::with_default("CELLD_ALARM_RESIDENT_MS", 3_600_000)
            .expect("validated CELLD_ALARM_RESIDENT_MS")
    })
}

/// Scan the wake buckets of every minute up to `until_ms`: used by the
/// boot-time orphan scan and the periodic waker tick. Both look ahead to the
/// scan that follows (`scan_horizon_ms`), or an alarm that comes due between
/// the two would wait for the second. A cell that is started ahead waits for
/// its time on its own timer.
///
/// A delimiter listing enumerates armed minutes, then opens only those.
/// Cleanup separately pages through all publications, including future ones.
/// Parsing every prefix avoids relying on provider ordering for discovery.
///
/// The returned minute bounds an Actor wake hint; SQLite supplies the actual
/// deadline and delivery authority. Malformed entries cannot reach ownership
/// or cleanup, because deleting an unclassified name could destroy live work.
pub async fn due_scan(bucket: &Bucket, until_ms: i64) -> Vec<(String, i64)> {
    /// Bounded like every other fan-out against the store: a long outage can
    /// leave one due bucket per minute of backlog, and opening them all at
    /// once is the thundering herd the eviction bound exists to prevent.
    const BUCKET_READ_CONCURRENCY: usize = 16;

    let mut due = Vec::new();
    let minutes = match bucket.common_prefixes(ENTRY_PREFIX).await {
        Ok(minutes) => minutes,
        Err(e) => {
            warn!(error = %e, "wake due scan bucket listing failed");
            return due;
        }
    };
    let overdue: Vec<String> = minutes
        .into_iter()
        .filter(|minute| {
            celld_logic::wake::parse_minute_prefix(minute).is_some_and(|ms| ms <= until_ms)
        })
        .collect();

    let mut listings = futures_util::stream::iter(
        overdue
            .into_iter()
            .map(|minute| async move { (bucket.list(&minute).await, minute) }),
    )
    .buffer_unordered(BUCKET_READ_CONCURRENCY);
    while let Some((objects, minute)) = listings.next().await {
        let objects = match objects {
            Ok(objects) => objects,
            Err(e) => {
                warn!(error = %e, %minute, "wake due scan entry listing failed");
                continue;
            }
        };
        for object in objects {
            if let Some(entry) = parse_entry_key(object.location.as_ref()) {
                if entry.minute_ms <= until_ms {
                    due.push((entry.cell, entry.minute_ms));
                }
            }
        }
    }
    due.sort();
    due.dedup_by(|a, b| a.0 == b.0);
    due
}

/// How many entries this process has published.
static PUBLISHED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

pub fn published() -> u64 {
    PUBLISHED.load(std::sync::atomic::Ordering::SeqCst)
}

/// When the first alarm or cron of the whole application is due, to the minute before
/// it, or `None` without one. One LIST. An entry goes a little after its alarm, so the
/// time can be too early and is never too late.
pub async fn next_wake_ms(bucket: &Bucket) -> anyhow::Result<Option<i64>> {
    let mut token = None;
    loop {
        let page = bucket
            .common_prefixes_page(ENTRY_PREFIX, None, token, 1000)
            .await?;
        // The minutes sort by their time, up to the year 9999.
        let minutes = page.prefixes.iter();
        let first = minutes.filter_map(|minute| celld_logic::wake::parse_minute_prefix(minute));
        if let Some(first) = first.min() {
            return Ok(Some(first));
        }
        token = page.page_token;
        if token.is_none() {
            return Ok(None);
        }
    }
}

/// Owner records the elected waker reads at once while it sorts the fleet's
/// due entries. These reads are deliberately outside the activation queue:
/// they hold no permit, so the node's own alarm wakes and cold requests never
/// queue behind the fleet's due set, and 32 in flight clears a thousand
/// entries in about a second of store latency.
const ELECTED_PROBE_CONCURRENCY: usize = 32;

/// The elected waker's pass over the due entries: the ones this node must
/// hint with `WakeHintScope::Fleet`.
///
/// One owner read per entry, without an activation permit, decides through
/// `elected_hint_needed` against the node leases the same tick's dead-node
/// scan read. Before this pass existed, every due entry in the fleet went
/// through the core's route on every node: an owner read under a permit,
/// then `Remote`, for cells whose live owners were about to fire the alarm
/// themselves. A read that fails keeps its entry, because the core's own
/// resolution is the authority and an entry dropped here on a transient
/// error would wait a whole tick.
///
/// A scan that looks ahead sees every alarm of the fleet before it rings, and
/// not only those that nobody rang. `owners` keeps a periodic alarm from
/// costing a read each time: while the owner that the last pass found is live,
/// it is not read again for an alarm that is still to come. That owner rings it
/// even if it gave the cell up since, because it keeps the timer. Once the
/// minute has begun the record is read as before.
pub async fn elected_due(
    ownership: &BucketOwnership,
    node: &str,
    live: &BTreeSet<String>,
    due: Vec<(String, i64)>,
    now_ms: i64,
    owners: &mut KnownOwners,
) -> Vec<(String, i64)> {
    let (known, unread) = owners.split(node, live, due, now_ms);
    let probed = read_owners(ownership, unread).await;
    owners.learn(&probed);
    let mut hinted = needing_hint(node, live, true, probed);
    hinted.extend(known);
    hinted.sort();
    hinted
}

/// The owner of each cell in the last pass of the elected waker, and of no
/// other cell, so that it cannot grow beyond one pass.
#[derive(Default)]
pub struct KnownOwners(HashMap<String, String>);

impl KnownOwners {
    /// The entries to hint without a read, and those whose owner must be read.
    /// An entry that a live peer rings is in neither.
    fn split(
        &mut self,
        node: &str,
        live: &BTreeSet<String>,
        due: Vec<(String, i64)>,
        now_ms: i64,
    ) -> (Entries, Entries) {
        let mut last = std::mem::take(&mut self.0);
        let (mut known, mut unread) = (Vec::new(), Vec::new());
        for (cell, entry_ms) in due {
            let owner = last
                .remove(&cell)
                .filter(|owner| entry_ms > now_ms && (owner == node || live.contains(owner)));
            let Some(owner) = owner else {
                unread.push((cell, entry_ms));
                continue;
            };
            if owner == node {
                known.push((cell.clone(), entry_ms));
            }
            self.0.insert(cell, owner);
        }
        (known, unread)
    }

    fn learn(&mut self, probed: &[ProbedEntry]) {
        for (cell, _, owner) in probed {
            if let Ok(Some(celld_logic::OwnerRecord {
                node: Some(node), ..
            })) = owner
            {
                self.0.insert(cell.clone(), node.clone());
            }
        }
    }
}

/// Cells, each with the minute of its entry.
type Entries = Vec<(String, i64)>;

type ProbedEntry = (
    String,
    i64,
    anyhow::Result<Option<celld_logic::OwnerRecord>>,
);

async fn read_owners(ownership: &BucketOwnership, entries: Vec<(String, i64)>) -> Vec<ProbedEntry> {
    stream::iter(entries)
        .map(|(cell, entry_ms)| async move {
            let owner = ownership.read_owner(&cell).await;
            (cell, entry_ms, owner)
        })
        .buffer_unordered(ELECTED_PROBE_CONCURRENCY)
        .collect()
        .await
}

/// Keep a persisted local owner even when this process has lost its in-memory
/// cell. Only the elected scanner resolves dead or unknown foreign owners.
/// An Owned hint alone cannot recover an unknown cell after a same-name restart.
pub(crate) async fn probe_entries(
    ownership: &BucketOwnership,
    node: &str,
    live: &BTreeSet<String>,
    elected: bool,
    entries: Vec<(String, i64)>,
) -> Vec<(String, i64)> {
    needing_hint(node, live, elected, read_owners(ownership, entries).await)
}

fn needing_hint(
    node: &str,
    live: &BTreeSet<String>,
    elected: bool,
    probed: Vec<ProbedEntry>,
) -> Vec<(String, i64)> {
    let mut failed = 0usize;
    let mut hinted: Vec<(String, i64)> = probed
        .into_iter()
        .filter_map(|(cell, entry_ms, owner)| match owner {
            Err(_) => {
                failed += 1;
                elected.then_some((cell, entry_ms))
            }
            Ok(record) => {
                let owner = record.as_ref().and_then(|record| record.node.as_deref());
                let owner_live = owner.is_some_and(|owner| live.contains(owner));
                (owner == Some(node) || (elected && elected_hint_needed(owner, node, owner_live)))
                    .then_some((cell, entry_ms))
            }
        })
        .collect();
    if failed > 0 {
        warn!(
            failed,
            elected, "wake probe owner reads failed; only the elected scanner hints those entries"
        );
    }
    hinted.sort();
    hinted
}

/// What the peer surface tells the wake scan, so that it does not wait for its
/// next tick.
#[derive(Default)]
pub struct ScanRequests {
    /// A peer stopped and gave the waker role back, or it died. Nobody may know
    /// the alarms that it leaves behind.
    pub peer_left: tokio::sync::Notify,
    /// Whether this node had the waker role in its last scan for the fleet.
    pub has_role: std::sync::atomic::AtomicBool,
    /// This node took a cell from a peer. It stays out of memory, and nobody
    /// here knows whether it has an alarm before the next tick.
    pub cell_adopted: tokio::sync::Notify,
}

/// A peer hands its cells over one after another. This is how long the scan for
/// them waits, so that it does not run for each.
const ADOPTION_GATHERS: Duration = Duration::from_secs(1);

/// The boot scan. It acts for the fleet: it is what finds the alarms this
/// node's previous incarnation left behind, and any orphan that came
/// due while nothing was watching. It probes like the elected waker
/// does, so a rolling restart does not send every node the whole
/// fleet's due set once each.
///
/// Returns when the first periodic scan runs. This one looks ahead to it, so
/// both must mean the same instant.
async fn boot_scan(
    bucket: &Bucket,
    ownership: &BucketOwnership,
    node: &str,
    actor: &tokio::sync::mpsc::UnboundedSender<crate::actor::Message>,
    tick_ms: u64,
) -> i64 {
    let boot_ms = crate::asyncrt::wall_ms();
    let first_scan_ms = celld_logic::wake::next_scan_ms(node, boot_ms, tick_ms as i64);
    let live = crate::dead_node_gc::live_nodes(bucket, boot_ms.max(0) as u64).await;
    // The node in whose place this one starts can have been killed a moment
    // ago. Its lease is valid still, so this scan leaves its cells alone, and
    // the first periodic one comes when that lease has ended.
    let leases_end_ms = if live.iter().any(|other| *other != node) {
        let ttl_ms = crate::machine::lease_ttl_ms_from_environment() as i64;
        boot_ms.saturating_add(ttl_ms + 1_000)
    } else {
        i64::MAX
    };
    let due = due_scan(bucket, celld_logic::wake::scan_horizon_ms(first_scan_ms)).await;
    let mut owners = KnownOwners::default();
    let due = elected_due(ownership, node, &live, due, boot_ms, &mut owners).await;
    for (cell, entry_ms) in due {
        let _ = actor.send(crate::actor::Message::WakeHint {
            cell,
            entry_ms,
            scope: celld_logic::WakeHintScope::Fleet,
        });
    }
    first_scan_ms.min(leases_end_ms)
}

/// Run the boot scan and then the periodic one, once the node has authority.
/// The interval, election, store reads, and Actor hints stay in one path so a
/// caller cannot run a scan without delivering the entries it discovers.
pub async fn run_scans(
    bucket: Bucket,
    ownership: std::sync::Arc<BucketOwnership>,
    node: String,
    actor: tokio::sync::mpsc::UnboundedSender<crate::actor::Message>,
    tick_ms: u64,
    requests: std::sync::Arc<ScanRequests>,
    leaving: std::sync::Arc<std::sync::atomic::AtomicBool>,
) {
    // A node that leaves starts no alarm. It must not hold the waker role
    // either while it waits for a handler, so that another node can take it.
    // Both loops end first, because each of them would take the role again.
    let leaves = async {
        while !leaving.load(std::sync::atomic::Ordering::Relaxed) {
            crate::asyncrt::sleep(Duration::from_millis(250)).await;
        }
    };
    {
        let scans = async {
            let first_ms = boot_scan(&bucket, &ownership, &node, &actor, tick_ms).await;
            tokio::join!(
                run_due_scans(
                    bucket.clone(),
                    ownership.clone(),
                    node.clone(),
                    actor.clone(),
                    (tick_ms, first_ms),
                    &requests,
                ),
                run_cleanup(
                    bucket.clone(),
                    ownership.clone(),
                    node.clone(),
                    actor.clone(),
                    tick_ms
                ),
            )
        };
        crate::asyncrt::select_biased! {
            "a stop ends the scans";
            _ = leaves => {},
            _ = scans => {},
        }
    }
    release_waker(&bucket, &node).await;
}

async fn run_cleanup(
    bucket: Bucket,
    ownership: std::sync::Arc<BucketOwnership>,
    node: String,
    actor: tokio::sync::mpsc::UnboundedSender<crate::actor::Message>,
    tick_ms: u64,
) {
    let mut tick = crate::asyncrt::interval(Duration::from_millis(tick_ms));
    tick.set_missed_tick_behavior(crate::asyncrt::MissedTickBehavior::Delay);
    let mut collector = Collector::default();
    tick.tick().await;
    loop {
        tick.tick().await;
        let refresh = match collector.pass(&bucket).await {
            Ok(refresh) => refresh,
            Err(error) => {
                warn!(%error, "wake cleanup page failed");
                continue;
            }
        };
        let now_ms = crate::asyncrt::wall_ms();
        let elected = try_hold_waker(
            &bucket,
            &node,
            now_ms,
            tick_ms.saturating_mul(3).min(i64::MAX as u64) as i64,
        )
        .await;
        let live = if elected {
            crate::dead_node_gc::live_nodes(&bucket, now_ms.max(0) as u64).await
        } else {
            BTreeSet::new()
        };
        let refresh = probe_entries(&ownership, &node, &live, elected, refresh).await;
        for (cell, entry_ms) in refresh {
            if actor
                .send(crate::actor::Message::MaintainWake { cell: cell.clone() })
                .is_err()
            {
                return;
            }
            if actor
                .send(crate::actor::Message::WakeHint {
                    cell,
                    entry_ms,
                    // The probe excludes live foreign owners before admission.
                    // Fleet also admits a persisted local owner absent from RAM.
                    scope: celld_logic::WakeHintScope::Fleet,
                })
                .is_err()
            {
                return;
            }
        }
        if actor.is_closed() {
            return;
        }
    }
}

async fn run_due_scans(
    bucket: Bucket,
    ownership: std::sync::Arc<BucketOwnership>,
    node: String,
    actor: tokio::sync::mpsc::UnboundedSender<crate::actor::Message>,
    (tick_ms, first_ms): (u64, i64),
    requests: &ScanRequests,
) {
    let after_ms = |at_ms: i64| {
        let wait_ms = at_ms.saturating_sub(crate::asyncrt::wall_ms()).max(0) as u64;
        crate::asyncrt::mono_ms().saturating_add(wait_ms)
    };
    let mut dead_node_gc = crate::dead_node_gc::DeadNodeGc::new(&ownership);
    let mut owners = KnownOwners::default();
    let mut next_scan_ms = first_ms;
    let mut next_scan_mono_ms = after_ms(next_scan_ms);
    loop {
        let for_the_fleet = crate::asyncrt::select! {
            _ = crate::asyncrt::sleep_until(next_scan_mono_ms) => true,
            _ = requests.peer_left.notified() => true,
            _ = requests.cell_adopted.notified() => {
                crate::asyncrt::sleep(ADOPTION_GATHERS).await;
                false
            },
        };
        // The cells that this node took are its own, whoever holds the role.
        let elected = if for_the_fleet {
            dead_node_gc.run_elected_pass(&bucket, &node, tick_ms).await
        } else {
            None
        };
        let now_ms = crate::asyncrt::wall_ms();
        if for_the_fleet {
            requests
                .has_role
                .store(elected.is_some(), std::sync::atomic::Ordering::Relaxed);
            next_scan_ms = celld_logic::wake::next_scan_ms(&node, now_ms, tick_ms as i64);
            next_scan_mono_ms = after_ms(next_scan_ms);
        }
        let due = due_scan(&bucket, celld_logic::wake::scan_horizon_ms(next_scan_ms)).await;
        let (scope, due) = match elected {
            Some(live) => (
                celld_logic::WakeHintScope::Fleet,
                elected_due(&ownership, &node, &live, due, now_ms, &mut owners).await,
            ),
            None => (celld_logic::WakeHintScope::Owned, due),
        };
        for (cell, entry_ms) in due {
            if actor
                .send(crate::actor::Message::WakeHint {
                    cell,
                    entry_ms,
                    scope,
                })
                .is_err()
            {
                return;
            }
        }
    }
}

#[derive(serde::Deserialize)]
struct WakerRoleLease {
    node: String,
    expires_ms: i64,
}

const WAKER_KEY: &str = "wake/waker.json";

async fn same_node_still_holds_waker(bucket: &Bucket, node: &str) -> bool {
    let Ok(Some((bytes, _))) = bucket.get(WAKER_KEY).await else {
        return false;
    };
    let Ok(lease) = serde_json::from_slice::<WakerRoleLease>(&bytes) else {
        return false;
    };
    lease.node == node && lease.expires_ms > crate::asyncrt::wall_ms()
}

/// Advisory waker-role lease: one holder per fleet to avoid N nodes polling.
/// Correctness never depends on it — concurrent wakers race activation CAS
/// harmlessly — so a caller skips the tick when another node holds the role.
pub async fn try_hold_waker(bucket: &Bucket, node: &str, now_ms: i64, ttl_ms: i64) -> bool {
    hold_waker(bucket, node, now_ms, ttl_ms, false).await
}

/// [`try_hold_waker`], and also from a holder whose node lease has ended. A node
/// that was killed gives nothing back, and its role outlives its lease by
/// minutes.
///
/// This costs a node without the role one read of the holder's lease. Only the
/// due scan asks, once in a tick. A holder that is alive after all, and only
/// failed to renew its lease in time, finds the new record at its next renewal
/// and leaves the role alone. Until then both scan, which is harmless.
pub(crate) async fn take_waker(bucket: &Bucket, node: &str, now_ms: i64, ttl_ms: i64) -> bool {
    hold_waker(bucket, node, now_ms, ttl_ms, true).await
}

async fn hold_waker(
    bucket: &Bucket,
    node: &str,
    now_ms: i64,
    ttl_ms: i64,
    from_the_dead: bool,
) -> bool {
    let body =
        |expires: i64| format!("{{\"node\":{node:?},\"expires_ms\":{expires}}}").into_bytes();
    let token = match bucket.get(WAKER_KEY).await {
        // absent (or unreadable): claim if absent
        Ok(None) | Err(_) => None,
        Ok(Some((bytes, etag))) => {
            let lease = serde_json::from_slice::<WakerRoleLease>(&bytes).ok();
            let held_by_us = lease.as_ref().is_some_and(|lease| lease.node == node);
            let expires = lease.as_ref().map_or(0, |lease| lease.expires_ms);
            if !celld_logic::wake::waker_may_claim(held_by_us, expires, now_ms) {
                let holder = lease.filter(|_| from_the_dead).map(|lease| lease.node);
                let Some(holder) = holder else {
                    return false;
                };
                let now_ms = now_ms.max(0) as u64;
                if !crate::dead_node_gc::lease_is_dead(bucket, &holder, now_ms).await {
                    return false;
                }
            }
            Some(etag)
        }
    };
    match bucket
        .put_cas(WAKER_KEY, body(now_ms + ttl_ms), token.as_deref())
        .await
    {
        Ok(Some(_)) => true,
        // The cleanup loop and the due-scan loop renew the same node's role.
        // A clean CAS conflict can be their overlap, so check the winner
        // before cancelling a GC pass and repeating its fleet-wide LIST.
        Ok(None) => same_node_still_holds_waker(bucket, node).await,
        Err(_) => false,
    }
}

/// Give the waker role back, so that another node may take it at once and not
/// when it expires, three ticks later.
///
/// Only a record that names this node is written, and only over the version
/// that was read. A renewal that was on its way when the scans ended is
/// conditional too: it lands before this write, which then reads it and tries
/// again, or it finds another version and changes nothing. `released_ms` makes
/// each release another version, also for a store whose tag is a hash of the
/// body, so a renewal that read an older release cannot follow this one.
///
/// Nothing depends on the outcome: the role that is not given back expires.
async fn release_waker(bucket: &Bucket, node: &str) {
    for _ in 0..3 {
        let (bytes, token) = match bucket.get(WAKER_KEY).await {
            Ok(Some(record)) => record,
            Ok(None) => return,
            Err(error) => {
                warn!(%error, "could not read the waker role to give it back");
                return;
            }
        };
        let lease = serde_json::from_slice::<WakerRoleLease>(&bytes);
        if !lease.is_ok_and(|lease| lease.node == node) {
            return;
        }
        let released_ms = crate::asyncrt::wall_ms();
        let body = format!("{{\"node\":{node:?},\"expires_ms\":0,\"released_ms\":{released_ms}}}");
        match bucket
            .put_cas(WAKER_KEY, body.into_bytes(), Some(&token))
            .await
        {
            Ok(Some(_)) => {
                tracing::info!(event = "waker_role_released");
                return;
            }
            Ok(None) => {}
            Err(error) => {
                warn!(%error, "could not give the waker role back");
                return;
            }
        }
    }
}

/// The path on which a node that stops asks a peer to scan now.
pub const PEER_LEFT_PATH: &str = "/peer/left";

/// Ask one peer to look for the alarms that this node leaves behind. It has
/// given its cells and the waker role away, but the others see that only at
/// their next tick, and until then nobody rings an alarm that comes due.
///
/// One peer is enough, and more would scan for nothing: the one that holds the
/// role, or any other, which then takes it.
pub async fn tell_a_peer(
    ownership: &BucketOwnership,
    http: &reqwest::Client,
    auth: &crate::peer_auth::PeerAuth,
    node: &str,
) {
    const PEER_ANSWERS: Duration = Duration::from_millis(500);
    let (view, role) = tokio::join!(
        ownership.read_shared_capacity_view(),
        ownership.bucket_ref().get(WAKER_KEY)
    );
    let Ok((view_ms, mut peers)) = view else {
        return;
    };
    let now_ms = crate::asyncrt::wall_ms();
    let holder = role
        .ok()
        .flatten()
        .and_then(|(bytes, _)| serde_json::from_slice::<WakerRoleLease>(&bytes).ok())
        .filter(|lease| lease.expires_ms > now_ms)
        .map(|lease| lease.node);
    peers.retain(|peer| {
        peer.node != node
            && peer.expires_ms > view_ms
            && !peer.draining
            && !peer.addr.is_empty()
            && peer.peer_protocol == crate::peer_auth::PROTOCOL_VERSION
    });
    peers.sort_by_key(|peer| (Some(&peer.node) != holder.as_ref(), peer.node.clone()));
    for peer in peers {
        let asked = async {
            let request = auth.sign(
                http.post(format!("http://{}{PEER_LEFT_PATH}", peer.addr)),
                "POST",
                PEER_LEFT_PATH,
                &[],
                &peer.node,
            )?;
            let answer = request.body(Vec::new()).send().await?;
            anyhow::Ok(answer.status().is_success())
        };
        if let Ok(Ok(true)) = crate::asyncrt::timeout(PEER_ANSWERS, asked).await {
            tracing::info!(event = "wake_scan_handed_over", peer = %peer.node);
            return;
        }
    }
}

/// Per-node publication and retirement caches. Durable inventory belongs to
/// LIST; an error or cancellation leaves no reservation for a later task.
#[derive(Default)]
pub struct WakeFlusher {
    pub core: Mutex<WakeCore>,
    settled: Mutex<BTreeMap<String, PublicationId>>,
    #[cfg(all(test, celld_internal_tests))]
    reuse_identity: std::sync::atomic::AtomicBool,
}

/// The alarm source and its replication proof belong to the same host.
/// Keeping this boundary together prevents cleanup from proving a position
/// through a replacement runtime that did not produce the snapshot.
pub(crate) trait AlarmHost: Sync {
    fn alarm_snapshot(&self, cell: &str) -> anyhow::Result<AlarmSnapshot>;
    fn prove_alarm<'a>(
        &'a self,
        cell: &'a str,
        epoch: u64,
        position: u64,
    ) -> impl std::future::Future<Output = anyhow::Result<(u64, celld_logic::ProofSource)>> + Send + 'a;
}

impl AlarmHost for crate::cell_host::CellHost {
    fn alarm_snapshot(&self, cell: &str) -> anyhow::Result<AlarmSnapshot> {
        Ok(self.with_alarm(cell, |alarm, _| alarm))
    }

    fn prove_alarm<'a>(
        &'a self,
        cell: &'a str,
        epoch: u64,
        position: u64,
    ) -> impl std::future::Future<Output = anyhow::Result<(u64, celld_logic::ProofSource)>> + Send + 'a
    {
        self.await_durable(cell, epoch, position)
    }
}

impl WakeFlusher {
    pub fn new() -> Self {
        Self::default()
    }

    /// Publish exactly the identity captured at the committed source. An old
    /// PUT can finish after retirement, but can only recreate an obsolete key.
    pub(crate) async fn publish(
        &self,
        bucket: &Bucket,
        cell: &str,
        alarm: AlarmSnapshot,
    ) -> anyhow::Result<()> {
        if alarm.at_ms().is_none() {
            return Ok(());
        }
        anyhow::ensure!(
            alarm.source().is_some_and(|source| source.id.epoch > 0)
                && alarm.at_ms().is_some_and(|at| at >= 0),
            "armed alarm has no committed wake identity"
        );
        let publication = self.core.lock().unwrap().publication(cell, alarm);
        let Some(publication) = publication else {
            return Ok(());
        };
        #[cfg(all(test, celld_internal_tests))]
        let publication = if self
            .reuse_identity
            .load(std::sync::atomic::Ordering::Relaxed)
        {
            celld_logic::wake::Publication {
                key: celld_logic::wake::entry_key(
                    alarm.at_ms().unwrap(),
                    cell,
                    PublicationId {
                        epoch: alarm.source().unwrap().id.epoch,
                        sequence: 1,
                    },
                ),
                alarm,
            }
        } else {
            publication
        };
        let body = serde_json::to_vec(&serde_json::json!({
            "format": 2, "cell": cell, "due_ms": alarm.at_ms(),
            "identity": alarm.source().unwrap().id.to_string(),
        }))?;
        bucket.put(&publication.key, body).await?;
        PUBLISHED.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.core.lock().unwrap().confirm(cell, alarm);
        Ok(())
    }

    /// Bind the durability wait to the original writer and source snapshot.
    /// The equality check rejects queued observations from a replaced runtime.
    /// A subsequent arm is safe: this certificate cannot retire its larger ID.
    pub(crate) async fn maintain(
        &self,
        bucket: &Bucket,
        cell: &str,
        alarm: AlarmSnapshot,
        host: &impl AlarmHost,
        ownership: &crate::actor::Ownership,
        node: &str,
    ) -> anyhow::Result<()> {
        let Some(source) = alarm.source() else {
            tracing::debug!(%cell, "wake maintenance has no resident source; awaiting discovery");
            return Ok(());
        };
        if self
            .settled
            .lock()
            .unwrap()
            .get(cell)
            .is_some_and(|id| *id >= source.id)
        {
            return Ok(());
        }
        if !host.alarm_snapshot(cell)?.same_installation(alarm) {
            return Ok(());
        }
        self.publish(bucket, cell, alarm).await?;
        let (durable, _) = host
            .prove_alarm(cell, source.id.epoch, source.position)
            .await?;
        anyhow::ensure!(durable >= source.position, "wake retirement proof is short");
        let owner = ownership
            .read_owner(cell)
            .await
            .map_err(|_| anyhow::anyhow!("wake retirement ownership read failed"))?;
        anyhow::ensure!(
            owner.is_some_and(|owner| {
                owner.epoch == source.id.epoch && owner.node.as_deref() == Some(node)
            }),
            "wake retirement lost writer authority"
        );
        let proof = RetirementProof(Retirement {
            id: source.id,
            at_ms: alarm.at_ms(),
        });
        let previous = publish_retirement(bucket, cell, &proof).await?;
        // Normal churn must not wait behind the fleet's bounded LIST cursor.
        // The same durable proof authorizes these exact immutable names. This
        // advisory batch can be lost or cancelled without blocking later arms.
        let mut obsolete: BTreeSet<_> = self
            .core
            .lock()
            .unwrap()
            .take_retired(cell, proof.0)
            .into_iter()
            .collect();
        if let Some(previous) = previous {
            if let Some(at_ms) = previous.at_ms.filter(|_| proof.0.retires(previous.id)) {
                obsolete.insert(celld_logic::wake::entry_key(at_ms, cell, previous.id));
            }
        }
        for key in obsolete {
            if let Err(error) = bucket.delete(&key).await {
                warn!(%cell, %key, %error, "wake eager entry delete failed; collector will retry");
            }
        }
        let mut settled = self.settled.lock().unwrap();
        let id = settled.entry(cell.to_string()).or_insert(source.id);
        *id = (*id).max(source.id);
        Ok(())
    }

    pub fn covered(&self, cell: &str, alarm: AlarmSnapshot) -> bool {
        self.core.lock().unwrap().covered(cell, alarm)
    }

    pub fn forget(&self, cell: &str) {
        self.core.lock().unwrap().forget(cell);
        self.settled.lock().unwrap().remove(cell);
    }

    // Reuse a retired name at the actual PUT boundary, so the independent
    // store observer must catch a later DELETE destroying acknowledged work.
    #[cfg(all(test, celld_internal_tests))]
    pub(crate) fn reuse_publication_identity_for_tooth(&self) {
        self.reuse_identity
            .store(true, std::sync::atomic::Ordering::Relaxed);
    }
}

// Only `maintain` constructs this after all three remote proofs. A bare
// boolean from an alarm notification cannot authorize destructive cleanup.
struct RetirementProof(Retirement);

fn retirement_key(cell: &str) -> String {
    format!("wake/retired/{cell}.json")
}

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct RetirementRecord {
    format: u8,
    identity: String,
    at_ms: Option<i64>,
}

impl RetirementRecord {
    fn decode(bytes: &[u8]) -> anyhow::Result<Retirement> {
        let record: Self = serde_json::from_slice(bytes)?;
        anyhow::ensure!(record.format == 2, "unsupported wake retirement format");
        let id = PublicationId::parse(&record.identity)
            .ok_or_else(|| anyhow::anyhow!("invalid wake retirement identity"))?;
        anyhow::ensure!(
            id.epoch > 0 && record.at_ms.is_none_or(|at| at >= 0),
            "invalid wake retirement record"
        );
        Ok(Retirement {
            id,
            at_ms: record.at_ms,
        })
    }
}

async fn publish_retirement(
    bucket: &Bucket,
    cell: &str,
    proof: &RetirementProof,
) -> anyhow::Result<Option<Retirement>> {
    let retirement = proof.0;
    let key = retirement_key(cell);
    let body = serde_json::to_vec(&RetirementRecord {
        format: 2,
        identity: retirement.id.to_string(),
        at_ms: retirement.at_ms,
    })?;
    // Each retry retains the same source identity. An ambiguous CAS can have
    // applied; reading it back is sufficient, without reassigning its token
    // to current intent or falling back to an unconditional overwrite.
    for _ in 0..3 {
        let observed = bucket.get(&key).await?;
        let previous = observed
            .as_ref()
            .map(|(bytes, _)| RetirementRecord::decode(bytes))
            .transpose()?;
        if let Some(old) = previous {
            if old.id == retirement.id {
                anyhow::ensure!(
                    old == retirement,
                    "wake identity reused for a different alarm"
                );
                return Ok(previous);
            }
            if old.id > retirement.id {
                return Ok(previous);
            }
        }
        let token = observed.as_ref().map(|(_, token)| token.as_str());
        if bucket.put_cas(&key, body.clone(), token).await?.is_some() {
            return Ok(previous);
        }
    }
    anyhow::bail!("wake retirement CAS remained contended")
}

/// One bounded pass through the provider's opaque LIST continuation token.
/// Keep the next token only on success, and wrap after the last page: a late
/// PUT can appear behind any cursor, even after a successful DELETE.
#[derive(Default)]
pub(crate) struct Collector {
    cursor: Option<String>,
}

impl Collector {
    pub(crate) async fn pass(&mut self, bucket: &Bucket) -> anyhow::Result<Vec<(String, i64)>> {
        const PAGE_SIZE: usize = 128;
        const CONCURRENCY: usize = 8;
        let now_ms = crate::asyncrt::wall_ms();
        let page = match bucket
            .objects_page(ENTRY_PREFIX, self.cursor.clone(), PAGE_SIZE)
            .await
        {
            Ok(page) => page,
            Err(error) => {
                // Provider tokens can expire. Retrying the same invalid token
                // forever would make a finite interruption strand all cleanup.
                self.cursor = None;
                return Err(error);
            }
        };
        let mut cells: BTreeMap<String, Vec<(String, celld_logic::wake::ListedEntry)>> =
            BTreeMap::new();
        for object in page.objects {
            let key = object.location.to_string();
            if let Some(entry) = parse_entry_key(&key) {
                cells
                    .entry(entry.cell.clone())
                    .or_default()
                    .push((key, entry));
            }
        }
        let mut pending = stream::iter(cells)
            .map(|(cell, entries)| async move {
                let record = match bucket.get(&retirement_key(&cell)).await {
                    Ok(Some((bytes, _))) => match RetirementRecord::decode(&bytes) {
                        Ok(record) => Some(record),
                        Err(error) => {
                            warn!(%cell, %error, "wake retirement record rejected");
                            return None;
                        }
                    },
                    Ok(None) => None,
                    Err(error) => {
                        warn!(%cell, %error, "wake retirement read failed");
                        return None;
                    }
                };
                let mut refresh = None;
                for (key, entry) in entries {
                    if record.is_some_and(|record| record.retires(entry.id)) {
                        // No mutation completion changes eligibility. Failure,
                        // timeout, or task cancellation is retried by another LIST.
                        if let Err(error) = bucket.delete(&key).await {
                            warn!(%cell, %key, %error, "wake obsolete entry delete failed");
                        }
                    } else if entry.minute_ms <= now_ms {
                        // Even a matching certificate can trail an unreported
                        // consume. A bounded truth refresh also repairs that cut
                        // after the former owner and its callback inventory vanish.
                        // Future entries wait until their minute: refreshing them
                        // now would reactivate every sleeping cell on each sweep.
                        refresh = Some(refresh.unwrap_or(entry.minute_ms).min(entry.minute_ms));
                    }
                }
                refresh.map(|minute| (cell, minute))
            })
            .buffer_unordered(CONCURRENCY);
        let mut refresh = Vec::new();
        while let Some(cell) = pending.next().await {
            if let Some(cell) = cell {
                refresh.push(cell);
            }
        }
        self.cursor = page.page_token;
        Ok(refresh)
    }
}

#[cfg(all(test, not(celld_internal_tests)))]
mod waker_role_tests {
    use super::*;

    fn with_bucket(test: impl AsyncFnOnce(Bucket)) {
        let root = tempfile::tempdir().unwrap();
        let bucket = Bucket::open_dev(&root.path().join("objects.sqlite3")).unwrap();
        crate::asyncrt::unit_test_runtime().block_on(test(bucket));
    }

    #[test]
    fn a_node_gives_back_only_its_own_role() {
        with_bucket(async |bucket| {
            let now = crate::asyncrt::wall_ms();
            release_waker(&bucket, "a").await;
            assert!(bucket.get(WAKER_KEY).await.unwrap().is_none());

            assert!(try_hold_waker(&bucket, "a", now, 60_000).await);
            release_waker(&bucket, "b").await;
            assert!(!try_hold_waker(&bucket, "b", now, 60_000).await);

            release_waker(&bucket, "a").await;
            assert!(try_hold_waker(&bucket, "b", now, 60_000).await);
            release_waker(&bucket, "a").await;
            assert!(!try_hold_waker(&bucket, "a", now, 60_000).await);
        });
    }

    #[test]
    fn the_role_of_a_dead_node_is_free_and_that_of_a_live_one_is_not() {
        with_bucket(async |bucket| {
            let now = crate::asyncrt::wall_ms();
            let lease = |expires: i64| format!("{{\"node\":\"a\",\"expires_ms\":{expires}}}");
            let write = async |expires| {
                let body = lease(expires).into_bytes();
                bucket.put("nodes/a.json", body).await.unwrap();
            };
            assert!(try_hold_waker(&bucket, "a", now, 60_000).await);
            write(now + 5_000).await;
            assert!(!take_waker(&bucket, "b", now, 60_000).await);
            bucket.put("nodes/a.json", b"?".to_vec()).await.unwrap();
            assert!(!take_waker(&bucket, "b", now, 60_000).await);

            write(now - 1).await;
            assert!(!try_hold_waker(&bucket, "b", now, 60_000).await);
            assert!(take_waker(&bucket, "b", now, 60_000).await);
            // The holder was alive after all.
            assert!(!try_hold_waker(&bucket, "a", now, 60_000).await);
        });
    }

    /// The scans end while a renewal can be on its way. The store can apply it
    /// after the release.
    #[test]
    fn a_renewal_that_lands_late_does_not_take_the_role_again() {
        with_bucket(async |bucket| {
            let now = crate::asyncrt::wall_ms();
            assert!(try_hold_waker(&bucket, "a", now, 60_000).await);
            let (_, read_before) = bucket.get(WAKER_KEY).await.unwrap().unwrap();
            release_waker(&bucket, "a").await;

            let renewal = format!("{{\"node\":\"a\",\"expires_ms\":{}}}", now + 60_000);
            let late = bucket
                .put_cas(WAKER_KEY, renewal.into_bytes(), Some(&read_before))
                .await;
            assert!(late.unwrap().is_none());
            assert!(try_hold_waker(&bucket, "b", now, 60_000).await);
        });
    }
}

#[cfg(all(test, not(celld_internal_tests)))]
mod known_owners_tests {
    use super::*;

    /// A periodic alarm of a live node costs the elected waker no read before it
    /// rings. One that is late, or whose owner has died, is read again.
    #[test]
    fn an_owner_is_read_again_when_its_node_died_or_its_alarm_is_late() {
        const NOW: i64 = 120_000;
        let entries = |ms| {
            ["mine", "theirs"]
                .map(|cell| (cell.to_string(), ms))
                .to_vec()
        };
        let live = |nodes: &[&str]| nodes.iter().map(|node| node.to_string()).collect();
        let both: BTreeSet<_> = live(&["me", "peer"]);
        let known = || {
            let owners = [("mine", "me"), ("theirs", "peer")];
            KnownOwners(owners.map(|(cell, node)| (cell.into(), node.into())).into())
        };

        let mut owners = known();
        for _ in 0..3 {
            let (hint, read) = owners.split("me", &both, entries(NOW + 1), NOW);
            assert_eq!(hint, [("mine".to_string(), NOW + 1)]);
            assert_eq!(read, []);
        }
        let (hint, read) = owners.split("me", &both, entries(NOW), NOW);
        assert_eq!((hint, read), (vec![], entries(NOW)));

        let (_, read) = known().split("me", &live(&["me"]), entries(NOW + 1), NOW);
        assert_eq!(read, [("theirs".to_string(), NOW + 1)]);
        // A cell without an entry in one pass is forgotten.
        let mut owners = known();
        owners.split("me", &both, Vec::new(), NOW);
        assert_eq!(owners.split("me", &both, entries(NOW + 1), NOW).1.len(), 2);
    }
}
