// Copyright 2026 Deno Land Inc. Apache-2.0 license.
// Adapted from Cello (https://github.com/ryuzcorp/cello), Copyright 2026 Ryuz Corp., Apache-2.0.

//! Immutable alarm publications and the retirement frontier, without I/O.
//!
//! A committed installation owns one key for its entire lifetime. Cleanup
//! only deletes identities below a proved SQLite frontier, so an unresolved
//! old DELETE cannot name a later installation. LIST, rather than successful
//! callbacks, supplies the cleanup inventory after a lost response or restart.
use super::Ms;
use std::collections::{BTreeMap, HashMap};

/// A SQLite writer epoch and its persistent, non-repeating alarm sequence.
/// A publication always belongs to a positive ownership epoch. A listed
/// migration seed uses zero and is older than every real installation.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct PublicationId {
    pub epoch: u64,
    pub sequence: u64,
}

impl std::fmt::Display for PublicationId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:016x}-{:016x}", self.epoch, self.sequence)
    }
}

impl PublicationId {
    pub fn parse(value: &str) -> Option<Self> {
        let (epoch, sequence) = value.split_once('-')?;
        if epoch.len() != 16 || sequence.len() != 16 {
            return None;
        }
        let id = Self {
            epoch: u64::from_str_radix(epoch, 16).ok()?,
            sequence: u64::from_str_radix(sequence, 16).ok()?,
        };
        (id.epoch > 0 && id.to_string() == value).then_some(id)
    }
}

/// The write position and publication identity sampled from one committed
/// SQLite connection. A mailbox must carry this value, not sample it again.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AlarmSource {
    pub id: PublicationId,
    pub position: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AlarmSnapshot {
    at_ms: Option<Ms>,
    source: Option<AlarmSource>,
}

impl AlarmSnapshot {
    pub fn without_wake(at_ms: Option<Ms>) -> Self {
        Self {
            at_ms,
            source: None,
        }
    }

    pub fn committed(at_ms: Option<Ms>, source: AlarmSource) -> Self {
        Self {
            at_ms,
            source: Some(source),
        }
    }

    pub fn at_ms(self) -> Option<Ms> {
        self.at_ms
    }

    pub fn source(self) -> Option<AlarmSource> {
        self.source
    }

    /// Other SQLite writes can advance a position without installing an alarm.
    pub fn same_installation(self, other: Self) -> bool {
        self.at_ms == other.at_ms && self.source.map(|s| s.id) == other.source.map(|s| s.id)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Publication {
    pub key: String,
    pub alarm: AlarmSnapshot,
}

/// A projection of durable SQLite truth. The executor must prove replication,
/// ownership, and replacement publication before it writes this certificate.
/// A stale certificate is conservative: it protects every later identity,
/// including an installation whose PUT is still in progress.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Retirement {
    pub id: PublicationId,
    pub at_ms: Option<Ms>,
}

impl Retirement {
    pub fn retires(self, candidate: PublicationId) -> bool {
        candidate < self.id || (candidate == self.id && self.at_ms.is_none())
    }
}

/// A bounded cache of confirmed publications. Recent keys allow eager cleanup
/// even when observations coalesce. LIST remains the complete inventory after
/// overflow, cancellation, lost responses, or restart; no arm waits for DELETE.
#[derive(Default)]
pub struct WakeCore {
    confirmed: HashMap<String, BTreeMap<PublicationId, AlarmSnapshot>>,
}

impl WakeCore {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn publication(&self, cell: &str, alarm: AlarmSnapshot) -> Option<Publication> {
        let due_ms = alarm.at_ms?;
        let source = alarm.source?;
        if due_ms < 0 || source.id.epoch == 0 || self.covered(cell, alarm) {
            return None;
        }
        Some(Publication {
            key: entry_key(due_ms, cell, source.id),
            alarm,
        })
    }

    /// A completion never replaces a newer installation's cache entry.
    pub fn confirm(&mut self, cell: &str, alarm: AlarmSnapshot) {
        let Some(source) = alarm.source else { return };
        if alarm.at_ms.is_some() {
            // A stalled durability proof must not accumulate an unbounded
            // queue. Retain the newest identities, including current coverage.
            const RECENT_PUBLICATIONS: usize = 32;
            let recent = self.confirmed.entry(cell.to_string()).or_default();
            recent.insert(source.id, alarm);
            while recent.len() > RECENT_PUBLICATIONS {
                recent.pop_first();
            }
        }
    }

    pub fn covered(&self, cell: &str, alarm: AlarmSnapshot) -> bool {
        alarm.at_ms.is_some()
            && alarm.source.is_some()
            && self
                .confirmed
                .get(cell)
                .and_then(|recent| recent.last_key_value())
                .is_some_and(|(_, confirmed)| confirmed.same_installation(alarm))
    }

    /// Drain only identities below the proven frontier. Forgetting a candidate
    /// before its DELETE finishes is safe because the collector can rediscover it.
    pub fn take_retired(&mut self, cell: &str, retirement: Retirement) -> Vec<String> {
        let mut keys = Vec::new();
        if let Some(recent) = self.confirmed.get_mut(cell) {
            recent.retain(|id, alarm| {
                if retirement.retires(*id) {
                    keys.push(entry_key(alarm.at_ms.unwrap(), cell, *id));
                    false
                } else {
                    true
                }
            });
        }
        keys
    }

    pub fn forget(&mut self, cell: &str) {
        self.confirmed.remove(cell);
    }
}

/// Civil date from days since 1970-01-01 (Howard Hinnant's algorithm).
pub(crate) fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (yoe + era * 400 + i64::from(m <= 2), m, d)
}

/// The time bucket a due timestamp falls in: minute precision, UTC,
/// lexicographically ordered so the waker LISTs due buckets in order.
fn minute_bucket(due_ms: i64) -> String {
    let mins = due_ms.div_euclid(60_000);
    let (y, mo, d) = civil_from_days(mins.div_euclid(1440));
    let m = mins.rem_euclid(1440);
    format!("{y:04}-{mo:02}-{d:02}T{:02}:{:02}", m / 60, m % 60)
}

fn days_from_civil(y: i64, m: u32, d: u32) -> i128 {
    // `i128` throughout: a bucket year past ~292 million still converts to
    // a day count, and the parser below must reject the unrepresentable
    // millisecond value with `None` rather than wrap.
    let y = i128::from(y) - i128::from(m <= 2);
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let mp = i128::from(if m > 2 { m - 3 } else { m + 9 });
    let doy = (153 * mp + 2) / 5 + i128::from(d) - 1;
    era * 146_097 + yoe * 365 + yoe / 4 - yoe / 100 + doy - 719_468
}

/// The due-minute floor a `YYYY-MM-DDTHH:MM` bucket names, in ms.
///
/// The year is at least four digits (`minute_bucket` pads with `{y:04}`),
/// so years past 9999 run longer than 16 chars. The shape is therefore
/// split on its separators instead of read at fixed indices; everything
/// else keeps the old strictness (four-or-more-digit year, two-digit
/// month/day/hour/minute, ASCII digits only), and the round-trip check
/// below still rejects impossible dates like February 30th.
fn parse_minute(minute: &str) -> Option<i64> {
    let (date, time) = minute.split_once('T')?;
    let h = two_digits(time.get(0..2)?)?;
    if time.get(2..3)? != ":" {
        return None;
    }
    let mi = two_digits(time.get(3..5)?)?;
    if time.len() != 5 || !(0..24).contains(&h) || !(0..60).contains(&mi) {
        return None;
    }
    let (year_month, d) = date.rsplit_once('-')?;
    let (year, mo) = year_month.rsplit_once('-')?;
    let mo = two_digits(mo)?;
    let d = two_digits(d)?;
    if !(1..=12).contains(&mo) || !(1..=31).contains(&d) {
        return None;
    }
    let digits = year.strip_prefix('-').unwrap_or(year);
    if digits.is_empty() || year.len() < 4 || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let y: i64 = year.parse().ok()?;
    let ms = (days_from_civil(y, mo as u32, d as u32) * 1440 + i128::from(h) * 60 + i128::from(mi))
        * 60_000;
    let ms = i64::try_from(ms).ok()?;
    (minute_bucket(ms) == minute).then_some(ms)
}

/// Exactly two ASCII digits. `str::parse` would take a leading `+`, which no
/// bucket the waker writes ever contains.
fn two_digits(text: &str) -> Option<i64> {
    if text.len() == 2 && text.bytes().all(|b| b.is_ascii_digit()) {
        text.parse().ok()
    } else {
        None
    }
}

pub const ENTRY_PREFIX: &str = "wake/entries/";

pub fn entry_key(due_ms: i64, cell: &str, id: PublicationId) -> String {
    format!("{ENTRY_PREFIX}{}/{cell}/{id}", minute_bucket(due_ms))
}

/// An offline inventory hint, never an alarm installation. Its distinct name
/// cannot collide with a writer or be removed by a legacy minute-key DELETE.
pub fn migration_seed_key(cell: &str) -> String {
    format!("{ENTRY_PREFIX}1970-01-01T00:00/{cell}/migration")
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListedEntry {
    pub minute_ms: i64,
    pub cell: String,
    pub id: PublicationId,
}

/// Reject malformed identities and scopes before they can reach ownership.
pub fn parse_entry_key(key: &str) -> Option<ListedEntry> {
    let rest = key.strip_prefix(ENTRY_PREFIX)?;
    let mut parts = rest.split('/');
    let minute = parts.next()?;
    let cell = parts.next()?;
    let identity = parts.next()?;
    let id = if identity == "migration" && minute == "1970-01-01T00:00" {
        PublicationId {
            epoch: 0,
            sequence: 0,
        }
    } else {
        PublicationId::parse(identity)?
    };
    if parts.next().is_some() || !crate::cell::valid_cell_scope(cell) {
        return None;
    }
    Some(ListedEntry {
        minute_ms: parse_minute(minute)?,
        cell: cell.to_string(),
        id,
    })
}

pub fn parse_minute_prefix(prefix: &str) -> Option<i64> {
    parse_minute(prefix.strip_prefix(ENTRY_PREFIX)?.trim_end_matches('/'))
}

/// The peers that this node saw alive, and until when their leases were valid.
///
/// It learns only from samples that the node reads for other reasons, and names
/// each death once: a record that is expired when it is first seen, or that
/// stays in the bucket afterwards, is not news.
#[derive(Default)]
pub struct PeerLeases(BTreeMap<String, u64>);

impl PeerLeases {
    /// Fold in a sample that was taken at `view_ms`, and return the peers whose
    /// leases have ended since the last one. A sample is judged at its own time:
    /// its leases are copies, which age while the nodes renew.
    pub fn ended(
        &mut self,
        node: &str,
        view_ms: u64,
        peers: &[super::CapacityPeer],
    ) -> Vec<String> {
        for peer in peers {
            if peer.node != node && peer.expires_ms > view_ms {
                let expires_ms = self.0.entry(peer.node.clone()).or_default();
                *expires_ms = peer.expires_ms.max(*expires_ms);
            }
        }
        let mut ended = Vec::new();
        self.0.retain(|peer, expires_ms| {
            let valid = *expires_ms > view_ms;
            if !valid {
                ended.push(peer.clone());
            }
            valid
        });
        ended
    }
}

/// Whether `node` looks for the alarms of a peer that has died. The node with
/// the waker role does. The dead one can have had the role, so the first of the
/// live nodes does too, and takes it then. No other node scans, or a large fleet
/// would do it all at once.
pub fn scans_for_the_dead(
    node: &str,
    has_role: bool,
    view_ms: u64,
    peers: &[super::CapacityPeer],
) -> bool {
    let live = peers
        .iter()
        .filter(|peer| peer.expires_ms > view_ms && !peer.draining);
    has_role || live.map(|peer| peer.node.as_str()).min() == Some(node)
}

const MINUTE_MS: Ms = 60_000;

/// When the wake scan of `node` runs next.
///
/// Entries are filed under the minute in which they come due. With a tick of
/// whole minutes, as the default is, the scan runs shortly before a minute
/// begins, so that one listing of that minute finds every alarm in it before it
/// is due. The time that it is early covers the scan and the start of the
/// cells, and differs from node to node, so that a fleet does not list at once.
pub fn next_scan_ms(node: &str, now_ms: Ms, tick_ms: Ms) -> Ms {
    if tick_ms % MINUTE_MS != 0 {
        return now_ms.saturating_add(tick_ms);
    }
    let spread = node.bytes().fold(0_i64, |spread, byte| {
        (spread * 31 + i64::from(byte)) % SCAN_SPREAD_MS
    });
    let early = SCAN_EARLY_MS + spread;
    let next = ((now_ms + early).div_euclid(tick_ms) + 1)
        .saturating_mul(tick_ms)
        .saturating_sub(early);
    // A timer can end a moment early, and must not run the same scan again.
    if next - now_ms < 1_000 {
        next.saturating_add(tick_ms)
    } else {
        next
    }
}

const SCAN_EARLY_MS: Ms = 5_000;
const SCAN_SPREAD_MS: Ms = 10_000;

/// The last minute that a scan opens when the next one runs at `next_scan_ms`:
/// whatever comes due before that one has listed its entries belongs to this
/// one. Less than [`SCAN_EARLY_MS`], or each minute would be opened twice.
pub fn scan_horizon_ms(next_scan_ms: Ms) -> Ms {
    next_scan_ms.saturating_add(2_000)
}

/// Whether an alarm at `at_ms`, for which a node holds a timer, needs no hint
/// for the entry of `entry_ms`. The timer rings it within the minute of the
/// entry, and a hint would only start the cell earlier.
pub fn timer_covers_entry(at_ms: Ms, entry_ms: Ms, now_ms: Ms) -> bool {
    at_ms > now_ms && at_ms < entry_ms.saturating_add(MINUTE_MS)
}

/// May this node take the singleton waker-role lease — because it already holds
/// it, or the current holder's lease has expired? An exactly-expired lease MUST
/// be claimable (`<=`, not `<`): the waker is a SINGLE role, so a claim that
/// stalls on the boundary leaves every evicted cell's alarm unwoken until
/// some other node happens to reclaim.
pub fn waker_may_claim(held_by_us: bool, expires_ms: Ms, now_ms: Ms) -> bool {
    held_by_us || expires_ms <= now_ms
}

/// The elected waker's decision for one due entry once it has read the
/// cell's owner record: does this node need to send the `Fleet` hint?
///
/// A live owner fires its own alarms. A resident cell fires from the owner's
/// timer, and a dormant one wakes from the owner's own due scan, which sends
/// it an `Owned` hint. The elected waker's hint is for everything else: a
/// cell nobody owns, a cell whose owner's lease has run out, and a cell this
/// node owns itself. Hinting a live owner's cell risks nothing (the core never
/// steals), but it costs the elected node an activation permit and an owner
/// read per entry, for the whole fleet's due set, every tick.
pub fn elected_hint_needed(owner: Option<&str>, node: &str, owner_live: bool) -> bool {
    match owner {
        None => true,
        Some(owner) if owner == node => true,
        Some(_) => !owner_live,
    }
}
