// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! One loop looks after everything that a node has not brought to its end: cells that do
//! not open, lost cells without a name, and old cases.
//!
//! What happens to a cell only makes a note here, so no request waits for the bucket.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use celld_logic::log_tier::LogState;
use futures_util::StreamExt as _;
use tracing::{error, warn};

use super::{bookmark, point_of, read, setting, Stored, PREFIX};
use super::{Certainty, Event, Kind, Look, Reason, Row, Work, CLOCKS_MS, PAGE, TOGETHER};
use crate::asyncrt::mono_ms;
use crate::bucket::Bucket;
use crate::cell_history::History;
use crate::ownership_store::{load_node_lease, now_ms, BucketOwnership};

/// How many cells that do not open a node keeps an eye on.
const MOST: usize = 1000;
/// Between two looks at a cell without a case.
const TICK_MS: u64 = 10_000;
/// Between two looks at a cell with an open case, and between two tries of anything
/// else: at first, and at most.
const PAUSE_MS: (u64, u64) = (60_000, 600_000);
/// A cell that has not failed for this long is not known to be closed.
pub(super) const FORGET_MS: u64 = 600_000;
/// Two looks this far apart have to see the same gap.
const SECOND_LOOK: Duration = Duration::from_millis(if cfg!(test) { 1 } else { 2_000 });
/// Between two passes over all cases.
const SWEEP_MS: u64 = 3_600_000;

#[derive(Default)]
pub struct Watch {
    cells: Mutex<BTreeMap<String, Trouble>>,
    /// What was not written about a loss in time, and when the cells could open.
    /// It stays here until it is written.
    pub(super) late: Mutex<Vec<(Event, Work, u64)>>,
    news: tokio::sync::Notify,
    /// How far a test has moved the clock.
    #[cfg(test)]
    pub(super) ahead_ms: std::sync::atomic::AtomicU64,
}

/// A cell that did not open.
#[derive(Clone, Debug)]
struct Trouble {
    since_ms: u64,
    failed_ms: u64,
    next_look_ms: u64,
    pause_ms: u64,
    /// What came since the last look.
    failed: bool,
    opened: bool,
    has_case: bool,
    /// A look is under way, and can write a case.
    looking: bool,
}

impl Watch {
    fn now(&self) -> u64 {
        #[cfg(test)]
        return mono_ms() + self.ahead_ms.load(std::sync::atomic::Ordering::Relaxed);
        #[cfg(not(test))]
        mono_ms()
    }

    /// `cell` did not open here.
    pub(crate) fn failed(&self, cell: &str) {
        let now = self.now();
        self.note(cell, |trouble| {
            trouble.failed_ms = now;
            (trouble.failed, trouble.opened) = (true, false);
        });
    }

    /// `cell` has opened here.
    pub(crate) fn opened(&self, cell: &str) {
        let mut cells = self.cells.lock().unwrap();
        let Some(trouble) = cells.get_mut(cell) else {
            return;
        };
        if trouble.has_case || trouble.looking {
            (trouble.failed, trouble.opened) = (false, true);
            trouble.next_look_ms = 0;
            self.news.notify_one();
        } else {
            cells.remove(cell);
        }
    }

    pub(super) fn is_late(&self) -> bool {
        !self.late.lock().unwrap().is_empty()
    }

    pub(super) fn later(&self, event: Event, work: Work, opened_ms: u64) {
        self.late.lock().unwrap().push((event, work, opened_ms));
        self.news.notify_one();
    }

    #[cfg(test)]
    pub(super) fn is_empty(&self) -> bool {
        self.cells.lock().unwrap().is_empty()
    }

    fn note(&self, cell: &str, change: impl FnOnce(&mut Trouble)) {
        let mut cells = self.cells.lock().unwrap();
        if cells.len() < MOST || cells.contains_key(cell) {
            let now = self.now();
            change(cells.entry(cell.to_string()).or_insert_with(|| Trouble {
                since_ms: now,
                failed_ms: now,
                next_look_ms: 0,
                pause_ms: PAUSE_MS.0,
                failed: false,
                opened: false,
                has_case: false,
                looking: false,
            }));
            self.news.notify_one();
        }
    }

    /// Take what is to be looked at now, and forget what is over.
    fn due(&self) -> Vec<(String, Trouble)> {
        let now = self.now();
        let mut due = Vec::new();
        self.cells.lock().unwrap().retain(|cell, trouble| {
            let over = now.saturating_sub(trouble.failed_ms) >= FORGET_MS;
            if !trouble.has_case && !trouble.failed && over {
                return false;
            }
            if (trouble.failed || trouble.has_case) && now >= trouble.next_look_ms {
                due.push((cell.clone(), trouble.clone()));
                trouble.next_look_ms = match trouble.has_case {
                    true => now + trouble.pause_ms,
                    false => now + TICK_MS,
                };
                trouble.pause_ms = (trouble.pause_ms * 2).min(PAUSE_MS.1);
                (trouble.failed, trouble.opened) = (false, false);
                trouble.looking = true;
            }
            true
        });
        due
    }

    fn looked(&self, cell: &str, has_case: bool) {
        let mut cells = self.cells.lock().unwrap();
        let Some(trouble) = cells.get_mut(cell) else {
            return;
        };
        if has_case && !trouble.has_case {
            trouble.pause_ms = PAUSE_MS.0;
            // It can have opened during the look, which then wrote a case too late.
            trouble.next_look_ms = match trouble.opened {
                true => 0,
                false => self.now() + PAUSE_MS.0,
            };
        }
        let ended = (trouble.has_case || trouble.opened) && !has_case;
        (trouble.has_case, trouble.looking) = (has_case, false);
        if ended && !trouble.failed {
            cells.remove(cell);
        }
    }
}

/// Something that is tried again after a pause, and after a longer one each time.
struct Again {
    next_ms: u64,
    pause_ms: u64,
}

impl Again {
    fn new() -> Self {
        let pause_ms = PAUSE_MS.0;
        Self {
            next_ms: 0,
            pause_ms,
        }
    }

    fn is_due(&self) -> bool {
        mono_ms() >= self.next_ms
    }

    fn failed(&mut self) {
        self.next_ms = mono_ms() + self.pause_ms;
        self.pause_ms = (self.pause_ms * 2).min(PAUSE_MS.1);
    }

    fn done(&mut self, next_after_ms: u64) {
        self.next_ms = mono_ms() + next_after_ms;
        self.pause_ms = PAUSE_MS.0;
    }
}

/// Runs as long as the node. `is_open` tells whether a cell is open here.
pub async fn run(ownership: Arc<BucketOwnership>, is_open: impl Fn(&str) -> bool + Send + Sync) {
    let watch = ownership.watch();
    let (mut sweeps, mut names) = (Again::new(), Again::new());
    loop {
        if sweeps.is_due() {
            match sweep(&ownership).await {
                Ok(()) => sweeps.done(SWEEP_MS),
                Err(error) => {
                    warn!(error = format!("{error:#}"), "the cases were not swept");
                    sweeps.failed();
                }
            }
        }
        let after_ms = setting("CELLD_LOSS_UNAVAILABLE_MS", 120_000);
        look_at_all(&ownership, &is_open, after_ms).await;
        if names.is_due() {
            match write_the_late(&ownership).await {
                true => names.done(0),
                false => names.failed(),
            }
        }
        let tick = Duration::from_millis(TICK_MS);
        let _ = crate::asyncrt::timeout(tick, watch.news.notified()).await;
    }
}

pub(super) async fn look_at_all(
    ownership: &BucketOwnership,
    is_open: &(impl Fn(&str) -> bool + Sync),
    after_ms: u64,
) {
    let watch = ownership.watch();
    let looks = watch
        .due()
        .into_iter()
        .map(|(cell, mut trouble)| async move {
            // Another node can have opened it, and then this one, before it knew of the case.
            trouble.opened |= !trouble.failed && is_open(&cell);
            let lasts = watch.now().saturating_sub(trouble.since_ms) >= after_ms;
            match look(ownership, &cell, &trouble, lasts).await {
                Ok(has_case) => watch.looked(&cell, has_case),
                Err(error) => {
                    let error = format!("{error:#}");
                    warn!(cell, error, "a cell that did not open was not looked at");
                    let mut cells = watch.cells.lock().unwrap();
                    match cells.get_mut(&cell) {
                        Some(now) if now.has_case => {
                            now.opened |= trouble.opened && !now.failed;
                            now.looking = false;
                        }
                        // Without the bucket no cell opens, and that is not about this one.
                        _ => drop(cells.remove(&cell)),
                    }
                }
            }
        });
    let looks = futures_util::stream::iter(looks).buffer_unordered(TOGETHER);
    looks.collect::<Vec<()>>().await;
}

/// Write what keeps the cell closed, and resolve what does not any more. True while it
/// has an open case of a cell that does not open.
async fn look(
    ownership: &BucketOwnership,
    cell: &str,
    trouble: &Trouble,
    lasts: bool,
) -> anyhow::Result<bool> {
    let bucket = ownership.bucket_ref();
    let history = History::read(bucket, cell).await?;
    let owner = super::owner_of(bucket, cell).await?;
    let no_owner = !history.epochs.is_empty() && matches!(owner, Look::Absent);
    // The store has answered twice, so a history that cannot be read is at fault itself.
    let seen = match history.gap().await {
        Ok(Some(gap)) => {
            // A merge can replace objects during a listing.
            crate::asyncrt::sleep(SECOND_LOOK).await;
            let again = History::read(bucket, cell).await?.gap().await;
            Ok(Some(gap).filter(|gap| again.is_ok_and(|again| again == Some(*gap))))
        }
        seen => seen,
    };
    let seen = match (seen, &owner) {
        // The log of the owner before can still have these rows. A node that stops writes
        // some under the cell while earlier ones are only in a bundle.
        (Ok(Some(_)), Look::Owned { node, .. })
            if node != ownership.node() && has_open_log(bucket, node).await? =>
        {
            Ok(None)
        }
        (seen, _) => seen,
    };
    let gap = seen.as_ref().ok().copied().flatten();
    let node = ownership.node();
    let lost = Event::loss(Reason::HistoryGap, cell.to_string(), node);
    let closed = |reason| Event::unavailable(reason, cell, node);
    let write = async |reason| {
        let event = closed(reason);
        event.put(bucket, vec![event.row(cell)]).await
    };
    if trouble.failed && no_owner {
        write(Reason::OwnerRecordMissing).await?;
    } else if let Some(gap) = gap.filter(|_| trouble.failed) {
        let row = Row {
            certainty: Some(Certainty::Proven),
            from: gap.from.map(bookmark),
            to: Some(bookmark(gap.to)),
            ..lost.row(cell)
        };
        lost.put(bucket, vec![row]).await?;
        write(Reason::HistoryGap).await?;
    } else if trouble.failed && lasts {
        write(Reason::CannotOpen).await?;
    }
    let mut has_case = false;
    for event in [
        lost.clone(),
        closed(Reason::HistoryGap),
        closed(Reason::OwnerRecordMissing),
        closed(Reason::CannotOpen),
    ] {
        let held = read(bucket, &event.key(0)).await?;
        let Some((stored, row)) = held.and_then(|(stored, _)| open_row(stored?)) else {
            continue;
        };
        let over = match (event.kind, event.reason) {
            // The cell can also open from an earlier point, and then the rows stay lost.
            (Kind::Loss, _) => match row.to.as_deref().and_then(point_of) {
                Some(to) => {
                    let reach = history.reach(to.epoch, to.txid).await.ok().flatten();
                    reach.is_some_and(|reach| reach.whole == Some(to))
                }
                None => false,
            },
            (_, Reason::OwnerRecordMissing) => {
                trouble.opened || matches!(owner, Look::Owned { .. })
            }
            (_, Reason::HistoryGap) => trouble.opened || matches!(seen, Ok(None)),
            // A cell that writes is open. One that only reads is seen where it is open.
            _ => {
                let last = history.end_before(u64::MAX).and_then(|(_, at)| at);
                trouble.opened || last > Some(stored.time_ms.saturating_add(CLOCKS_MS))
            }
        };
        match over {
            true => event.resolve(bucket, |_| false).await?,
            false => has_case |= event.kind == Kind::Unavailable,
        }
    }
    Ok(has_case)
}

/// Whether the recovery of this node still has rows to put under its cells.
async fn has_open_log(bucket: &Bucket, node: &str) -> anyhow::Result<bool> {
    let lease = load_node_lease(bucket, node).await?;
    let state = lease.and_then(|lease| lease.log_state);
    Ok(state.is_some_and(|state| state != LogState::Sealed))
}

/// The case of an event of one cell, if it is open.
fn open_row(mut stored: Stored) -> Option<(Stored, Row)> {
    let row = stored.rows.pop().filter(|row| !row.resolved)?;
    Some((stored, row))
}

/// Go on with what was not written in time. False: some of it has to be tried again.
pub(super) async fn write_the_late(ownership: &BucketOwnership) -> bool {
    let watch = ownership.watch();
    let mut kept = 0;
    // Only this loop takes something away, so what comes meanwhile is behind it.
    loop {
        let next = watch.late.lock().unwrap().get(kept).cloned();
        let Some((event, work, opened_ms)) = next else {
            return kept == 0;
        };
        match event
            .carry_out(ownership.bucket_ref(), &work, opened_ms)
            .await
        {
            Ok(all) => {
                watch.late.lock().unwrap().remove(kept);
                if !all {
                    error!(
                        source = event.source,
                        "cells have opened before it was known that they can have lost rows; \
                         their loss stays open without a cell"
                    );
                }
            }
            Err(error) => {
                let error = format!("{error:#}");
                error!(
                    source = event.source,
                    error, "the cases of a loss are still not written"
                );
                kept += 1;
            }
        }
    }
}

/// Delete the old cases that are resolved, and take over the open ones that can end by
/// themselves: the node that wrote them may be gone.
pub(super) async fn sweep(ownership: &BucketOwnership) -> anyhow::Result<()> {
    let bucket = ownership.bucket_ref();
    let days = setting("CELLD_LOSS_KEEP_RESOLVED_DAYS", 7);
    let before = now_ms().saturating_sub(days.saturating_mul(86_400_000));
    let mut after: Option<String> = None;
    loop {
        let page = bucket
            .list_page(PREFIX, after.as_deref(), PAGE, None)
            .await?;
        // One after the other: an object can have the cases of many cells.
        for entry in page.objects {
            let Some((Some(stored), _)) = read(bucket, &entry.key).await? else {
                continue;
            };
            let is_old = |row: &Row| row.resolved && row.resolved_ms < Some(before);
            if !stored.unnamed && stored.time_ms < before && stored.rows.iter().all(is_old) {
                // At once: the same can happen again, and that is the same object.
                bucket.delete(&entry.key).await?;
            } else if stored.kind == Kind::Unavailable || stored.reason == Reason::HistoryGap {
                if let Some((stored, _)) = open_row(stored) {
                    let note = |now: &mut Trouble| now.has_case = true;
                    ownership.watch().note(&stored.source, note);
                }
            }
        }
        match page.cursor.filter(|_| page.truncated) {
            Some(next) => after = Some(next),
            None => return Ok(()),
        }
    }
}
