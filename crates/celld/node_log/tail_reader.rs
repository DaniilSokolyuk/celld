// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! Read what a follower holds of a log, one part at a time.

use super::*;

/// How long a reader asks for the next part again before it gives up on the
/// follower. A container that restarts is back within it. What was read stays
/// read, so only the missing part is asked again.
#[cfg(not(test))]
const PART_RETRY: std::time::Duration = std::time::Duration::from_secs(30);
#[cfg(test)]
const PART_RETRY: std::time::Duration = std::time::Duration::from_secs(2);
const PART_RETRY_PAUSE: std::time::Duration = std::time::Duration::from_secs(1);

/// A follower from before the retained range. Its entries prove nothing.
#[derive(Debug)]
pub(super) struct LegacyTail;

impl std::fmt::Display for LegacyTail {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("the follower returned a legacy tail without range evidence")
    }
}

impl std::error::Error for LegacyTail {}

pub(super) struct TailReader {
    node: String,
    addr: String,
    leader: String,
    /// The fragment is sealed, so nothing in it may change between two parts.
    /// Behind a leader that lives, the bucket can take rows meanwhile, and the
    /// base rises over them.
    sealed: bool,
    /// What the first part said.
    range: Option<TailRange>,
    after: u64,
    done: bool,
    pub(super) parts: u64,
}

impl TailReader {
    pub(super) fn new(node: &str, addr: &str, leader: &str, sealed: bool) -> Self {
        Self {
            node: node.into(),
            addr: addr.into(),
            leader: leader.into(),
            sealed,
            range: None,
            after: 0,
            done: false,
            parts: 0,
        }
    }

    pub(super) fn range(&self) -> Option<TailRange> {
        self.range
    }

    pub(super) fn leader(&self) -> &str {
        &self.leader
    }

    /// Every part was read.
    pub(super) fn is_done(&self) -> bool {
        self.done
    }

    /// The next rows in the order of their sequences, or `None` after the last
    /// of them. Only then has a complete range been read whole.
    ///
    /// The outer error is the end of the pass, because the claim is lost. The
    /// inner one says only that this follower cannot be read.
    pub(super) async fn next(
        &mut self,
        manager: &NodeLogManager,
        mut claim: Option<&mut ClaimBeat>,
    ) -> anyhow::Result<anyhow::Result<Option<Vec<Entry>>>> {
        if self.done {
            return Ok(Ok(None));
        }
        let leader = self.leader.clone();
        let started = mono_ms();
        loop {
            let request = self.ask(manager);
            let answer = match claim.as_deref_mut() {
                Some(beat) => manager.under_claim(&leader, beat, request).await?,
                None => request.await,
            };
            let error = match answer {
                Ok(part) => {
                    if let Some(beat) = claim {
                        manager.beat_claim(&leader, beat).await?;
                    }
                    // A part that does not fit is still an answer.
                    return Ok(self.accept(part).map(Some).context(UndecodableTail));
                }
                Err(error) => error,
            };
            // Before the first part nothing would have to be read again, and the
            // caller knows what a silent follower means.
            let waited = mono_ms().saturating_sub(started);
            if self.range.is_none() || waited >= PART_RETRY.as_millis() as u64 {
                return Ok(Err(error));
            }
            warn!(
                member = self.node,
                leader,
                after = self.after,
                %error,
                "asking a follower again for the next part of its tail"
            );
            let pause = crate::asyncrt::sleep(PART_RETRY_PAUSE);
            match claim.as_deref_mut() {
                Some(beat) => manager.under_claim(&leader, beat, pause).await?,
                None => pause.await,
            }
            // A process that started again can listen at another address.
            let lease = manager.ownership.read_node_lease(&self.node).await;
            if let Some(addr) = manager.address_of(&self.node, lease) {
                self.addr = addr;
            }
        }
    }

    async fn ask(&self, manager: &NodeLogManager) -> anyhow::Result<TailPart> {
        let request = TailReq {
            leader: self.leader.clone(),
        };
        let request = TailWireReq::part(request, self.after, self.range.map(|range| range.end));
        let body = serde_json::to_vec(&request)?;
        let answer = manager
            .transport
            .post(&self.node, &self.addr, "/peer/log/tail", body, None)
            .await?;
        let tail = decode_tail_resp(&answer).context(UndecodableTail);
        let bytes = answer.len();
        drop(answer);
        crate::memory::large_buffers_freed(bytes);
        match tail? {
            TailReply::Part(part) => Ok(part),
            // A follower that knows no parts returns all that it holds.
            TailReply::Ranged(TailResp { range, mut entries }) => {
                entries.sort_by_key(|entry| entry.seq);
                Ok(TailPart {
                    range,
                    through: range.end,
                    more: false,
                    entries,
                })
            }
            TailReply::Legacy { .. } => Err(LegacyTail.into()),
        }
    }

    /// Take a part that continues the ones before it. The parts of a complete
    /// range must hold every row of it, whatever the follower says.
    fn accept(&mut self, mut part: TailPart) -> anyhow::Result<Vec<Entry>> {
        let first = *self.range.get_or_insert(part.range);
        let now = part.range;
        anyhow::ensure!(
            now.fragment_epoch == first.fragment_epoch
                && now.end == first.end
                && now.complete == first.complete
                && (now.base == first.base || !self.sealed && now.base > first.base),
            "the follower changed what it holds between two parts of its tail: \
             {first:?}, then {now:?}"
        );
        part.entries.retain(|entry| entry.seq > self.after);
        // The bucket holds the rows up to the base.
        let mut covered = self.after.max(now.base);
        for entry in &part.entries {
            if covered >= first.end {
                break;
            }
            if entry.seq <= covered {
                continue;
            }
            anyhow::ensure!(
                !first.complete || entry.seq == covered + 1,
                "a complete tail has no row {}",
                covered + 1
            );
            covered = entry.seq;
        }
        let through = part.through.max(now.base);
        self.done = !part.more || first.complete && covered >= first.end;
        anyhow::ensure!(
            !first.complete
                || covered >= through.min(first.end) && (!self.done || covered >= first.end),
            "a complete tail ends at row {covered} and not at {}",
            first.end
        );
        anyhow::ensure!(
            self.done || through > self.after,
            "a part of a tail does not advance"
        );
        self.after = through;
        self.parts += 1;
        Ok(part.entries)
    }
}
