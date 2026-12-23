//! The epochs of a cell. Every claim of a cell takes the epoch after the
//! one its record held, and once a claim applied, the epoch it superseded
//! answers nothing new.

use celld_logic::Epoch;

use super::Checker;

impl Checker {
    /// An owner compare-and-swap applied at the bucket. Recorded when it
    /// applies, not when the node hears back: a node can lose the response
    /// to a claim that did take effect.
    ///
    /// **The epoch only grows.** Every activation advances it
    /// (`docs/guarantees.md`), so a claim at an epoch the cell already had
    /// gives one epoch two lineages, whether or not both ever run.
    pub fn claim_applied(&mut self, t: u64, cell: &str, epoch: Epoch, node: &str) {
        self.claims
            .insert((cell.to_string(), epoch, node.to_string()));
        (self.claimed_at)
            .entry((cell.to_string(), epoch))
            .or_insert(t);
        let newest = self.newest_epoch.entry(cell.to_string()).or_insert(0);
        if epoch <= *newest {
            let newest = *newest;
            self.violation(
                t,
                "epoch-reused",
                format!(
                    "{node} claimed {cell} at epoch {epoch}, but it already had epoch {newest}"
                ),
            );
        } else {
            // Watched: **a claim takes the next epoch.** Every claim is
            // guarded on the record it read and names that record's epoch
            // plus one (`next_writer_epoch`), or one for a cell with no
            // record, so the epochs of a cell have no gap.
            let skipped = (epoch != *newest + 1).then_some(*newest);
            *newest = epoch;
            if let Some(newest) = skipped {
                self.watch(
                    t,
                    "epoch-skipped",
                    format!("{cell} {epoch}"),
                    format!("{node} claimed {cell} at epoch {epoch} over epoch {newest}"),
                );
            }
        }
    }

    /// `who` answered a request for `cell`, sent at `sent_at`, from
    /// `epoch`.
    ///
    /// Watched: **a superseded epoch answers nothing new.** Once a later
    /// epoch's claim has applied, the old epoch's owner has stopped its
    /// runtime, released the cell or lost its lease, so no request sent
    /// after that claim is answered from the old epoch, whether or not
    /// a write came between (`stale-read` needs one).
    pub(super) fn superseded_read(
        &mut self,
        t: u64,
        who: &str,
        cell: &str,
        epoch: Epoch,
        sent_at: u64,
    ) {
        let superseded = self
            .claimed_at
            .range((cell.to_string(), epoch + 1)..=(cell.to_string(), Epoch::MAX))
            .find(|(_, at)| **at < sent_at)
            .map(|((_, later), at)| (*later, *at));
        if let Some((later, at)) = superseded {
            self.watch(
                t,
                "superseded-read",
                format!("{who} {cell} {epoch}"),
                format!(
                    "{who} answered a request for {cell} sent at {sent_at} from epoch {epoch}, \
                     which epoch {later}'s claim superseded at {at}"
                ),
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::checks::Reveal;
    use crate::store::Store;

    #[test]
    fn a_claim_past_the_next_epoch_and_a_superseded_answer_are_watched() {
        let mut checker = Checker::default();
        checker.claim_applied(10, "c0", 1, "n0");
        checker.claim_applied(20, "c0", 2, "n1");
        let reveal = |sent_at| Reveal {
            cell: "c0".to_string(),
            epoch: 1,
            committed: None,
            seen: Vec::new(),
            sent_at,
        };
        let store = Store::new(None);
        // Sent before the claim that superseded its epoch: in flight.
        checker.response_released(30, &store, "n0#1", &reveal(15));
        assert_eq!(checker.watched_kinds(), [] as [&str; 0]);
        checker.response_released(30, &store, "n0#1", &reveal(25));
        assert_eq!(checker.watched_kinds(), ["superseded-read"]);
        checker.claim_applied(40, "c0", 4, "n0");
        assert_eq!(
            checker.watched_kinds(),
            ["superseded-read", "epoch-skipped"]
        );
    }
}
