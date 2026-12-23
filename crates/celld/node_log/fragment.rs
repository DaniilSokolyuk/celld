// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! What a follower reads back of one log fragment: its committed batches, the
//! state that they prove, and the tail.

use super::*;

pub(super) struct CommittedBatch {
    state: FollowerState,
    entries: Vec<Entry>,
}

pub(super) struct CommittedBatchScan {
    pub(super) batches: Vec<CommittedBatch>,
    unreadable_ranges: Vec<(u64, u64)>,
    unknown_unreadable_range: bool,
}

impl CommittedBatchScan {
    pub(super) fn recovery_gap(&self, state: FollowerState) -> Option<DiskRecoveryGap> {
        if state.fragment_epoch == 0 {
            return None;
        }
        if self.unknown_unreadable_range {
            return Some(DiskRecoveryGap {
                fragment_epoch: state.fragment_epoch,
                suspect_end: SuspectEnd::Unknown,
            });
        }
        let suspect_end = self
            .batches
            .iter()
            .filter(|batch| batch.state.fragment_epoch == state.fragment_epoch)
            .map(|batch| batch.state.end)
            .chain(self.unreadable_ranges.iter().map(|(_, last)| *last))
            .max()
            .filter(|end| *end > state.end)?;
        Some(DiskRecoveryGap {
            fragment_epoch: state.fragment_epoch,
            suspect_end: SuspectEnd::Known(suspect_end),
        })
    }
}

fn decode_committed_batch(bytes: &[u8]) -> anyhow::Result<CommittedBatch> {
    use sha2::Digest as _;

    let payload_len = bytes
        .len()
        .checked_sub(COMMITTED_BATCH_DIGEST_LEN)
        .ok_or_else(|| anyhow!("follower batch is shorter than its digest"))?;
    let (payload, stored_digest) = bytes.split_at(payload_len);
    let actual_digest = sha2::Sha256::digest(payload);
    if actual_digest.as_slice() != stored_digest {
        anyhow::bail!("follower batch digest mismatch");
    }

    let mut buf = payload;
    if take(&mut buf, 4, "follower batch magic")? != COMMITTED_BATCH_MAGIC {
        anyhow::bail!("bad follower batch magic");
    }
    let state = FollowerState {
        fragment_epoch: take_u64(&mut buf, "follower batch epoch")?,
        base: take_u64(&mut buf, "follower batch base")?,
        end: take_u64(&mut buf, "follower batch end")?,
        sealed_to: take_u64(&mut buf, "follower batch seal")?,
    };
    let entries = decode_entries(&mut buf, "follower batch")?;
    let Some(first) = entries.first() else {
        anyhow::bail!("follower batch has no entries");
    };
    let last = entries.last().expect("a non-empty batch has a last entry");
    if state.fragment_epoch == 0 || state.base > state.end || state.end != last.seq {
        anyhow::bail!("follower batch state does not cover its entries");
    }
    if entries
        .windows(2)
        .any(|pair| pair[1].seq != pair[0].seq.saturating_add(1))
    {
        anyhow::bail!("follower batch entries are not contiguous");
    }
    if first.seq <= state.base {
        anyhow::bail!("follower batch starts at or below its base");
    }
    Ok(CommittedBatch { state, entries })
}

impl FollowerStore {
    pub(super) fn scan_committed_batches(
        &self,
        leader: &str,
    ) -> anyhow::Result<CommittedBatchScan> {
        let dir = self.dir(leader);
        let read = match self.filesystem.read_dir(&dir) {
            Ok(read) => read,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Vec::new(),
            // A failed observation is retryable, not evidence of a damaged
            // batch. Caching it as an unknown gap would reject healthy tails
            // for the rest of the epoch and could declare a false loss.
            Err(error) => return Err(error.into()),
        };
        let mut batches = Vec::new();
        let mut unreadable_ranges = Vec::new();
        let mut unknown_unreadable_range = false;
        for item in read {
            let Some(name) = item.file_name.to_str() else {
                if item
                    .path
                    .extension()
                    .is_some_and(|suffix| suffix == "batch")
                {
                    unknown_unreadable_range = true;
                    warn!(
                        leader,
                        path = %item.path.display(),
                        "follower batch has a non-UTF-8 name"
                    );
                }
                continue;
            };
            if !name.ends_with(".batch") {
                continue;
            }
            let Some((named_first, named_last)) = follower_batch_range(name, ".batch") else {
                unknown_unreadable_range = true;
                warn!(
                    leader,
                    path = %item.path.display(),
                    "follower batch name does not contain a valid range"
                );
                continue;
            };
            if named_first > named_last {
                unknown_unreadable_range = true;
                warn!(
                    leader,
                    path = %item.path.display(),
                    "follower batch name contains a reversed range"
                );
                continue;
            }
            let decoded = self
                .filesystem
                .read(&item.path)
                .map_err(anyhow::Error::from)
                .and_then(|bytes| decode_committed_batch(&bytes));
            match decoded {
                Ok(batch)
                    if batch.entries.first().map(|entry| entry.seq) == Some(named_first)
                        && batch.entries.last().map(|entry| entry.seq) == Some(named_last) =>
                {
                    batches.push(batch);
                }
                Ok(_) => {
                    unreadable_ranges.push((named_first, named_last));
                    warn!(
                        leader,
                        path = %item.path.display(),
                        "follower batch filename does not match its committed range"
                    );
                }
                Err(error) => {
                    unreadable_ranges.push((named_first, named_last));
                    warn!(
                        leader,
                        path = %item.path.display(),
                        %error,
                        "invalid committed follower batch ignored"
                    );
                }
            }
        }
        batches.sort_by_key(|batch| batch.entries.first().map_or(0, |entry| entry.seq));
        Ok(CommittedBatchScan {
            batches,
            unreadable_ranges,
            unknown_unreadable_range,
        })
    }

    /// Recover the newest checksum-valid state whose live suffix is complete.
    /// The durable state file proves its prefix. A later batch can advance the
    /// base past a missing prefix because its `base` is a bucket watermark;
    /// every sequence above that base must still be present without a gap.
    pub(super) fn recover_committed_state(
        &self,
        seed: FollowerState,
        batches: &[CommittedBatch],
    ) -> FollowerState {
        if seed.fragment_epoch == 0 {
            return seed;
        }
        let mut candidates: Vec<&CommittedBatch> = batches
            .iter()
            .filter(|batch| {
                batch.state.fragment_epoch == seed.fragment_epoch && batch.state.end > seed.end
            })
            .collect();
        candidates.sort_by_key(|batch| std::cmp::Reverse(batch.state.end));
        for candidate in candidates {
            let mut covered = seed.end.max(candidate.state.base);
            for batch in batches
                .iter()
                .filter(|batch| batch.state.fragment_epoch == seed.fragment_epoch)
            {
                let first = batch
                    .entries
                    .first()
                    .expect("committed batches are non-empty")
                    .seq;
                let last = batch
                    .entries
                    .last()
                    .expect("committed batches are non-empty")
                    .seq;
                if last <= covered {
                    continue;
                }
                if first > covered.saturating_add(1) {
                    break;
                }
                covered = covered.max(last);
            }
            if covered >= candidate.state.end {
                return FollowerState {
                    fragment_epoch: seed.fragment_epoch,
                    base: seed.base.max(candidate.state.base),
                    end: candidate.state.end,
                    sealed_to: seed.sealed_to.max(candidate.state.sealed_to),
                };
            }
        }
        seed
    }

    /// Return the range and its entries while append, seal, adoption, and GC
    /// cannot change the fragment. The range and the data therefore describe
    /// one follower state rather than two observations around a concurrent write.
    pub async fn tail(&self, req: &TailReq) -> anyhow::Result<TailResp> {
        let guard = self.guard(&req.leader);
        let _held = guard.lock().await;
        self.read_tail(req)
    }

    pub(super) fn read_tail(&self, req: &TailReq) -> anyhow::Result<TailResp> {
        // Entries above the persisted end are unacked debris a crash may
        // legitimately tear (the entry syncs before the state does), and
        // including or losing an unacked frame is free. A torn entry ABOVE
        // the base and AT OR BELOW the end would be an acked frame's only
        // local copy, so it is skipped LOUDLY — write-all means another
        // member still has it, and the line attributes the anomaly.
        let state = self.load(&req.leader)?;
        let base = state.base;
        let end = state.end;
        let batch_scan = self.scan_committed_batches(&req.leader)?;
        // A checksum-invalid batch above `base` is ambiguous after a restart:
        // it can be an unacknowledged interrupted write, or a committed batch
        // damaged after its acknowledgement. Treating it as complete can lose
        // data, so the recovered gap stays until retransmission covers its end.
        // Replay can use different batch boundaries and leave the torn file
        // behind. Sequence coverage, not the health of every overlapping file,
        // proves that its retained rows have replacements. An unparseable name
        // still has no bounded range that replacement coverage can discharge.
        let mut retained_files_complete =
            !batch_scan.unknown_unreadable_range && self.recovered_disk_range_complete(&req.leader);
        let mut entries: Vec<Entry> = batch_scan
            .batches
            .into_iter()
            .filter(|batch| batch.state.fragment_epoch == state.fragment_epoch)
            .flat_map(|batch| batch.entries)
            .filter(|entry| entry.seq > base)
            .collect();
        let dir = self.dir(&req.leader);
        match self.filesystem.read_dir(&dir) {
            Ok(read) => {
                for item in read {
                    let name = item.file_name;
                    let Some(name) = name.to_str() else { continue };
                    if let Some(stem) = name.strip_suffix(".entry") {
                        let Ok(sequence) = stem.parse::<u64>() else {
                            retained_files_complete = false;
                            warn!(
                                leader = req.leader,
                                path = %item.path.display(),
                                "follower entry file name does not contain a valid sequence"
                            );
                            continue;
                        };
                        match self.filesystem.read(&item.path) {
                            Ok(bytes) => match decode_entry(&mut bytes.as_slice()) {
                                Ok(entry) => {
                                    if entry.seq != sequence {
                                        let retained = sequence > base && sequence <= end;
                                        retained_files_complete &= !retained;
                                        warn!(
                                            leader = req.leader,
                                            path = %item.path.display(),
                                            named = sequence,
                                            decoded = entry.seq,
                                            "follower entry name does not match its contents"
                                        );
                                    } else if entry.seq > base {
                                        entries.push(entry);
                                    }
                                }
                                Err(error) => {
                                    let retained = sequence > base && sequence <= end;
                                    retained_files_complete &= !retained;
                                    if retained {
                                        warn!(
                                            leader = req.leader,
                                            path = %item.path.display(),
                                            %error,
                                            "torn entry at or below the fragment end skipped in tail"
                                        );
                                    }
                                }
                            },
                            Err(error) => {
                                let retained = sequence > base && sequence <= end;
                                retained_files_complete &= !retained;
                                if retained {
                                    warn!(
                                        leader = req.leader,
                                        path = %item.path.display(),
                                        %error,
                                        "retained follower entry could not be read"
                                    );
                                }
                            }
                        }
                    } else if name.ends_with(".entries") {
                        let Some((named_first, named_last)) =
                            follower_batch_range(name, ".entries")
                                .filter(|(first, last)| first <= last)
                        else {
                            retained_files_complete = false;
                            warn!(
                                leader = req.leader,
                                path = %item.path.display(),
                                "follower batch file name does not contain a valid range"
                            );
                            continue;
                        };
                        let retained = named_first <= end && named_last > base;
                        let Ok(bytes) = self.filesystem.read(&item.path) else {
                            retained_files_complete &= !retained;
                            if retained {
                                warn!(
                                    leader = req.leader,
                                    path = %item.path.display(),
                                    "retained follower batch could not be read"
                                );
                            }
                            continue;
                        };
                        // Decode the batch until the tear, keeping every intact
                        // entry. The first undecoded sequence starts at the
                        // filename's range and follows the last decoded entry,
                        // so the retained-tear classification is exact.
                        let mut next = Some(named_first);
                        let mut buf = bytes.as_slice();
                        while !buf.is_empty() {
                            match decode_entry(&mut buf) {
                                Ok(entry) => {
                                    next = Some(entry.seq + 1);
                                    if entry.seq > base {
                                        entries.push(entry);
                                    }
                                }
                                Err(error) => {
                                    let retained = next.is_some_and(|seq| seq > base && seq <= end);
                                    retained_files_complete &= !retained;
                                    if retained {
                                        warn!(
                                            leader = req.leader,
                                            path = %item.path.display(),
                                            %error,
                                            "torn batch at or below the fragment end skipped in tail"
                                        );
                                    }
                                    break;
                                }
                            }
                        }
                    }
                }
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                retained_files_complete = false;
                if state.fragment_epoch != 0 {
                    warn!(
                        leader = req.leader,
                        %error,
                        "follower directory could not be read while building a tail"
                    );
                }
            }
            Err(error) => return Err(error.into()),
        }
        entries.sort_by_key(|entry| entry.seq);
        // Batch files can overlap: a torn batch leaves its file above the
        // persisted end, and the retransmission of its unanswered frames
        // commits again under whatever batch boundaries the socket had
        // then. One fragment sequence is one set of bytes — a leader
        // assigns each sequence once per epoch and adoption clears an old
        // epoch's files — so a repeated sequence is the same entry twice,
        // never a conflict.
        entries.dedup_by_key(|entry| entry.seq);
        let complete = retained_files_complete && tail_covers_sealed_range(base, end, &entries);
        Ok(TailResp {
            range: TailRange {
                fragment_epoch: state.fragment_epoch,
                base,
                end,
                complete,
            },
            entries,
        })
    }
}
