// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! Hundreds of sleeps and wakes of one cell: an object that a client asks every 15
//! seconds and that sleeps after 10 does it 5760 times a day.

use super::*;

const SLEEPS: i64 = 300;

/// What a wake on another node, which has only the bucket, takes.
#[derive(Debug)]
struct Takeover {
    listings: u64,
    /// With the listing.
    requests: u64,
    ms: u64,
    epochs: usize,
    objects: usize,
}

impl Node {
    async fn takeover(&self, after: i64) -> Takeover {
        self.folded().await;
        let (epochs, objects) = self.chain().await;
        let mut other = self.elsewhere(false);
        let reads = self.store.object_reads.load(Ordering::SeqCst);
        let started = asyncrt::mono_ms();
        let ((), listings) = self
            .listings(async {
                other.wake_as(true).await;
            })
            .await;
        let found = Takeover {
            listings,
            requests: self.store.object_reads.load(Ordering::SeqCst) - reads,
            ms: asyncrt::mono_ms() - started,
            epochs: epochs.len(),
            objects,
        };
        assert_eq!(other.image().values, values(after));
        // It is as if this node had never had the cell.
        other.ltx.discard(&self.cell, other.epoch);
        let marker = other.ltx.client_for(&self.cell, other.epoch);
        marker.delete_all().await.unwrap();
        found
    }

    async fn epochs_in_the_bucket(&self) -> usize {
        let clients = self.ltx.clients_of(&self.cell);
        let store = self.store.as_ref();
        let listed = list_chain(store, "", &self.cell, |_| true, |e| clients(e)).await;
        listed.unwrap().0.len()
    }

    /// One pass of epoch GC while the cell is awake, without a grace.
    async fn collect(&self) -> Option<EpochGcOutcome> {
        let least = &self.ltx.replaced_grace_ms;
        least.store(0, Ordering::Relaxed);
        let owner = || async { Ok(true) };
        let pass = self
            .ltx
            .gc_superseded_epochs(&self.cell, self.epoch, 0, owner);
        pass.await.unwrap()
    }
}

/// The chain stays short, and so does what a wake reads. The epochs that no chain has any
/// more stay in the bucket without epoch GC, and each thousand of them is one listing.
#[test]
fn hundreds_of_sleeps_make_no_wake_dearer() {
    run(async {
        for (large, collects) in [(true, false), (true, true), (false, false), (false, true)] {
            let mut node = match large {
                true => Node::start_for_sleep().await,
                // An image of the whole at each sleep.
                false => Node::start_large().await,
            };
            let (mut most, mut first, mut last) = (0, 0, 0);
            for value in 4..SLEEPS {
                node.write(value..=value);
                node.synced().await;
                if collects && value % 5 == 0 {
                    node.collect().await;
                }
                node.sleep().await;
                // A fold can read the bucket meanwhile, so the reads say nothing here.
                let file = node.evicted_file();
                let end = node.ltx.preserved.lock().unwrap().end(&file);
                assert!(
                    file.exists() && (end.is_some() || !large),
                    "the copy is used"
                );
                let started = asyncrt::mono_ms();
                node.wake().await;
                let took = asyncrt::mono_ms() - started;
                match value {
                    ..54 => first += took,
                    250.. => last += took,
                    _ => {}
                }
                if value % 60 == 0 {
                    node.write(value + 1..=value + 1);
                    node.sql(&format!("DELETE FROM t WHERE value = {};", value + 1));
                    node.sleep().await;
                    let found = node.takeover(value).await;
                    eprintln!("large {large}, GC {collects}, {value} sleeps: {found:?}");
                    assert_eq!(found.listings, 1, "{} ms", found.ms);
                    assert!(found.epochs <= 8 && found.objects <= 129, "{found:?}");
                    most = most.max(found.requests);
                    assert!(node.wake().await);
                }
            }
            let left = node.epochs_in_the_bucket().await;
            eprintln!(
                "large {large}, GC {collects}: {left} epochs left, {} listings and {} uploads, \
                 50 wakes took {first} ms at first and {last} ms in the end",
                node.store.listings.load(Ordering::SeqCst),
                node.store.object_puts.load(Ordering::SeqCst),
            );
            assert!(most < 40, "{most} requests for a wake");
            match collects {
                true => assert!(left < 20, "{left} epochs"),
                false => assert!(left as i64 > SLEEPS - 10, "{left} epochs"),
            }
            node.sleep().await;
            assert_eq!(node.restored().await.values, values(SLEEPS - 1));
        }
    });
}

/// Epoch GC skips the facets, so their epochs stay for as long as the object lives.
#[test]
fn hundreds_of_sleeps_make_no_opening_of_a_facet_much_dearer() {
    run(async {
        for large in [true, false] {
            let mut node = match large {
                true => Node::start_for_sleep_as(FACET).await,
                false => Node::start_large_as(FACET).await,
            };
            let mut found = Vec::new();
            for value in 4..SLEEPS {
                node.write(value..=value);
                node.synced().await;
                // As the runtime stops a facet: it keeps no copy.
                node.ltx
                    .evict(FACET, node.epoch, false, None)
                    .await
                    .unwrap();
                let requests = node.store.object_reads.load(Ordering::SeqCst);
                let ((), listings) = {
                    let store = node.store.clone();
                    let before = store.listings.load(Ordering::SeqCst);
                    node.wake().await;
                    ((), store.listings.load(Ordering::SeqCst) - before)
                };
                let requests = node.store.object_reads.load(Ordering::SeqCst) - requests;
                found.push((listings, requests));
            }
            let most = |of: &[(u64, u64)]| of.iter().max_by_key(|(_, all)| *all).copied();
            eprintln!(
                "large {large}: {} epochs left, listings and requests of an opening at most \
                 {:?} in the first 50, {:?} in the last 50",
                node.epochs_in_the_bucket().await,
                most(&found[..50]),
                most(&found[found.len() - 50..]),
            );
            let worst = most(&found).unwrap();
            assert!(worst.0 <= 12 && worst.1 < 60, "{worst:?}");
            assert_eq!(node.image().values, values(SLEEPS - 1));
        }
    });
}

/// Each sleep opens another epoch, and the process remembers how far the bucket has it. It
/// forgets those that nobody asks for, and the bucket answers for them.
#[test]
fn a_node_forgets_the_epochs_that_are_over() {
    run(async {
        let mut node = Node::start_large().await;
        *node.ltx.covered_by_cell.lock().unwrap() = Recent::new(20);
        let mut ends = Vec::new();
        for value in 4..64 {
            node.write(value..=value);
            node.sleep().await;
            let known = node.ltx.covered_by_cell.lock().unwrap();
            let known = { known }.get(&(node.cell.clone(), node.epoch)).copied();
            ends.push((node.epoch, known.unwrap()));
            assert!(node.wake().await);
            assert!(node.ltx.covered_by_cell.lock().unwrap().len() <= 20);
        }
        for (listings, (epoch, end)) in [(1, ends[0]), (0, ends[0]), (0, ends[58])] {
            let asked = node.ltx.covered_txid(&node.cell, epoch, end);
            assert_eq!(node.listings(asked).await, (end, listings), "e{epoch}");
        }
        // Epoch GC deletes the first ones, and a mark in the bucket says so.
        node.write(64..=64);
        node.synced().await;
        let deleted = node.collect().await.unwrap().deleted;
        assert!(deleted.contains(&ends[0].0), "{deleted:?}");
        *node.ltx.covered_by_cell.lock().unwrap() = Recent::new(20);
        *node.ltx.retired_marks.lock().unwrap() = Recent::new(20);
        let asked = node.ltx.covered_txid(&node.cell, ends[0].0, ends[0].1);
        assert_eq!(asked.await, u64::MAX);
    });
}

/// The epochs that wait for their grace cost a pass of epoch GC no request of their own.
#[test]
fn a_pass_of_epoch_gc_lists_a_stream_once() {
    run(async {
        let mut node = Node::start_large().await;
        for value in 4..90 {
            node.write(value..=value);
            node.sleep().await;
            assert!(node.wake().await);
        }
        node.write(90..=90);
        node.synced().await;
        let owner = || async { Ok(true) };
        let pass = node
            .ltx
            .gc_superseded_epochs(CELL, node.epoch, 3_600_000, owner);
        let (outcome, listings) = node.listings(pass).await;
        let outcome = outcome.unwrap().unwrap();
        eprintln!("{listings} listings, {outcome:?}");
        assert!(outcome.deleted.is_empty() && !outcome.settled);
        assert_eq!(listings, 1);

        // Above a page each epoch takes a listing of its own, so a pass ends at the first
        // ones that wait. The keys that make the page are in one that waits, too.
        node.fill_a_page().await;
        let pass = node
            .ltx
            .gc_superseded_epochs(CELL, node.epoch, 3_600_000, owner);
        let (outcome, listings) = node.listings(pass).await;
        let outcome = outcome.unwrap().unwrap();
        eprintln!("{listings} listings, {outcome:?}");
        assert!(outcome.deleted.is_empty() && !outcome.settled);
        assert!(listings <= 12, "{listings}");
        // Without the wait it deletes as many as a pass may.
        let deleted = node.collect().await.unwrap().deleted;
        assert_eq!(deleted.len(), EPOCH_GC_EPOCHS_PER_PASS);
    });
}

/// The epochs of a facet go as those of its object do. A facet is not open at each epoch,
/// so the one before its own is any earlier one, and that stays.
#[test]
fn epoch_gc_deletes_the_old_epochs_of_a_facet() {
    run(async {
        for whole in [true, false] {
            let mut node = Node::start_for_sleep_as(FACET).await;
            if whole {
                let limit = &node.ltx.whole_image_bytes;
                limit.store(1 << 30, Ordering::Relaxed);
            }
            let mut previous = 0;
            for value in 4..40 {
                node.write(value..=value);
                node.sleep().await;
                previous = node.epoch;
                // Its object woke twice without it.
                node.epoch += 2;
                node.wake().await;
            }
            node.write(40..=40);
            node.synced().await;
            let image = node.image();
            let before = node.epochs_in_the_bucket().await;
            let stranger = node
                .ltx
                .gc_superseded_epochs(FACET, node.epoch, 0, || async { Ok(false) });
            assert!(
                stranger.await.unwrap().is_none(),
                "another node has its object"
            );
            assert_eq!(node.epochs_in_the_bucket().await, before);

            node.collect().await.unwrap();
            let clients = node.ltx.clients_of(FACET);
            let listed = list_chain(node.store.as_ref(), "", FACET, |_| true, |e| clients(e));
            let (left, chain) = listed.await.unwrap();
            let chain: Vec<u64> = chain.unwrap().spans().iter().map(|(e, _)| *e).collect();
            assert!(left.contains(&previous) && left.contains(&node.epoch));
            let extra = left.iter().filter(|epoch| !chain.contains(epoch));
            assert!(
                extra.clone().all(|epoch| *epoch == previous),
                "{left:?} {chain:?}"
            );
            assert!(left.len() <= 10 && before == 37, "{before} {left:?}");
            assert_eq!(node.restored().await, image);
            node.sleep().await;
            let mut other = node.elsewhere(false);
            other.wake_as(true).await;
            assert_eq!(other.image(), image);
        }
    });
}

/// `ctx.facets.delete()` while a pass looks at the facet, and a facet that gets the name
/// again. The pass was about the old one, and leaves the new one nothing.
#[test]
fn epoch_gc_of_a_facet_that_is_deleted_meanwhile_does_nothing() {
    run(async {
        for again in [false, true] {
            let mut node = Node::start_for_sleep_as(FACET).await;
            for value in 4..20 {
                node.write(value..=value);
                node.sleep().await;
                node.wake().await;
            }
            node.write(20..=20);
            node.synced().await;
            let deleted = async || {
                node.ltx.delete_local(FACET, node.epoch);
                node.ltx.forget_copies(FACET, None);
                node.ltx.delete_streams(FACET).await?;
                if again {
                    activate(&node.ltx, FACET, node.epoch, false, false).await;
                }
                Ok(true)
            };
            let pass = node
                .ltx
                .gc_superseded_epochs(FACET, node.epoch, 0, || deleted());
            assert!(pass.await.unwrap().is_none());
            let left: Vec<_> = node.store.inner.list(None).try_collect().await.unwrap();
            assert_eq!(left.len(), 0, "{left:?}");
        }
    });
}
