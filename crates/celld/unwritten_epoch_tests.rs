// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! An epoch in which nobody wrote has no object. The next one goes on from the last that
//! has one, whoever opens it: on the same node from the copy, on another from the bucket.

use super::*;
use crate::chain_end::WHOLE_IMAGE_BYTES;

/// How a database is opened again.
#[derive(Clone, Copy, Debug)]
enum Kind {
    /// Its first write begins with the whole database.
    Small,
    /// It goes on with its chain, from a file with all pages.
    Large,
    /// It reads its pages from the bucket when they are asked for.
    Paged,
}

impl Node {
    async fn of_kind(cell: &str, kind: Kind) -> Self {
        let node = Self::start_for_sleep_as(cell).await;
        node.sleep().await;
        let mut node = node.elsewhere(matches!(kind, Kind::Paged));
        if matches!(kind, Kind::Small) {
            (node.ltx.whole_image_bytes).store(WHOLE_IMAGE_BYTES, Ordering::Relaxed);
        }
        node.wake_as(true).await;
        assert_eq!(node.vfs.is_some(), matches!(kind, Kind::Paged));
        node.write(4..=4);
        node
    }

    /// Another node with the same settings.
    fn moved(&self, kind: Kind) -> Self {
        let other = self.elsewhere(matches!(kind, Kind::Paged));
        if matches!(kind, Kind::Small) {
            (other.ltx.whole_image_bytes).store(WHOLE_IMAGE_BYTES, Ordering::Relaxed);
        }
        other
    }

    fn puts(&self) -> u64 {
        self.store.object_puts.load(Ordering::SeqCst)
    }
}

fn opened_and_closed(cell: &'static str, kind: Kind) {
    run(async move {
        let mut node = Node::of_kind(cell, kind).await;
        for round in 0..4_i64 {
            let image = node.image();
            node.sleep().await;
            node.folded().await;
            let (epochs, objects) = node.chain().await;
            let written = node.epoch;
            let end = node.ltx.epoch_chain(cell, u64::MAX).await.unwrap().unwrap();
            let puts = node.puts();
            for turn in 0..6 {
                // Twice on this node, then on another one that has only the bucket.
                let moves = turn % 3 == 2;
                if moves {
                    node = node.moved(kind);
                }
                node.wake_as(moves).await;
                assert_eq!(node.image(), image, "{kind:?}, round {round}, turn {turn}");
                node.synced().await;
                (node.ltx.handoff_gate(cell, node.epoch, true).await).unwrap();
                let left = match turn % 2 {
                    0 => node.sleep().await,
                    _ => node.evict().await,
                };
                assert_eq!(left, EvictionRestoreArtifact::Unwritten);
                assert_eq!(node.restored().await, image);
            }
            assert_eq!(node.puts(), puts, "{kind:?}, round {round}");
            assert_eq!(node.chain().await, (epochs, objects));

            node.wake_as(false).await;
            let first = node.write(5 + round..=5 + round);
            let image = node.image();
            node.synced().await;
            let last = end.max_txid().0;
            match kind {
                Kind::Small => assert_eq!(first, 1),
                Kind::Large | Kind::Paged => {
                    assert_eq!(first, last + 2);
                    assert_eq!(node.objects(0).await, [(last + 1, last + 2)]);
                    let client = node.ltx.client_for(cell, node.epoch);
                    let row = client.open_ltx_file(0, TXID(last + 1), TXID(last + 2));
                    let header = celld_ltx::ltx::Header::parse(&row.await.unwrap()).unwrap();
                    assert_eq!(header.node_id, written, "it names the last with an object");
                }
            }
            assert_eq!(node.restored().await, image, "{kind:?}, round {round}");
        }
    });
}

#[test]
fn a_small_database_that_nobody_writes_to_gets_no_object() {
    opened_and_closed(CELL, Kind::Small);
}

#[test]
fn a_large_database_that_nobody_writes_to_gets_no_object() {
    opened_and_closed(CELL, Kind::Large);
}

#[test]
fn a_paged_database_that_nobody_writes_to_gets_no_object() {
    opened_and_closed(CELL, Kind::Paged);
}

#[test]
fn a_facet_that_nobody_writes_to_gets_no_object() {
    opened_and_closed(FACET, Kind::Large);
}

/// A large transaction goes to the bucket from the disk, as an object of its own. The marker
/// is one before it.
#[test]
fn a_large_first_write_comes_after_its_marker() {
    run(async {
        let mut node = Node::of_kind(CELL, Kind::Large).await;
        node.sleep().await;
        let written = node.epoch;
        node.wake().await;
        node.sql("INSERT INTO base VALUES (900, 0, randomblob(5000000));");
        node.synced().await;
        let image = node.image();
        let names = node.objects(0).await;
        // A checkpoint can follow, which writes to a table of the replication.
        let [(marker, end), (row, last), ..] = names[..] else {
            panic!("{names:?}");
        };
        assert_eq!((end, row, last), (marker, marker + 1, marker + 1));
        assert_eq!(node.restored().await, image);
        let chain = node.ltx.epoch_chain(CELL, u64::MAX).await.unwrap().unwrap();
        assert_eq!(chain.spans().iter().rev().nth(1).unwrap().0, written);
    });
}

/// The leader dies while the bucket has nothing of its epoch. The followers have the rows,
/// the marker among them, and a recovery makes the epoch from these.
#[test]
fn a_recovery_makes_the_marker_from_the_rows() {
    run(async {
        for alone in [false, true] {
            let mut node = Node::of_kind(CELL, Kind::Large).await;
            node.sleep().await;
            let written = node.epoch;
            node.wake().await;
            node.sleep().await;
            node.wake().await;
            let last = node.write(5..=7);
            let image = node.image();
            let first = *node.local().first().unwrap();
            let rows = node.rows(first..=last);
            assert_eq!(node.objects(0).await, []);

            let other = node.elsewhere(false);
            let epoch = node.epoch;
            // Without the marker nobody knows what the rows go on from.
            let lost = other.ltx.chain_rows(CELL, epoch, rows[1..].to_vec()).await;
            let lost = lost.unwrap();
            assert!(lost.rows.is_empty() && lost.hole.is_some());

            // The rows can come in two parts.
            let parts = match alone {
                true => vec![rows[..1].to_vec(), rows[1..].to_vec()],
                false => vec![rows],
            };
            for part in parts {
                let count = part.len();
                let chain = other.ltx.chain_rows(CELL, epoch, part).await.unwrap();
                assert!(chain.hole.is_none());
                assert_eq!(chain.rows.len(), count);
                let (min, max) = (chain.rows[0].0, chain.through);
                let merged = LtxRepl::merge_l0_rows(&chain.rows);
                let bytes = merged.unwrap_or_else(|| chain.rows[0].1.clone());
                let sent = other.ltx.upload_raw_l0(CELL, epoch, min, max, &bytes);
                sent.await.unwrap();
            }
            assert_eq!(node.restored().await, image);
            let chain = other.ltx.epoch_chain(CELL, u64::MAX).await.unwrap();
            let spans = chain.unwrap().spans();
            let epochs: Vec<_> = spans.iter().rev().take(2).map(|(e, _)| *e).collect();
            assert_eq!(epochs, [epoch, written]);
        }
    });
}

/// In a fleet the bucket gets an epoch as a fold of its rows. The first one begins with
/// the marker, and says what it said.
#[test]
fn a_fold_of_the_first_rows_names_the_epoch_before() {
    run(async {
        let mut node = Node::of_kind(CELL, Kind::Large).await;
        node.sleep().await;
        let written = node.epoch;
        node.wake().await;
        assert!(!node.ltx.waits_for_opener(CELL, node.epoch));
        let last = node.write(5..=9);
        node.credit(last);
        // Epoch GC lets the owner make an object, or it never sees one of this epoch.
        assert!(node.ltx.waits_for_opener(CELL, node.epoch));
        let first = *node.local().first().unwrap();
        node.tiered(first..=last).await;
        assert_eq!(node.fold().await, CompactionOutcome::Advanced);
        assert!(!node.ltx.waits_for_opener(CELL, node.epoch));
        assert_eq!(node.objects(1).await, [(first, last)]);
        let image = node.image();
        // Only the fold is in the bucket, as after a flush of bundles.
        for txid in first..=last {
            node.store.inner.delete(&node.l0_key(txid)).await.unwrap();
        }
        assert_eq!(node.restored().await, image);
        let chain = node.ltx.epoch_chain(CELL, u64::MAX).await.unwrap().unwrap();
        let below = chain.spans().iter().rev().nth(1).unwrap().0;
        assert_eq!(below, written);
    });
}

/// The process ends and the next one opens the same epoch. Nothing on the disk says that
/// the bucket has this state, so the file goes and the bucket is read.
#[test]
fn a_clean_reload_of_an_epoch_without_a_write_reads_the_bucket() {
    run(async {
        let mut node = Node::of_kind(CELL, Kind::Small).await;
        node.sleep().await;
        node.wake().await;
        let (image, puts) = (node.image(), node.puts());
        assert!(!node.ltx.resumes_in_place(CELL, node.epoch));
        let closed = node.ltx.close_for_reload(CELL, node.epoch, true).await;
        closed.unwrap();
        assert!(!node.ltx.db_path(CELL, node.epoch).exists());
        let mut node = node.restarted();
        node.wake().await;
        assert_eq!(node.image(), image);
        node.sleep().await;
        assert_eq!(node.puts(), puts);
    });
}

impl Node {
    /// Open the cell after an owner that did not release it: another node, or this one.
    async fn seize(&mut self, took_over: bool) {
        self.epoch += 1;
        let options = ActivationOptions {
            cell: &self.cell,
            epoch: self.epoch,
            fresh: false,
            took_over,
            resume_local: false,
            prior: Some("node".into()),
        };
        self.vfs = self.ltx.activate(options).await.unwrap().vfs;
    }
}

/// An owner that lost the cell does not know it yet, and its last upload is on the way.
/// Nobody confirmed that row. The new owner has answered without it, and so does the next.
fn a_late_row_stays_out(cell: &'static str, kind: Kind) {
    run(async move {
        let before = Node::of_kind(cell, kind).await;
        before.synced().await;
        let image = before.image();
        let mut owner = before.moved(kind);
        owner.seize(true).await;
        assert_eq!(owner.image(), image);
        owner.synced().await;

        before.write(99..=99);
        before.synced().await;
        assert_eq!(owner.restored().await, image, "{kind:?}, while it is open");
        owner.sleep().await;
        let mut next = owner.moved(kind);
        next.wake_as(true).await;
        assert_eq!(next.image(), image, "{kind:?}");
    });
}

#[test]
fn a_late_row_stays_out_of_a_small_database() {
    a_late_row_stays_out(CELL, Kind::Small);
}

#[test]
fn a_late_row_stays_out_of_a_large_database() {
    a_late_row_stays_out(CELL, Kind::Large);
}

#[test]
fn a_late_row_stays_out_of_a_paged_database() {
    a_late_row_stays_out(CELL, Kind::Paged);
}

#[test]
fn a_late_row_stays_out_of_a_facet() {
    a_late_row_stays_out(FACET, Kind::Large);
}

/// This node threw its instance away, as after a write without a proof, and an upload of it
/// is still on the way.
#[test]
fn a_late_row_of_a_discarded_instance_stays_out() {
    run(async {
        for kind in [Kind::Small, Kind::Large] {
            let mut node = Node::of_kind(CELL, kind).await;
            node.synced().await;
            let (image, before) = (node.image(), node.epoch);
            let late = node.ltx.client_for(CELL, before);
            let txid = TXID(node.write(99..=99));
            let row = node.rows(txid.0..=txid.0).remove(0).1;
            node.ltx.discard(CELL, before);
            let _ = node.store.inner.delete(&node.l0_key(txid.0)).await;

            node.seize(false).await;
            assert_eq!(node.image(), image);
            node.synced().await;
            (late.write_ltx_file(0, txid, txid, &row).await).unwrap();
            assert_eq!(node.restored().await, image, "{kind:?}");
        }
    });
}
