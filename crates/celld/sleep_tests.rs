// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! A cell that sleeps leaves its database on the disk, and the next epoch opens it
//! again. That epoch goes on where the chain in the bucket ends: the first write
//! ships what it wrote. A wrong end of the chain is a silent corruption, so every
//! test compares what another node restores with the database, row by row.

use super::*;

const MIB: u64 = 1 << 20;

#[path = "full_disk_tests.rs"]
mod full_disk_tests;

impl Node {
    async fn start_with_mib(mib: u64) -> Self {
        let node = Self::start(CELL).await;
        node.sql(&format!(
            "CREATE TABLE base (id INTEGER PRIMARY KEY, written INTEGER, fill BLOB);
             WITH RECURSIVE n(id) AS (SELECT 1 UNION ALL SELECT id + 1 FROM n WHERE id < {mib})
             INSERT INTO base SELECT id, 0, randomblob(1048576) FROM n;"
        ));
        node.write(1..=3);
        node
    }

    /// Evict the cell and keep its database, as an idle cell is evicted.
    async fn sleep(&self) -> EvictionRestoreArtifact {
        let evicted = self.ltx.evict(&self.cell, self.epoch, true, None).await;
        evicted.unwrap()
    }

    /// Open the cell again. True when the local copy was used, and not the bucket.
    async fn wake(&mut self) -> bool {
        self.wake_as(false).await
    }

    async fn wake_as(&mut self, took_over: bool) -> bool {
        self.epoch += 1;
        let before = self.store.object_reads.load(Ordering::SeqCst);
        let options = ActivationOptions {
            cell: &self.cell,
            epoch: self.epoch,
            fresh: false,
            took_over,
            resume_local: false,
            prior: None,
        };
        self.vfs = self.ltx.activate(options).await.unwrap().vfs;
        self.store.object_reads.load(Ordering::SeqCst) == before
    }

    /// The bytes that the captures of this epoch made for the followers and the
    /// bucket.
    fn captured_bytes(&self) -> u64 {
        let meta = Db::meta_path_for_path(self.ltx.db_path(&self.cell, self.epoch));
        std::fs::read_dir(celld_ltx::ltx_level_dir(&meta.to_string_lossy(), 0))
            .unwrap()
            .map(|entry| entry.unwrap().metadata().unwrap().len())
            .sum()
    }
}

#[test]
fn the_first_write_after_a_sleep_ships_the_row_and_not_the_database() {
    run(async {
        let mut node = Node::start_with_mib(40).await;
        node.sleep().await;
        assert!(node.wake().await, "the local copy is used");
        node.write(4..=4);
        let shipped = node.captured_bytes();
        assert!(shipped < MIB, "{shipped} bytes for one row");
        let image = node.image();
        node.sleep().await;
        assert_eq!(node.restored().await, image);
    });
}

/// A chain below the size from which a cell is paged is downloaded whole.
#[test]
fn the_first_write_after_a_download_ships_the_row_and_not_the_database() {
    run(async {
        let first = Node::start_with_mib(12).await;
        first.evict().await;
        let directory = tempfile::tempdir().unwrap();
        let ltx = Arc::new(start(&directory.path().join("node"), first.store.clone()));
        let mut node = Node {
            directory,
            store: first.store.clone(),
            ltx,
            cell: CELL.into(),
            epoch: 1,
            vfs: None,
        };
        node.wake_as(true).await;
        node.write(4..=4);
        let shipped = node.captured_bytes();
        assert!(shipped < MIB, "{shipped} bytes for one row");
        let image = node.image();
        node.evict().await;
        assert_eq!(node.restored().await, image);
    });
}

/// Pages of a database of [`Node::start_large`] count as a large one from here on.
const SMALL_IMAGE: u64 = 32 << 10;

impl Node {
    fn of(&self, directory: tempfile::TempDir, ltx: LtxRepl) -> Self {
        ltx.whole_image_bytes.store(SMALL_IMAGE, Ordering::Relaxed);
        Self {
            directory,
            store: self.store.clone(),
            ltx: Arc::new(ltx),
            cell: self.cell.clone(),
            epoch: self.epoch,
            vfs: None,
        }
    }

    async fn start_for_sleep() -> Self {
        Self::start_for_sleep_as(CELL).await
    }

    async fn start_for_sleep_as(cell: &str) -> Self {
        let node = Self::start_large_as(cell).await;
        node.ltx
            .whole_image_bytes
            .store(SMALL_IMAGE, Ordering::Relaxed);
        node
    }

    /// A new process on the disk of this one.
    fn restarted(mut self) -> Self {
        let watch = self.directory.path().join("node");
        let elsewhere = tempfile::tempdir().unwrap();
        let directory = std::mem::replace(&mut self.directory, elsewhere);
        // The first process ends before the second one opens its files.
        let nowhere = self.directory.path().join("ended");
        self.ltx = Arc::new(start(&nowhere, self.store.clone()));
        let ltx = start(&watch, self.store.clone());
        self.of(directory, ltx)
    }

    /// Another node, which has only the bucket.
    fn elsewhere(&self, paged: bool) -> Self {
        let directory = tempfile::tempdir().unwrap();
        let watch = directory.path().join("node");
        let store = self.store.clone();
        let ltx = match paged {
            true => start_paged(&watch, store.clone(), "16"),
            false => start(&watch, store.clone()),
        };
        self.of(directory, ltx)
    }

    fn evicted_file(&self) -> PathBuf {
        let path = self.ltx.db_path(&self.cell, self.epoch);
        path.with_extension("evicted")
    }

    /// Wait for the folds of chains that the evictions began.
    async fn folded(&self) {
        loop {
            let running = {
                let tasks = self.ltx.tasks.inner.tasks.lock().unwrap();
                tasks.iter().any(|task| task.role == "ltx_chain_fold")
            };
            if !running {
                return;
            }
            asyncrt::sleep(Duration::from_millis(2)).await;
        }
    }

    /// The epochs and the objects that a restore reads.
    async fn chain(&self) -> (Vec<u64>, usize) {
        let chain = self.ltx.epoch_chain(&self.cell, u64::MAX).await;
        let chain = chain.unwrap().unwrap();
        let plan = replica::calc_restore_plan(&chain, TXID(0)).await.unwrap();
        (chain.spans().iter().map(|(e, _)| *e).collect(), plan.len())
    }
}

/// The same numbers on every run.
struct Dice(u64);

impl Dice {
    fn roll(&mut self, sides: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % sides
    }
}

/// One transaction of a kind that changes the pages in its own way.
fn change(node: &Node, dice: &mut Dice, next: &mut i64) -> &'static str {
    let row = dice.roll(60);
    let size = dice.roll(9000);
    match dice.roll(9) {
        0..=2 => {
            node.sql(&format!("INSERT INTO t VALUES ({next});"));
            *next += 1;
            "insert"
        }
        3 | 4 => {
            node.sql(&format!(
                "INSERT OR REPLACE INTO base VALUES ({row}, {next}, randomblob({size}));"
            ));
            "replace"
        }
        5 => {
            node.sql(&format!("DELETE FROM base WHERE id % 7 = {};", row % 7));
            "delete"
        }
        6 => {
            node.sql(&format!(
                "UPDATE base SET written = {next}, fill = randomblob({size}) WHERE id % 3 = 0;"
            ));
            "update"
        }
        7 => {
            node.sql("VACUUM;");
            "vacuum"
        }
        // It leaves frames behind the last commit.
        _ => {
            node.sql(&format!(
                "PRAGMA cache_size = 2; BEGIN; UPDATE base SET fill = randomblob({size}); ROLLBACK;"
            ));
            "rollback"
        }
    }
}

fn sleeps_and_wakes(cell: &'static str, seed: u64) {
    run(async move {
        let mut dice = Dice(seed);
        let mut next = 4;
        let mut node = Node::start_for_sleep_as(cell).await;
        let mut local = 0;
        for cycle in 0..40 {
            let mut last = "";
            for _ in 0..dice.roll(6) {
                last = change(&node, &mut dice, &mut next);
                if dice.roll(3) > 0 {
                    node.capture();
                }
                if dice.roll(8) == 0 {
                    node.synced().await;
                    node.fold().await;
                }
            }
            let image = node.image();
            // A paged cell leaves a copy when its file has all pages.
            let filled = node.vfs.is_none() || dice.roll(2) == 0;
            if filled {
                node.filled().await;
            }
            node.sleep().await;
            assert_eq!(node.restored().await, image, "seed {seed}, cycle {cycle}");
            if dice.roll(4) > 0 {
                node.folded().await;
                let (epochs, objects) = node.chain().await;
                assert!(epochs.len() <= 8, "seed {seed}, cycle {cycle}: {epochs:?}");
                assert!(objects <= 129, "seed {seed}, cycle {cycle}: {objects}");
                assert_eq!(node.restored().await, image, "seed {seed}, cycle {cycle}");
            }
            let same = !matches!(dice.roll(10), 0..=2);
            if !same {
                node = match dice.roll(3) {
                    0 => node.restarted(),
                    1 => node.elsewhere(true),
                    _ => node.elsewhere(false),
                };
            }
            // The objects that a new base reads are not those of the wake.
            let file = node.evicted_file();
            let from_the_copy = node.ltx.preserved.lock().unwrap().end(&file).is_some();
            assert!(same || !from_the_copy, "seed {seed}, cycle {cycle}");
            assert!(
                from_the_copy || !(same && filled),
                "seed {seed}, cycle {cycle}: {last}"
            );
            node.wake().await;
            local += u64::from(from_the_copy);
            assert_eq!(node.image(), image, "seed {seed}, cycle {cycle} awake");
        }
        assert!(local > 5, "{local} wakes from the local copy");
    });
}

#[test]
fn a_cell_that_sleeps_and_wakes_restores_to_the_same_rows_1() {
    sleeps_and_wakes(CELL, 0x9e37_79b9_7f4a_7c15);
}

#[test]
fn a_cell_that_sleeps_and_wakes_restores_to_the_same_rows_2() {
    sleeps_and_wakes(CELL, 0xd1b5_4a32_d192_ed03);
}

#[test]
fn a_cell_that_sleeps_and_wakes_restores_to_the_same_rows_3() {
    sleeps_and_wakes(CELL, 0x94d0_49bb_1331_11eb);
}

/// The WAL of a queue is never truncated and starts over later, and its database grows
/// and shrinks with the messages that wait.
#[test]
fn a_queue_that_sleeps_and_wakes_restores_to_the_same_rows() {
    let queue = "__Queue:jobs";
    sleeps_and_wakes(queue, 0x5851_f42d_4c95_7f2d);
    sleeps_and_wakes(queue, 0x1405_7b7e_f767_814f);
}

#[test]
fn a_facet_that_sleeps_and_wakes_restores_to_the_same_rows() {
    sleeps_and_wakes(FACET, 0x5851_f42d_4c95_7f2d);
    sleeps_and_wakes(FACET, 0x1405_7b7e_f767_814f);
}

/// `CELLD_SLEEP_SEEDS=40` for more of them.
#[test]
fn a_cell_that_sleeps_and_wakes_restores_to_the_same_rows_for_more_seeds() {
    let seeds = std::env::var("CELLD_SLEEP_SEEDS").map_or(0, |seeds| seeds.parse().unwrap());
    for seed in 1..=seeds {
        sleeps_and_wakes(CELL, 0x2545_f491_4f6c_dd1d_u64.wrapping_mul(seed));
    }
}

/// A process does not know what an earlier one left, ds.4 too: the bucket decides.
#[test]
fn a_large_copy_without_a_proof_is_dropped() {
    run(async {
        for name in ["evicted", "hibernated"] {
            let node = Node::start_for_sleep().await;
            let image = node.image();
            node.sleep().await;
            let mut node = node.restarted();
            let copy = node.evicted_file();
            std::fs::rename(&copy, copy.with_extension(name)).unwrap();
            assert!(!node.wake().await);
            assert!(!copy.with_extension(name).exists());
            assert_eq!(node.image(), image);
            node.write(4..=4);
            assert!(node.captured_bytes() < SMALL_IMAGE);
            let image = node.image();
            node.sleep().await;
            assert_eq!(node.restored().await, image);
        }
    });
}

/// The file is not the one that the close left. Its rows are in no transaction of the
/// chain, so neither they nor a page of them may come back.
#[test]
fn a_copy_that_changed_after_the_close_is_dropped() {
    run(async {
        let mut node = Node::start_for_sleep().await;
        let image = node.image();
        node.sleep().await;
        let copy = node.evicted_file();
        assert!(node.ltx.preserved.lock().unwrap().end(&copy).is_some());
        let other = rusqlite::Connection::open(&copy).unwrap();
        other
            .execute_batch(
                "PRAGMA journal_mode = DELETE;
                 UPDATE base SET written = 99; INSERT INTO t VALUES (99);
                 CREATE TABLE more AS SELECT randomblob(9000) AS fill;",
            )
            .unwrap();
        drop(other);
        assert!(node.ltx.preserved.lock().unwrap().end(&copy).is_none());
        assert!(!node.wake().await);
        assert_eq!(node.image(), image);
        node.write(4..=4);
        let image = node.image();
        node.sleep().await;
        assert_eq!(node.restored().await, image);
    });
}

/// A small database opens its epoch with the whole of it, as before, also from a copy
/// that an earlier process left.
#[test]
fn a_small_copy_is_used_without_a_proof_and_begins_a_chain() {
    run(async {
        let node = Node::start_large().await;
        let image = node.image();
        assert_eq!(node.sleep().await, EvictionRestoreArtifact::Snapshot);
        let epoch = node.epoch;
        let watch = node.directory.path().join("node");
        let (store, directory) = (node.store.clone(), node.directory);
        drop(node.ltx);
        let mut node = Node {
            ltx: Arc::new(start(&watch, store.clone())),
            directory,
            store,
            cell: CELL.into(),
            epoch,
            vfs: None,
        };
        assert!(node.wake().await);
        assert_eq!(node.image(), image);
        node.write(4..=4);
        node.synced().await;
        assert_eq!(node.chain().await.0, [2]);
        assert_eq!(node.restored().await, node.image());
    });
}

/// The owner before was fenced, and its upload arrives after the cell went on: rows
/// after the end that the next epoch continued from. No acknowledged row is there.
#[test]
fn late_rows_of_the_epoch_before_do_not_join() {
    run(async {
        let mut node = Node::start_for_sleep().await;
        node.sleep().await;
        let old = node.ltx.client_for(CELL, node.epoch);
        let end = node.chain_end().await;
        assert!(node.wake().await);
        node.write(4..=5);
        let image = node.image();
        node.synced().await;
        // The same numbers as the marker and the first row of the epoch that went on.
        for txid in [end + 1, end + 2] {
            let bytes = std::fs::read(node.any_local_row()).unwrap();
            let mut late = celld_ltx::ltx::Header::parse(&bytes).unwrap();
            (late.min_txid, late.max_txid) = (TXID(txid), TXID(txid));
            let pages = [(2, vec![7_u8; late.page_size as usize])];
            let late = celld_ltx::ltx::encode_file(&late, &pages, 0).unwrap();
            old.write_ltx_file(0, TXID(txid), TXID(txid), &late)
                .await
                .unwrap();
        }
        assert_eq!(node.restored().await, image);
        node.sleep().await;
        assert_eq!(node.elsewhere_awake().await, image);
    });
}

impl Node {
    async fn chain_end(&self) -> u64 {
        let chain = self.ltx.epoch_chain(CELL, u64::MAX).await;
        chain.unwrap().unwrap().max_txid().0
    }

    fn any_local_row(&self) -> PathBuf {
        let meta = Db::meta_path_for_path(self.ltx.db_path(&self.cell, self.epoch));
        let level = celld_ltx::ltx_level_dir(&meta.to_string_lossy(), 0);
        let last = *self.local().last().unwrap();
        PathBuf::from(level).join(format!("{last:016x}-{last:016x}.ltx"))
    }

    async fn elsewhere_awake(&self) -> Image {
        let mut other = self.elsewhere(false);
        other.wake().await;
        other.image()
    }
}

/// The handler of a facet has a connection of its own. Whatever writes to the copy after the
/// close, the copy is not the end of the chain any more, and the rows come from the bucket.
#[test]
fn a_copy_of_a_facet_that_changed_is_not_used() {
    run(async {
        let mut node = Node::start("Room:a/facets/f").await;
        let whole = &node.ltx.whole_image_bytes;
        whole.store(SMALL_IMAGE, Ordering::Relaxed);
        node.sql("CREATE TABLE base (id INTEGER PRIMARY KEY, written INTEGER, fill BLOB);");
        node.sql("INSERT INTO base VALUES (1, 0, randomblob(200000));");
        node.write(1..=3);
        let image = node.image();
        node.ltx.release(&node.cell, node.epoch).await.unwrap();
        let copy = node.evicted_file();
        assert!(copy.exists());
        assert!(node.ltx.preserved.lock().unwrap().end(&copy).is_some());
        let late = rusqlite::Connection::open(&copy).unwrap();
        late.execute_batch("INSERT INTO t VALUES (99);").unwrap();
        drop(late);
        assert!(!node.wake().await);
        assert_eq!(node.image(), image);
    });
}

/// The marker does not reach the bucket. The upload can still arrive later, so the
/// epoch may not begin with the whole database instead: the wake fails, and the next one
/// has an epoch of its own.
#[test]
fn a_wake_whose_marker_is_refused_leaves_the_rows_to_the_next_wake() {
    run(async {
        for arrives in [false, true] {
            let mut node = Node::start_for_sleep().await;
            let image = node.image();
            let end = node.chain_position();
            node.sleep().await;
            let puts = node.store.l0_puts.load(Ordering::SeqCst);
            node.store.refuse_l0.store(puts + 1, Ordering::SeqCst);
            let options = ActivationOptions {
                cell: CELL,
                epoch: 2,
                fresh: false,
                took_over: false,
                resume_local: false,
                prior: None,
            };
            assert!(node.ltx.activate(options).await.is_err());
            assert!(!node.ltx.db_path(CELL, 2).parent().unwrap().exists());
            node.epoch = 2;
            if arrives {
                node.late_marker(2, end + 1, 1).await;
            }
            node.wake().await;
            assert_eq!(node.epoch, 3);
            assert_eq!(node.image(), image);
            node.write(4..=4);
            let image = node.image();
            node.sleep().await;
            assert_eq!(node.restored().await, image);
        }
    });
}

impl Node {
    fn chain_position(&self) -> u64 {
        *self.local().last().unwrap()
    }

    /// The marker of `epoch` at `txid`, which continues `source`.
    async fn late_marker(&self, epoch: u64, txid: u64, source: u64) {
        let row = std::fs::read(self.store_marker_template().await).unwrap();
        let mut marker = celld_ltx::ltx::Header::parse(&row).unwrap();
        (marker.min_txid, marker.max_txid) = (TXID(txid), TXID(txid));
        marker.node_id = source;
        let bytes = celld_ltx::ltx::encode_file(&marker, &[], 0).unwrap();
        let client = self.ltx.client_for(CELL, epoch);
        let written = client.write_ltx_file(0, TXID(txid), TXID(txid), &bytes);
        written.await.unwrap();
    }

    /// Any object of the first epoch, for its header.
    async fn store_marker_template(&self) -> PathBuf {
        let client = self.ltx.client_for(CELL, 1);
        let last = client.ltx_files(0, TXID(0)).await.unwrap();
        let last = last.last().unwrap();
        let bytes = client.open_ltx_file(0, last.min_txid, last.max_txid);
        let path = self.directory.path().join("template");
        std::fs::write(&path, bytes.await.unwrap()).unwrap();
        path
    }
}

/// The requests that the next owner makes after many sleeps, at every length that the
/// chain has. `CELLD_SLEEPS=1000` for more of them.
#[test]
fn many_sleeps_leave_a_restore_of_a_few_requests() {
    run(async {
        let sleeps = std::env::var("CELLD_SLEEPS").map_or(100, |sleeps| sleeps.parse().unwrap());
        let mut node = Node::start_for_sleep().await;
        let (mut most, mut slowest) = (0, 0);
        for value in 4..4 + sleeps {
            node.write(value..=value);
            node.sleep().await;
            node.folded().await;
            if value >= sleeps - 6 {
                let before = node.store.object_reads.load(Ordering::SeqCst);
                let started = asyncrt::mono_ms();
                assert_eq!(node.restored().await.values, values(value));
                most = most.max(node.store.object_reads.load(Ordering::SeqCst) - before);
                slowest = slowest.max(asyncrt::mono_ms() - started);
            }
            assert!(node.wake().await, "sleep {value}");
        }
        let bases = node.store.bases.load(Ordering::SeqCst);
        let sent = node.store.folded_bytes.load(Ordering::SeqCst);
        let database = std::fs::metadata(node.ltx.db_path(CELL, node.epoch));
        let database = database.unwrap().len();
        eprintln!(
            "{sleeps} sleeps: {bases} new bases, folds of {sent} bytes for a database of \
             {database}, at most {most} requests and {slowest} ms for a restore"
        );
        assert!(most <= 150, "{most} requests for a restore");
        // The rows of all these sleeps fill a few pages. They cost no copy of the rest.
        assert!(bases <= 1 + sleeps as u64 / 300, "{bases} new bases");
        assert!(
            sent < database * sleeps as u64 / 50,
            "{sent} bytes in folds"
        );
    });
}

/// The numbers of an epoch that goes on do not begin at one. The rows of the epochs
/// before are folded, or never will be, so they do not make a fold due.
#[test]
fn a_cell_that_wakes_does_not_fold_the_rows_of_the_epochs_before() {
    run(async {
        let mut node = Node::start_for_sleep().await;
        let end = node.write(4..=40);
        node.sleep().await;
        assert!(node.wake().await);
        let row = node.write(41..=41);
        assert_eq!(row, end + 2, "the marker and one row");
        let handle = node.handle();
        let compaction = handle.compaction.as_ref().unwrap();
        assert_eq!(waiting_txids(compaction, row), 2);
        compaction.compacted_txid.store(row, Ordering::SeqCst);
        assert_eq!(waiting_txids(compaction, row + 3), 3);
    });
}

/// A fold joins the transactions of many epochs, and what it joined is still there. So
/// every point that a restore could name before can be named after it.
#[test]
fn every_transaction_can_be_restored_after_the_folds() {
    run(async {
        let mut node = Node::start_for_sleep().await;
        let mut points = Vec::new();
        for turn in 0..24_i64 {
            for value in [10 * turn + 4, 10 * turn + 5] {
                node.sql(&format!(
                    "UPDATE base SET written = {value}, fill = randomblob(2500)
                     WHERE id = {};",
                    value % 40
                ));
                let txid = node.write(value..=value);
                // Rows that wait for the sleep become one object, with one point.
                node.synced().await;
                points.push((node.epoch, txid, node.image()));
            }
            node.sleep().await;
            node.folded().await;
            node.wake().await;
        }
        let folds = node
            .objects_at(celld_ltx::replica::SNAPSHOT_LEVEL - 1)
            .await;
        let bases = node.store.bases.load(Ordering::SeqCst);
        assert!(folds > 0 && bases > 0, "{folds} folds, {bases} new bases");
        for (epoch, txid, image) in points {
            let restored = node.restored_to(epoch, txid).await;
            assert_eq!(restored, image, "e{epoch} t{txid}");
        }
    });
}

impl Node {
    /// The objects of all epochs at one level.
    async fn objects_at(&self, level: i32) -> usize {
        let mut objects = 0;
        for epoch in 1..=self.epoch {
            let client = self.ltx.client_for(&self.cell, epoch);
            objects += client.ltx_files(level, TXID(0)).await.unwrap().len();
        }
        objects
    }

    /// The database as `celld cell restore` reads it for a point.
    async fn restored_to(&self, epoch: u64, txid: u64) -> Image {
        let clients = (1..=epoch).map(|e| (e, self.ltx.client_for(&self.cell, e)));
        let chain = EpochChain::build_until(clients.collect(), TXID(txid)).await;
        let chain = chain.unwrap();
        assert_eq!(chain.spans().last().unwrap().0, epoch);
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("restored");
        replica::restore(&chain, &path, TXID(txid)).await.unwrap();
        read_image(&rusqlite::Connection::open(path).unwrap())
    }
}

/// A small limit makes the base join: every fold is then the whole database.
fn bases_only(node: &Node) {
    let small = &node.ltx.whole_image_bytes;
    small.store(100 << 10, Ordering::Relaxed);
}

const FACET: &str = "Room:a/facets/f";

/// A facet that is not open uploads nothing. Another node can have its root by then and
/// delete it, and an object that arrives later would bring it back, or break it when the
/// epoch that it continues is gone.
#[test]
fn a_facet_makes_its_chain_shorter_only_while_it_opens() {
    run(async {
        for paged in [false, true] {
            let mut node = Node::start_for_sleep_as(FACET).await;
            let mut longest = 0;
            for value in 4..34 {
                node.write(value..=value);
                let image = node.image();
                let evicted = node.ltx.evict(FACET, node.epoch, false, None).await;
                evicted.unwrap();
                assert!(node.ltx.chain_folds.lock().unwrap().is_empty());
                if paged {
                    node = node.elsewhere(true);
                }
                let objects = node.store.object_puts.load(Ordering::SeqCst);
                asyncrt::sleep(Duration::from_millis(5)).await;
                assert_eq!(node.store.object_puts.load(Ordering::SeqCst), objects);
                node.wake_as(true).await;
                assert_eq!(node.vfs.is_some(), paged);
                assert_eq!(node.image(), image);
                let (epochs, _) = node.chain().await;
                longest = longest.max(epochs.len());
                assert_eq!(node.handle().below.size().epochs, epochs.len() as u64);
                assert!(
                    node.captured_bytes() < SMALL_IMAGE,
                    "the first write is small"
                );
            }
            assert!((5..=8).contains(&longest), "paged {paged}: {longest}");
            assert_eq!(node.store.bases.load(Ordering::SeqCst), 0);
            assert_eq!(node.restored().await.values, values(33));

            // The next owner deletes it, and nobody has an upload under way.
            node.ltx
                .evict(FACET, node.epoch, false, None)
                .await
                .unwrap();
            let mut other = node.elsewhere(paged);
            other.wake_as(true).await;
            other.ltx.delete_local(FACET, other.epoch);
            other.ltx.delete_streams(FACET).await.unwrap();
            let left: Vec<_> = node.store.inner.list(None).try_collect().await.unwrap();
            assert_eq!(left.len(), 0, "{left:?}");
        }
    });
}

/// `ctx.facets.delete()` and a facet that gets the same name again. The old one is not open
/// in this epoch, and its copy is there.
#[test]
fn a_facet_made_again_does_not_begin_with_the_copy_of_the_deleted_one() {
    run(async {
        for (deleted, paged) in [(FACET, false), (FACET, true), ("Room:a/facets", false)] {
            let mut node = Node::start_for_sleep_as(FACET).await;
            if paged {
                node.sleep().await;
                node = node.elsewhere(true);
                node.wake_as(true).await;
            }
            node.sleep().await;
            assert!(node.part().exists() || node.evicted_file().exists());
            // Below the first one another facet of a like name stays.
            let other = "Room:a/facets/f2";
            let one = std::mem::replace(&mut node.cell, other.into());
            let epoch = std::mem::replace(&mut node.epoch, 1);
            node.vfs = activate(&node.ltx, other, 1, true, false).await.vfs;
            node.sql("CREATE TABLE t (id INTEGER PRIMARY KEY); CREATE TABLE base (id INTEGER PRIMARY KEY, written, fill BLOB);
                      INSERT INTO base VALUES (1, 0, zeroblob(100000));");
            node.sleep().await;
            let others = node.evicted_file();
            assert!(others.exists());
            (node.cell, node.epoch) = (one, epoch);

            node.ltx.forget_copies(deleted, None);
            // Before the first request to the bucket, so no opening comes in between.
            assert!(!node.part().exists() && !node.evicted_file().exists());
            assert_eq!(others.exists(), deleted == FACET);
            node.ltx.delete_streams(FACET).await.unwrap();
            node.wake().await;
            let connection = node.connect();
            let tables = "SELECT count(*) FROM sqlite_schema WHERE name NOT GLOB '_litestream*'";
            let tables: u64 = connection.query_row(tables, [], |row| row.get(0)).unwrap();
            assert_eq!(tables, 0, "the facet begins empty");
        }
    });
}

/// The handler of a facet can keep its connection when the turn that closes it fails. What
/// it writes then is not in the bucket.
#[test]
fn a_facet_that_somebody_still_has_open_keeps_no_copy() {
    run(async {
        for writes in [false, true] {
            let mut node = Node::start_for_sleep_as(FACET).await;
            let left_open = node.connect();
            let rows = |connection: &rusqlite::Connection| -> u64 {
                let count = "SELECT count(*) FROM t";
                connection.query_row(count, [], |row| row.get(0)).unwrap()
            };
            rows(&left_open);
            let image = node.image();
            node.sleep().await;
            assert!(!node.evicted_file().exists());
            if writes {
                let _ = left_open.execute("INSERT INTO t VALUES (99)", []);
            }
            assert!(!node.wake().await, "it reads the bucket");
            assert_eq!(node.image(), image);
        }
    });
}

/// Only a process that saw the close knows that nobody wrote since. And a facet that was
/// not open in the last epoch has a copy that no epoch can use.
#[test]
fn a_facet_uses_only_a_copy_that_this_process_knows() {
    run(async {
        for small in [false, true] {
            let node = Node::start_for_sleep_as(FACET).await;
            node.sleep().await;
            let copy = node.evicted_file();
            let mut node = node.restarted();
            assert!(copy.exists());
            if small {
                let limit = &node.ltx.whole_image_bytes;
                limit.store(1 << 30, Ordering::Relaxed);
            }
            assert!(!node.wake().await);
            node.sleep().await;
            assert_eq!(
                node.evicted_file().exists(),
                !small,
                "a small one leaves none"
            );
        }
        let node = Node::start_for_sleep_as(FACET).await;
        node.sleep().await;
        activate(&node.ltx, "Room:a", 2, true, false).await;
        assert!(node.evicted_file().exists(), "the epoch before");
        node.ltx.evict("Room:a", 2, true, None).await.unwrap();
        activate(&node.ltx, "Room:a", 3, false, false).await;
        assert!(!node.evicted_file().exists());
    });
}

/// A facet that goes on from its copy makes its chain shorter too, while it opens.
#[test]
fn a_facet_that_keeps_its_copy_has_a_short_chain() {
    run(async {
        let mut node = Node::start_for_sleep_as(FACET).await;
        let (mut longest, mut local) = (0, 0);
        for value in 4..44 {
            node.write(value..=value);
            let image = node.image();
            node.sleep().await;
            assert!(node.ltx.chain_folds.lock().unwrap().is_empty());
            assert_eq!(node.restored().await, image);
            local += u32::from(node.wake().await);
            assert_eq!(node.image(), image);
            let (epochs, _) = node.chain().await;
            longest = longest.max(epochs.len());
            assert_eq!(node.handle().below.size().epochs, epochs.len() as u64);
            assert!(node.captured_bytes() < SMALL_IMAGE);
        }
        assert!((5..=8).contains(&longest), "{longest}");
        // The others read the last epochs to join them, and not the database.
        assert!(local >= 28, "{local}");
        assert_eq!(node.store.bases.load(Ordering::SeqCst), 0);
    });
}

/// The facet was never closed for long: one epoch, and an object for each of its rows. To
/// make that shorter takes the whole database, and a request waits.
#[test]
fn a_facet_never_uploads_its_whole_database_while_it_opens() {
    run(async {
        let mut node = Node::start_for_sleep_as(FACET).await;
        for value in 4..150 {
            node.write(value..=value);
            node.synced().await;
        }
        let image = node.image();
        node.ltx.evict(FACET, 1, false, None).await.unwrap();
        assert!(node.chain().await.1 > 128);
        node.wake_as(true).await;
        assert_eq!(node.image(), image);
        assert_eq!(node.folds().await, 0);
    });
}

/// S3 does not answer the upload that would make the chain shorter. The facet opens
/// without it, and the next opening tries again.
#[test]
fn a_facet_opens_while_its_fold_hangs() {
    run(async {
        let mut node = Node::start_for_sleep_as(FACET).await;
        node.store.hang_folds.store(true, Ordering::SeqCst);
        let mut slowest = 0;
        for value in 4..15 {
            node.write(value..=value);
            node.ltx
                .evict(FACET, node.epoch, false, None)
                .await
                .unwrap();
            let started = asyncrt::mono_ms();
            node.wake_as(true).await;
            slowest = slowest.max(asyncrt::mono_ms() - started);
        }
        assert!((1_500..6_000).contains(&slowest), "{slowest} ms");
        assert_eq!(node.image().values, values(14));
        assert!(node.chain().await.0.len() > 8);
        node.store.hang_folds.store(false, Ordering::SeqCst);
        node.ltx
            .evict(FACET, node.epoch, false, None)
            .await
            .unwrap();
        node.wake_as(true).await;
        assert!(node.chain().await.0.len() <= 8);
        assert_eq!(node.image().values, values(14));
    });
}

/// Two owners fold at the same time. The base of the first one arrives, epoch GC deletes
/// what lies below it, and then the fold of the second one arrives, which goes on from
/// the old base.
#[test]
fn a_late_fold_of_a_base_that_is_gone_is_left_out() {
    run(async {
        let mut node = Node::start_for_sleep().await;
        let turn = node.ltx.fold_turn.clone().acquire_owned().await.unwrap();
        let mut ends = Vec::new();
        for value in 4..12 {
            node.write(value..=value);
            node.sleep().await;
            ends.push((node.epoch, TXID(node.chain_end().await)));
            assert!(node.wake().await);
        }
        node.write(12..=12);
        let image = node.image();
        node.sleep().await;
        ends.push((node.epoch, TXID(node.chain_end().await)));
        let (client, room) = (node.ltx.clients_of(CELL), node.ltx.fold_room());
        let fold = async |at, base| {
            let store = node.store.as_ref();
            let listed = chain_end::Listed::read(store, "", CELL, at, &client).await;
            let rule = chain_end::Rule {
                database: 1 << 30,
                small: if base { 1 << 30 } else { 0 },
                base,
            };
            let fold = listed.unwrap().fold(rule, &client, &room).await;
            fold.unwrap().expect("the chain is long")
        };
        let [.., first, second] = ends[..] else {
            unreachable!()
        };
        let base = fold(first, true).await;
        let late = fold(second, false).await;
        base.publish(client(first.0)).await.unwrap();
        for epoch in 1..first.0 {
            client(epoch).delete_all().await.unwrap();
        }
        late.publish(client(second.0)).await.unwrap();

        assert_eq!(node.chain().await.0, [first.0, second.0]);
        assert_eq!(node.restored().await, image);
        for paged in [false, true] {
            let mut other = node.elsewhere(paged);
            other.epoch += usize::from(paged) as u64;
            other.wake_as(true).await;
            assert_eq!(other.image(), image);
        }
        drop(turn);
    });
}

/// A stream that is deleted has no use for a fold.
#[test]
fn a_deletion_begins_no_fold() {
    run(async {
        let mut node = Node::start_for_sleep().await;
        for value in 4..10 {
            node.write(value..=value);
            node.sleep().await;
            assert!(node.wake().await);
        }
        for discard in [false, true] {
            node.write(10..=10);
            node.synced().await;
            assert!(node.ltx.chain_folds.lock().unwrap().is_empty());
            match discard {
                false => node.ltx.delete_local(CELL, node.epoch),
                true => node.ltx.discard(CELL, node.epoch),
            }
            assert!(node.ltx.chain_folds.lock().unwrap().is_empty());
            node.wake().await;
        }
    });
}

/// The cell sleeps again and again while the fold of another one has the turn.
#[test]
fn sleeps_that_wait_for_a_turn_make_one_fold() {
    run(async {
        for whole in [false, true] {
            let mut node = Node::start_for_sleep().await;
            if whole {
                bases_only(&node);
            }
            let turn = node.ltx.fold_turn.clone().acquire_owned().await.unwrap();
            for value in 4..20 {
                node.write(value..=value);
                node.sleep().await;
                assert!(node.wake().await);
            }
            assert_eq!(node.ltx.chain_folds.lock().unwrap().len(), 1);
            drop(turn);
            node.folded().await;
            assert_eq!(node.folds().await, 1, "whole {whole}");
            // The next ones look at the chain as it is now.
            for value in 20..24 {
                node.write(value..=value);
                node.sleep().await;
                node.folded().await;
                assert!(node.wake().await);
            }
            assert!(node.chain().await.0.len() <= 8);
            assert_eq!(node.folds().await, 2, "whole {whole}");
            node.sleep().await;
            assert_eq!(node.restored().await.values, values(23));
        }
    });
}

/// The cell slept twice while its fold waited, and these epochs still count the chain
/// that was. The bucket says what it is, so the next sleep needs no fold.
#[test]
fn a_fold_that_another_one_made_needless_is_not_made() {
    run(async {
        for whole in [false, true] {
            let mut node = Node::start_for_sleep().await;
            if whole {
                bases_only(&node);
            }
            let turn = node.ltx.fold_turn.clone().acquire_owned().await.unwrap();
            let mut value = 4;
            let mut after = 0;
            while after < 2 {
                node.write(value..=value);
                node.sleep().await;
                assert!(node.wake().await);
                value += 1;
                after += usize::from(!node.ltx.chain_folds.lock().unwrap().is_empty());
            }
            drop(turn);
            node.folded().await;
            let folds = node.folds().await;
            node.write(value..=value);
            // Or it has looked, and is gone again, before the test does.
            let turn = node.ltx.fold_turn.clone().acquire_owned().await.unwrap();
            node.sleep().await;
            assert!(!node.ltx.chain_folds.lock().unwrap().is_empty(), "it looks");
            drop(turn);
            node.folded().await;
            assert_eq!((folds, node.folds().await), (1, 1), "whole {whole}");
            assert!(node.wake().await);
            assert_eq!(
                node.handle().below.size().epochs,
                node.chain().await.0.len() as u64
            );
        }
    });
}

impl Node {
    async fn folds(&self) -> usize {
        let top = celld_ltx::replica::SNAPSHOT_LEVEL;
        self.objects_at(top).await + self.objects_at(top - 1).await
    }
}

/// The files of an epoch that goes on do not say where it begins. The process that opens
/// them again would fold from transaction 1 and fail each time.
#[test]
fn a_clean_reload_leaves_an_epoch_that_goes_on_to_the_bucket() {
    run(async {
        let mut node = Node::start_for_sleep().await;
        for value in 4..7 {
            node.write(value..=value);
            node.sleep().await;
            assert!(node.wake().await);
        }
        node.write(7..=9);
        let image = node.image();
        node.ltx
            .close_for_reload(CELL, node.epoch, true)
            .await
            .unwrap();
        assert!(!node.ltx.db_path(CELL, node.epoch).exists());
        let mut node = node.restarted();
        assert!(!node.wake().await);
        assert_eq!(node.image(), image);
        let end = node.write(10..=12);
        node.synced().await;
        assert_eq!(node.fold().await, CompactionOutcome::Advanced);
        assert_eq!(node.local(), [end]);
        assert_eq!(node.handle().below.size().epochs, 5);
        assert_eq!(node.chain().await.0.len(), 5);
    });
}

/// The object of a fold is on the disk of the cells until it is uploaded. Without room
/// for a new base the base stays, and without any room the small epochs are joined in
/// memory: how often a cell slept never makes its chain long.
#[test]
fn a_disk_without_room_makes_no_chain_long() {
    run(async {
        for room in [100 << 10, 0] {
            let mut node = Node::start_for_sleep().await;
            let mut disk = crate::node_log::scratch::Budget::from_env();
            (disk.limit, disk.free) = (room, 0);
            Arc::get_mut(&mut node.ltx).unwrap().scratch_budget = Arc::new(disk);
            bases_only(&node);
            for value in 4..44 {
                node.write(value..=value);
                node.sleep().await;
                node.folded().await;
                assert!(node.chain().await.0.len() <= 8, "{room} bytes of room");
                assert!(node.wake().await);
            }
            assert!(node.folds().await > 2);
            assert_eq!(node.store.bases.load(Ordering::SeqCst), 0);
            node.sleep().await;
            assert_eq!(node.restored().await.values, values(43));
        }
    });
}

/// The epochs that a fold has joined are of no use to a restore of the cell as it is.
/// The owner pays for them, so they go after the grace, as those below a base do.
#[test]
fn epoch_gc_deletes_what_a_fold_has_joined() {
    run(async {
        let mut node = Node::start_for_sleep().await;
        for value in 4..64 {
            node.write(value..=value);
            node.sleep().await;
            node.folded().await;
            assert!(node.wake().await);
        }
        node.write(64..=64);
        node.synced().await;
        let image = node.image();
        let clients = node.ltx.clients_of(CELL);
        let listed = async || {
            let store = node.store.as_ref();
            let listed = list_chain(store, "", CELL, |_| true, |e| clients(e)).await;
            listed.unwrap().0
        };
        assert_eq!(listed().await.len(), 61);
        let collect = async |grace| {
            let owner = || async { Ok(true) };
            let pass = node.ltx.gc_superseded_epochs(CELL, 61, grace, owner);
            pass.await.unwrap().unwrap()
        };
        // A fold that was under way can still arrive, so an hour at least.
        assert!(collect(0).await.deleted.is_empty());
        let least = &node.ltx.replaced_grace_ms;
        least.store(0, Ordering::Relaxed);
        let outcome = collect(0).await;
        assert!(outcome.settled && outcome.retired_below == 1, "{outcome:?}");
        let (chain, _) = node.chain().await;
        assert!(listed().await.len() <= chain.len() + 1, "{chain:?}");
        assert_eq!(node.restored().await, image);

        // A log of one of these epochs is recovered later. Its rows are not missing.
        let mark = node.ltx.retired_mark(CELL).await;
        let last = *outcome.deleted.last().unwrap();
        assert!(celld_logic::epoch_gc::retired(last, mark));
        assert!(!celld_logic::epoch_gc::retired(60, mark));
        let rows = node.ltx.chain_rows(CELL, last, vec![(9_999, vec![1])]);
        let rows = rows.await.unwrap();
        assert!(rows.rows.is_empty() && rows.hole.is_none());

        node.sleep().await;
        let mut other = node.elsewhere(false);
        other.wake_as(true).await;
        assert_eq!(other.image(), image);
    });
}

/// A thousand sleeps would make a chain of a thousand epochs, and a paged cell did.
#[test]
fn the_chain_of_a_cell_that_sleeps_often_stays_short() {
    run(async {
        for paged in [false, true] {
            let mut node = Node::start_for_sleep().await;
            if paged {
                node.sleep().await;
                node.folded().await;
                node = node.elsewhere(true);
                node.wake().await;
            }
            let mut longest = 0;
            for value in 4..34 {
                node.write(value..=value);
                node.filled().await;
                node.sleep().await;
                node.folded().await;
                longest = longest.max(node.chain().await.0.len());
                assert!(node.wake().await);
            }
            assert!((2..=8).contains(&longest), "paged {paged}: {longest}");
            assert_eq!(node.image().values, values(33));
            node.sleep().await;
            assert_eq!(node.restored().await.values, values(33));
        }
    });
}

impl Node {
    /// The listings that `work` makes.
    async fn listings<T>(&self, work: impl Future<Output = T>) -> (T, u64) {
        let before = self.store.listings.load(Ordering::SeqCst);
        let done = work.await;
        (done, self.store.listings.load(Ordering::SeqCst) - before)
    }

    /// Fill epoch 1 until a listing of the stream needs a second page.
    async fn fill_a_page(&self) {
        let key = |n| ObjPath::from(format!("cells/{}/ltx/e1/left-{n:04}", self.cell));
        for n in 0..1_000 {
            let put = self.store.inner.put(&key(n), "".into()).await;
            put.unwrap();
        }
    }

    /// The first and the last transaction and the epochs of the chain that a restore
    /// finds, and the number of listings.
    async fn found(&self) -> (u64, u64, Vec<u64>, u64) {
        let clients = self.ltx.clients_of(&self.cell);
        let store = self.store.as_ref();
        let listed = list_chain(store, "", &self.cell, |_| true, |e| clients(e));
        let (listed, listings) = self.listings(listed).await;
        let chain = listed.unwrap().1.unwrap();
        let (first, last) = (chain.spans()[0].1, chain.max_txid());
        let plan = replica::calc_restore_plan(&chain, TXID(0)).await.unwrap();
        assert_eq!(plan.last().unwrap().max_txid, last, "a plan without a gap");
        let epochs = chain.spans().iter().map(|(epoch, _)| *epoch).collect();
        (first.0, last.0, epochs, listings)
    }
}

/// An object with ten facets, each with an epoch of one small snapshot. S3 charges a
/// listing like an upload, and an object that sleeps after a few minutes wakes often.
#[test]
fn a_wake_lists_each_facet_once() {
    run(async {
        let mut root = Node::start_for_sleep().await;
        let mut facets = Vec::new();
        for n in 0..10 {
            let mut facet = root.elsewhere(false);
            facet.ltx = root.ltx.clone();
            facet.cell = format!("{CELL}/facets/f{n}");
            activate(&facet.ltx, &facet.cell, 1, true, false).await;
            facet.sql(
                "CREATE TABLE t (value INTEGER);
                 CREATE TABLE base (id INTEGER PRIMARY KEY, written INTEGER, fill BLOB);",
            );
            facet.write(n..=n);
            facet.evict().await;
            facets.push(facet);
        }
        let mut listings = 0;
        for (n, facet) in facets.iter_mut().enumerate() {
            facet.epoch += 1;
            let wake = activate(&facet.ltx, &facet.cell, 2, false, false);
            let listed = root.listings(wake).await.1;
            listings += listed;
            assert_eq!(facet.image().values, [n as i64]);
        }
        assert_eq!(listings, 10);

        // The keys of its facets are not in the listing of the object.
        facets[0].fill_a_page().await;
        root.write(4..=4);
        let image = root.image();
        root.sleep().await;
        root = root.restarted();
        let store = root.store.clone();
        let before = store.listings.load(Ordering::SeqCst);
        root.wake_as(true).await;
        assert_eq!(store.listings.load(Ordering::SeqCst) - before, 1);
        assert_eq!(root.image(), image);
    });
}

/// The keys come in the order of their bytes: e1, e10, e11, e12, e2.
#[test]
fn a_restore_lists_a_chain_of_many_epochs_once() {
    run(async {
        let mut node = Node::start_for_sleep().await;
        let _no_fold = node.ltx.fold_turn.clone().acquire_owned().await.unwrap();
        for value in 4..15 {
            node.write(value..=value);
            node.sleep().await;
            let epochs: Vec<u64> = (1..=node.epoch).collect();
            let (first, _, found, listings) = node.found().await;
            assert_eq!((first, found, listings), (1, epochs, 1));
            assert!(node.wake().await);
        }
        node.write(15..=15);
        let image = node.image();
        node.sleep().await;
        for paged in [false, true] {
            let mut other = node.elsewhere(paged);
            other.epoch += u64::from(paged);
            let store = node.store.clone();
            let before = store.listings.load(Ordering::SeqCst);
            other.wake_as(true).await;
            assert_eq!(store.listings.load(Ordering::SeqCst) - before, 1);
            assert_eq!(other.vfs.is_some(), paged);
            assert_eq!(other.image(), image);
            other.ltx.discard(CELL, other.epoch);
        }

        // More keys than a page has: the epochs, and then each of them.
        node.fill_a_page().await;
        let (first, _, found, listings) = node.found().await;
        assert!(found.len() >= 12);
        assert_eq!((first, listings), (1, 2 + found.len() as u64));
        assert_eq!(node.restored().await, image);
    });
}

/// Another node writes while a reader lists: at each listing, the last row and the next
/// epoch arrive, or the object that joins the last epochs, or epoch GC deletes what
/// this object replaced. The reader finds a chain without a gap, from the base to a
/// transaction that was the last one at some moment of its listings.
#[test]
fn a_chain_is_whole_when_another_node_writes_between_its_listings() {
    run(async {
        for many_keys in [false, true] {
            let mut node = Node::start_for_sleep().await;
            let turn = node.ltx.fold_turn.clone().acquire_owned().await.unwrap();
            for value in 4..14 {
                node.write(value..=value);
                node.sleep().await;
                assert!(node.wake().await);
            }
            if many_keys {
                node.fill_a_page().await;
            }
            let now = async || {
                let listed = node.store.inner.list(None);
                let listed: Vec<_> = listed.try_collect().await.unwrap();
                let paths = listed.into_iter().map(|object| object.location);
                paths.collect::<BTreeSet<_>>()
            };
            let new = async |old: &BTreeSet<ObjPath>| {
                let mut put = Vec::new();
                for path in now().await.difference(old) {
                    let object = node.store.inner.get(path).await.unwrap();
                    put.push((path.clone(), object.bytes().await.unwrap()));
                }
                put
            };
            let old = now().await;
            node.write(14..=14);
            node.sleep().await;
            let mut next = node.elsewhere(false);
            next.wake_as(true).await;
            next.write(15..=15);
            next.synced().await;
            let written = Meanwhile {
                put: new(&old).await,
                delete: Vec::new(),
            };
            let old = now().await;
            let end = (next.epoch, TXID(next.found().await.1));
            let clients = next.ltx.clients_of(CELL);
            let listed =
                chain_end::Listed::read(next.store.as_ref(), "", CELL, end, &clients).await;
            let rule = chain_end::Rule {
                database: 1 << 30,
                small: 0,
                base: false,
            };
            let room = next.ltx.fold_room();
            let fold = listed.unwrap().fold(rule, &clients, &room).await;
            let fold = fold.unwrap().expect("the chain is long");
            fold.publish(clients(end.0)).await.unwrap();
            let folded = Meanwhile {
                put: new(&old).await,
                delete: Vec::new(),
            };
            let left = next.found().await.2;
            assert!(left.len() < 4, "{left:?}");
            let replaced = |path: &ObjPath| {
                let epoch = path.as_ref().split("/ltx/e").nth(1).unwrap();
                let epoch = epoch.split('/').next().unwrap().parse().unwrap();
                !left.contains(&epoch)
            };
            let collected = Meanwhile {
                put: Vec::new(),
                delete: old.iter().filter(|path| replaced(path)).cloned().collect(),
            };
            assert!(!collected.delete.is_empty());
            let image = next.image();

            // Back, one step at a time.
            for (name, change) in [
                ("collected", collected),
                ("folded", folded),
                ("written", written),
            ] {
                let back = {
                    let mut put = Vec::new();
                    for path in &change.delete {
                        let object = node.store.inner.get(path).await.unwrap();
                        put.push((path.clone(), object.bytes().await.unwrap()));
                    }
                    let delete = change.put.iter().map(|(path, _)| path.clone());
                    Meanwhile {
                        put,
                        delete: delete.collect(),
                    }
                };
                let inner = node.store.inner.clone();
                let after = next.found().await.1;
                if name != "collected" {
                    back.clone().apply(inner.as_ref()).await;
                }
                let before = next.found().await;
                for at in 1..=before.3 {
                    let made = node.store.listings.load(Ordering::SeqCst);
                    *node.store.meanwhile.lock().unwrap() = Some((made + at, change.clone()));
                    let (first, last, epochs, _) = next.found().await;
                    assert!(node.store.meanwhile.lock().unwrap().is_none());
                    assert_eq!(first, 1, "{name} at {at}: {epochs:?}");
                    assert!(
                        (before.1..=after).contains(&last),
                        "{name} at {at}: t{last}"
                    );
                    if name != "written" {
                        assert_eq!(next.restored().await, image, "{name} at {at}");
                    }
                    back.clone().apply(inner.as_ref()).await;
                }
            }
            drop(turn);
        }
    });
}

impl Node {
    fn hydration(&self) -> celld_ltx::paged_vfs::Hydration {
        celld_ltx::paged_vfs::hydration(self.vfs.as_deref().unwrap()).unwrap()
    }

    /// Wait for the end of the background fill, if the cell is paged.
    async fn filled(&self) {
        let handle = self.handle();
        let Some(fill) = &handle.hydration else {
            return;
        };
        while !fill.complete.load(Ordering::SeqCst) {
            asyncrt::sleep(Duration::from_millis(2)).await;
        }
    }
}

/// A pod that starts again pages the cell in. Once the fill has completed the file is
/// the whole database, and the wakes after that need the bucket no more.
#[test]
fn a_paged_database_that_is_filled_is_kept_at_a_sleep() {
    run(async {
        let first = Node::start_for_sleep().await;
        first.evict().await;
        let mut node = first.elsewhere(true);
        node.wake_as(true).await;
        assert!(node.vfs.is_some());
        let mut next = 10;
        for writes in [0, 3, 0, 2] {
            node.filled().await;
            for _ in 0..writes {
                node.write(next..=next);
                node.sql(&format!(
                    "UPDATE base SET fill = randomblob(5000) WHERE id = {next};"
                ));
                next += 1;
            }
            let image = node.image();
            node.sleep().await;
            assert_eq!(node.restored().await, image);
            assert!(node.wake().await, "after {writes} writes the file is used");
            assert!(node.vfs.is_none(), "the file has all pages");
            assert_eq!(node.image(), image);
        }
        // The epochs go on from each other, as another node sees them.
        let image = node.image();
        node.sleep().await;
        let mut other = node.elsewhere(true);
        other.wake_as(true).await;
        assert_eq!(other.image(), image);
    });
}

impl Node {
    /// The cell on a node that pages it in and fills nothing by itself, with more rows
    /// than one read ahead brings.
    async fn with_holes() -> Self {
        Self::with_holes_below(2500).await
    }

    async fn with_holes_below(last: u32) -> Self {
        let first = Node::start_for_sleep().await;
        first.sql(&format!(
            "WITH RECURSIVE n(id) AS (SELECT 1000 UNION ALL SELECT id + 1 FROM n WHERE id < {last})
             INSERT INTO base SELECT id, 0, randomblob(3000) FROM n;"
        ));
        first.capture();
        first.evict().await;
        let directory = tempfile::tempdir().unwrap();
        let ltx = start_paged(&directory.path().join("node"), first.store.clone(), "0");
        let mut node = first.of(directory, ltx);
        node.wake_as(true).await;
        node
    }

    fn part(&self) -> PathBuf {
        self.evicted_file().with_extension("part")
    }
}

/// Without all pages the file is a part of the database. The next epoch goes on with it:
/// it asks the bucket for nothing that is there, and for the holes when it needs them.
#[test]
fn a_paged_database_with_holes_goes_on_after_a_sleep() {
    run(async {
        for seed in 1..=4_u64 {
            let mut dice = Dice(0x9e37_79b9_7f4a_7c15_u64.wrapping_mul(seed));
            let mut node = Node::with_holes().await;
            let mut next = 10;
            for cycle in 0..14 {
                for _ in 0..dice.roll(5) {
                    let row = 1000 + dice.roll(1500);
                    let size = dice.roll(9000);
                    node.sql(&match dice.roll(6) {
                        0 | 1 => format!("INSERT INTO t VALUES ({next});"),
                        2 | 3 => format!(
                            "UPDATE base SET written = {next}, fill = randomblob({size}) WHERE id = {row};"
                        ),
                        4 => format!("DELETE FROM base WHERE id BETWEEN {row} AND {row} + 20;"),
                        _ => format!("INSERT OR REPLACE INTO base VALUES ({row}, {next}, zeroblob({size}));"),
                    });
                    next += 1;
                    if dice.roll(2) == 0 {
                        node.capture();
                    }
                }
                let had = node.hydration();
                assert!(!had.complete(), "seed {seed}, cycle {cycle}");
                node.sleep().await;
                assert!(node.part().exists() && !node.evicted_file().exists());
                node.folded().await;
                assert!(
                    node.wake().await,
                    "seed {seed}, cycle {cycle}: the part is used"
                );
                // The close brought no page, and the wake lost none.
                assert_eq!(node.hydration().hydrated, had.hydrated);
            }
            // The pages of the file and those that come now are one database.
            node.sleep().await;
            let restored = node.restored().await;
            node.wake().await;
            assert_eq!(node.image(), restored, "seed {seed}");
            node.sleep().await;
            assert_eq!(node.restored().await, restored, "seed {seed}");
        }
    });
}

/// A part takes the room of the pages that it has. It gives that to a full disk and to the
/// limit of the cache as a whole copy does, and what the process knows of it goes too.
#[test]
fn a_part_counts_and_gives_way_with_the_bytes_that_it_has() {
    run(async {
        for full_disk in [true, false] {
            // APFS fills the holes of a file below about 20 MB.
            let mut node = Node::with_holes_below(11_000).await;
            node.sleep().await;
            let (part, image) = (node.part(), node.restored().await);
            let file = std::fs::metadata(&part).unwrap();
            let real = std::os::unix::fs::MetadataExt::blocks(&file) * 512;
            assert!(real < file.len() / 2, "{real} of {}", file.len());
            let end = || node.ltx.preserved.lock().unwrap().end(&part).is_some();
            // The first look walks the directory, and must know the part after that too.
            assert_eq!(node.ltx.prune_local_cache(real).unwrap(), (1, 0, real));
            assert!(part.exists() && end());
            if full_disk {
                node.ltx.preserved.lock().unwrap().disk.set_space(|_| {
                    Ok(crate::node_log::scratch::Space {
                        free: 0,
                        total: 1 << 30,
                    })
                });
                assert_eq!(node.ltx.keep_disk_free().unwrap(), 1);
                node.ltx
                    .preserved
                    .lock()
                    .unwrap()
                    .disk
                    .set_space(crate::node_log::scratch::space);
            } else {
                assert_eq!(node.ltx.prune_local_cache(real - 1).unwrap(), (0, 1, 0));
            }
            assert!(!part.exists() && !end());
            assert!(!node.wake().await, "there is no part to go on from");
            assert_eq!(node.image(), image);
        }
    });
}

/// Only the process that left a part knows its holes, and only for as long as it has the
/// memory for that.
#[test]
fn a_part_that_nobody_knows_is_removed() {
    run(async {
        let node = Node::with_holes().await;
        node.sleep().await;
        let (part, image) = (node.part(), node.restored().await);
        let name = part.strip_prefix(node.directory.path()).unwrap().to_owned();
        let mut node = node.restarted();
        let part = node.directory.path().join(name);
        assert!(part.exists());
        assert!(!node.wake().await);
        assert!(!part.exists());
        assert_eq!(node.image(), image);

        let mut node = Node::with_holes().await;
        let image = node.restored().await;
        node.ltx.preserved.lock().unwrap().parts_memory = 1_000;
        node.sleep().await;
        assert!(!node.part().exists());
        assert!(!node.wake().await);
        assert_eq!(node.image(), image);
    });
}

/// A copy that is not the one the close left is of no use, whatever its size is: a large
/// one that lost its end looks like a small one, and the epoch would open with it as the
/// whole of the database. The first case is from a review of another agent.
#[test]
fn a_copy_that_changed_is_dropped_at_any_size() {
    let cut = |copy: &Path, length| {
        let file = std::fs::OpenOptions::new().write(true).open(copy);
        file.unwrap().set_len(length).unwrap();
    };
    let write = |copy: &Path, _| {
        let other = rusqlite::Connection::open(copy).unwrap();
        other
            .execute_batch("PRAGMA journal_mode = DELETE; UPDATE base SET written = 99;")
            .unwrap();
    };
    run(async move {
        for (large, change, length) in [
            (true, &cut as &dyn Fn(&Path, u64), 0),
            (true, &cut, 8192),
            (false, &cut, 0),
            (false, &write, 0),
        ] {
            for looked_through in [false, true] {
                let mut node = Node::start_large().await;
                if large {
                    let whole = &node.ltx.whole_image_bytes;
                    whole.store(SMALL_IMAGE, Ordering::Relaxed);
                }
                let image = node.image();
                node.sleep().await;
                change(&node.evicted_file(), length);
                if looked_through {
                    // The index of the copies is made anew from the disk.
                    node.ltx.prune_local_cache(u64::MAX).unwrap();
                }
                assert!(!node.wake().await, "{large} {length} {looked_through}");
                assert_eq!(node.image(), image);
                node.write(4..=4);
                let image = node.image();
                node.sleep().await;
                assert_eq!(node.restored().await, image);
            }
        }
    });
}

#[path = "short_sleep_database_tests.rs"]
mod short_sleep_database_tests;
