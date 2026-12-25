// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! The databases of evicted cells are copies of what the bucket has, so they make room
//! before a write fails for want of it.

use super::*;
use crate::node_log::scratch::Space;
use crate::replication::PreservedCache;

const MIB: u64 = 1 << 20;

/// A disk of `total` bytes, of which others use `others` and the files of the node the
/// rest.
fn on_a_disk(ltx: &LtxRepl, total: u64, others: u64) {
    ltx.preserved.lock().unwrap().disk.set_space(move |watch| {
        let free = total.saturating_sub(others + bytes_below(watch));
        Ok(Space { free, total })
    });
}

/// A file or a directory that goes meanwhile counts as nothing.
fn bytes_below(directory: &Path) -> u64 {
    let gone = |error: &std::io::Error| assert_eq!(error.kind(), std::io::ErrorKind::NotFound);
    let Ok(entries) = std::fs::read_dir(directory).inspect_err(gone) else {
        return 0;
    };
    let bytes = |entry: std::io::Result<std::fs::DirEntry>| {
        let entry = entry?;
        match entry.file_type()?.is_dir() {
            true => Ok(bytes_below(&entry.path())),
            false => Ok(entry.metadata()?.len()),
        }
    };
    entries
        .map(|entry| bytes(entry).inspect_err(gone).unwrap_or(0))
        .sum()
}

/// `count` cells of `mib` MiB each that sleep on a node of their own, the first for the
/// longest time. Returns their copies too.
async fn sleepers(count: u64, mib: u64) -> (Node, Vec<PathBuf>) {
    let mut node = Node::start(CELL).await;
    let mut copies = Vec::new();
    for index in 0..count {
        node.cell = format!("Room:sleeper-{index}");
        activate(&node.ltx, &node.cell, 1, true, false).await;
        node.sql(&format!(
            "CREATE TABLE t (fill BLOB);
             WITH RECURSIVE n(id) AS (SELECT 1 UNION ALL SELECT id + 1 FROM n WHERE id < {mib})
             INSERT INTO t SELECT randomblob(1048576) FROM n;"
        ));
        node.ltx.evict(&node.cell, 1, true, None).await.unwrap();
        copies.push(node.ltx.db_path(&node.cell, 1).with_extension("evicted"));
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(copies.iter().all(|copy| copy.exists()));
    (node, copies)
}

fn left(copies: &[PathBuf]) -> Vec<bool> {
    copies.iter().map(|copy| copy.exists()).collect()
}

/// Activate `cell` of another node's bucket here.
async fn open(ltx: &LtxRepl, cell: &str) -> anyhow::Result<ActivationResult> {
    ltx.activate(ActivationOptions {
        cell,
        epoch: 2,
        fresh: false,
        took_over: true,
        resume_local: false,
        prior: None,
    })
    .await
}

#[test]
fn a_disk_that_fills_up_takes_the_oldest_copies() {
    run(async {
        let (node, copies) = sleepers(4, 10).await;
        let used = bytes_below(&node.directory.path().join("node"));
        // An eighth of 1 GiB stays free, whoever uses the rest.
        let reserve = 128 * MIB;
        on_a_disk(&node.ltx, 1024 * MIB, 1024 * MIB - reserve - used);
        assert_eq!(node.ltx.keep_disk_free().unwrap(), 0);
        assert_eq!(left(&copies), [true; 4]);
        on_a_disk(
            &node.ltx,
            1024 * MIB,
            1024 * MIB - reserve - used + 12 * MIB,
        );
        assert_eq!(node.ltx.keep_disk_free().unwrap(), 2);
        assert_eq!(left(&copies), [false, false, true, true]);
        assert_eq!(node.ltx.keep_disk_free().unwrap(), 0);
        // The others have filled the disk.
        on_a_disk(&node.ltx, 1024 * MIB, 1024 * MIB);
        assert_eq!(node.ltx.keep_disk_free().unwrap(), 2);
        assert_eq!(node.ltx.keep_disk_free().unwrap(), 0);
    });
}

/// The first look of a process, which does not know yet what the one before it left.
#[test]
fn copies_of_an_earlier_process_give_way_too() {
    run(async {
        let (node, copies) = sleepers(2, 4).await;
        let node = node.restarted();
        on_a_disk(&node.ltx, 1024 * MIB, 1024 * MIB);
        assert_eq!(node.ltx.keep_disk_free().unwrap(), 2);
        assert_eq!(left(&copies), [false; 2]);
    });
}

/// Without the room a cell would be paged in, and each of its first reads would be a
/// request to the bucket.
#[test]
fn copies_give_way_to_a_cell_that_opens() {
    run(async {
        let first = Node::start_with_mib(12).await;
        first.evict().await;
        let (node, copies) = sleepers(4, 10).await;
        let ltx = start(&node.directory.path().join("node"), first.store.clone());
        // 5 MiB are free beside what a clone leaves. It takes 12 for the database and
        // 12 for the object that it reads.
        let used = bytes_below(&node.directory.path().join("node"));
        on_a_disk(&ltx, used + CLONE_LEAVES_FREE + 5 * MIB, 0);
        let opened = open(&ltx, CELL).await.unwrap();
        assert!(opened.vfs.is_none(), "the cell is paged in");
        assert_eq!(left(&copies), [false, false, true, true]);
        assert_eq!(ltx.preserved.lock().unwrap().claimed(), 0);
    });
}

/// What does not fit in any case is paged in, and takes no copy with it.
#[test]
fn copies_stay_when_they_are_not_enough() {
    run(async {
        let first = Node::start_with_mib(12).await;
        first.evict().await;
        let (node, copies) = sleepers(1, 4).await;
        let ltx = start(&node.directory.path().join("node"), first.store.clone());
        let used = bytes_below(&node.directory.path().join("node"));
        on_a_disk(&ltx, used + CLONE_LEAVES_FREE, 0);
        let opened = open(&ltx, CELL).await.unwrap();
        assert!(opened.vfs.is_some(), "the cell is cloned");
        assert_eq!(left(&copies), [true]);
    });
}

/// Each of them alone fits, so none may count on the room of another.
#[test]
fn cells_that_open_at_once_do_not_share_their_room() {
    run(async {
        let (node, copies) = sleepers(4, 10).await;
        let cache = &node.ltx.preserved;
        let used = bytes_below(&node.directory.path().join("node"));
        on_a_disk(&node.ltx, used + 15 * MIB, 0);
        let first = PreservedCache::claim(cache, 10 * MIB, MIB).await.unwrap();
        assert!(first.is_some());
        assert_eq!(left(&copies), [true; 4]);
        let second = PreservedCache::claim(cache, 10 * MIB, MIB).await.unwrap();
        assert!(second.is_some());
        assert_eq!(left(&copies), [false, true, true, true]);
        let third = PreservedCache::claim(cache, 50 * MIB, MIB).await.unwrap();
        assert!(third.is_none());
        drop((first, second));
        assert_eq!(cache.lock().unwrap().claimed(), 0);
    });
}

/// A disk whose copies are deleted right before their cell takes them.
struct Emptied(celld_ltx::DirectFileSystem);

impl celld_ltx::FileSystem for Emptied {
    fn rename(&self, from: &Path, to: &Path) -> std::io::Result<()> {
        if from.extension().is_some_and(|name| name == "evicted") {
            self.0.remove_file(from)?;
        }
        self.0.rename(from, to)
    }
    fn read(&self, path: &Path) -> std::io::Result<Vec<u8>> {
        self.0.read(path)
    }
    fn read_dir(&self, path: &Path) -> std::io::Result<Vec<celld_ltx::HostDirEntry>> {
        self.0.read_dir(path)
    }
    fn metadata(&self, path: &Path) -> std::io::Result<celld_ltx::HostMetadata> {
        self.0.metadata(path)
    }
    fn create(&self, path: &Path) -> std::io::Result<celld_ltx::HostFile> {
        self.0.create(path)
    }
    fn open(&self, path: &Path) -> std::io::Result<celld_ltx::HostFile> {
        self.0.open(path)
    }
    fn write(&self, path: &Path, bytes: &[u8]) -> std::io::Result<()> {
        self.0.write(path, bytes)
    }
    fn sync_all(&self, path: &Path) -> std::io::Result<()> {
        self.0.sync_all(path)
    }
    fn remove_file(&self, path: &Path) -> std::io::Result<()> {
        self.0.remove_file(path)
    }
    fn remove_dir_all(&self, path: &Path) -> std::io::Result<()> {
        self.0.remove_dir_all(path)
    }
    fn create_dir_all(&self, path: &Path) -> std::io::Result<()> {
        self.0.create_dir_all(path)
    }
}

/// A cell wakes while another needs the room of its copy. It reads the bucket then, and
/// does not fail.
#[test]
fn a_cell_whose_copy_gave_way_while_it_wakes_reads_the_bucket() {
    run(async {
        let mut node = Node::start_for_sleep().await;
        let image = node.image();
        node.sleep().await;
        let disk = Arc::new(Emptied(celld_ltx::DirectFileSystem));
        Arc::get_mut(&mut node.ltx).unwrap().ltx_host = production_ltx_host().with_filesystem(disk);
        assert!(!node.wake().await, "the copy is gone");
        assert_eq!(node.image(), image);
    });
}

/// The rows of a dead log can be on this disk only, and a copy is in the bucket too.
#[test]
fn copies_give_way_to_a_recovery() {
    run(async {
        let (node, copies) = sleepers(2, 10).await;
        let used = bytes_below(&node.directory.path().join("node"));
        let least = 512 * MIB;
        on_a_disk(&node.ltx, used + least + 5 * MIB, 0);
        node.ltx.scratch_budget.ask_the_cache(4 * MIB).await;
        assert_eq!(left(&copies), [true, true]);
        node.ltx.scratch_budget.ask_the_cache(12 * MIB).await;
        assert_eq!(left(&copies), [false, true]);
    });
}

/// The fill of a paged cell leaves room for the writes of the live cells, and goes on when
/// there is more.
#[test]
fn the_fill_of_a_paged_cell_leaves_room_for_writes() {
    run(async {
        let first = Node::start_with_mib(40).await;
        let whole = first.image();
        first.evict().await;
        let directory = tempfile::tempdir().unwrap();
        let watch = directory.path().join("node");
        let ltx = start_paged(&watch, first.store.clone(), "64");
        // A step of the fill needs up to 12 of the 24 MiB to spare.
        let disk = CLONE_LEAVES_FREE + 24 * MIB;
        let cell = watch.clone();
        ltx.preserved.lock().unwrap().disk.set_space(move |_| {
            let free = disk.saturating_sub(allocated_below(&cell));
            Ok(Space { free, total: disk })
        });
        let vfs = open(&ltx, CELL).await.unwrap().vfs.unwrap();
        let hydration = || celld_ltx::paged_vfs::hydration(&vfs).unwrap();
        tokio::time::sleep(Duration::from_secs(4)).await;
        // On a busy machine the last step that had room may still run.
        let started = std::time::Instant::now();
        while ltx.preserved.lock().unwrap().claimed() > 0 {
            assert!(started.elapsed().as_secs() < 30, "the room stays claimed");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let used = allocated_below(&watch) / MIB;
        assert!((4..=24).contains(&used), "the node uses {used} MiB");
        assert!(!hydration().complete());
        let image = || {
            let (path, flags) = (ltx.db_path(CELL, 2), rusqlite::OpenFlags::default());
            read_image(&rusqlite::Connection::open_with_flags_and_vfs(path, flags, &*vfs).unwrap())
        };
        assert_eq!(image(), whole);
        assert!(ltx.beside.bytes() > 0);
        on_a_disk(&ltx, 1024 * MIB, 0);
        let started = std::time::Instant::now();
        while !hydration().complete() {
            assert!(started.elapsed().as_secs() < 30, "the fill does not go on");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        ltx.rest_paged_memory();
        assert_eq!(ltx.beside.bytes(), 0);
        assert_eq!(image(), whole);
    });
}

/// A request reads more of a paged cell than the disk has room for. The room for writes stays.
#[test]
fn a_scan_of_a_paged_cell_leaves_room_for_writes() {
    run(async {
        let first = Node::start_with_mib(40).await;
        let image = first.image();
        first.evict().await;
        let directory = tempfile::tempdir().unwrap();
        let watch = directory.path().join("node");
        let ltx = Arc::new(start_paged(&watch, first.store.clone(), "0"));
        let disk = CLONE_LEAVES_FREE + 10 * MIB;
        let cell = watch.clone();
        let space = move |_: &Path| {
            let free = disk.saturating_sub(allocated_below(&cell));
            Ok(Space { free, total: disk })
        };
        ltx.preserved.lock().unwrap().disk.set_space(space);
        let vfs = open(&ltx, CELL).await.unwrap().vfs;
        assert!(vfs.is_some());
        let store = first.store.clone();
        let mut node = Node {
            directory,
            store,
            ltx,
            cell: CELL.into(),
            epoch: 2,
            vfs,
        };
        for _ in 0..2 {
            assert_eq!(node.image(), image);
            let used = allocated_below(&watch) / MIB;
            assert!((4..=11).contains(&used), "the node uses {used} MiB");
        }
        // Writes beside pages in memory, then a sleep, and a sleep without its copy.
        for (value, copy) in [(4, true), (5, false)] {
            node.write(value..=value);
            node.sql("UPDATE base SET written = written + 1, fill = randomblob(3000) WHERE id = 7");
            let image = node.image();
            assert_eq!(image.values.last(), Some(&value));
            assert!(node.ltx.beside.bytes() > 0);
            match copy {
                true => node.sleep().await,
                false => node.evict().await,
            };
            assert_eq!(node.ltx.beside.bytes(), 0);
            node.wake().await;
            assert!(node.vfs.is_some());
            assert_eq!(node.image(), image);
        }
        let image = node.image();
        node.evict().await;
        for paged in [true, false] {
            let mut next = node.elsewhere(paged);
            next.epoch = node.epoch;
            next.wake_as(true).await;
            assert_eq!(next.image(), image, "the next owner, paged: {paged}");
            next.evict().await;
            node.epoch = next.epoch;
        }
    });
}

/// What the files take on the disk, without their holes.
fn allocated_below(directory: &Path) -> u64 {
    use std::os::unix::fs::MetadataExt as _;
    let mut bytes = 0;
    for entry in std::fs::read_dir(directory).into_iter().flatten().flatten() {
        bytes += match entry.metadata() {
            Ok(meta) if meta.is_dir() => allocated_below(&entry.path()),
            Ok(meta) => meta.blocks() * 512,
            Err(_) => 0,
        };
    }
    bytes
}
