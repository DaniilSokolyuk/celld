// A black-box test, not node code, so the execution boundary's injected
// clock, filesystem and async rules do not apply to it.
#![allow(clippy::disallowed_methods)]

//! A paged database is closed while something still uses its VFS.

use std::path::Path;
use std::sync::{Arc, Barrier};

use celld_ltx::paged_vfs::{self, Cut, Hydrator, PageReader};
use rusqlite::{Connection, OpenFlags};

const PAGE: usize = 4096;

/// A database of 64 pages. The read of page `held` waits twice for the test.
struct Pages {
    bytes: Vec<u8>,
    held: Option<(u32, Arc<Barrier>)>,
}

impl PageReader for Pages {
    fn page_size(&self) -> u32 {
        PAGE as u32
    }
    fn commit(&self) -> u32 {
        (self.bytes.len() / PAGE) as u32
    }
    fn read_run(&self, pgno: u32) -> celld_ltx::Result<Vec<(u32, Vec<u8>)>> {
        if let Some((_, gate)) = self.held.as_ref().filter(|(held, _)| *held == pgno) {
            gate.wait();
            gate.wait();
        }
        let at = (pgno as usize - 1) * PAGE;
        Ok(vec![(pgno, self.bytes[at..at + PAGE].to_vec())])
    }
}

fn pages(root: &Path, held: Option<(u32, Arc<Barrier>)>) -> Arc<Pages> {
    let path = root.join("source");
    let source = Connection::open(&path).unwrap();
    source
        .execute_batch("CREATE TABLE t (b BLOB); INSERT INTO t VALUES (randomblob(250000));")
        .unwrap();
    drop(source);
    let bytes = std::fs::read(path).unwrap();
    Arc::new(Pages { bytes, held })
}

fn open(name: &str, path: &Path) -> Connection {
    Connection::open_with_flags_and_vfs(path, OpenFlags::default(), name).unwrap()
}

/// The background fill waits for the bucket when the cell is evicted.
#[test]
fn the_fill_outlives_the_registration() {
    let root = tempfile::tempdir().unwrap();
    let gate = Arc::new(Barrier::new(2));
    let reader = pages(root.path(), Some((20, gate.clone())));
    let (name, path) = (
        paged_vfs::next_registration_name(),
        root.path().join("cell"),
    );
    paged_vfs::register_paged_vfs(&name, None, &path, Cut::new(reader.clone())).unwrap();
    let cell = open(&name, &path);
    let mut fill = Hydrator::open(&name, &path).unwrap();
    std::thread::scope(|scope| {
        let step = scope.spawn(move || fill.step(1_000).unwrap());
        gate.wait();
        drop(cell);
        paged_vfs::unregister_paged_vfs(&name).unwrap();
        gate.wait();
        assert!(step.join().unwrap().complete());
    });
    assert_eq!(std::fs::read(&path).unwrap(), reader.bytes);
    assert!(paged_vfs::hydration(&name).is_none());
    assert!(Hydrator::open(&name, &path).is_err());
}

/// The last connection closes, or the background fill opens its own, in the
/// moment in which the cell gives the VFS back.
#[test]
fn the_registration_ends_beside_an_open_and_a_close() {
    let root = tempfile::tempdir().unwrap();
    let reader = pages(root.path(), None);
    let round = |at: usize| {
        let path = root.path().join(format!("cell-{at}"));
        for _ in 0..1_500 {
            let name = paged_vfs::next_registration_name();
            paged_vfs::register_paged_vfs(&name, None, &path, Cut::new(reader.clone())).unwrap();
            let cell = open(&name, &path);
            let start = Barrier::new(3);
            std::thread::scope(|scope| {
                scope.spawn(|| {
                    start.wait();
                    drop(cell);
                });
                scope.spawn(|| {
                    start.wait();
                    drop(Hydrator::open(&name, &path));
                });
                start.wait();
                paged_vfs::unregister_paged_vfs(&name).unwrap();
            });
        }
    };
    std::thread::scope(|scope| {
        for at in 0..4 {
            let round = &round;
            scope.spawn(move || round(at));
        }
    });
    // Every registration let go of the reader, and none did it twice.
    assert_eq!(Arc::strong_count(&reader), 1);
}
