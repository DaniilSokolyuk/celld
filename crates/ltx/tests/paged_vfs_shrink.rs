// A black-box test, not node code, so the execution boundary's injected
// clock, filesystem and async rules do not apply to it.
#![allow(clippy::disallowed_methods)]

//! A paged database that shrinks below its cut. The pages above the new end are
//! of the past, and must not come back from the bucket.

use std::path::{Path, PathBuf};
use std::sync::{Arc, Barrier, Mutex};

use celld_ltx::paged_vfs::{self, Cut, Hydrator, PageReader};
use rusqlite::{Connection, OpenFlags};

const PAGE: usize = 4096;
const RUN: u32 = 16;

struct Pages {
    bytes: Vec<u8>,
    /// The first read of this page waits twice for the test.
    held: Mutex<Option<(u32, Arc<Barrier>)>>,
}

impl PageReader for Pages {
    fn page_size(&self) -> u32 {
        PAGE as u32
    }
    fn commit(&self) -> u32 {
        (self.bytes.len() / PAGE) as u32
    }
    fn read_run(&self, pgno: u32) -> celld_ltx::Result<Vec<(u32, Vec<u8>)>> {
        let held = self.held.lock().unwrap().take_if(|(held, _)| *held == pgno);
        if let Some((_, gate)) = held {
            gate.wait();
            gate.wait();
        }
        let run = pgno..=self.commit().min(pgno + RUN - 1);
        Ok(run
            .map(|pgno| {
                let at = (pgno as usize - 1) * PAGE;
                (pgno, self.bytes[at..at + PAGE].to_vec())
            })
            .collect())
    }
}

struct Paged {
    root: tempfile::TempDir,
    name: String,
    path: PathBuf,
    cut: u32,
}

impl Paged {
    fn new(setup: &str, held: Option<(u32, Arc<Barrier>)>) -> Self {
        let root = tempfile::tempdir().unwrap();
        let source = root.path().join("source");
        let db = Connection::open(&source).unwrap();
        db.execute_batch(setup).unwrap();
        db.execute_batch(
            "CREATE TABLE t (id INTEGER PRIMARY KEY, secret BLOB);
             WITH RECURSIVE n(id) AS (SELECT 1 UNION ALL SELECT id + 1 FROM n WHERE id < 1000)
             INSERT INTO t SELECT id, CAST('secret' || id AS BLOB) || zeroblob(3000) FROM n;
             PRAGMA journal_mode = WAL;",
        )
        .unwrap();
        db.close().unwrap();
        let bytes = std::fs::read(source).unwrap();
        let cut = (bytes.len() / PAGE) as u32;
        let (name, path) = (
            paged_vfs::next_registration_name(),
            root.path().join("cell"),
        );
        let reader = Arc::new(Pages {
            bytes,
            held: Mutex::new(held),
        });
        paged_vfs::register_paged_vfs(&name, None, &path, Cut::new(reader)).unwrap();
        Self {
            root,
            name,
            path,
            cut,
        }
    }

    fn open(&self) -> Connection {
        let db = Connection::open_with_flags_and_vfs(&self.path, OpenFlags::default(), &*self.name);
        let db = db.unwrap();
        db.pragma_update(None, "wal_autocheckpoint", 0).unwrap();
        db
    }

    fn fill(&self) {
        let mut fill = Hydrator::open(&self.name, &self.path).unwrap();
        assert!(fill.step(u32::MAX).unwrap().complete());
    }

    /// The pages of the file, and whether it has a row that was deleted.
    fn file(&self) -> (u32, bool) {
        let bytes = std::fs::read(&self.path).unwrap();
        let deleted = bytes
            .windows(10)
            .any(|text| text == b"secret0999" || text == b"secret999\0");
        ((bytes.len() / PAGE) as u32, deleted)
    }
}

impl Drop for Paged {
    fn drop(&mut self) {
        paged_vfs::unregister_paged_vfs(&self.name).unwrap();
        assert!(self.root.path().exists());
    }
}

fn truncate_wal(db: &Connection) {
    let sql = "PRAGMA wal_checkpoint(TRUNCATE)";
    let busy: i64 = db.query_row(sql, [], |row| row.get(0)).unwrap();
    assert_eq!(busy, 0);
}

fn count(db: &Connection, sql: &str) -> i64 {
    db.query_row(sql, [], |row| row.get(0)).unwrap()
}

fn check(db: &Connection, rows: i64) {
    let text = |sql| db.query_row(sql, [], |row| row.get::<_, String>(0));
    assert_eq!(text("PRAGMA integrity_check").unwrap(), "ok");
    let kept =
        "SELECT count(*) FROM t WHERE secret = CAST('secret' || id AS BLOB) || zeroblob(3000)";
    assert_eq!(count(db, kept), rows);
}

#[test]
fn the_fill_does_not_bring_deleted_pages_back() {
    let shrinks = [
        ("", "DELETE FROM t WHERE id > 100; VACUUM;"),
        (
            "PRAGMA auto_vacuum = FULL;",
            "DELETE FROM t WHERE id > 100;",
        ),
    ];
    for (setup, shrink) in shrinks {
        let paged = Paged::new(setup, None);
        let db = paged.open();
        db.execute_batch(shrink).unwrap();
        truncate_wal(&db);
        let (small, _) = paged.file();
        assert!(small < paged.cut / 5, "{small} of {}", paged.cut);
        paged.fill();
        let filled = paged.file();
        // A write that needs no new page, and then new pages.
        db.execute("UPDATE t SET secret = secret WHERE id = 1", [])
            .unwrap();
        truncate_wal(&db);
        let written = paged.file();
        for id in 2000..2400 {
            let sql = "INSERT INTO t VALUES (?1, CAST('secret' || ?1 AS BLOB) || zeroblob(3000))";
            db.execute(sql, [id]).unwrap();
        }
        truncate_wal(&db);
        check(&db, 500);
        let grown = paged.file().0;
        assert_eq!((filled, written), ((small, false), (small, false)));
        assert_eq!(i64::from(grown), count(&db, "PRAGMA page_count"));
        db.close().unwrap();
        // Without the VFS: the file has all.
        check(&Connection::open(&paged.path).unwrap(), 500);
    }
}

/// A read that began before the database shrank arrives afterwards. Its run
/// reaches over the new end.
#[test]
fn a_late_read_does_not_grow_the_file() {
    let gate = Arc::new(Barrier::new(2));
    let paged = Paged::new("", Some((600, gate.clone())));
    let db = paged.open();
    std::thread::scope(|scope| {
        let late = scope.spawn(|| read_page(&paged.name, &paged.path, 600));
        gate.wait();
        db.execute_batch("DELETE FROM t WHERE id > 100; VACUUM;")
            .unwrap();
        truncate_wal(&db);
        let (small, _) = paged.file();
        gate.wait();
        late.join().unwrap();
        assert_eq!(paged.file(), (small, false));
    });
    check(&db, 100);
}

/// Reads a page below the pager, as the background fill does.
fn read_page(name: &str, path: &Path, pgno: u32) {
    use rusqlite::ffi;
    let db = Connection::open_with_flags_and_vfs(path, OpenFlags::default(), name).unwrap();
    let mut page = vec![0u8; PAGE];
    // SAFETY: the connection is open for as long as its file is used.
    unsafe {
        let mut file: *mut ffi::sqlite3_file = std::ptr::null_mut();
        let out = (&mut file as *mut *mut ffi::sqlite3_file).cast();
        let main = c"main".as_ptr();
        ffi::sqlite3_file_control(db.handle(), main, ffi::SQLITE_FCNTL_FILE_POINTER, out);
        let read = (*(*file).pMethods).xRead.unwrap();
        let at = (i64::from(pgno) - 1) * PAGE as i64;
        read(file, page.as_mut_ptr().cast(), PAGE as i32, at);
    }
}
