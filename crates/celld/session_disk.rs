// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! What the disk of a node proves about the session that ran on it.
//!
//! A leader writes every transaction as an LTX file before it ships it, and
//! deletes the file only when the layout of the cell in the bucket has its rows.
//! So when only the process ended, everything that it acknowledged is on its disk
//! or in that layout. This file tells a later process that it stands before such
//! a disk: it names the session, and the boot of the machine, because after a
//! power failure a file can be missing that nobody had synced.

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

const FILE: &str = "session.json";

/// A cell that stopped while the bucket lacked rows of it. Its files are gone.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct Stopped {
    pub cell: String,
    pub epoch: u64,
    /// No row above this one was acknowledged.
    pub through: u64,
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub(crate) struct Session {
    /// `<node>/<generation>`.
    pub session: String,
    boot: String,
    pub stopped: Vec<Stopped>,
}

impl Session {
    /// The machine has run on since this was written.
    pub fn is_of_this_boot(&self) -> bool {
        boot_id().is_some_and(|boot| boot == self.boot)
    }
}

pub(crate) struct SessionDisk {
    path: PathBuf,
    filesystem: Arc<dyn celld_ltx::FileSystem>,
    /// What this process wrote. Without it the disk proves nothing.
    current: Mutex<Option<Session>>,
}

impl SessionDisk {
    pub fn new(directory: &Path, filesystem: Arc<dyn celld_ltx::FileSystem>) -> Self {
        Self {
            path: directory.join(FILE),
            filesystem,
            current: Mutex::new(None),
        }
    }

    /// What the last session wrote.
    pub fn read(&self) -> Option<Session> {
        let bytes = self.filesystem.read(&self.path).ok()?;
        serde_json::from_slice(&bytes).ok()
    }

    /// `session` begins on this disk, or goes on after a clean reload. The rows of
    /// the one before it must be in the bucket.
    pub fn begin(&self, session: &str) {
        let known = self.read().filter(|known| known.session == session);
        let next = known.filter(Session::is_of_this_boot).or_else(|| {
            Some(Session {
                session: session.into(),
                boot: boot_id()?,
                stopped: Vec::new(),
            })
        });
        let mut current = self.current.lock().unwrap();
        *current = next;
        self.write(&mut current);
    }

    /// Before the files of the cell go.
    pub fn stopped(&self, stopped: Stopped) {
        let mut current = self.current.lock().unwrap();
        let Some(session) = current.as_mut() else {
            return;
        };
        session
            .stopped
            .retain(|other| (&other.cell, other.epoch) != (&stopped.cell, stopped.epoch));
        session.stopped.push(stopped);
        self.write(&mut current);
    }

    /// The stream and every stream below it were deleted, and need no row.
    pub fn deleted(&self, stream: &str) {
        let mut current = self.current.lock().unwrap();
        let Some(session) = current.as_mut() else {
            return;
        };
        let before = session.stopped.len();
        session.stopped.retain(|other| {
            let below = other.cell.strip_prefix(stream);
            !below.is_some_and(|below| below.is_empty() || below.starts_with('/'))
        });
        if session.stopped.len() < before {
            self.write(&mut current);
        }
    }

    /// A file that is out of date would prove too much, so without a new one there
    /// is none. Nothing is synced: this counts only while the machine runs on.
    fn write(&self, current: &mut Option<Session>) {
        let next = self.path.with_extension("json.tmp");
        let written = current.as_ref().is_some_and(|session| {
            let write = serde_json::to_vec(session)
                .map_err(std::io::Error::other)
                .and_then(|bytes| self.filesystem.write(&next, &bytes))
                .and_then(|()| self.filesystem.rename(&next, &self.path));
            if let Err(error) = &write {
                tracing::warn!(%error, "the disk of this node will prove nothing after a crash");
            }
            write.is_ok()
        });
        if !written {
            *current = None;
            match self.filesystem.remove_file(&self.path) {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => tracing::error!(
                    path = %self.path.display(),
                    %error,
                    "a file that is out of date stays, and claims that this disk is complete"
                ),
            }
        }
    }
}

/// Another one after each start of the machine, and the same in every container.
#[cfg(target_os = "linux")]
#[allow(clippy::disallowed_methods)] // `/proc` describes the host.
fn boot_id() -> Option<String> {
    let id = std::fs::read_to_string("/proc/sys/kernel/random/boot_id").ok()?;
    Some(id.trim().to_string()).filter(|id| !id.is_empty())
}

#[cfg(target_os = "macos")]
fn boot_id() -> Option<String> {
    let mut id = [0_u8; 64];
    let mut length = id.len();
    // SAFETY: the name is a C string, and the buffer has the given length.
    let error = unsafe {
        libc::sysctlbyname(
            c"kern.bootsessionuuid".as_ptr(),
            id.as_mut_ptr().cast(),
            &mut length,
            std::ptr::null_mut(),
            0,
        )
    };
    let id = std::ffi::CStr::from_bytes_until_nul(&id).ok()?;
    let id = id.to_str().ok().filter(|id| error == 0 && !id.is_empty());
    id.map(str::to_string)
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn boot_id() -> Option<String> {
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    fn stopped(cell: &str, through: u64) -> Stopped {
        Stopped {
            cell: cell.into(),
            epoch: 1,
            through,
        }
    }

    #[test]
    #[allow(clippy::disallowed_methods)] // Damages the file of a test directory.
    fn a_disk_names_its_session_and_what_left_it() {
        let root = tempfile::tempdir().unwrap();
        let disk = || SessionDisk::new(root.path(), Arc::new(celld_ltx::DirectFileSystem));
        assert!(disk().read().is_none());
        let first = disk();
        // Before the session begins, a stop says nothing.
        first.stopped(stopped("a", 1));
        assert!(disk().read().is_none());
        first.begin("n/1");
        first.stopped(stopped("a", 3));
        first.stopped(stopped("b", 4));
        first.stopped(stopped("b/f", 4));
        first.stopped(stopped("bc", 4));
        first.stopped(stopped("a", 5));
        first.deleted("b");
        let read = disk().read().unwrap();
        assert_eq!(read.session, "n/1");
        assert!(read.is_of_this_boot());
        assert_eq!(read.stopped, [stopped("bc", 4), stopped("a", 5)]);

        // A clean reload goes on, and another session begins anew.
        disk().begin("n/1");
        assert_eq!(disk().read().unwrap().stopped.len(), 2);
        disk().begin("n/2");
        assert_eq!(disk().read().unwrap().stopped, []);

        // After a power failure the machine has another boot.
        let path = root.path().join(FILE);
        let text = std::fs::read_to_string(&path).unwrap();
        let boot = boot_id().unwrap();
        std::fs::write(&path, text.replace(&boot, "another")).unwrap();
        assert!(!disk().read().unwrap().is_of_this_boot());
        std::fs::write(&path, "torn").unwrap();
        assert!(disk().read().is_none());
    }

    /// The file that cannot be renewed must go.
    #[test]
    #[allow(clippy::disallowed_methods)] // Blocks the file of a test directory.
    fn a_disk_that_takes_no_note_proves_nothing() {
        let root = tempfile::tempdir().unwrap();
        let disk = SessionDisk::new(root.path(), Arc::new(celld_ltx::DirectFileSystem));
        disk.begin("n/1");
        std::fs::create_dir(root.path().join("session.json.tmp")).unwrap();
        disk.stopped(stopped("a", 3));
        assert!(disk.read().is_none());
    }
}
