// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! The rows of a follower that comes back after a loss was recorded without it.
//!
//! Nobody else has them, and the cells have gone on. The follower moves their
//! files to `lost-e<epoch>/` in the directory of the session, and from there
//! copies the rows to the bucket, because a pod can take its disk with it. A file
//! goes only when the bucket has its rows. The objects lie beside the record of
//! the loss, where no collection looks, and are never deleted.

use super::*;
use celld_ltx::bundle::BundleEntry;

const ASIDE: &str = "lost-e";

/// The rows in one object, in bytes, unless it is one row.
const OBJECT_BYTES: usize = if cfg!(test) {
    250
} else {
    crate::ltx_repl::BUNDLE_BYTES
};

/// The pause between two objects, so that they leave the network to appends and
/// recoveries.
const PAUSE: std::time::Duration =
    std::time::Duration::from_millis(if cfg!(test) { 1 } else { 1_000 });

/// Where the followers put the rows of a lost log epoch, as a prefix.
pub(super) fn late_rows_prefix(session: &str, epoch: u64) -> String {
    format!("log/{session}.e{epoch}.late-")
}

/// Rows of consecutive files that become one object.
#[derive(Default)]
struct Object {
    entries: Vec<BundleEntry>,
    bytes: usize,
    first: u64,
    last: u64,
    /// The files whose last row is in this object.
    whole: Vec<PathBuf>,
}

fn is_row_file(path: &Path) -> bool {
    let extension = path.extension().and_then(|suffix| suffix.to_str());
    matches!(extension, Some("batch" | "entry" | "entries"))
}

/// The first row in the name of a file.
fn first_row(path: &Path) -> u64 {
    let stem = path.file_stem().and_then(|stem| stem.to_str());
    stem.and_then(|stem| stem.split('-').next()?.parse().ok())
        .unwrap_or(u64::MAX)
}

/// Do these files hold every row of the fragment from the first one on? A pass that was
/// cut has taken the first files away, and the bucket has them.
fn is_whole(files: &[celld_ltx::HostDirEntry]) -> bool {
    let ranges = files.iter().map(|file| {
        let name = file.file_name.to_str()?;
        follower_batch_range(name, ".batch")
    });
    let Some(mut ranges) = ranges.collect::<Option<Vec<_>>>() else {
        return false;
    };
    ranges.sort_unstable();
    ranges.windows(2).all(|pair| pair[1].0 <= pair[0].1 + 1)
}

impl FollowerStore {
    /// Clear a fragment whose log epoch is closed. The bucket has its rows, or a
    /// loss was recorded: then this can be their only copy, because the follower
    /// was away while the others were asked, and the rows are set aside.
    ///
    /// The record of the loss is written before the epoch closes, so its absence
    /// is final. One that cannot be read says nothing, and the files stay.
    pub(super) async fn retire_rows(
        &self,
        bucket: &Bucket,
        leader: &str,
        state: FollowerState,
    ) -> anyhow::Result<()> {
        let epoch = state.fragment_epoch;
        // A move that a crash cut leaves a gap, and the state can look empty.
        let begun = self
            .filesystem
            .read_dir(&self.dir(leader).join(format!("{ASIDE}{epoch}")))
            .is_ok();
        if begun || state.base < state.end && Self::is_lost(bucket, leader, epoch).await? {
            return self.set_rows_aside(leader, epoch);
        }
        self.remove_entries_below(leader, u64::MAX)
    }

    async fn is_lost(bucket: &Bucket, leader: &str, epoch: u64) -> anyhow::Result<bool> {
        let Some((loss, _)) = bucket.get(&epoch_loss_key(leader, epoch)).await? else {
            return Ok(false);
        };
        // The disk of the leader can have given every row since.
        let made_good = serde_json::from_slice::<serde_json::Value>(&loss)
            .is_ok_and(|loss| loss["own_disk_complete"] == true);
        Ok(!made_good)
    }

    /// The lease no longer names this session, so its log record is gone and does
    /// not say how the log ended. A recorded loss does. Without one the files stay,
    /// because nothing proves that the session was recovered.
    pub(super) async fn retire_replaced(
        &self,
        bucket: &Bucket,
        leader: &str,
    ) -> anyhow::Result<()> {
        if self.replaced.lock().unwrap().contains(leader) {
            return Ok(());
        }
        let guard = self.guard(leader);
        let _held = guard.lock().await;
        // To `load` the fragment would read every row of an old session.
        let known = self.logs.lock().unwrap().get(leader).map(|log| log.state);
        let state = known.map_or_else(|| self.stored_state(leader), Ok)?;
        let files = self.filesystem.read_dir(&self.dir(leader))?;
        let epoch = state.fragment_epoch;
        if epoch != 0
            && files.iter().any(|file| is_row_file(&file.path))
            && Self::is_lost(bucket, leader, epoch).await?
        {
            self.set_rows_aside(leader, epoch)?;
            self.persist(
                leader,
                FollowerState {
                    base: state.end,
                    sealed_to: state.sealed_to.max(epoch),
                    ..state
                },
            )?;
        }
        self.replaced.lock().unwrap().insert(leader.to_string());
        Ok(())
    }

    /// Move the files of a fragment where neither a seal nor a GC looks for them.
    fn set_rows_aside(&self, leader: &str, epoch: u64) -> anyhow::Result<()> {
        let dir = self.dir(leader);
        let aside = dir.join(format!("{ASIDE}{epoch}"));
        self.filesystem.create_dir_all(&aside)?;
        for item in self.filesystem.read_dir(&dir)? {
            if is_row_file(&item.path) {
                self.filesystem
                    .rename(&item.path, &aside.join(&item.file_name))?;
            }
        }
        self.sync_directory(&aside)?;
        self.sync_directory(&dir)?;
        error!(
            leader,
            epoch,
            path = %aside.display(),
            bucket_prefix = late_rows_prefix(leader, epoch),
            "this follower came back after a loss was recorded, and has rows of the lost \
             log epoch; they are not restored, and are copied to the bucket"
        );
        Ok(())
    }

    /// Bring the rows that were set aside to the bucket, one object after the
    /// other. The first failure ends the pass, and the next one goes on.
    ///
    /// This holds no guard while it reads or sends, so no append waits for it.
    pub(super) async fn copy_lost_rows(&self) -> anyhow::Result<()> {
        let Some(bucket) = &self.bucket else {
            return Ok(());
        };
        for leader in self.followed_sessions()? {
            for item in self.filesystem.read_dir(&self.dir(&leader))? {
                let epoch = item
                    .file_name
                    .to_str()
                    .and_then(|name| name.strip_prefix(ASIDE)?.parse::<u64>().ok());
                if let Some(epoch) = epoch.filter(|_| item.is_dir) {
                    self.copy_epoch(bucket, &leader, epoch, &item.path)
                        .await
                        .with_context(|| format!("copy {}", item.path.display()))?;
                }
            }
        }
        Ok(())
    }

    async fn copy_epoch(
        &self,
        bucket: &Bucket,
        leader: &str,
        epoch: u64,
        aside: &Path,
    ) -> anyhow::Result<()> {
        let listed = self.filesystem.read_dir(aside)?;
        let mut files: Vec<PathBuf> = listed.into_iter().map(|item| item.path).collect();
        files.retain(|path| is_row_file(path));
        files.sort_by_key(|path| first_row(path));
        let whole = is_whole(&self.filesystem.read_dir(aside)?);
        let mut damaged = false;
        let mut object = Object::default();
        for path in files {
            let read = crate::asyncrt::in_place(|| self.filesystem.read(&path))?;
            crate::memory::large_buffers_freed(read.len());
            crate::memory::drop_file_cache(&path);
            let entries = match fragment::entries_of(&path, &read) {
                Ok(entries) => entries,
                Err(error) => {
                    // It stays for a person, and no pass reads it again.
                    damaged = true;
                    let mut aside = path.clone().into_os_string();
                    aside.push(".damaged");
                    self.filesystem.rename(&path, Path::new(&aside))?;
                    error!(leader, epoch, path = %path.display(), %error,
                        "a file of lost rows is damaged; it stays on the disk as .damaged");
                    continue;
                }
            };
            for mut raw in entries {
                let entry = decode_entry(&mut raw)?;
                if object.bytes + entry.bytes.len() > OBJECT_BYTES && !object.entries.is_empty() {
                    let full = std::mem::take(&mut object);
                    self.copy_object(bucket, leader, epoch, full).await?;
                    crate::asyncrt::sleep(PAUSE).await;
                }
                if object.entries.is_empty() {
                    object.first = entry.seq;
                }
                object.last = entry.seq;
                object.bytes += entry.bytes.len();
                object.entries.push(BundleEntry {
                    cell: entry.cell,
                    cell_epoch: entry.cell_epoch,
                    txid: entry.txid,
                    bytes: entry.bytes,
                });
            }
            object.whole.push(path);
        }
        if !object.entries.is_empty() {
            self.copy_object(bucket, leader, epoch, object).await?;
            crate::asyncrt::sleep(PAUSE).await;
        }
        // Every row that this log epoch acknowledged was on each of its followers, so
        // the cells whose rows are not among these lost nothing.
        if whole && !damaged {
            let lost = Event::log_epoch(leader, epoch, &self.node);
            lost.resolve_the_rest(bucket).await?;
        }
        // A recruitment can move files here meanwhile, under the guard.
        let guard = self.guard(leader);
        let _held = guard.lock().await;
        if self.filesystem.read_dir(aside)?.is_empty() {
            self.filesystem.remove_dir_all(aside)?;
        }
        Ok(())
    }

    /// The name says which rows these are, so a pass that was cut before it
    /// deleted the files writes the same object again.
    async fn copy_object(
        &self,
        bucket: &Bucket,
        leader: &str,
        epoch: u64,
        object: Object,
    ) -> anyhow::Result<()> {
        let key = format!(
            "{}{}-{:020}-{:020}.ltxb",
            late_rows_prefix(leader, epoch),
            self.node,
            object.first,
            object.last
        );
        let rows = object.entries.len();
        let mut ends = BTreeMap::new();
        for entry in &object.entries {
            let end = ends
                .entry((entry.cell.clone(), entry.cell_epoch))
                .or_insert(0);
            *end = entry.txid.max(*end);
        }
        let body = celld_ltx::bundle::encode(&object.entries)?;
        drop(object.entries);
        let bytes = body.len();
        bucket.put(&key, body).await?;
        crate::memory::large_buffers_freed(2 * bytes);
        // Before the files go, so that a pass that was cut does it again.
        let kept = late_rows_prefix(leader, epoch);
        let lost = Event::log_epoch(leader, epoch, &self.node);
        lost.compare(bucket, ends, &kept).await?;
        for path in object.whole {
            self.filesystem.remove_file(&path)?;
        }
        info!(
            leader,
            epoch, key, rows, bytes, "copied lost rows to the bucket"
        );
        Ok(())
    }
}
