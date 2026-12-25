// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! The clean-reload certificate a node leaves for its successor.

use crate::asyncrt;
use serde::Deserialize;
use serde::Serialize;
use std::collections::BTreeSet;
use std::path::Path;

const CLEAN_RELOAD_MARKER: &str = ".clean-reload.json";

/// What a clean local shutdown certifies.
#[derive(Debug, Deserialize, PartialEq, Serialize)]
pub struct CleanReload {
    node: String,
    pub generation: String,
    /// The cells and epochs whose files are complete. A restore that the shutdown
    /// cancelled can still open its file after the certificate is written, and
    /// the file of a paged database is mostly holes then.
    pub cells: BTreeSet<(String, u64)>,
}

/// Read the certificate left by a clean local shutdown. The node
/// lease state machine still decides whether the named generation is live and
/// can be replaced; this local value grants no authority by itself.
pub fn take_clean_reload(data_dir: &Path, node: &str) -> Option<CleanReload> {
    let path = data_dir.join(CLEAN_RELOAD_MARKER);
    let filesystem = asyncrt::fs();
    let bytes = filesystem.read(&path).ok()?;
    let _ = filesystem.remove_file(&path);
    let marker: CleanReload = serde_json::from_slice(&bytes).ok()?;
    (marker.node == node).then_some(marker)
}

pub fn write_clean_reload_marker(
    data_dir: &Path,
    node: &str,
    generation: &str,
    cells: BTreeSet<(String, u64)>,
) -> anyhow::Result<()> {
    let filesystem = asyncrt::fs();
    filesystem.create_dir_all(data_dir)?;
    let marker = data_dir.join(CLEAN_RELOAD_MARKER);
    let temporary = data_dir.join(".clean-reload.tmp");
    let body = serde_json::to_vec(&CleanReload {
        node: node.to_string(),
        generation: generation.to_string(),
        cells,
    })?;
    filesystem.write(&temporary, &body)?;
    filesystem.rename(&temporary, &marker)?;
    Ok(())
}
