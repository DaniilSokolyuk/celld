// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! Whether a log still needs the disk of a node, as the records in the bucket say it. A
//! node that is silent cannot be asked, so another one answers for it, or a command.

use super::last_copy::needs_followers;
use super::*;

/// What the records say of the disk of one node.
#[derive(Debug, PartialEq, serde::Serialize)]
pub struct Disk {
    pub node: String,
    /// The disk can have acknowledged writes that the bucket lacks.
    pub needed: bool,
    /// The sessions of these writes. One can be of the node itself.
    pub needed_by: Vec<String>,
    /// The nodes whose record cannot be read, so any disk can be needed for them.
    pub unreadable: Vec<String>,
    /// Whether the node has a record. If not, the name can be wrong.
    pub known: bool,
    /// How long its lease lasts. While it does, a log can begin to need the disk.
    pub lease_ms: u64,
}

pub(crate) async fn disk_of(
    bucket: &Bucket,
    node: &str,
    old_leases: &crate::old_leases::OldLeases,
) -> anyhow::Result<Disk> {
    let mut disk = Disk {
        node: node.to_string(),
        needed: false,
        needed_by: Vec::new(),
        unreadable: Vec::new(),
        known: false,
        lease_ms: 0,
    };
    let mut listed = Listed::read(bucket, |name, _| {
        disk.known |= name == node;
        true
    })
    .await?;
    while let Some(seen) = old_leases.next(bucket, &mut listed).await {
        let now = crate::ownership_store::now_ms();
        for Seen {
            node: name, lease, ..
        } in seen
        {
            let (expires_ms, folded) = match lease {
                Ok(Lease::Old(_)) => continue,
                Ok(Lease::Other(wire, token)) => (wire.expires_ms, folded_read(*wire, token)),
                Err(error) => (0, Err(error)),
            };
            let Ok(folded) = folded else {
                disk.unreadable.push(name);
                continue;
            };
            if name == node {
                disk.lease_ms = expires_ms.saturating_sub(now);
            }
            let Some(folded) = folded.filter(needs_followers) else {
                continue;
            };
            if name == node || folded.record.ensemble.iter().any(|member| member == node) {
                disk.needed_by
                    .push(format!("{name}/{}", folded.wire.generation));
            }
        }
    }
    disk.needed_by.sort();
    disk.unreadable.sort();
    disk.needed = !disk.needed_by.is_empty() || !disk.unreadable.is_empty();
    Ok(disk)
}

impl NodeLogManager {
    pub async fn disk_of(&self, node: &str) -> anyhow::Result<Disk> {
        disk_of(&self.bucket, node, &self.ownership.old_leases).await
    }
}
