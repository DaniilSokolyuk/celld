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

type Lease = (crate::ownership_store::NodeLeaseWire, Option<FoldedRead>);

/// The lease of a node, which can have no log.
async fn read_lease(bucket: &Bucket, node: &str) -> anyhow::Result<Option<Lease>> {
    let Some((bytes, token)) = bucket.get(&lease_key(node)).await? else {
        return Ok(None);
    };
    let wire: crate::ownership_store::NodeLeaseWire = serde_json::from_slice(&bytes)?;
    let folded = match &wire.log {
        Some(log) => Some(FoldedRead {
            record: log_from_wire(log)?,
            may_have_fleet_acks: log.may_have_fleet_acks,
            token,
            wire: wire.clone(),
        }),
        None => None,
    };
    Ok(Some((wire, folded)))
}

/// Read each record but those in `over`: nodes whose log is closed for good, by the ETag
/// of their record.
pub async fn disk_of(
    bucket: &Bucket,
    node: &str,
    over: &HashMap<String, String>,
) -> anyhow::Result<Disk> {
    let records = bucket.list("nodes/").await?.into_iter().filter_map(|meta| {
        let name = meta.location.as_ref().strip_prefix("nodes/")?;
        let name = name.strip_suffix(".json")?.to_string();
        (!name.contains('/')).then_some((name, meta.e_tag))
    });
    let mut disk = Disk {
        node: node.to_string(),
        needed: false,
        needed_by: Vec::new(),
        unreadable: Vec::new(),
        known: false,
        lease_ms: 0,
    };
    let mut unread = Vec::new();
    for (name, etag) in records {
        disk.known |= name == node;
        if etag.is_none() || over.get(&name) != etag.as_ref() {
            unread.push(name);
        }
    }
    let mut read = futures_util::stream::iter(unread)
        .map(|name| async move { (read_lease(bucket, &name).await, name) })
        .buffer_unordered(16);
    let now = crate::ownership_store::now_ms();
    while let Some((lease, name)) = read.next().await {
        let (wire, folded) = match lease {
            Ok(Some(lease)) => lease,
            Ok(None) => continue,
            Err(_) => {
                disk.unreadable.push(name);
                continue;
            }
        };
        if name == node {
            disk.lease_ms = wire.expires_ms.saturating_sub(now);
        }
        let Some(folded) = folded.filter(needs_followers) else {
            continue;
        };
        if name == node || folded.record.ensemble.iter().any(|member| member == node) {
            disk.needed_by.push(format!("{name}/{}", wire.generation));
        }
    }
    disk.needed_by.sort();
    disk.unreadable.sort();
    disk.needed = !disk.needed_by.is_empty() || !disk.unreadable.is_empty();
    Ok(disk)
}

impl NodeLogManager {
    pub async fn disk_of(&self, node: &str) -> anyhow::Result<Disk> {
        let over = self.over.lock().unwrap().clone();
        disk_of(&self.bucket, node, &over).await
    }
}
