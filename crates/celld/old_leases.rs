// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! What this process knows of the leases of nodes that are over.
//!
//! No node deletes the lease of a dead one, so where the disk goes with the node, each
//! start leaves one for good. A LIST does not say whether a dead node left an open log,
//! so each process has to read each of them once. This table keeps it at that: whoever
//! reads one first reads it for the check before ready, the sweep of the dead leaders,
//! the pass of the elected node and the question for a disk.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Mutex;

use celld_ltx::object_store::ObjectMeta;
use futures_util::stream::{self, StreamExt as _};

use crate::bucket::Bucket;
use crate::ownership_store::NodeLeaseWire;

/// Each is a body of about a KiB.
const READ_AT_ONCE: usize = 64;

/// How long one pass waits for the reads of another. After it both read the same.
const PATIENCE: std::time::Duration = std::time::Duration::from_secs(1);

/// The lease of a dead node that nobody has to recover: its log is sealed, or it never
/// had one. Only a new process of the same node changes that, and then its ETag is new.
#[derive(Clone, Debug)]
pub(crate) struct Old {
    pub(crate) generation: String,
    pub(crate) has_log: bool,
    /// The elected node has written that it is over.
    pub(crate) tombstone: bool,
}

pub(crate) enum Lease {
    Old(Old),
    /// With the token of its content.
    Other(Box<NodeLeaseWire>, String),
}

pub(crate) struct Seen {
    pub(crate) node: String,
    /// As the LIST gave it. The content is this one or a later one.
    pub(crate) etag: Option<String>,
    pub(crate) lease: anyhow::Result<Lease>,
}

/// The leases of a LIST that are not looked at yet.
pub(crate) struct Listed(VecDeque<(String, Option<String>)>);

impl Listed {
    /// The youngest first, by the date of the store: a leader that died just now must not
    /// wait for those that died long ago.
    pub(crate) async fn read(
        bucket: &Bucket,
        mut wanted: impl FnMut(&str, &ObjectMeta) -> bool,
    ) -> anyhow::Result<Self> {
        let mut listed = bucket.list("nodes/").await?;
        listed.sort_by_key(|meta| std::cmp::Reverse(meta.last_modified));
        let named = listed.into_iter().filter_map(|meta| {
            let node = meta.location.as_ref().strip_prefix("nodes/")?;
            let node = node.strip_suffix(".json")?;
            let node = (!node.contains('/')).then(|| node.to_string())?;
            wanted(&node, &meta).then_some((node, meta.e_tag))
        });
        Ok(Self(named.collect()))
    }
}

#[derive(Default)]
pub(crate) struct OldLeases {
    /// By node, with the ETag of the lease.
    known: Mutex<HashMap<String, (String, Old)>>,
    /// Two that look at the same time do not read the same leases.
    reads: tokio::sync::Mutex<()>,
}

impl OldLeases {
    fn known(&self, node: &str, etag: Option<&String>) -> Option<Old> {
        let known = self.known.lock().unwrap();
        let (same, old) = known.get(node)?;
        (Some(same) == etag).then(|| old.clone())
    }

    /// The next leases of `listed`, and none at its end. A lease that was deleted since the
    /// LIST is left out.
    pub(crate) async fn next(&self, bucket: &Bucket, listed: &mut Listed) -> Option<Vec<Seen>> {
        if listed.0.is_empty() {
            return None;
        }
        // A read that hangs in one pass must not hold up the others.
        let _reads = crate::asyncrt::timeout(PATIENCE, self.reads.lock()).await;
        let (mut seen, mut unknown) = (Vec::new(), Vec::new());
        while unknown.len() < READ_AT_ONCE {
            let Some((node, etag)) = listed.0.pop_front() else {
                break;
            };
            match self.known(&node, etag.as_ref()) {
                Some(old) => seen.push(Seen {
                    node,
                    etag,
                    lease: Ok(Lease::Old(old)),
                }),
                None => unknown.push((node, etag)),
            }
        }
        let mut reads = stream::iter(unknown)
            .map(|(node, etag)| async move {
                let lease = read(bucket, &node).await.transpose()?;
                Some(Seen { node, etag, lease })
            })
            .buffer_unordered(READ_AT_ONCE);
        while let Some(read) = reads.next().await {
            let Some(read) = read else {
                continue;
            };
            if let (Ok(Lease::Old(old)), Some(etag)) = (&read.lease, &read.etag) {
                let old = (etag.clone(), old.clone());
                self.known.lock().unwrap().insert(read.node.clone(), old);
            }
            seen.push(read);
        }
        Some(seen)
    }
}

async fn read(bucket: &Bucket, node: &str) -> anyhow::Result<Option<Lease>> {
    let key = format!("nodes/{node}.json");
    let Some((bytes, token)) = bucket.get(&key).await? else {
        return Ok(None);
    };
    let lease: NodeLeaseWire = serde_json::from_slice(&bytes)?;
    let over = lease.node == node
        && lease.expires_ms <= crate::ownership_store::now_ms()
        && lease.log.as_ref().is_none_or(|log| log.state == "sealed");
    Ok(Some(match over {
        true => Lease::Old(Old {
            tombstone: lease.expires_ms == 0,
            has_log: lease.log.is_some(),
            generation: lease.generation,
        }),
        false => Lease::Other(Box::new(lease), token),
    }))
}

/// The nodes that have an object of their log in the bucket.
pub(crate) async fn nodes_with_a_log(bucket: &Bucket) -> anyhow::Result<HashSet<String>> {
    let directories = bucket.common_prefixes("log").await?;
    let nodes = (directories.iter()).filter_map(|key| key.trim_end_matches('/').rsplit('/').next());
    Ok(nodes.map(str::to_string).collect())
}

#[cfg(all(test, not(celld_internal_tests)))]
mod tests {
    use super::*;

    fn lease(node: &str, expires_ms: u64, log: Option<&str>) -> Vec<u8> {
        let mut lease = serde_json::json!({
            "node": node, "expires_ms": expires_ms, "addr": "127.0.0.1:1",
            "probe_public_key": "", "ownership_index_generation": "g1"});
        if let Some(state) = log {
            lease["log"] = serde_json::json!({
                "state": state, "epoch": 1, "ensemble": [], "tiered": 0, "active": false});
        }
        serde_json::to_vec(&lease).unwrap()
    }

    #[test]
    fn an_old_lease_is_read_once_and_the_youngest_first() {
        crate::asyncrt::unit_test_runtime().block_on(async {
            let root = tempfile::tempdir().unwrap();
            let bucket = Bucket::open_dev(&root.path().join("bucket.sqlite")).unwrap();
            let put = async |node: &str, body| {
                let key = format!("nodes/{node}.json");
                bucket.put(&key, body).await.unwrap();
            };
            for i in 0..READ_AT_ONCE {
                let node = format!("a{i}");
                put(&node, lease(&node, 0, Some("sealed"))).await;
            }
            std::thread::sleep(std::time::Duration::from_millis(1100));
            put("z", lease("z", 1, Some("open"))).await;

            let leases = OldLeases::default();
            let mut listed = Listed::read(&bucket, |_, _| true).await.unwrap();
            let mut again = Listed(listed.0.clone());
            let first = leases.next(&bucket, &mut listed).await.unwrap();
            let is_open = |seen: &Seen| matches!(&seen.lease, Ok(Lease::Other(..)));
            assert!(first.iter().any(|seen| seen.node == "z" && is_open(seen)));
            assert_eq!(leases.next(&bucket, &mut listed).await.unwrap().len(), 1);
            assert!(leases.next(&bucket, &mut listed).await.is_none());

            // Another pass hangs in its reads.
            let hangs = leases.reads.lock().await;
            // What is known is not read: it is gone here, and nobody notices.
            for i in 0..READ_AT_ONCE {
                bucket.delete(&format!("nodes/a{i}.json")).await.unwrap();
            }
            let seen = leases.next(&bucket, &mut again).await.unwrap();
            assert_eq!(seen.len(), READ_AT_ONCE + 1);
            drop(hangs);

            // A new process of the same name.
            put("a1", lease("a1", u64::MAX / 2, None)).await;
            let mut listed = Listed::read(&bucket, |node, _| node == "a1").await.unwrap();
            let seen = leases.next(&bucket, &mut listed).await.unwrap();
            assert!(is_open(&seen[0]));
        });
    }
}
