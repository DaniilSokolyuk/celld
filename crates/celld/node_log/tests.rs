// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! Recovery of a dead session's log, over a local bucket and real follower
//! stores that a test takes down, brings back, or moves to another address.

use super::recovery_fold::SPOOL_BYTES;
use super::*;
use crate::ownership_store::{BucketOwnership, NodeLeaseWire, NodeLogWire};

fn run<F: std::future::Future>(future: F) -> F::Output {
    crate::asyncrt::unit_test_runtime().block_on(future)
}

/// What listens where: the follower routes a booting node already serves
/// while it recovers its own predecessor.
#[derive(Default)]
struct Network(Mutex<BTreeMap<String, (String, Arc<FollowerStore>)>>);

impl LogTransport for Network {
    fn post<'a>(
        &'a self,
        node: &'a str,
        addr: &'a str,
        path: &'a str,
        body: Vec<u8>,
        _deadline: Option<std::time::Duration>,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = anyhow::Result<bytes::Bytes>> + Send + 'a>,
    > {
        Box::pin(async move {
            let listening = self.0.lock().unwrap().get(addr).cloned();
            let (name, store) = listening.ok_or_else(|| anyhow!("connection refused: {addr}"))?;
            anyhow::ensure!(name == node, "{addr} is {name}, not {node}");
            let answer = match path {
                "/peer/log/seal" => {
                    serde_json::to_vec(&store.seal(&serde_json::from_slice(&body)?).await?)?
                }
                "/peer/log/append" => {
                    serde_json::to_vec(&store.append(decode_append(&body)?).await)?
                }
                "/peer/log/tail" => store.answer_tail(&serde_json::from_slice(&body)?).await?,
                SESSION_PATH => match store.answer_session(&body) {
                    Ok(answer) => serde_json::to_vec(&answer)?,
                    // The answer of a node from before this path.
                    Err(_) => {
                        return Err(PeerHttpError {
                            status: reqwest::StatusCode::BAD_REQUEST,
                            speaker: Speaker::Member,
                        }
                        .into())
                    }
                },
                other => anyhow::bail!("unexpected {other}"),
            };
            Ok(answer.into())
        })
    }
}

struct Fleet {
    root: tempfile::TempDir,
    bucket: Arc<Bucket>,
    network: Arc<Network>,
    /// What the managers dial with: `network`, unless a test needs the wire.
    transport: Arc<dyn LogTransport>,
}

impl Fleet {
    /// A fleet whose managers send signed requests to real sockets.
    fn over_http() -> Self {
        let auth = PeerAuth::new(FLEET_KEY, "n2").unwrap();
        Fleet {
            transport: Arc::new(SignedPeerTransport::new(Arc::new(auth))),
            ..Self::new()
        }
    }

    fn new() -> Self {
        let root = tempfile::tempdir().unwrap();
        let bucket = Arc::new(Bucket::open_dev(&root.path().join("bucket.sqlite")).unwrap());
        let network = Arc::<Network>::default();
        Fleet {
            root,
            bucket,
            transport: network.clone(),
            network,
        }
    }

    fn disk(&self, name: &str) -> PathBuf {
        self.root.path().join(name)
    }

    /// A process of `node` over the data directory `disk`, listening at `addr`.
    fn listen(&self, node: &str, disk: &str, addr: &str) -> Arc<FollowerStore> {
        let store = Arc::new(FollowerStore::new(
            &self.disk(disk),
            Some(self.bucket.clone()),
            node,
        ));
        self.network
            .0
            .lock()
            .unwrap()
            .insert(addr.into(), (node.into(), store.clone()));
        store
    }

    fn manager(&self, session: &str) -> NodeLogManager {
        let node = split_node(session);
        let database = self.disk("bucket.sqlite").display().to_string();
        let ltx = crate::ltx_repl::LtxRepl::start(
            &self.disk(&format!("cells-{node}")),
            crate::bucket::StorageBackend::Local,
            database,
            String::new(),
            None,
            "test".into(),
            None,
        )
        .unwrap();
        let mut manager = NodeLogManager::new_with_log_transport(
            session,
            self.bucket.clone(),
            Arc::new(OwnLog {
                ownership: Arc::new(BucketOwnership::new(
                    (*self.bucket).clone(),
                    (*self.bucket).clone(),
                    node.into(),
                    String::new(),
                )),
                nudge: Box::new(|| {}),
                write_lock: tokio::sync::Mutex::new(()),
            }),
            Arc::new(ltx),
            self.transport.clone(),
            celld_logic::log_evict::EvictionPolicy::default(),
        );
        // A process that has asked every follower for longer than any grace.
        manager.assumed_silence_ms = u64::MAX;
        manager
    }

    /// A lease that expired long before any grace, with an open log that
    /// acknowledged writes on `ensemble` alone.
    async fn dead_lease(&self, session: &str, addr: &str, ensemble: &[&str]) {
        let (node, generation) = session.split_once('/').unwrap();
        let log = (!ensemble.is_empty()).then(|| NodeLogWire {
            state: "open".into(),
            epoch: 1,
            ensemble: ensemble.iter().map(ToString::to_string).collect(),
            tiered: 0,
            may_have_fleet_acks: true,
            claimant: None,
            claimed_ms: None,
        });
        let lease = NodeLeaseWire {
            node: node.into(),
            expires_ms: 1,
            addr: addr.into(),
            probe_public_key: String::new(),
            peer_protocol: 0,
            paced_handoff: false,
            generation: generation.into(),
            log,
            load: Default::default(),
        };
        let body = serde_json::to_vec(&lease).unwrap();
        self.bucket.put(&lease_key(node), body).await.unwrap();
    }

    /// Move the published expiry of a node's lease.
    async fn expire(&self, node: &str, expires_ms: u64) {
        let (bytes, _) = self.bucket.get(&lease_key(node)).await.unwrap().unwrap();
        let mut lease: NodeLeaseWire = serde_json::from_slice(&bytes).unwrap();
        lease.expires_ms = expires_ms;
        let body = serde_json::to_vec(&lease).unwrap();
        self.bucket.put(&lease_key(node), body).await.unwrap();
    }

    /// A bundle of `session` that holds these rows of `cell` at epoch 1.
    async fn bundle(&self, session: &str, cell: &str, txids: &[u64]) {
        self.bundle_at(session, 1, cell, txids).await;
    }

    async fn bundle_at(&self, session: &str, seq: u64, cell: &str, txids: &[u64]) {
        let rows: Vec<_> = txids
            .iter()
            .map(|txid| celld_ltx::bundle::BundleEntry {
                cell: cell.into(),
                cell_epoch: 1,
                txid: *txid,
                bytes: row(*txid, *txid),
            })
            .collect();
        self.bucket
            .put(
                &format!("log/{session}/bundle/e1-{seq:08}.ltxb"),
                celld_ltx::bundle::encode(&rows).unwrap(),
            )
            .await
            .unwrap();
    }

    async fn keys(&self, prefix: &str) -> Vec<String> {
        let mut keys: Vec<String> = self
            .bucket
            .list(prefix)
            .await
            .unwrap()
            .into_iter()
            .map(|meta| meta.location.to_string())
            .collect();
        keys.sort();
        keys
    }

    async fn bundles(&self, session: &str) -> usize {
        let prefix = format!("log/{session}/bundle/");
        self.keys(&prefix).await.len()
    }

    async fn losses(&self) -> Vec<String> {
        let mut keys = self.keys("log/").await;
        keys.retain(|key| key.ends_with(".loss.json"));
        keys
    }

    /// Give the cells to `node`.
    async fn own(&self, node: &str, cells: &[&str]) {
        for cell in cells {
            let record = format!(r#"{{"node":"{node}","epoch":1}}"#);
            let key = format!("cells/{cell}/own.json");
            self.bucket.put(&key, record.into_bytes()).await.unwrap();
        }
    }

    /// The open cases as cell, reason, certainty, and the transactions between which
    /// the rows are missing.
    async fn cases(&self) -> Vec<String> {
        let page = crate::losses::page(&self.bucket, None, 1000, false)
            .await
            .unwrap();
        let mut cases: Vec<String> = Vec::new();
        for case in page.losses {
            let txid = |point: Option<String>| {
                let text = point.and_then(|point| Some(point.split_once('-')?.1.to_string()));
                text.map_or("?".into(), |text| {
                    u64::from_str_radix(&text, 16).unwrap().to_string()
                })
            };
            let cell = case.row.cell.unwrap_or("-".into());
            let certainty = case.row.certainty.unwrap();
            let (from, to) = (txid(case.row.from), txid(case.row.to));
            cases.push(format!(
                "{cell} {:?} {certainty:?} {from}-{to}",
                case.reason
            ));
        }
        cases.sort();
        cases
    }

    /// The txids that a recovery of `session` kept aside for `cell`.
    async fn kept_aside(&self, session: &str, cell: &str) -> Vec<u64> {
        let mut txids = Vec::new();
        for key in self.keys("log/").await {
            if !key.starts_with(&format!("log/{session}.hole-")) || !key.ends_with(".ltxb") {
                continue;
            }
            let (bytes, _) = self.bucket.get(&key).await.unwrap().unwrap();
            for kept in celld_ltx::bundle::decode_rows(&bytes).unwrap() {
                let payload = celld_ltx::bundle::slice(&bytes, &kept).unwrap();
                assert_eq!(payload, row(kept.txid, kept.txid));
                assert_eq!(kept.cell, cell);
                txids.push(kept.txid);
            }
        }
        txids
    }

    /// The loss record that names `cell`, if one does.
    async fn hole_record(&self, cell: &str) -> Option<serde_json::Value> {
        for key in self.losses().await {
            let (bytes, _) = self.bucket.get(&key).await.unwrap().unwrap();
            let loss: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
            if loss["cell"] == cell {
                return Some(loss);
            }
        }
        None
    }

    async fn sealed(&self, node: &str) -> bool {
        let folded = read_record(&self.bucket, node).await.unwrap().unwrap();
        folded.record.state == LogState::Sealed
    }
}

/// An LTX file that holds no page, which is enough for its name and header.
fn row(min: u64, max: u64) -> Vec<u8> {
    celld_ltx::ltx::Header {
        min_txid: celld_ltx::TXID(min),
        max_txid: celld_ltx::TXID(max),
        ..Default::default()
    }
    .marshal()
    .to_vec()
}

fn ltx_key(cell: &str, min: u64, max: u64) -> String {
    format!("cells/{cell}/ltx/e1/0000/{min:016x}-{max:016x}.ltx")
}

impl Fleet {
    /// Objects of `cell` that another node wrote: this process does not
    /// remember them.
    async fn foreign(&self, cell: &str, ranges: &[(u64, u64)]) {
        for (min, max) in ranges {
            self.bucket
                .put(&ltx_key(cell, *min, *max), row(*min, *max))
                .await
                .unwrap();
        }
    }

    /// The txid that a restore of the cell's epoch 1 reaches.
    async fn restorable(&self, cell: &str) -> Result<u64, String> {
        let client = celld_ltx::ObjectStoreClient::with_store(
            celld_ltx::ObjectStoreConfig {
                path: format!("cells/{cell}/ltx/e1"),
                ..Default::default()
            },
            Arc::new(crate::local_store::LocalStore::open(self.disk("bucket.sqlite")).unwrap()),
        );
        let plan = celld_ltx::replica::calc_restore_plan(&client, celld_ltx::TXID(0)).await;
        plan.map(|files| files.last().unwrap().max_txid.0)
            .map_err(|error| error.to_string())
    }
}

fn gathered(cell: &str, txids: &[u64]) -> BTreeMap<(String, u64, u64), Vec<u8>> {
    txids
        .iter()
        .map(|&txid| ((cell.to_string(), 1, txid), row(txid, txid)))
        .collect()
}

/// A follower whose pod was replaced never answers again: its name and its
/// disk are gone. Recovery then declares the loss and still folds what the
/// bucket holds, here every row.
#[test]
fn a_replaced_follower_does_not_hold_back_the_bundles() {
    run(async {
        let fleet = Fleet::new();
        fleet.dead_lease("n0/g1", "n0:1", &["n1"]).await;
        fleet.dead_lease("n1/g1", "n1:1", &[]).await;
        fleet.bundle("n0/g1", "c", &[1, 2]).await;
        fleet.own("n0", &["c", "silent"]).await;
        fleet.own("n2", &["other"]).await;
        let stranger = fleet.manager("n2/g1");

        stranger.ensure_recovered(Some("n0")).await.unwrap();

        assert!(fleet.sealed("n0").await);
        let named = [
            "c LogEpochLost Possible 2-?",
            "silent LogEpochLost Possible ?-?",
        ];
        assert_eq!(fleet.cases().await, named);
        assert_eq!(fleet.losses().await, ["log/n0/g1.e1.loss.json"]);
        assert_eq!(fleet.restorable("c").await, Ok(2));
    });
}

/// The dead-node sweep deletes the lease record of a follower that never
/// opened a log, so a replaced pod can leave none. Its grace counts from the
/// dead session's own expiry, which no attempt and no restart moves.
#[test]
fn a_follower_without_a_lease_record_is_given_up_after_the_grace() {
    run(async {
        let fleet = Fleet::new();
        fleet.dead_lease("n0/g1", "n0:1", &["gone"]).await;
        fleet.bundle("n0/g1", "c", &[1, 2]).await;
        let expiry = crate::ownership_store::now_ms() - 1_000;
        fleet.expire("n0", expiry).await;

        // Each manager is a restart of the node that recovers.
        for session in ["n2/g1", "n2/g2"] {
            let node = fleet.manager(session);
            let error = node.ensure_recovered(Some("n0")).await.unwrap_err();
            assert!(error.to_string().contains("undecided"), "{error:#}");
        }
        assert_eq!(fleet.losses().await, [""; 0]);
        assert_eq!(fleet.keys("cells/c/").await, [""; 0]);
        let folded = read_record(&fleet.bucket, "n0").await.unwrap().unwrap();
        assert_eq!(folded.wire.expires_ms, expiry);

        // The grace is over, for a process that never saw it begin.
        fleet.expire("n0", expiry - 20_000).await;
        let node = fleet.manager("n2/g3");
        node.ensure_recovered(Some("n0")).await.unwrap();
        assert!(fleet.sealed("n0").await);
        assert_eq!(fleet.losses().await, ["log/n0/g1.e1.loss.json"]);
        assert_eq!(fleet.restorable("c").await, Ok(2));
    });
}

/// The store failed for longer than a lease and the grace, so every node
/// fenced itself. The first one up must not give up on the next, whose disk
/// holds the tail and which starts a little later.
#[test]
fn a_node_that_boots_gives_its_follower_a_grace_of_its_own() {
    run(async {
        let fleet = Fleet::new();
        fleet.dead_lease("n0/g1", "n0:1", &["n1"]).await;
        fleet.dead_lease("n1/g1", "n1:1", &[]).await;
        fleet.bundle("n0/g1", "c", &[1, 2]).await;

        let mut booted = fleet.manager("n0/g2");
        booted.assumed_silence_ms = 0;
        let error = booted.recover_self().await.unwrap_err();
        assert!(
            error.to_string().contains("1 member(s) undecided"),
            "{error:#}"
        );
        assert!(!fleet.sealed("n0").await);
        assert_eq!(fleet.losses().await, [""; 0]);

        // The follower never comes, and this process has asked for it.
        booted.assumed_silence_ms = booted.member_grace_ms();
        booted.recover_self().await.unwrap();
        assert!(fleet.sealed("n0").await);
        assert_eq!(fleet.losses().await, ["log/n0/g1.e1.loss.json"]);
        assert_eq!(fleet.restorable("c").await, Ok(2));
    });
}

/// After an outage every node is young, also one that recovers the log of
/// another. Here `n0` and `n1` start later than `n2`, which sweeps dead
/// sessions as soon as it runs.
#[test]
fn a_node_that_has_just_started_gives_up_on_no_follower_of_another() {
    run(async {
        let fleet = Fleet::new();
        fleet.dead_lease("n0/g1", "n0:1", &["n1"]).await;
        fleet.dead_lease("n1/g1", "n1:1", &[]).await;
        fleet.bundle("n0/g1", "c", &[1, 2]).await;

        let mut sweeper = fleet.manager("n2/g1");
        sweeper.assumed_silence_ms = 0;
        let error = sweeper.ensure_recovered(Some("n0")).await.unwrap_err();
        assert!(
            error.to_string().contains("1 member(s) undecided"),
            "{error:#}"
        );
        assert_eq!(fleet.losses().await, [""; 0]);

        sweeper.assumed_silence_ms = sweeper.member_grace_ms();
        sweeper.ensure_recovered(Some("n0")).await.unwrap();
        assert_eq!(fleet.losses().await, ["log/n0/g1.e1.loss.json"]);
    });
}

/// The lease record of `node`, as the bucket has it.
async fn lease_of(fleet: &Fleet, node: &str) -> serde_json::Value {
    let (bytes, _) = fleet.bucket.get(&lease_key(node)).await.unwrap().unwrap();
    serde_json::from_slice(&bytes).unwrap()
}

/// A node that boots at a new address says so in the record of its dead
/// session, where every release looks for it. Nothing else changes there.
#[test]
fn a_boot_publishes_its_address_and_no_lease() {
    run(async {
        let fleet = Fleet::new();
        fleet.dead_lease("n0/g1", "n0:1", &["n1"]).await;
        fleet.dead_lease("n1/g1", "n1:1", &["n0"]).await;
        let before = lease_of(&fleet, "n0").await;
        let boot = |address: &str| {
            let mut manager = fleet.manager("n0/g2").with_boot_address(address);
            manager.assumed_silence_ms = 0;
            manager
        };

        // This boot ends while it waits for n1.
        boot("n0:2").recover_self().await.unwrap_err();
        let after = lease_of(&fleet, "n0").await;
        assert_eq!(after["addr"], "n0:2");
        for field in ["expires_ms", "ownership_index_generation", "node"] {
            assert_eq!(after[field], before[field], "{field}");
        }
        for field in ["epoch", "ensemble", "tiered", "active"] {
            assert_eq!(after["log"][field], before["log"][field], "{field}");
        }
        let owner = fleet.manager("n2/g1").ownership.clone();
        let lease = owner.read_node_lease("n0").await.unwrap().unwrap();
        assert!(lease.expires_ms < crate::ownership_store::now_ms());

        // The next one replaces what it left, also with the first address.
        boot("n0:1").recover_self().await.unwrap_err();
        assert_eq!(lease_of(&fleet, "n0").await["addr"], "n0:1");
    });
}

/// The record of a process that can still renew its lease is not touched, nor
/// the one of this session after a clean reload.
#[test]
fn a_boot_publishes_no_address_over_a_live_lease() {
    run(async {
        let fleet = Fleet::new();
        let live = crate::ownership_store::now_ms() + 60_000;
        fleet.dead_lease("n0/g1", "n0:1", &["n1"]).await;
        fleet.expire("n0", live).await;
        let next = fleet.manager("n0/g2").with_boot_address("n0:2");
        let error = next.recover_self().await.unwrap_err();
        assert!(error.to_string().contains("lease is live"), "{error:#}");
        let reloaded = fleet.manager("n0/g1").with_boot_address("n0:2");
        reloaded.recover_self().await.unwrap();
        assert_eq!(lease_of(&fleet, "n0").await["addr"], "n0:1");

        fleet.expire("n0", 1).await;
        fleet.dead_lease("n1/g1", "n1:1", &[]).await;
        next.recover_self().await.unwrap();
        assert_eq!(lease_of(&fleet, "n0").await["addr"], "n0:2");
    });
}

/// The follower comes back at a new address just before the grace of the old
/// one ends, and does not answer the first ask there. Its silence at the old
/// address says nothing about the new one. A node that got the old address is
/// not the follower.
#[test]
fn silence_at_the_old_address_of_a_follower_does_not_count_at_the_new_one() {
    run(async {
        let fleet = Fleet::new();
        fleet.dead_lease("n0/g1", "n0:1", &["n1"]).await;
        fleet.dead_lease("n1/g1", "n1:1", &["n0"]).await;
        fleet.listen("stranger", "other", "n1:1");
        let mut waits = fleet.manager("n0/g2");
        waits.assumed_silence_ms = 0;
        waits.recover_self().await.unwrap_err();
        let grace = waits.member_grace_ms();
        let silent = |ms| {
            let mut asks = waits.follower_asks.lock().unwrap();
            asks.get_mut("n0/g1")
                .unwrap()
                .silent_ms
                .insert("n1".into(), ms);
        };
        silent(grace);

        let mut comes = fleet.manager("n1/g2").with_boot_address("n1:2");
        comes.assumed_silence_ms = 0;
        comes.recover_self().await.unwrap_err();
        waits.recover_self().await.unwrap_err();
        assert_eq!(fleet.losses().await, [""; 0]);

        // At the new address the silence ends the wait as at any other.
        silent(grace);
        waits.recover_self().await.unwrap();
        assert_eq!(fleet.losses().await, ["log/n0/g1.e1.loss.json"]);
    });
}

/// Only an interval between two asks in a row counts, and a long one counts as
/// a short one. A follower that answers starts again.
#[test]
fn silence_counts_only_while_somebody_asks() {
    let mut asks = FollowerAsks::new("n0/g1");
    assert_eq!(asks.silent("n1", None, 1_000), 0);
    assert_eq!(asks.silent("n1", Some(1_000), 3_000), 2_000);
    assert_eq!(asks.silent("n1", Some(3_000), 90_000), FOLLOWER_ASK_GAP_MS);
    // The pass before failed.
    assert_eq!(asks.silent("n1", None, 95_000), 0);
    assert_eq!(asks.silent_for("n1"), 2_000 + FOLLOWER_ASK_GAP_MS);
    assert_eq!(asks.silent_for("n2"), 0);
    asks.heard("n1");
    assert_eq!(asks.silent_for("n1"), 0);
}

/// A store that fails between two asks breaks the interval, wherever the pass
/// first needs it, for the own log and for that of another node.
#[test]
fn a_store_that_fails_between_two_asks_stops_the_count() {
    run(async {
        for node in ["n0/g2", "n2/g1"] {
            let fleet = Fleet::new();
            fleet.dead_lease("n0/g1", "n0:1", &["n1"]).await;
            fleet.dead_lease("n1/g1", "n1:1", &[]).await;
            let mut manager = fleet.manager(node);
            manager.assumed_silence_ms = 0;
            let ask = || async {
                let asked = match node {
                    "n0/g2" => manager.recover_self().await,
                    _ => manager.ensure_recovered(Some("n0")).await,
                };
                asked.unwrap_err();
                manager.silence_counted_ms()
            };
            let pause = || crate::asyncrt::sleep(std::time::Duration::from_millis(50));
            assert_eq!(ask().await, 0);
            pause().await;
            let counted = ask().await;
            assert!(counted >= 50, "{counted}");

            let (record, _) = fleet.bucket.get(&lease_key("n0")).await.unwrap().unwrap();
            let broken = b"not json".to_vec();
            fleet.bucket.put(&lease_key("n0"), broken).await.unwrap();
            assert_eq!(ask().await, counted);
            let record = record.to_vec();
            fleet.bucket.put(&lease_key("n0"), record).await.unwrap();
            pause().await;
            assert_eq!(ask().await, counted, "{node}");
            pause().await;
            assert!(ask().await > counted, "{node}");
            assert_eq!(fleet.losses().await, [""; 0]);
        }
    });
}

#[test]
fn a_follower_whose_lease_record_cannot_be_read_is_never_given_up() {
    run(async {
        let fleet = Fleet::new();
        // Both sessions expired decades ago. One follower is absent, and the
        // other's record is there but unreadable.
        fleet.dead_lease("n0/g1", "n0:1", &["gone", "n1"]).await;
        fleet.bundle("n0/g1", "c", &[1, 2]).await;
        fleet
            .bucket
            .put(&lease_key("n1"), b"not json".to_vec())
            .await
            .unwrap();

        let node = fleet.manager("n2/g1");
        let error = node.ensure_recovered(Some("n0")).await.unwrap_err();
        assert!(
            error.to_string().contains("1 member(s) undecided"),
            "{error:#}"
        );
        assert!(!fleet.sealed("n0").await);
        assert_eq!(fleet.losses().await, [""; 0]);
    });
}

/// The last confirmed rows of a node that died are in the bucket, but only in a bundle.
#[test]
fn rows_that_only_a_bundle_has_are_no_loss() {
    run(async {
        let leader = Leader::new(&["f1"]).await;
        let fleet = &leader.fleet;
        let store = fleet.listen("f1", "f1", "f1:1");
        fleet.dead_lease("f1/g1", "f1:1", &[]).await;
        fleet.expire("f1", u64::MAX / 2).await;
        // The follower dropped what the bundle has.
        acknowledge(&store, &[5]).await;
        fleet.own("n0", &["c"]).await;
        fleet.foreign("c", &[(1, 2)]).await;
        fleet.bundle("n0/g1", "c", &[3, 4, 5]).await;
        fleet.expire("n0", 1).await;
        fleet.manager("f1/g1").recover("n0/g1").await.unwrap();
        assert!(fleet.sealed("n0").await);
        assert_eq!(fleet.restorable("c").await, Ok(5));
        assert_eq!(fleet.losses().await, [""; 0]);
        assert_eq!(fleet.cases().await, [""; 0]);
    });
}

/// The followers of a dead node are gone too, so a row after the bundle can be missing.
/// What the bundle has is not: the case begins after it.
#[test]
fn a_loss_begins_after_the_rows_of_the_bundles() {
    run(async {
        let fleet = Fleet::new();
        fleet.dead_lease("n0/g1", "n0:1", &["n1"]).await;
        fleet.dead_lease("n1/g1", "n1:1", &[]).await;
        fleet.own("n0", &["c"]).await;
        fleet.foreign("c", &[(1, 2)]).await;
        fleet.bundle("n0/g1", "c", &[3, 4]).await;
        fleet.listen("n1", "empty", "n1:1");
        fleet.manager("n0/g2").recover_self().await.unwrap();
        assert_eq!(fleet.restorable("c").await, Ok(4));
        assert_eq!(fleet.cases().await, ["c LogEpochLost Possible 4-?"]);
    });
}

/// A declared loss can leave rows past the lost ones. A restore refuses an
/// epoch whose files skip a txid, so uploading them would take the whole
/// cell down for good.
#[test]
fn a_cell_stays_restorable_after_a_loss_inside_its_chain() {
    run(async {
        let fleet = Fleet::new();
        fleet.dead_lease("n0/g1", "n0:1", &["n1"]).await;
        fleet.dead_lease("n1/g1", "n1:1", &[]).await;
        fleet.bundle("n0/g1", "c", &[1, 2, 5, 6]).await;
        fleet.listen("n1", "empty", "n1:1");

        fleet.manager("n0/g2").recover_self().await.unwrap();

        assert!(fleet.sealed("n0").await);
        assert!(fleet
            .losses()
            .await
            .contains(&"log/n0/g1.e1.loss.json".into()));
        assert_eq!(fleet.restorable("c").await, Ok(2));
        // The rows past the loss are kept, and a record names them.
        assert_eq!(fleet.kept_aside("n0/g1", "c").await, [5, 6]);
        assert!(fleet.hole_record("c").await.is_some());
        assert_eq!(fleet.cases().await, ["c RowsBehindAGap Proven 2-6"]);
    });
}

#[test]
fn recovery_uploads_only_rows_that_continue_the_chain() {
    run(async {
        let fleet = Fleet::new();
        let manager = fleet.manager("n0/g1");
        let upload = |cell, txids: &[u64]| {
            let upload = manager.upload_gathered(gathered(cell, txids), None);
            async move { upload.await.map(|uploaded| uploaded.count) }
        };

        // This node remembers the chain through 2, and another node has
        // uploaded 3-4 since: 5 and 6 are no hole.
        assert_eq!(upload("a", &[1, 2]).await.unwrap(), 2);
        fleet.foreign("a", &[(3, 4)]).await;
        assert_eq!(upload("a", &[5, 6]).await.unwrap(), 2);
        assert_eq!(fleet.restorable("a").await, Ok(6));

        // An orphan past a hole covers nothing: 3 and 4 fill the hole.
        fleet.foreign("b", &[(1, 2), (5, 6)]).await;
        assert_eq!(upload("b", &[3, 4]).await.unwrap(), 2);
        assert_eq!(fleet.restorable("b").await, Ok(6));

        // A paged epoch opens with a marker after its cut, not at txid 1.
        fleet.foreign("p", &[(101, 101)]).await;
        assert_eq!(upload("p", &[102, 103]).await.unwrap(), 2);
        fleet.foreign("q", &[(101, 101), (102, 104)]).await;
        assert_eq!(upload("q", &[103, 104, 105]).await.unwrap(), 1);
    });
}

/// `ctx.facets.delete()` removes the bucket prefix of a facet and leaves its
/// newer rows in the node's bundles. The rows before them are gone then, and
/// the recovery of the dead node must not fail on that hole.
#[test]
fn a_deleted_facet_holds_back_no_other_cell_of_a_dead_node() {
    run(async {
        let fleet = Fleet::new();
        fleet.dead_lease("n0/g1", "n0:1", &["n1"]).await;
        fleet.dead_lease("n1/g1", "n1:1", &[]).await;
        let facet = crate::engine_api::facet_cell("root", &["f".into()]);
        fleet.foreign(&facet, &[(1, 1), (2, 2)]).await;
        fleet.bundle_at("n0/g1", 1, &facet, &[3, 4]).await;
        fleet.bundle_at("n0/g1", 2, "root", &[1, 2]).await;
        fleet.bundle_at("n0/g1", 3, "z", &[1]).await;
        fleet
            .manager("n0/g1")
            .ltx
            .delete_streams(&facet)
            .await
            .unwrap();

        let peer = fleet.manager("n2/g1");
        for owner in ["n0", "n0"] {
            peer.ensure_recovered(Some(owner)).await.unwrap();
        }
        assert!(fleet.sealed("n0").await);
        assert_eq!(fleet.restorable("root").await, Ok(2));
        assert_eq!(fleet.restorable("z").await, Ok(1));
        assert_eq!(fleet.cases().await, [""; 0]);
        assert_eq!(fleet.keys(&format!("cells/{facet}/")).await, [""; 0]);

        let loss = fleet.hole_record(&facet).await.unwrap();
        assert_eq!(loss["facet"], true);
        assert!(loss["note"].as_str().unwrap().contains("nothing is lost"));
        // The sweep deletes the sealed session's bundles and no kept row.
        peer.sweep_dead_leaders().await.unwrap();
        assert_eq!(fleet.bundles("n0/g1").await, 0);
        fleet.manager("n0/g2").recover_self().await.unwrap();
        crate::dead_node_gc::DeadNodeGc::default()
            .run_elected_pass(&fleet.bucket, "n2", 1_000)
            .await
            .unwrap();
        assert_eq!(fleet.kept_aside("n0/g1", &facet).await, [3, 4]);
        assert!(fleet.hole_record(&facet).await.is_some());
    });
}

/// The rows of one stream can come in any bundle order.
#[test]
fn a_later_window_can_still_fill_a_hole() {
    run(async {
        let fleet = Fleet::new();
        fleet.dead_lease("n0/g1", "n0:1", &["n1"]).await;
        fleet.dead_lease("n1/g1", "n1:1", &[]).await;
        fleet.bundle_at("n0/g1", 1, "c", &[1, 2, 5, 6]).await;
        fleet.bundle_at("n0/g1", 2, "c", &[3, 4]).await;
        let peer = fleet.manager("n2/g1");
        peer.ensure_recovered(Some("n0")).await.unwrap();
        assert_eq!(fleet.restorable("c").await, Ok(6));
        assert!(fleet.hole_record("c").await.is_none());
    });
}

/// A follower whose fate is open can hold the rows of a hole, also in a log
/// epoch without fleet acknowledgements, which needs no witness.
#[test]
fn a_hole_waits_for_an_undecided_follower() {
    run(async {
        let fleet = Fleet::new();
        fleet.dead_lease("n0/g1", "n0:1", &["n1"]).await;
        let (bytes, _) = fleet.bucket.get(&lease_key("n0")).await.unwrap().unwrap();
        let mut lease: NodeLeaseWire = serde_json::from_slice(&bytes).unwrap();
        lease.log.as_mut().unwrap().may_have_fleet_acks = false;
        let body = serde_json::to_vec(&lease).unwrap();
        fleet.bucket.put(&lease_key("n0"), body).await.unwrap();
        fleet.bundle("n0/g1", "c", &[1, 2, 5]).await;
        let unreadable = b"not json".to_vec();
        fleet
            .bucket
            .put(&lease_key("n1"), unreadable)
            .await
            .unwrap();

        let peer = fleet.manager("n2/g1");
        let error = peer.ensure_recovered(Some("n0")).await.unwrap_err();
        assert!(error.to_string().contains("undecided"), "{error:#}");
        assert!(!fleet.sealed("n0").await);
        assert_eq!(fleet.losses().await, [""; 0]);
        assert_eq!(fleet.kept_aside("n0/g1", "c").await, [0; 0]);

        fleet.dead_lease("n1/g1", "n1:1", &[]).await;
        peer.ensure_recovered(Some("n0")).await.unwrap();
        assert_eq!(fleet.kept_aside("n0/g1", "c").await, [5]);
    });
}

/// Nothing is sealed or declared before the kept rows are durable.
#[test]
fn a_session_stays_open_until_the_kept_rows_are_durable() {
    run(async {
        let fleet = Fleet::new();
        fleet.dead_lease("n0/g1", "n0:1", &["n1"]).await;
        fleet.dead_lease("n1/g1", "n1:1", &[]).await;
        fleet.foreign("c", &[(1, 1)]).await;
        fleet.bundle("n0/g1", "c", &[3]).await;
        let peer = fleet.manager("n2/g1");
        // An object that no pass can extend stands for a write that fails.
        let stranded = Stranded {
            cell: "c".into(),
            epoch: 1,
            after: 1,
            rows: vec![(3, row(3, 3))],
        };
        peer.set_aside("probe/g1", &stranded).await.unwrap();
        let probe = fleet.keys("log/").await;
        let probe = probe
            .iter()
            .find(|key| key.ends_with(".ltxb") && key.contains("probe"));
        let key = probe.unwrap().replace("probe/g1", "n0/g1");
        fleet.bucket.put(&key, b"broken".to_vec()).await.unwrap();

        assert!(peer.ensure_recovered(Some("n0")).await.is_err());
        assert!(!fleet.sealed("n0").await);
        assert_eq!(fleet.bundles("n0/g1").await, 1);
        assert!(!fleet
            .losses()
            .await
            .iter()
            .any(|key| key.contains("n0/g1.hole")));

        fleet.bucket.delete(&key).await.unwrap();
        peer.ensure_recovered(Some("n0")).await.unwrap();
        assert!(fleet.sealed("n0").await);
        assert_eq!(fleet.kept_aside("n0/g1", "c").await, [3]);
    });
}

#[test]
fn a_repeated_pass_adds_kept_rows_and_removes_none() {
    run(async {
        let fleet = Fleet::new();
        let (one, two) = (fleet.manager("n1/g1"), fleet.manager("n2/g1"));
        let stranded = |txids: &[u64]| Stranded {
            cell: "c".into(),
            epoch: 1,
            after: 2,
            rows: txids.iter().map(|&txid| (txid, row(txid, txid))).collect(),
        };
        let (left, right) = (stranded(&[5, 6]), stranded(&[6, 7]));
        let (left, right) = tokio::join!(
            one.set_aside("n0/g1", &left),
            two.set_aside("n0/g1", &right)
        );
        left.and(right).unwrap();
        assert_eq!(fleet.kept_aside("n0/g1", "c").await, [5, 6, 7]);
        one.set_aside("n0/g1", &stranded(&[6])).await.unwrap();
        assert_eq!(fleet.kept_aside("n0/g1", "c").await, [5, 6, 7]);
        assert_eq!(fleet.losses().await.len(), 1);
    });
}

/// A deleted lease record leaves the session's objects behind. A takeover of
/// its cells then records the loss, once, and leaves the objects alone.
#[test]
fn a_deleted_lease_with_surviving_objects_is_a_recorded_loss() {
    run(async {
        let fleet = Fleet::new();
        let stranger = fleet.manager("n2/g1");
        // Loss records and the objects of another name are no session of n0.
        fleet.bundle("n00/g1", "c", &[1]).await;
        for key in ["log/n0/g0.e1.loss.json", "log/n0/g0.bundle-x.loss.json"] {
            fleet.bucket.put(key, b"{}".to_vec()).await.unwrap();
        }
        let before = fleet.losses().await;
        stranger.ensure_recovered(Some("n0")).await.unwrap();
        assert_eq!(fleet.losses().await, before);

        fleet.bundle("n0/g1", "c", &[1, 2]).await;
        fleet.own("n0", &["c"]).await;
        stranger.ensure_recovered(Some("n0")).await.unwrap();
        let missing = ["c LeaseRecordMissing Possible ?-?"];
        assert_eq!(fleet.cases().await, missing);
        let first = fleet.bucket.get("log/n0/g1.loss.json").await.unwrap();
        let first = first.expect("the loss is recorded").0;
        stranger.ensure_recovered(Some("n0")).await.unwrap();
        let again = fleet.bucket.get("log/n0/g1.loss.json").await.unwrap();
        assert_eq!(first, again.unwrap().0);
        assert_eq!(fleet.bundles("n0/g1").await, 1);

        // A lease that exists, here without a log, is nobody's loss.
        fleet.dead_lease("n3/g2", "n3:1", &[]).await;
        fleet.bundle("n3/g1", "c", &[1]).await;
        stranger.ensure_recovered(Some("n3")).await.unwrap();
        assert_eq!(
            fleet.keys("log/n3/").await,
            ["log/n3/g1/bundle/e1-00000001.ltxb"]
        );
    });
}

/// The next boot under the same name deletes the bundles of generations that
/// were recovered. One whose lease was deleted never was.
#[test]
fn a_boot_after_a_deleted_lease_keeps_the_unrecovered_bundles() {
    run(async {
        let fleet = Fleet::new();
        fleet.bundle("n0/g1", "c", &[1, 2]).await;
        fleet.manager("n0/g2").recover_self().await.unwrap();
        assert_eq!(fleet.losses().await, ["log/n0/g1.loss.json"]);
        assert_eq!(fleet.bundles("n0/g1").await, 1);

        // g2 installed its lease and wrote bundles, then stopped cleanly.
        // Its successor deletes those and still keeps the lost ones.
        fleet.dead_lease("n0/g2", "n0:1", &[]).await;
        fleet.bundle("n0/g2", "c", &[3]).await;
        fleet.manager("n0/g3").recover_self().await.unwrap();
        assert_eq!(fleet.bundles("n0/g2").await, 0);
        assert_eq!(fleet.bundles("n0/g1").await, 1);
        assert_eq!(fleet.losses().await, ["log/n0/g1.loss.json"]);
    });
}

/// A live leader, session `n0/g1`, that acknowledged writes on `ensemble` in
/// log epoch 1, and whose cell `c` left rows outside its per-cell prefix.
struct Leader {
    fleet: Fleet,
    manager: NodeLogManager,
    shipper: Arc<FleetShipper>,
}

const FOLD_LOSS: &str = "log/n0/g1.e1.loss.json";

impl Leader {
    async fn new(ensemble: &[&str]) -> Self {
        Self::lead(Fleet::new(), ensemble).await
    }

    async fn lead(fleet: Fleet, ensemble: &[&str]) -> Self {
        fleet.dead_lease("n0/g1", "n0:1", ensemble).await;
        fleet.expire("n0", u64::MAX / 2).await;
        let manager = fleet.manager("n0/g1");
        let folded = read_record(&fleet.bucket, "n0").await.unwrap().unwrap();
        manager.ownership.set_own_log(folded.wire.log.clone());
        let shipper = Arc::new(FleetShipper {
            node: "n0/g1".into(),
            transport: fleet.transport.clone(),
            live_log: manager.live_log.clone(),
            record: folded.record,
            activated: Arc::new(true.into()),
            epoch: 1,
            members: Vec::new(),
            lanes: Vec::new(),
            pipeline: 1,
            seq: 0.into(),
            unconfirmed: Arc::default(),
            degraded: Arc::new(false.into()),
            retired: false.into(),
            outstanding: Arc::new(0.into()),
            policy: manager.policy.clone(),
            stream: None,
        });
        *manager.inner.lock().unwrap() = Some(shipper.clone());
        Leader {
            fleet,
            manager,
            shipper,
        }
    }

    /// Rows of `c` in a bundle that this process wrote.
    async fn bundled(self, txids: &[u64]) -> Self {
        self.fleet.bundle("n0/g1", "c", txids).await;
        let key = "log/n0/g1/bundle/e1-00000001.ltxb";
        let (bytes, _) = self.fleet.bucket.get(key).await.unwrap().unwrap();
        let rows = celld_ltx::bundle::decode_rows(&bytes).unwrap();
        self.manager
            .bundle_index
            .lock()
            .unwrap()
            .insert(key.into(), rows);
        self
    }

    /// The fold fails, declares nothing, and uploads nothing.
    async fn refuses(&self) {
        let error = self.manager.fold_cell("c").await.unwrap_err();
        assert!(
            error.to_string().contains("no complete follower tail"),
            "{error:#}"
        );
        assert_eq!(self.fleet.losses().await, [""; 0]);
        assert_eq!(self.fleet.keys("cells/c/").await, [""; 0]);
    }

    /// The fold declares the loss and the cell restores through `txid`.
    async fn declares_and_restores(&self, txid: u64) {
        self.manager.fold_cell("c").await.unwrap();
        assert_eq!(self.fleet.losses().await, [FOLD_LOSS]);
        let case = format!("c LogEpochLost Possible {txid}-?");
        assert_eq!(self.fleet.cases().await, [case]);
        assert_eq!(self.fleet.restorable("c").await, Ok(txid));
        assert!(!self.shipper.is_active());
    }

    fn pass_the_grace_of_absent_followers(&self) {
        let mut absent = self.manager.absent_followers.lock().unwrap();
        assert!(!absent.is_empty());
        absent.values_mut().for_each(|until| *until = 0);
    }
}

/// Fsync rows of `c` on a follower, as an acknowledged fleet write.
async fn acknowledge(follower: &FollowerStore, txids: &[u64]) {
    let entries = txids
        .iter()
        .zip(1..)
        .map(|(txid, seq)| Entry {
            seq,
            cell: "c".into(),
            cell_epoch: 1,
            txid: *txid,
            bytes: row(*txid, *txid),
        })
        .collect();
    let answer = follower
        .append(AppendReq {
            leader: "n0/g1".into(),
            epoch: 1,
            truncate_to: 0,
            entries,
        })
        .await;
    assert!(answer.ok);
}

/// Both followers stalled at once, so the leader suspected its own network and
/// stopped recruiting. They were replaced and never answer again: once their
/// leases have ended, it recruits their successor.
#[test]
fn a_leader_whose_followers_were_all_replaced_recruits_again() {
    run(async {
        let leader = Leader::new(&["f1", "f2"]).await;
        for follower in ["f1/g1", "f2/g1", "f3/g1"] {
            leader.fleet.dead_lease(follower, "gone:1", &[]).await;
        }
        let suspects = || leader.manager.suspect_self.load(Ordering::SeqCst);
        // No renewal carries the new record here, so a pass that recruits waits
        // for one long after it has dropped the suspicion.
        let dropped = || async {
            let pass = leader.manager.maintain();
            crate::asyncrt::select! {
                pass = pass => pass.unwrap(),
                _ = async {
                    while suspects() {
                        crate::asyncrt::sleep(std::time::Duration::from_millis(5)).await;
                    }
                } => {}
            }
            !suspects()
        };
        // What `evict_gray_followers` does on a correlated stall.
        leader.shipper.degrade("both followers stalled");
        leader.manager.suspect_self.store(true, Ordering::SeqCst);

        // Nobody renews a lease, or one of the stalled followers does: the
        // fault can still be here.
        assert!(!dropped().await);
        leader.fleet.expire("f3", u64::MAX / 2).await;
        leader.fleet.expire("f1", u64::MAX / 2).await;
        assert!(!dropped().await);

        leader.fleet.expire("f1", 1).await;
        assert!(dropped().await);
    });
}

/// How long ago the claim on the log of `n0` had its last heartbeat.
async fn claim_age_ms(fleet: &Fleet) -> u64 {
    let folded = read_record(&fleet.bucket, "n0").await.unwrap().unwrap();
    crate::ownership_store::now_ms() - folded.record.claimed_ms.unwrap()
}

/// Give the log of `n0` to `claimant`, whose last heartbeat was `age_ms` ago.
async fn claimed(fleet: &Fleet, claimant: &str, age_ms: u64) {
    let (bytes, _) = fleet.bucket.get(&lease_key("n0")).await.unwrap().unwrap();
    let mut lease: NodeLeaseWire = serde_json::from_slice(&bytes).unwrap();
    let log = lease.log.as_mut().unwrap();
    log.state = "recovering".into();
    log.claimant = Some(claimant.into());
    log.claimed_ms = Some(crate::ownership_store::now_ms() - age_ms);
    let body = serde_json::to_vec(&lease).unwrap();
    fleet.bucket.put(&lease_key("n0"), body).await.unwrap();
}

/// The count of a silence outlasts a claim without a heartbeat. The node that
/// counts keeps its claim, so no other node begins the count again.
#[test]
fn a_node_that_counts_a_silence_keeps_its_claim() {
    run(async {
        let fleet = Fleet::new();
        fleet.dead_lease("n0/g1", "n0:1", &["n1"]).await;
        fleet.dead_lease("n1/g1", "n1:1", &[]).await;
        let mut peer = fleet.manager("n2/g1");
        peer.assumed_silence_ms = 0;
        let other = fleet.manager("n3/g1");

        claimed(&fleet, "n2", 20_000).await;
        // Another node that finds the claim leaves its heartbeat alone.
        other.recover("n0/g1").await.unwrap();
        assert!(claim_age_ms(&fleet).await >= 20_000);
        peer.recover("n0/g1").await.unwrap_err();
        assert!(claim_age_ms(&fleet).await < 10_000);

        // This wait does not end by a count: the follower lives, and another
        // node may reach it. So the claim goes stale as before.
        claimed(&fleet, "n2", 20_000).await;
        fleet.expire("n1", u64::MAX / 2).await;
        peer.recover("n0/g1").await.unwrap_err();
        assert!(claim_age_ms(&fleet).await >= 20_000);
    });
}

/// A leader that a new pod cannot reach renews its lease, so it lives at that
/// moment. When it does not renew again, it can have been killed, and its log
/// needs the disk of its follower, although its lease is live for a while.
#[test]
fn a_renewal_proves_for_one_look_that_a_leader_lives() {
    run(async {
        let leader = Leader::new(&["f1"]).await;
        let fleet = &leader.fleet;
        let pod = fleet.manager("n9/g1");
        let live = BTreeSet::from(["f1".to_string()]);
        let first = |logs: Vec<super::gate_logs::DeadLog>| logs.into_iter().next();
        let session = |logs| first(logs).map(|log| log.session);
        let open = || async { session(pod.dead_logs(&live).await) };
        let hour = |hours: u64| crate::ownership_store::now_ms() + hours * 3_600_000;
        let needed = Some("n0/g1".to_string());

        // Nobody answers at the address of the leader.
        fleet.expire("n0", hour(1)).await;
        assert_eq!(open().await, needed);
        fleet.expire("n0", hour(2)).await;
        assert_eq!(open().await, None);
        assert_eq!(open().await, needed);
        assert_eq!(open().await, needed);

        // It answers as this session, so it needs no renewal.
        fleet.listen("n0", "n0", "n0:1").set_session("n0/g1".into());
        assert_eq!(open().await, None);
        assert_eq!(open().await, None);

        // A later session at this address needs the follower for this one.
        fleet.listen("n0", "n0", "n0:1").set_session("n0/g2".into());
        let pod = fleet.manager("n9/g2");
        assert_eq!(session(pod.dead_logs(&live).await), needed);
    });
}

/// A node that is stopped during its start asks its disk alone whether it can
/// leave at once. An open log holds it, and one that was sealed and collected
/// does not, although the follower keeps its state file.
#[test]
fn a_collected_log_is_not_an_open_session() {
    run(async {
        let leader = Leader::new(&["f1"]).await;
        let fleet = &leader.fleet;
        let store = fleet.listen("f1", "f1", "f1:1");
        assert_eq!(store.open_sessions().unwrap(), [""; 0]);
        acknowledge(&store, &[1]).await;
        assert_eq!(store.open_sessions().unwrap(), ["n0/g1"]);

        fleet.expire("n0", 1).await;
        fleet.manager("f1/g1").recover("n0/g1").await.unwrap();
        store.gc_fragments().await;
        assert_eq!(store.open_sessions().unwrap(), [""; 0]);
    });
}

/// The files that `follower` set aside from log epoch 1, and those it still
/// serves.
fn lost_and_served(fleet: &Fleet, follower: &str) -> (usize, usize) {
    let files = walkdir(&fleet.disk(follower));
    let batches = files
        .iter()
        .filter(|path| path.extension().is_some_and(|ext| ext == "batch"));
    let (lost, served): (Vec<_>, Vec<_>) =
        batches.partition(|path| path.parent().unwrap().ends_with("n0/g1/lost-e1"));
    (lost.len(), served.len())
}

/// The follower was away for longer than the grace, so the log was sealed with a
/// loss. It comes back, and its disk has the only copy of the acknowledged rows
/// (denoland/celld#245).
#[test]
fn a_follower_that_returns_after_the_loss_keeps_its_rows() {
    run(async {
        let fleet = Fleet::new();
        fleet.dead_lease("n0/g1", "n0:1", &["f1"]).await;
        fleet.dead_lease("f1/g1", "f1:1", &[]).await;
        acknowledge(&fleet.listen("f1", "f1", "f1:1"), &[1, 2]).await;
        fleet.network.0.lock().unwrap().remove("f1:1");
        fleet.manager("n2/g1").recover("n0/g1").await.unwrap();
        assert!(fleet.sealed("n0").await);
        assert_eq!(fleet.losses().await, [FOLD_LOSS]);

        let follower = fleet.listen("f1", "f1", "f1:1");
        follower.gc_fragments().await;
        assert_eq!(lost_and_served(&fleet, "f1"), (1, 0));
        // The rows hold back no stop of the node, and a later pass or process
        // leaves them.
        let follower = fleet.listen("f1", "f1", "f1:1");
        assert_eq!(follower.open_sessions().unwrap(), [""; 0]);
        follower.gc_fragments().await;
        assert_eq!(lost_and_served(&fleet, "f1"), (1, 0));
    });
}

/// The leader lives, gave up on the follower for a fold, and recruits it again.
#[test]
fn a_follower_that_joins_again_after_a_loss_keeps_its_rows() {
    run(async {
        for lost in [true, false] {
            let fleet = Fleet::new();
            fleet.dead_lease("n0/g1", "n0:1", &["f1"]).await;
            let follower = fleet.listen("f1", "f1", "f1:1");
            acknowledge(&follower, &[1, 2]).await;
            if lost {
                fleet.bucket.put(FOLD_LOSS, b"{}".to_vec()).await.unwrap();
            }
            reopen_at(&fleet, 2).await;
            assert!(append_at(&follower, 2, 1).await);
            // Without a loss the bucket has the rows of the old log epoch.
            assert_eq!(lost_and_served(&fleet, "f1"), (usize::from(lost), 1));
        }
    });
}

/// The process ended while it moved the files, and a recruitment comes before
/// the next GC: the files that are left have a gap before them.
#[test]
fn a_cut_move_of_lost_rows_goes_on() {
    run(async {
        let fleet = Fleet::new();
        fleet.dead_lease("n0/g1", "n0:1", &["f1"]).await;
        let follower = fleet.listen("f1", "f1", "f1:1");
        for seq in 1..=3 {
            append(&follower, seq, 0, 100).await;
        }
        fleet.bucket.put(FOLD_LOSS, b"{}".to_vec()).await.unwrap();
        let mut files = walkdir(&fleet.disk("f1"));
        files.retain(|path| path.extension().is_some_and(|ext| ext == "batch"));
        files.sort();
        assert_eq!(files.len(), 3);
        move_aside(&files[0]);

        let follower = fleet.listen("f1", "f1", "f1:1");
        reopen_at(&fleet, 2).await;
        assert!(append_at(&follower, 2, 1).await);
        assert_eq!(lost_and_served(&fleet, "f1"), (3, 1));
    });
}

#[allow(clippy::disallowed_methods)] // Changes a follower's disk from outside.
fn move_aside(file: &Path) {
    let aside = file.parent().unwrap().join("lost-e1");
    std::fs::create_dir_all(&aside).unwrap();
    std::fs::rename(file, aside.join(file.file_name().unwrap())).unwrap();
}

/// The leader `n0/g1` opened a later log epoch with the same followers.
async fn reopen_at(fleet: &Fleet, epoch: u64) {
    let (bytes, _) = fleet.bucket.get(&lease_key("n0")).await.unwrap().unwrap();
    let mut lease: NodeLeaseWire = serde_json::from_slice(&bytes).unwrap();
    lease.log.as_mut().unwrap().epoch = epoch;
    let body = serde_json::to_vec(&lease).unwrap();
    fleet.bucket.put(&lease_key("n0"), body).await.unwrap();
}

/// Append one row as `seq` of a log epoch, and say if the follower took it.
async fn append_at(follower: &FollowerStore, epoch: u64, seq: u64) -> bool {
    let request = AppendReq {
        leader: "n0/g1".into(),
        epoch,
        truncate_to: 0,
        entries: vec![Entry {
            seq,
            cell: "c".into(),
            cell_epoch: 1,
            txid: seq,
            bytes: row(seq, seq),
        }],
    };
    follower.append(request).await.ok
}

/// The txids in the objects of lost rows, in the order of their names.
async fn late_rows(fleet: &Fleet) -> Vec<Vec<u64>> {
    let mut objects = Vec::new();
    // A listing takes whole segments of a name only.
    for key in fleet.keys("log/n0/").await {
        if !key.starts_with("log/n0/g1.e1.late-f1-") {
            assert!(!key.contains(".late-"), "{key}");
            continue;
        }
        let (bytes, _) = fleet.bucket.get(&key).await.unwrap().unwrap();
        let rows = celld_ltx::bundle::decode_rows(&bytes).unwrap();
        for kept in &rows {
            let payload = celld_ltx::bundle::slice(&bytes, kept).unwrap();
            assert_eq!(payload, row(kept.txid, kept.txid));
            assert_eq!((kept.cell.as_str(), kept.cell_epoch), ("c", 1));
        }
        objects.push(rows.iter().map(|row| row.txid).collect());
    }
    objects
}

/// A disk goes with its pod, so the rows go to the bucket, and only then from
/// the disk. Neither the GC of a successor nor one of the node deletes them.
#[test]
fn lost_rows_of_a_late_follower_go_to_the_bucket() {
    run(async {
        let fleet = Fleet::new();
        fleet.dead_lease("n0/g1", "n0:1", &["f1"]).await;
        fleet.dead_lease("f1/g1", "f1:1", &[]).await;
        // One file with more rows than an object takes, and one small file.
        let follower = fleet.listen("f1", "f1", "f1:1");
        acknowledge(&follower, &[1, 2, 3]).await;
        assert!(append_at(&follower, 1, 4).await);
        fleet.network.0.lock().unwrap().remove("f1:1");
        fleet.own("n0", &["c", "whole"]).await;
        fleet.manager("n2/g1").recover("n0/g1").await.unwrap();
        let possible = [
            "c LogEpochLost Possible ?-?",
            "whole LogEpochLost Possible ?-?",
        ];
        assert_eq!(fleet.cases().await, possible);
        let (loss, _) = fleet.bucket.get(FOLD_LOSS).await.unwrap().unwrap();
        let loss: serde_json::Value = serde_json::from_slice(&loss).unwrap();
        assert_eq!(loss["late_rows"], "log/n0/g1.e1.late-");

        let follower = fleet.listen("f1", "f1", "f1:1");
        follower.gc_fragments().await;
        // The bucket refuses the write, and the files stay.
        let sql = rusqlite::Connection::open(fleet.disk("bucket.sqlite")).unwrap();
        sql.execute_batch(
            "CREATE TRIGGER refuse BEFORE INSERT ON objects WHEN NEW.key LIKE '%.late-%'
             BEGIN SELECT RAISE(ABORT, 'refused by the test'); END;",
        )
        .unwrap();
        assert!(follower.copy_lost_rows().await.is_err());
        assert_eq!(fleet.cases().await, possible);
        assert_eq!(lost_and_served(&fleet, "f1"), (2, 0));
        sql.execute_batch("DROP TRIGGER refuse").unwrap();

        // The follower had every row that was acknowledged, so it proves the loss of one
        // cell, and that the other one lost nothing.
        follower.copy_lost_rows().await.unwrap();
        assert_eq!(fleet.cases().await, ["c LogEpochLost Proven ?-4"]);
        assert_eq!(late_rows(&fleet).await, [vec![1, 2], vec![3, 4]]);
        assert_eq!(lost_and_served(&fleet, "f1"), (0, 0));
        assert_eq!(
            follower
                .filesystem
                .read_dir(&fleet.disk("f1/peerlog/n0/g1/lost-e1"))
                .map_err(|error| error.kind())
                .err(),
            Some(std::io::ErrorKind::NotFound)
        );

        // A successor of the leader collects what its predecessor left.
        fleet.manager("n0/g2").recover_self().await.unwrap();
        follower.gc_fragments().await;
        follower.copy_lost_rows().await.unwrap();
        assert_eq!(late_rows(&fleet).await, [vec![1, 2], vec![3, 4]]);
    });
}

/// A damaged file holds back no other one, and stays for a person.
#[test]
fn a_damaged_file_of_lost_rows_stays_on_the_disk() {
    run(async {
        let fleet = Fleet::new();
        fleet.dead_lease("n0/g1", "n0:1", &["f1"]).await;
        let follower = fleet.listen("f1", "f1", "f1:1");
        for seq in 1..=3 {
            assert!(append_at(&follower, 1, seq).await);
        }
        fleet.bucket.put(FOLD_LOSS, b"{}".to_vec()).await.unwrap();
        reopen_at(&fleet, 2).await;
        assert!(append_at(&follower, 2, 1).await);
        let aside = fleet.disk("f1/peerlog/n0/g1/lost-e1");
        damage(&aside.join("2-2.batch"));

        follower.copy_lost_rows().await.unwrap();
        follower.copy_lost_rows().await.unwrap();
        assert_eq!(late_rows(&fleet).await, [[1, 3]]);
        assert_eq!(walkdir(&aside), [aside.join("2-2.batch.damaged")]);
        // The fragment that the leader ships now is untouched.
        assert_eq!(lost_and_served(&fleet, "f1"), (0, 1));
    });
}

#[allow(clippy::disallowed_methods)] // Changes a follower's disk from outside.
fn damage(file: &Path) {
    std::fs::write(file, b"damaged").unwrap();
}

/// The leader runs again under its name, so its lease says nothing about the
/// session that the follower holds. The record of the loss does, and without one
/// the files stay.
#[test]
fn a_follower_finds_the_loss_of_a_session_that_was_replaced() {
    run(async {
        for lost in [true, false] {
            let fleet = Fleet::new();
            fleet.dead_lease("n0/g1", "n0:1", &["f1"]).await;
            acknowledge(&fleet.listen("f1", "f1", "f1:1"), &[1, 2]).await;
            if lost {
                fleet.bucket.put(FOLD_LOSS, b"{}".to_vec()).await.unwrap();
            }
            fleet.dead_lease("n0/g2", "n0:1", &["f2"]).await;

            let follower = fleet.listen("f1", "f1", "f1:1");
            follower.gc_fragments().await;
            let expected = if lost { (1, 0) } else { (0, 1) };
            assert_eq!(lost_and_served(&fleet, "f1"), expected);
            follower.gc_fragments().await;
            assert_eq!(lost_and_served(&fleet, "f1"), expected);
            follower.copy_lost_rows().await.unwrap();
            assert_eq!(
                late_rows(&fleet).await.concat().len(),
                if lost { 2 } else { 0 }
            );
        }
    });
}

/// One follower is enough to serve, and a third node that comes later still
/// becomes the second one (denoland/celld#245).
#[test]
fn a_log_with_one_follower_takes_a_second_one() {
    run(async {
        let outage = Outage::new().await;
        let (fleet, manager) = (&outage.leader.fleet, &outage.leader.manager);
        *manager.inner.lock().unwrap() = Some(outage.shipper.clone());
        fleet.expire("n1", u64::MAX / 2).await;
        manager.maintain().await.unwrap();
        assert!(outage.shipper.is_active());

        fleet.dead_lease("n2/g1", "n2:1", &[]).await;
        fleet.expire("n2", u64::MAX / 2).await;
        // No renewal carries the new record here, so the pass itself never ends.
        let opened = async {
            loop {
                let log = manager.ownership.own_log().unwrap();
                if log.epoch == 2 {
                    break log.ensemble;
                }
                crate::asyncrt::sleep(std::time::Duration::from_millis(5)).await;
            }
        };
        let ensemble = crate::asyncrt::select! {
            pass = manager.maintain() => panic!("no second follower: {pass:?}"),
            ensemble = opened => ensemble,
        };
        assert_eq!(ensemble, ["n1", "n2"]);
    });
}

/// A leader whose rows are all in the bucket, after `n1` acknowledged some.
struct Quiet(Outage);

impl Quiet {
    async fn new() -> Self {
        let outage = Outage::new().await;
        *outage.leader.manager.inner.lock().unwrap() = Some(outage.shipper.clone());
        assert_eq!(outage.ship(1, 0).await, Some(1));
        Self(outage)
    }

    fn fleet(&self) -> &Fleet {
        &self.0.leader.fleet
    }

    async fn after_a_pass(&self) -> (u64, Vec<String>, bool) {
        after_a_pass(&self.0.leader.manager).await
    }
}

/// What a probe of each member and one pass make of the log: its epoch, members and
/// mark. No renewal carries a new record here, so a pass that writes one never ends.
async fn after_a_pass(manager: &NodeLogManager) -> (u64, Vec<String>, bool) {
    manager.health.lock().unwrap().reset();
    manager.probe_followers();
    crate::asyncrt::sleep(std::time::Duration::from_millis(100)).await;
    let wait = std::time::Duration::from_millis(1500);
    let _ = crate::asyncrt::timeout(wait, manager.maintain()).await;
    let log = manager.ownership.own_log().unwrap();
    let mut ensemble = log.ensemble;
    ensemble.sort();
    (log.epoch, ensemble, log.may_have_fleet_acks)
}

impl Fleet {
    /// A node that runs, on a disk of its own.
    async fn joins(&self, node: &str, generation: &str, addr: &str) {
        let session = format!("{node}/{generation}");
        self.dead_lease(&session, addr, &[]).await;
        self.expire(node, u64::MAX / 2).await;
        self.listen(node, &format!("disk-{node}-{generation}"), addr);
    }
}

/// Nothing is sent to a follower that goes while the leader is idle or runs one
/// long statement, so only the probes see it.
#[test]
fn a_replaced_follower_leaves_the_log_of_an_idle_leader() {
    run(async {
        let quiet = Quiet::new().await;
        quiet.0.listening(false);
        quiet.fleet().joins("n2", "g1", "n2:1").await;
        assert_eq!(quiet.after_a_pass().await, (2, vec!["n2".into()], false));
    });
}

/// A pod of a StatefulSet keeps its name, and not its address.
#[test]
fn a_follower_that_is_back_at_another_address_is_a_new_one() {
    run(async {
        let quiet = Quiet::new().await;
        quiet.0.listening(false);
        quiet.fleet().joins("n1", "g2", "n1:2").await;
        assert_eq!(quiet.after_a_pass().await, (2, vec!["n1".into()], false));
    });
}

/// Everything that the followers acknowledged is in the bucket when the last one is
/// gone, so a recovery has nobody to wait for and no loss to declare. While a round
/// is out, the mark stays. A follower that comes back gets a new epoch.
#[test]
fn a_log_without_followers_has_nothing_to_lose_when_the_bucket_has_its_rows() {
    run(async {
        let quiet = Quiet::new().await;
        let one = || vec!["n1".to_string()];
        quiet.0.listening(false);
        quiet.0.shipper.outstanding.store(1, Ordering::SeqCst);
        assert_eq!(quiet.after_a_pass().await, (1, one(), true));

        quiet.0.shipper.outstanding.store(0, Ordering::SeqCst);
        assert_eq!(quiet.after_a_pass().await, (1, one(), false));
        quiet.0.listening(true);
        assert!(!quiet.0.resume(true).await);
        quiet.fleet().expire("n1", u64::MAX / 2).await;
        assert_eq!(quiet.after_a_pass().await, (2, one(), false));
    });
}

/// Another node does not take the place of a follower that serves, also when the
/// follower cannot renew its own lease.
#[test]
fn a_follower_that_serves_keeps_its_place() {
    run(async {
        let quiet = Quiet::new().await;
        quiet.fleet().joins("m1", "g1", "m1:1").await;
        assert_eq!(quiet.after_a_pass().await, (1, vec!["n1".into()], true));
    });
}

/// A full ensemble costs no listing of the peers until a probe fails, and then only
/// the follower that is gone loses its place.
#[test]
fn one_of_two_followers_is_replaced_while_the_leader_is_idle() {
    run(async {
        let fleet = Fleet::new();
        for node in ["f1", "f2", "f3"] {
            fleet.joins(node, "g1", &format!("{node}:1")).await;
        }
        let mut leader = Leader::lead(fleet, &["f2", "f3"]).await;
        leader.manager.inner.lock().unwrap().take();
        let members = ["f2", "f3"].map(|node| Member {
            node: node.into(),
            addr: format!("{node}:1"),
        });
        Arc::get_mut(&mut leader.shipper).unwrap().members = members.into();
        *leader.manager.inner.lock().unwrap() = Some(leader.shipper.clone());
        let (fleet, manager) = (&leader.fleet, &leader.manager);
        let names = |names: [&str; 2]| names.map(String::from).to_vec();
        let before = (1, names(["f2", "f3"]), true);
        assert_eq!(after_a_pass(manager).await, before);

        fleet.network.0.lock().unwrap().remove("f3:1");
        assert_eq!(after_a_pass(manager).await, before, "its lease lives");
        fleet.expire("f3", 1).await;
        let after = (2, names(["f1", "f2"]), false);
        assert_eq!(after_a_pass(manager).await, after);
    });
}

/// Give the log of the leader the record that its next renewal would carry.
async fn renewed(leader: &Leader) {
    let key = lease_key("n0");
    let (bytes, _) = leader.fleet.bucket.get(&key).await.unwrap().unwrap();
    let mut lease: NodeLeaseWire = serde_json::from_slice(&bytes).unwrap();
    lease.log = leader.manager.ownership.own_log();
    let body = serde_json::to_vec(&lease).unwrap();
    leader.fleet.bucket.put(&key, body).await.unwrap();
}

/// A live leader answers, and its last rows can be on this disk alone all the same if
/// it dies next. It hears that the follower leaves, and the wait ends with its record:
/// here because the bucket has all rows and nobody else follows.
#[test]
fn a_follower_that_leaves_waits_for_the_record_of_its_live_leader() {
    run(async {
        let mut quiet = Quiet::new().await;
        let store = quiet.fleet().listen("n0", "n0", "n0:1");
        store.set_session("n0/g1".into());
        quiet.0.leader.manager.leaving = store.leaving.clone();
        let one = || vec!["n1".to_string()];
        quiet.fleet().expire("n1", u64::MAX / 2).await;
        assert_eq!(quiet.after_a_pass().await, (1, one(), true));

        let follower = quiet.fleet().manager("n1/g1");
        let needed = || async { follower.last_copies(&quiet.0.follower).await.unwrap() };
        assert_eq!(needed().await, ["n0/g1"]);
        assert!(quiet.0.leader.manager.a_member_leaves());
        assert_eq!(needed().await, ["n0/g1"], "a word is no record");

        // A round is out, so the bucket can lack rows.
        quiet.0.shipper.outstanding.store(1, Ordering::SeqCst);
        assert_eq!(quiet.after_a_pass().await, (1, one(), true));
        assert_eq!(needed().await, ["n0/g1"]);

        quiet.0.shipper.outstanding.store(0, Ordering::SeqCst);
        assert_eq!(quiet.after_a_pass().await, (1, one(), false));
        renewed(&quiet.0.leader).await;
        assert_eq!(needed().await, [""; 0]);
        assert!(!quiet.0.resume(true).await, "it follows no more rows");
    });
}

/// What a node that leaves hears of its log, or `None` while the record is on its way.
async fn needs_nobody(manager: &NodeLogManager) -> Option<bool> {
    let wait = std::time::Duration::from_millis(300);
    let answer = crate::asyncrt::timeout(wait, manager.needs_no_follower()).await;
    answer.ok().map(|answer| answer.unwrap())
}

/// The record says that no follower is needed only once the bucket has every row and no
/// round is out, and the node can go only once the bucket has that record. Until the
/// node stays, no epoch opens, although a follower is there.
#[test]
fn a_node_that_leaves_needs_its_followers_until_the_bucket_has_its_rows() {
    run(async {
        let quiet = Quiet::new().await;
        let one = || vec!["n1".to_string()];
        let manager = &quiet.0.leader.manager;
        quiet.fleet().expire("n1", u64::MAX / 2).await;
        manager.ownership.carry_own_log();
        quiet.0.shipper.outstanding.store(1, Ordering::SeqCst);
        assert_eq!(needs_nobody(manager).await, Some(false));
        assert_eq!(quiet.after_a_pass().await, (1, one(), true));

        quiet.0.shipper.outstanding.store(0, Ordering::SeqCst);
        assert_eq!(needs_nobody(manager).await, None);
        let known = manager.ownership.own_log().unwrap();
        assert!(!known.may_have_fleet_acks, "this node knows it already");
        assert_eq!(needs_nobody(manager).await, None, "and the bucket does not");
        manager.ownership.carry_own_log();
        assert_eq!(needs_nobody(manager).await, Some(true));
        assert!(!quiet.0.resume(true).await, "a follower acknowledges again");
        assert_eq!(quiet.after_a_pass().await, (1, one(), false));

        manager.follow_again();
        assert_eq!(quiet.after_a_pass().await, (2, one(), false));
    });
}

/// A node that has left takes no rows, or it would go with the only copy of them.
#[test]
fn a_node_that_has_left_follows_nobody_until_it_stays() {
    run(async {
        let fleet = Fleet::new();
        fleet.dead_lease("n0/g1", "n0:1", &["f1"]).await;
        let store = fleet.listen("f1", "f1", "f1:1");
        assert!(append_at(&store, 1, 1).await);
        store.follow_nobody(true);
        assert!(!append_at(&store, 1, 2).await);
        reopen_at(&fleet, 2).await;
        assert!(!append_at(&store, 2, 1).await, "nor another epoch");
        store.follow_nobody(false);
        assert!(append_at(&store, 2, 1).await);
    });
}

/// The first rows of an epoch are on the follower before the record says so, and only
/// the leader knows that it counts on them.
#[test]
fn a_leader_says_whom_it_counts_on() {
    run(async {
        let quiet = Quiet::new().await;
        let store = quiet.fleet().listen("n0", "n0", "n0:1");
        store.set_session("n0/g1".into());
        let counts = |node: &str| {
            let asks = format!("{{\"leaves\":\"{node}\"}}");
            store.answer_session(asks.as_bytes()).unwrap().counts_on_you
        };
        assert!(!counts("n1"), "it leads no log yet");
        let _ = store.shipper.set(quiet.0.leader.manager.inner.clone());
        assert!(counts("n1") && !counts("n2"));
        let _ = needs_nobody(&quiet.0.leader.manager).await;
        assert!(!counts("n1"));
    });
}

/// A disk is needed for the open log of the node itself and for those that it follows,
/// and for a record that nobody can read.
#[test]
fn the_records_say_which_logs_need_a_disk() {
    run(async {
        let fleet = Fleet::new();
        fleet.dead_lease("a/g1", "a:1", &["b"]).await;
        fleet.dead_lease("b/g1", "b:1", &[]).await;
        fleet.dead_lease("c/g1", "c:1", &["a"]).await;
        let over = HashMap::new();
        let of = async |node| disk_of(&fleet.bucket, node, &over).await.unwrap();
        assert_eq!(of("a").await.needed_by, ["a/g1", "c/g1"]);
        assert_eq!(of("b").await.needed_by, ["a/g1"]);
        let nobody = of("d").await;
        assert!(!nobody.needed && !nobody.known && of("b").await.known);

        fleet.expire("a", u64::MAX / 2).await;
        assert!(of("a").await.lease_ms > 0 && of("c").await.lease_ms == 0);

        let broken = b"not json".to_vec();
        fleet.bucket.put(&lease_key("x"), broken).await.unwrap();
        let disk = of("d").await;
        assert_eq!(
            (disk.needed, disk.unreadable),
            (true, vec!["x".to_string()])
        );

        // A record that this node knows to be over is not read again.
        let listed = fleet.bucket.list("nodes/").await.unwrap();
        let over: HashMap<String, String> = (listed.into_iter())
            .map(|meta| {
                let name = meta.location.filename().unwrap().replace(".json", "");
                (name, meta.e_tag.unwrap())
            })
            .collect();
        let disk = disk_of(&fleet.bucket, "a", &over).await.unwrap();
        assert!(disk.known && !disk.needed);
    });
}

/// Another node takes the place of the one that leaves, whose lease is live and does
/// not say yet that it drains.
#[test]
fn the_log_goes_on_with_another_node_than_the_one_that_leaves() {
    run(async {
        let mut quiet = Quiet::new().await;
        let store = quiet.fleet().listen("n0", "n0", "n0:1");
        store.set_session("n0/g1".into());
        quiet.0.leader.manager.leaving = store.leaving.clone();
        quiet.fleet().expire("n1", u64::MAX / 2).await;
        quiet.fleet().joins("n2", "g1", "n2:1").await;
        let follower = quiet.fleet().manager("n1/g1");
        let needed = || async { follower.last_copies(&quiet.0.follower).await.unwrap() };
        assert_eq!(needed().await, ["n0/g1"]);
        assert_eq!(quiet.after_a_pass().await, (2, vec!["n2".into()], false));
        renewed(&quiet.0.leader).await;

        // It says so until it is gone, or the leader would choose it again.
        store.leaving.0.lock().unwrap().clear();
        assert_eq!(needed().await, [""; 0]);
        assert!(store.leaving.has("n1"));
    });
}

/// The bucket takes nothing, so the log goes on with the follower that leaves. The
/// next try stops the fleet acks again, so it waits for a bundle that lands.
#[test]
fn a_blocked_log_leaves_its_follower_alone_until_the_bucket_is_back() {
    run(async {
        let outage = Outage::new().await;
        let manager = &outage.leader.manager;
        *manager.inner.lock().unwrap() = Some(outage.shipper.clone());
        let leaves = br#"{"leaves":"n1"}"#;
        let store = outage.leader.fleet.listen("n0", "n0", "n0:1");
        store.set_session("n0/g1".into());
        store.answer_session(leaves).unwrap();
        assert!(store.leaving.has("n1") && !store.leaving.has("n2"));
        assert!(!manager.a_member_leaves(), "this store is not the leader's");
        manager
            .leaving
            .0
            .lock()
            .unwrap()
            .insert("n1".into(), mono_ms());
        assert!(manager.a_member_leaves());

        outage.shipper.degrade("the test");
        assert!(!manager.waits_for_a_bundle());
        assert!(outage.resume(true).await);
        assert!(manager.waits_for_a_bundle());
        assert!(manager.a_member_leaves(), "the bucket lacks nothing here");
        crate::asyncrt::sleep(std::time::Duration::from_millis(5)).await;
        manager.bundled_ms.store(mono_ms(), Ordering::SeqCst);
        assert!(!manager.waits_for_a_bundle());
    });
}

/// A record that a new pod cannot read can be the one of a dead log, so the pod
/// is not ready on it.
#[test]
fn a_record_that_cannot_be_read_keeps_a_new_pod_unready() {
    run(async {
        let fleet = Fleet::new();
        let pod = fleet.manager("n9/g1");
        let live = std::collections::BTreeSet::from(["f1".to_string()]);
        assert_eq!(pod.dead_logs(&live).await, []);

        let unreadable = b"not json".to_vec();
        fleet
            .bucket
            .put(&lease_key("n0"), unreadable)
            .await
            .unwrap();
        let open = pod.dead_logs(&live).await;
        assert!(
            open.len() == 1 && open[0].session.contains("n0"),
            "{open:?}"
        );

        fleet.dead_lease("n0/g1", "n0:1", &[]).await;
        assert_eq!(pod.dead_logs(&live).await, []);
    });
}

/// The only follower of a live leader was replaced by a pod with another name
/// and an empty disk. No write tells the shipper, and the leader keeps its
/// lease, so no recovery ever decides: the fold must.
#[test]
fn a_fold_gives_up_on_a_follower_that_was_replaced() {
    run(async {
        let leader = Leader::new(&["f1"]).await.bundled(&[1, 2]).await;
        leader.fleet.dead_lease("f1/g1", "f1:1", &[]).await;

        leader.declares_and_restores(2).await;
        let first = leader.fleet.bucket.get(FOLD_LOSS).await.unwrap().unwrap().0;
        let loss: serde_json::Value = serde_json::from_slice(&first).unwrap();
        assert_eq!(loss["cause"], "fold");

        // A later fold, or the recovery of this session, keeps the record.
        leader.manager.fold_cell("c").await.unwrap();
        leader.fleet.expire("n0", 1).await;
        let successor = leader.fleet.manager("n2/g1");
        successor.ensure_recovered(Some("n0")).await.unwrap();
        let again = leader.fleet.bucket.get(FOLD_LOSS).await.unwrap().unwrap().0;
        assert_eq!(first, again);
    });
}

#[test]
fn a_fold_waits_for_a_silent_follower_through_the_grace() {
    run(async {
        let leader = Leader::new(&["f1"]).await.bundled(&[1, 2]).await;
        leader.fleet.dead_lease("f1/g1", "f1:1", &[]).await;
        let now = crate::ownership_store::now_ms();
        for expires_ms in [now + 60_000, now - 1_000] {
            leader.fleet.expire("f1", expires_ms).await;
            leader.refuses().await;
        }
        // Waiting for a follower is no reason to stop shipping to it.
        assert!(leader.shipper.is_active());

        leader.fleet.expire("f1", now - 21_000).await;
        leader.declares_and_restores(2).await;
    });
}

/// The dead-node sweep can delete the record of a replaced follower. The
/// grace then counts from the first fold that finds it absent.
#[test]
fn a_retry_does_not_restart_the_grace_of_an_absent_follower() {
    run(async {
        let leader = Leader::new(&["f1"]).await.bundled(&[1, 2]).await;
        let began = mono_ms();
        leader.refuses().await;
        let first = leader.manager.absent_followers.lock().unwrap().clone();
        let until = first[&(1, "f1".to_string())];
        assert!((began + 20_000..=mono_ms() + 20_000).contains(&until));
        crate::asyncrt::sleep(std::time::Duration::from_millis(20)).await;
        leader.refuses().await;
        assert_eq!(*leader.manager.absent_followers.lock().unwrap(), first);

        leader.pass_the_grace_of_absent_followers();
        leader.declares_and_restores(2).await;
    });
}

#[test]
fn a_fold_never_gives_up_on_a_lease_that_it_cannot_read() {
    run(async {
        let leader = Leader::new(&["f1"]).await.bundled(&[1, 2]).await;
        leader.refuses().await;
        leader.pass_the_grace_of_absent_followers();
        let unreadable = b"not json".to_vec();
        leader
            .fleet
            .bucket
            .put(&lease_key("f1"), unreadable)
            .await
            .unwrap();
        leader.refuses().await;
    });
}

/// A round that is still out can reach a follower after it answered.
#[test]
fn a_fold_declares_no_loss_while_a_round_is_out() {
    run(async {
        let leader = Leader::new(&["f1"]).await.bundled(&[1, 2]).await;
        leader.fleet.dead_lease("f1/g1", "f1:1", &[]).await;
        leader.shipper.outstanding.store(1, Ordering::SeqCst);
        leader.refuses().await;

        leader.shipper.outstanding.store(0, Ordering::SeqCst);
        leader.declares_and_restores(2).await;
    });
}

/// A lease that expired long ago says nothing about a follower that answers.
#[test]
fn a_fold_takes_every_row_of_a_follower_that_still_answers() {
    run(async {
        let leader = Leader::new(&["f1", "f2"]).await.bundled(&[1, 2]).await;
        leader.fleet.dead_lease("f1/g1", "f1:1", &[]).await;
        leader.fleet.dead_lease("f2/g1", "f2:1", &[]).await;
        let follower = leader.fleet.listen("f2", "f2", "f2:1");
        acknowledge(&follower, &[2, 3, 4]).await;
        leader.manager.fold_cell("c").await.unwrap();
        assert_eq!(leader.fleet.losses().await, [""; 0]);
        assert_eq!(leader.fleet.restorable("c").await, Ok(4));
        assert!(leader.shipper.is_active());
    });
}

const FLEET_KEY: [u8; 32] = [7; 32];

/// What a test server answers: a status, whether it carries the header of the
/// peer protocol, and a body.
type Answer = (u16, bool, Vec<u8>);

/// Serve signed peer requests on a real socket, and return its address.
#[allow(clippy::disallowed_methods)] // The peer lives outside the node's domain.
async fn serve<F, A>(answer: F) -> String
where
    F: Fn(axum::http::HeaderMap, String, Vec<u8>) -> A + Send + Sync + 'static,
    A: std::future::Future<Output = Answer> + Send,
{
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let answer = Arc::new(answer);
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let answer = answer.clone();
            tokio::spawn(async move {
                let mut request = Vec::new();
                let (headers, path, body) = loop {
                    if stream.read_buf(&mut request).await.unwrap_or(0) == 0 {
                        return;
                    }
                    let Some(end) = request.windows(4).position(|w| w == b"\r\n\r\n") else {
                        continue;
                    };
                    let head = std::str::from_utf8(&request[..end]).unwrap();
                    let mut lines = head.lines();
                    let path = lines.next().unwrap().split(' ').nth(1).unwrap().to_string();
                    let headers: axum::http::HeaderMap = lines
                        .filter_map(|line| line.split_once(": "))
                        .map(|(name, value)| {
                            let name = axum::http::HeaderName::from_bytes(name.as_bytes());
                            (name.unwrap(), value.parse().unwrap())
                        })
                        .collect();
                    let length: usize =
                        headers["content-length"].to_str().unwrap().parse().unwrap();
                    if request.len() >= end + 4 + length {
                        break (headers, path, request[end + 4..].to_vec());
                    }
                };
                let (status, celld, body) = answer(headers, path, body).await;
                let version = if celld {
                    format!(
                        "{}: {}\r\n",
                        crate::peer_auth::RESPONSE_VERSION_HEADER,
                        crate::peer_auth::PROTOCOL_VERSION_TEXT
                    )
                } else {
                    String::new()
                };
                let head = format!(
                    "HTTP/1.1 {status} Test\r\n{version}content-length: {}\r\n\
                     connection: close\r\n\r\n",
                    body.len()
                );
                let _ = stream.write_all(head.as_bytes()).await;
                let _ = stream.write_all(&body).await;
            });
        }
    });
    address
}

async fn answers(status: u16, celld: bool, body: &'static str) -> String {
    serve(move |_, _, _| async move { (status, celld, body.as_bytes().to_vec()) }).await
}

/// A celld node named `node` over `store`: its log routes check the signature
/// and the target as the internal listener does.
async fn celld_node(node: &str, key: [u8; 32], store: Arc<FollowerStore>) -> String {
    let auth = Arc::new(PeerAuth::new(key, node).unwrap());
    serve(move |headers, path, body| {
        let (auth, store) = (auth.clone(), store.clone());
        async move {
            let post = axum::http::Method::POST;
            if let Err(error) = auth.verify(&post, &path, &headers, &body, auth.source()) {
                let status = error.status().as_u16();
                return (status, true, error.message().as_bytes().to_vec());
            }
            let answer = if path == "/peer/log/seal" {
                let seal = store.seal(&serde_json::from_slice(&body).unwrap()).await;
                serde_json::to_vec(&seal.unwrap()).unwrap()
            } else {
                let request: TailReq = serde_json::from_slice(&body).unwrap();
                store.answer_tail(&request).await.unwrap()
            };
            (200, true, answer)
        }
    })
    .await
}

/// Every way in which something that is not the member can answer at the
/// address of a replaced one.
async fn strangers(fleet: &Fleet) -> Vec<(&'static str, String)> {
    let store = |name: &str| {
        let bucket = Some(fleet.bucket.clone());
        Arc::new(FollowerStore::new(&fleet.disk(name), bucket, name))
    };
    vec![
        ("node", celld_node("pod-x", FLEET_KEY, store("pod-x")).await),
        ("fleet", celld_node("f1", [8; 32], store("other")).await),
        ("404", answers(404, false, "not found").await),
        ("503", answers(503, false, "no upstream").await),
        ("page", answers(200, false, "<html>").await),
    ]
}

/// The pod of the only follower was replaced, and its address belongs to
/// something else now. That is no answer of the follower, so its lease
/// decides, as for an address where nothing listens.
#[test]
fn a_stranger_at_the_address_of_a_replaced_follower_blocks_no_recovery() {
    run(async {
        let strangers = strangers(&Fleet::new()).await;
        for (stranger, address) in strangers {
            let fleet = Fleet::over_http();
            fleet.dead_lease("n0/g1", "n0:1", &["f1"]).await;
            fleet.dead_lease("f1/g1", &address, &[]).await;
            fleet.bundle("n0/g1", "c", &[1, 2]).await;
            let peer = fleet.manager("n2/g1");

            // The follower can still come back, at this address or another.
            let now = crate::ownership_store::now_ms();
            fleet.expire("f1", now - 1_000).await;
            let waits = peer.ensure_recovered(Some("n0")).await.unwrap_err();
            assert!(
                waits.to_string().contains("undecided"),
                "{stranger}: {waits:#}"
            );
            assert_eq!(fleet.losses().await, [""; 0], "{stranger}");

            fleet.expire("f1", now - 21_000).await;
            let recovered = peer.ensure_recovered(Some("n0")).await;
            assert!(recovered.is_ok(), "{stranger}: {recovered:?}");
            assert_eq!(fleet.losses().await, [FOLD_LOSS], "{stranger}");
            assert_eq!(fleet.restorable("c").await, Ok(2), "{stranger}");
        }
    });
}

#[test]
fn a_stranger_at_the_address_of_a_replaced_follower_blocks_no_fold() {
    run(async {
        let strangers = strangers(&Fleet::new()).await;
        for (stranger, address) in strangers {
            let leader = Leader::lead(Fleet::over_http(), &["f1"]).await;
            let leader = leader.bundled(&[1, 2]).await;
            leader.fleet.dead_lease("f1/g1", &address, &[]).await;
            let now = crate::ownership_store::now_ms();
            leader.fleet.expire("f1", now - 1_000).await;
            leader.refuses().await;
            leader.fleet.expire("f1", now - 21_000).await;
            let folded = leader.manager.fold_cell("c").await;
            assert!(folded.is_ok(), "{stranger}: {folded:?}");
            assert_eq!(leader.fleet.losses().await, [FOLD_LOSS], "{stranger}");
        }
    });
}

/// An error of the member proves a live process whose disk can become
/// readable, however long ago its lease expired.
#[test]
fn an_error_of_the_member_itself_keeps_every_gather_waiting() {
    run(async {
        use crate::peer_auth::VerifyError;
        let refusal = |error: VerifyError| (error.status().as_u16(), error.message());
        for (status, body) in [
            (400, "disk error"),
            (500, "failed"),
            (200, "no seal and no tail"),
            refusal(VerifyError::Replay),
            refusal(VerifyError::ReplayCapacity),
            refusal(VerifyError::IncompatibleVersion),
        ] {
            let address = answers(status, true, body).await;
            let leader = Leader::lead(Fleet::over_http(), &["f1"]).await;
            let leader = leader.bundled(&[1, 2]).await;
            leader.fleet.dead_lease("f1/g1", &address, &[]).await;
            leader.refuses().await;

            leader.fleet.expire("n0", 1).await;
            let peer = leader.fleet.manager("n2/g1");
            let error = peer.ensure_recovered(Some("n0")).await.unwrap_err();
            assert!(error.to_string().contains("undecided"), "{body}: {error:#}");
            assert_eq!(leader.fleet.losses().await, [""; 0], "{body}");
        }
    });
}

/// A follower that restarted at its address under the same node name has a new
/// session and its old disk. Its lease can be long expired, because it renews
/// it only after its own recovery. It must be asked, not given up.
#[test]
fn a_restarted_follower_is_asked_and_its_disk_is_read() {
    run(async {
        let fleet = Fleet::over_http();
        fleet.dead_lease("n0/g1", "n0:1", &["f1"]).await;
        let disk = |name: &str| {
            let bucket = Some(fleet.bucket.clone());
            Arc::new(FollowerStore::new(&fleet.disk(name), bucket, "f1"))
        };
        acknowledge(&disk("f1"), &[1, 2]).await;

        let address = celld_node("f1", FLEET_KEY, disk("f1")).await;
        fleet.dead_lease("f1/g1", &address, &[]).await;
        let peer = fleet.manager("n2/g1");
        peer.ensure_recovered(Some("n0")).await.unwrap();
        assert!(fleet.sealed("n0").await);
        assert_eq!(fleet.losses().await, [""; 0]);
        assert_eq!(fleet.restorable("c").await, Ok(2));
    });
}

/// A follower with a damaged batch lost a part of its fragment. The part that
/// it still holds is folded under the declared loss.
#[test]
#[allow(clippy::disallowed_methods)] // Damages a file of a follower's disk.
fn a_fold_under_a_loss_keeps_the_rows_that_are_left() {
    run(async {
        let leader = Leader::new(&["f1"]).await.bundled(&[1, 2]).await;
        leader.fleet.dead_lease("f1/g1", "f1:1", &[]).await;
        leader.fleet.expire("f1", u64::MAX / 2).await;
        // Two appends, of which the second file is damaged.
        let follower = leader.fleet.listen("f1", "f1", "f1:1");
        acknowledge(&follower, &[3]).await;
        let second = follower
            .append(AppendReq {
                leader: "n0/g1".into(),
                epoch: 1,
                truncate_to: 0,
                entries: vec![Entry {
                    seq: 2,
                    cell: "c".into(),
                    cell_epoch: 1,
                    txid: 4,
                    bytes: row(4, 4),
                }],
            })
            .await;
        assert!(second.ok);
        let last = walkdir(&leader.fleet.disk("f1"))
            .into_iter()
            .filter(|path| path.extension().is_some_and(|ext| ext == "batch"))
            .max()
            .unwrap();
        std::fs::write(&last, b"damaged").unwrap();
        leader.fleet.listen("f1", "f1", "f1:1");

        leader.declares_and_restores(3).await;
    });
}

#[allow(clippy::disallowed_methods)] // Reads a follower's disk from outside.
fn walkdir(root: &Path) -> Vec<PathBuf> {
    let mut found = Vec::new();
    for entry in std::fs::read_dir(root).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            found.extend(walkdir(&path));
        } else {
            found.push(path);
        }
    }
    found
}

/// An epoch that closed while the fold read its followers had every row in
/// the bucket, and its followers drop their fragments.
#[test]
fn a_fold_declares_no_loss_for_a_log_epoch_that_closed() {
    run(async {
        let leader = Leader::new(&["f1"]).await.bundled(&[1, 2]).await;
        leader.fleet.dead_lease("f1/g1", "f1:1", &[]).await;
        let mut log = leader.manager.ownership.own_log().unwrap();
        log.epoch = 2;
        leader.manager.ownership.set_own_log(Some(log));
        leader.refuses().await;
    });
}

/// In a live process a hole can be rows that the fold did not see, so the
/// cell opens over one only under a loss that the session recorded.
#[test]
fn a_fold_opens_no_cell_over_an_unexplained_hole() {
    run(async {
        let leader = Leader::new(&["f1"]).await.bundled(&[1, 2, 5]).await;
        leader.fleet.dead_lease("f1/g1", "f1:1", &[]).await;
        let follower = leader.fleet.listen("f1", "f1", "f1:1");
        acknowledge(&follower, &[5, 6]).await;
        for other in ["log/n0/g10.e1.loss.json", "log/n1/g1.e1.loss.json"] {
            let bucket = &leader.fleet.bucket;
            bucket.put(other, b"{}".to_vec()).await.unwrap();
        }
        let error = leader.manager.fold_cell("c").await.unwrap_err();
        assert!(error.to_string().contains("recorded no loss"), "{error:#}");
        assert_eq!(leader.fleet.kept_aside("n0/g1", "c").await, [0; 0]);
        assert_eq!(leader.fleet.restorable("c").await, Ok(2));

        // The follower is lost with the rows of the hole, or so it seems
        // while a bundle flush is still out.
        leader.fleet.network.0.lock().unwrap().clear();
        let flush = &leader.manager.flush_in_flight;
        leader
            .fleet
            .bucket
            .put(FOLD_LOSS, b"{}".to_vec())
            .await
            .unwrap();
        flush.store(true, Ordering::SeqCst);
        let settled = async {
            crate::asyncrt::sleep(std::time::Duration::from_millis(150)).await;
            assert_eq!(leader.fleet.kept_aside("n0/g1", "c").await, [0; 0]);
            flush.store(false, Ordering::SeqCst);
        };
        let (folded, ()) = tokio::join!(leader.manager.fold_cell("c"), settled);
        folded.unwrap();
        assert_eq!(leader.fleet.kept_aside("n0/g1", "c").await, [5]);
        assert_eq!(leader.fleet.restorable("c").await, Ok(2));
    });
}

/// A process died before it opened a log, and the next one of the same node installs its
/// lease at the same key. A store can carry out a delete long after it was asked for.
/// The new lease is the only thing that names the followers with confirmed writes.
#[test]
fn the_lease_of_a_new_process_outlives_the_end_of_the_old_one() {
    run(async {
        let fleet = Fleet::new();
        let follower = fleet.listen("f1", "f1", "f1:1");
        fleet.dead_lease("f1/g1", "f1:1", &[]).await;
        fleet.expire("f1", u64::MAX / 2).await;
        fleet.dead_lease("n0/g0", "n0:1", &[]).await;

        // The store takes each delete of the collector, and carries it out later.
        let sql = rusqlite::Connection::open(fleet.disk("bucket.sqlite")).unwrap();
        sql.execute_batch(
            "CREATE TABLE late (key TEXT);
             CREATE TRIGGER hold BEFORE DELETE ON objects
             BEGIN INSERT INTO late VALUES (OLD.key); SELECT RAISE(IGNORE); END;",
        )
        .unwrap();
        let mut gc = crate::dead_node_gc::DeadNodeGc::default();
        for _ in 0..2 {
            gc.run_elected_pass(&fleet.bucket, "n2", 1_000)
                .await
                .unwrap();
        }
        fleet.dead_lease("n0/g1", "n0:1", &["f1"]).await;
        acknowledge(&follower, &[1]).await;
        sql.execute_batch(
            "DROP TRIGGER hold; DELETE FROM objects WHERE key IN (SELECT key FROM late);",
        )
        .unwrap();

        // It dies, and another node takes the cell.
        let taker = fleet.manager("n2/g1");
        taker.ensure_recovered(Some("n0")).await.unwrap();
        assert_eq!(fleet.losses().await, [""; 0]);
        assert_eq!(fleet.restorable("c").await, Ok(1));
    });
}

/// A node whose disk goes with it leaves a record per start, for good. What is
/// over is read once: the same ETag is the same content.
#[test]
fn a_record_that_is_over_is_not_read_again() {
    run(async {
        let fleet = Fleet::new();
        for node in ["n0", "n1"] {
            fleet
                .dead_lease(&format!("{node}/g1"), &format!("{node}:1"), &[])
                .await;
        }
        let open = NodeLogWire {
            state: "open".into(),
            epoch: 1,
            ensemble: Vec::new(),
            tiered: 0,
            may_have_fleet_acks: false,
            claimant: None,
            claimed_ms: None,
        };
        // Other content under the same ETag is what no store does: whoever
        // reads the record acts on it.
        let write = async |node: &str, log: &NodeLogWire, expires_ms: u64, same_etag: bool| {
            let (bytes, _) = fleet.bucket.get(&lease_key(node)).await.unwrap().unwrap();
            let mut lease: NodeLeaseWire = serde_json::from_slice(&bytes).unwrap();
            (lease.log, lease.expires_ms) = (Some(log.clone()), expires_ms);
            let body = serde_json::to_vec(&lease).unwrap();
            if same_etag {
                let db = rusqlite::Connection::open(fleet.disk("bucket.sqlite")).unwrap();
                let sql = "UPDATE objects SET body = ?1 WHERE key = ?2";
                assert_eq!(db.execute(sql, (body, lease_key(node))).unwrap(), 1);
            } else {
                fleet.bucket.put(&lease_key(node), body).await.unwrap();
            }
        };
        let log = async |node: &str| {
            let (bytes, _) = fleet.bucket.get(&lease_key(node)).await.unwrap().unwrap();
            let lease: NodeLeaseWire = serde_json::from_slice(&bytes).unwrap();
            (lease.log.unwrap().state, lease.expires_ms)
        };
        write("n0", &open, 1, false).await;
        let peer = fleet.manager("n2/g1");
        for _ in 0..3 {
            peer.sweep_dead_leaders().await.unwrap();
        }
        assert_eq!(log("n0").await.0, "sealed");
        write("n0", &open, 1, true).await;
        peer.sweep_dead_leaders().await.unwrap();
        assert_eq!(log("n0").await.0, "open", "it was read again");
        // A new process of the same node writes the record anew.
        write("n0", &open, 1, false).await;
        peer.sweep_dead_leaders().await.unwrap();
        assert_eq!(log("n0").await.0, "sealed");
        // One that died before it opened a log is over as well.
        fleet.dead_lease("n3/g1", "n3:1", &[]).await;
        peer.sweep_dead_leaders().await.unwrap();
        write("n3", &open, 1, true).await;
        peer.sweep_dead_leaders().await.unwrap();
        assert_eq!(log("n3").await.0, "open", "it was read again");

        let sealed = NodeLogWire {
            state: "sealed".into(),
            ..open.clone()
        };
        write("n1", &sealed, 1, false).await;
        let mut gc = crate::dead_node_gc::DeadNodeGc::default();
        let mut pass = async || {
            gc.run_elected_pass(&fleet.bucket, "n2", 1_000)
                .await
                .unwrap();
        };
        pass().await;
        assert_eq!(log("n1").await, ("sealed".into(), 0), "the tombstone");
        pass().await;
        write("n1", &sealed, 1, true).await;
        pass().await;
        assert_eq!(log("n1").await.1, 1, "it was read again");
        write("n1", &sealed, 1, false).await;
        pass().await;
        assert_eq!(log("n1").await.1, 0);
    });
}

/// A leader in log epoch 1 whose only follower `n1` runs, over a bucket that
/// takes no row.
struct Outage {
    leader: Leader,
    shipper: Arc<FleetShipper>,
    follower: Arc<FollowerStore>,
}

impl Outage {
    async fn new() -> Self {
        let fleet = Fleet::new();
        let follower = fleet.listen("n1", "disk", "n1:1");
        fleet.dead_lease("n1/g1", "n1:1", &[]).await;
        let leader = Leader::lead(fleet, &["n1"]).await;
        let (fleet, manager) = (&leader.fleet, &leader.manager);
        let member = Member {
            node: "n1".into(),
            addr: "n1:1".into(),
        };
        let (lane, jobs) = tokio::sync::mpsc::unbounded_channel();
        let tuning = LaneTuning {
            hedge: HedgeMode::Fixed(0),
            stream: None,
            stream_transport: false,
            early_flush: EarlyFlush::from_env(&manager.ltx.flush_soon),
        };
        let (transport, policy) = (fleet.transport.clone(), manager.policy.clone());
        let (health, stop) = (manager.health.clone(), manager.task_stop.clone());
        let lane_member = member.clone();
        crate::asyncrt::spawn(async move {
            member_lane(lane_member, transport, policy, health, tuning, jobs, stop).await
        })
        .detach();
        let shipper = Arc::new(FleetShipper {
            node: "n0/g1".into(),
            transport: fleet.transport.clone(),
            live_log: manager.live_log.clone(),
            record: leader.shipper.record.clone(),
            activated: Arc::new(true.into()),
            epoch: 1,
            members: vec![member],
            lanes: vec![lane],
            pipeline: 1,
            seq: 0.into(),
            unconfirmed: Arc::default(),
            degraded: Arc::new(false.into()),
            retired: false.into(),
            outstanding: Arc::new(0.into()),
            policy: manager.policy.clone(),
            stream: None,
        });
        // The clock of the process has to be past the wait for the bucket.
        crate::asyncrt::sleep(std::time::Duration::from_millis(RESUME_AFTER_MS)).await;
        Self {
            leader,
            shipper,
            follower,
        }
    }

    /// Ship one row of this many bytes. Returns the last confirmed sequence.
    async fn ship(&self, txid: u64, bytes: usize) -> Option<u64> {
        let mut row = row(txid, txid);
        row.resize(row.len().max(bytes), 0);
        let entry = ShipEntry {
            cell: "c".into(),
            epoch: 1,
            txid,
            bytes: row,
        };
        self.shipper.ship_batch(vec![entry], 0).await.last_seq()
    }

    fn listening(&self, on: bool) {
        let mut network = self.leader.fleet.network.0.lock().unwrap();
        if on {
            network.insert("n1:1".into(), ("n1".into(), self.follower.clone()));
        } else {
            network.remove("n1:1");
        }
    }

    /// One pass after the bucket has taken nothing for long. `live` is whether
    /// the follower has a lease.
    async fn resume(&self, live: bool) -> bool {
        self.resume_with(live.then_some("n1:1")).await
    }

    /// The same, with the address in the lease of the follower.
    async fn resume_with(&self, address: Option<&str>) -> bool {
        let live = address.map(|address| ("n1".to_string(), address.to_string()));
        let manager = &self.leader.manager;
        *manager.epoch_blocked_since.lock().unwrap() = Some(0);
        let transition = manager.live_log.lock().await;
        manager
            .resume_blocked_epoch(&self.shipper, &live.into_iter().collect(), &transition)
            .await;
        self.shipper.is_active()
    }

    fn kept(&self) -> usize {
        self.shipper.unconfirmed.lock().unwrap().len()
    }
}

/// An append without an answer asks for the bucket, again and again while it is out. A
/// large transaction does not, and 0 turns it off. A follower that is always late is
/// slow and not silent, until it is in time again.
#[test]
fn an_append_without_an_answer_asks_for_the_bucket() {
    run(async {
        let wake = Arc::new(tokio::sync::Notify::new());
        let early = EarlyFlush::from_env(&wake);
        // An append of so many bytes that is out until it has asked so often.
        let asks = async |bytes: u64, times: usize, late: &mut u32| {
            let mut asking = std::pin::pin!(early.ask(1, bytes, late));
            for _ in 0..times {
                crate::asyncrt::select! {
                    _ = &mut asking => unreachable!(),
                    _ = wake.notified() => {}
                }
            }
        };
        // One that is out for long and asks for nothing.
        let is_quiet = async |wait_ms: u64, bytes: u64, late: &mut u32| {
            crate::asyncrt::select! {
                _ = early.ask(wait_ms, bytes, late) => unreachable!(),
                _ = wake.notified() => panic!("{wait_ms} ms, {bytes} bytes"),
                _ = crate::asyncrt::sleep(std::time::Duration::from_millis(200)) => {}
            }
        };
        let late = &mut 0;
        asks(1 << 20, 3, late).await;
        is_quiet(1, (1 << 20) + 1, late).await;
        is_quiet(0, 1, late).await;

        *late = 0;
        for _ in 0..LATE_APPENDS {
            asks(1, 1, late).await;
        }
        is_quiet(1, 1, late).await;
        is_quiet(1, 1, late).await;
        // This one is answered at once.
        crate::asyncrt::select_biased! {
            "the append has to be sent before it is answered";
            _ = early.ask(60_000, 1, late) => unreachable!(),
            _ = std::future::ready(()) => {}
        }
        asks(1, 1, late).await;
    });
}

/// A bucket that refuses rows holds back a new epoch. The old one goes on, and
/// the follower gets the batch it missed before the next, or it refuses that.
/// An epoch that a fold has ended stays ended.
#[test]
fn a_blocked_epoch_resumes_behind_the_batch_that_was_lost() {
    run(async {
        let outage = Outage::new().await;
        assert_eq!(outage.ship(1, 0).await, Some(1));
        outage.listening(false);
        assert_eq!(outage.ship(2, 0).await, None);
        assert!(!outage.shipper.is_active());
        assert_eq!(outage.kept(), 1);
        // The follower is not there yet.
        assert!(!outage.resume(false).await);

        outage.listening(true);
        assert!(outage.resume(true).await);
        assert_eq!(outage.kept(), 0);
        assert_eq!(outage.ship(3, 0).await, Some(3));
        let tail = whole_tail(&outage.follower, "n0/g1").await;
        let txids: Vec<u64> = tail.iter().map(|entry| entry.txid).collect();
        assert_eq!(txids, [1, 2, 3]);

        outage.shipper.retire("a fold declared a loss");
        assert!(!outage.resume(true).await);
    });
}

/// The write of a newer epoch failed, and its outcome is not known. The record
/// can already name that epoch, so the old one must not acknowledge again.
#[test]
fn a_record_ahead_of_the_epoch_keeps_it_from_a_resume() {
    run(async {
        let outage = Outage::new().await;
        outage.shipper.degrade("the test");
        let ownership = &outage.leader.manager.ownership;
        let mut newer = outage.shipper.record.clone();
        newer.epoch += 1;
        ownership.set_own_log(Some(log_to_wire(&newer, false)));
        assert!(!outage.resume(true).await);

        let same = log_to_wire(&outage.shipper.record, true);
        ownership.set_own_log(Some(same));
        assert!(outage.resume(true).await);
    });
}

/// The lanes of an epoch dial the address that the follower had when the epoch
/// opened. One that restarted elsewhere under its name needs a new epoch.
#[test]
fn a_follower_at_a_new_address_keeps_the_epoch_from_a_resume() {
    run(async {
        let outage = Outage::new().await;
        outage.shipper.degrade("the test");
        assert!(!outage.resume_with(Some("n1:2")).await);
        assert!(outage.resume_with(Some("n1:1")).await);
    });
}

/// A follower that lives and takes nothing, on a full disk for example, must
/// not cost the leader one more copy of the rows with every attempt.
#[test]
fn attempts_to_resume_that_fail_keep_no_more_rows() {
    run(async {
        let outage = Outage::new().await;
        outage.listening(false);
        assert_eq!(outage.ship(1, 0).await, None);
        for txid in 2..=20 {
            assert!(!outage.resume(true).await);
            // The ship loop captures again whatever nobody has confirmed.
            assert_eq!(outage.ship(txid, 0).await, None);
        }
        assert_eq!(outage.kept(), 1);
        outage.listening(true);
        assert!(outage.resume(true).await);
        assert_eq!((outage.kept(), outage.ship(21, 0).await), (0, Some(2)));
    });
}

/// Rows over the limit are not kept through an outage. The epoch ends with
/// them, because the follower would refuse whatever comes after the gap.
#[test]
fn an_epoch_with_too_many_unconfirmed_rows_ends() {
    run(async {
        let outage = Outage::new().await;
        outage.listening(false);
        assert_eq!(outage.ship(1, MAX_UNCONFIRMED_BYTES + 1).await, None);
        outage.listening(true);
        assert!(!outage.resume(true).await);
        assert_eq!(outage.kept(), 0);
        assert!(!outage.resume(true).await);
        assert_eq!(outage.ship(2, 0).await, None);
    });
}

/// Seconds before each of twelve pieces of an answer.
type Pace = [u64; 12];

/// A link to `target` that delivers the answer of its first connection at the
/// first pace, and so on. Later ones are fast.
#[allow(clippy::disallowed_methods)] // The link lives outside the node's domain.
async fn slow_link(target: String, paces: Vec<Pace>) -> String {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let mut paces = paces.into_iter();
    tokio::spawn(async move {
        while let Ok((client, _)) = listener.accept().await {
            let pace = paces.next().unwrap_or_default();
            let target = target.clone();
            tokio::spawn(async move {
                let (mut from_client, mut to_client) = client.into_split();
                let server = tokio::net::TcpStream::connect(target).await.unwrap();
                let (mut from_server, mut to_server) = server.into_split();
                let request = tokio::spawn(async move {
                    let _ = tokio::io::copy(&mut from_client, &mut to_server).await;
                });
                let answer = async {
                    let mut answer = Vec::new();
                    from_server.read_to_end(&mut answer).await.unwrap();
                    for (piece, seconds) in answer.chunks(answer.len().div_ceil(12)).zip(pace) {
                        tokio::time::sleep(std::time::Duration::from_secs(seconds)).await;
                        if to_client.write_all(piece).await.is_err() {
                            return;
                        }
                    }
                };
                answer.await;
                request.abort();
            });
        }
    });
    address
}

/// The dead session `n0/g1`, whose rows only the follower `f1` holds, behind a
/// link with these paces: the seal is asked first, then the tail.
async fn behind_a_slow_link(paces: Vec<Pace>) -> Fleet {
    let fleet = Fleet::over_http();
    fleet.dead_lease("n0/g1", "n0:1", &["f1"]).await;
    let bucket = Some(fleet.bucket.clone());
    let follower = Arc::new(FollowerStore::new(&fleet.disk("f1"), bucket, "f1"));
    acknowledge(&follower, &[1, 2]).await;
    let address = celld_node("f1", FLEET_KEY, follower).await;
    let address = slow_link(address, paces).await;
    fleet.dead_lease("f1/g1", &address, &[]).await;
    fleet
}

/// A tail holds every row that the bucket has not, so it can take longer than
/// any fixed time. While it arrives, this node holds the claim.
#[test]
fn a_tail_that_arrives_slowly_is_read_under_the_claim() {
    run(async {
        let fleet = behind_a_slow_link(vec![[0; 12], [1; 12]]).await;
        let peer = fleet.manager("n2/g1");
        let started = crate::ownership_store::now_ms();
        let claimed_after = async {
            crate::asyncrt::sleep(std::time::Duration::from_secs(9)).await;
            let folded = read_record(&fleet.bucket, "n0").await.unwrap().unwrap();
            folded.record.claimed_ms.unwrap() - started
        };
        let recovery = peer.ensure_recovered(Some("n0"));
        let (recovered, claimed_after) = futures_util::join!(recovery, claimed_after);
        recovered.unwrap();
        assert!(claimed_after >= 4_000, "{claimed_after}");
        assert_eq!(fleet.losses().await, [""; 0]);
        assert_eq!(fleet.restorable("c").await, Ok(2));
    });
}

/// A follower that has restarted reads all that it holds before its first
/// answer. That is no silence.
#[test]
fn a_follower_that_reads_its_disk_first_is_waited_for() {
    run(async {
        let mut first = [0; 12];
        first[0] = 11;
        let fleet = behind_a_slow_link(vec![first, first]).await;
        let peer = fleet.manager("n2/g1");
        peer.ensure_recovered(Some("n0")).await.unwrap();
        assert_eq!(peer.silence_counted_ms(), 0);
        assert_eq!(fleet.losses().await, [""; 0]);
        assert_eq!(fleet.restorable("c").await, Ok(2));
    });
}

/// A tail that stops in the middle ends the pass, and decides nothing.
#[test]
fn a_tail_that_stalls_ends_the_pass_without_a_loss() {
    run(async {
        let mut stalls = [0; 12];
        stalls[6] = 3_600;
        let fleet = behind_a_slow_link(vec![[0; 12], stalls]).await;
        let peer = fleet.manager("n2/g1");
        let recovery = peer.ensure_recovered(Some("n0"));
        let limit = std::time::Duration::from_secs(20);
        let error = crate::asyncrt::timeout(limit, recovery).await;
        let error = error.expect("the read has no end").unwrap_err();
        assert!(error.to_string().contains("undecided"), "{error:#}");
        assert_eq!(fleet.losses().await, [""; 0]);
        // The next pass has a link that works.
        peer.ensure_recovered(Some("n0")).await.unwrap();
        assert_eq!(fleet.restorable("c").await, Ok(2));
    });
}

/// The tail needs twelve seconds each time, and a look of the readiness gate has less
/// than one. The recovery goes on beside the looks, and begins once.
#[test]
fn a_recovery_that_outlasts_the_looks_of_the_gate_is_not_begun_again() {
    run(async {
        let slow = std::iter::repeat_n([1; 12], 12);
        let paces = std::iter::once([0; 12]).chain(slow).collect();
        let fleet = behind_a_slow_link(paces).await;
        let live = BTreeSet::from(["f1".to_string()]);
        let mut gate = GateLogs::new(Arc::new(fleet.manager("n9/g1")));
        let bound = std::time::Duration::from_millis(500);
        let mut looks = 0;
        let ready = async {
            while let Some(open) = gate.look(&live, bound).await.expect("a fast bucket") {
                assert_eq!(open, OpenLog::Recovering("n0/g1".into()));
                looks += 1;
            }
        };
        let limit = std::time::Duration::from_secs(30);
        let ready = crate::asyncrt::timeout(limit, ready).await;
        ready.expect("the log is never sealed");
        assert!(looks > 5, "{looks}");
        assert_eq!(gate.begun, 1);
        assert_eq!(fleet.losses().await, [""; 0]);
        assert_eq!(fleet.restorable("c").await, Ok(2));
    });
}

/// A stop drops the gate, and its recovery ends in the middle. The same node can go on
/// with it at once.
#[test]
fn the_recovery_of_the_gate_ends_with_the_gate() {
    run(async {
        let fleet = behind_a_slow_link(vec![[0; 12], [1; 12]]).await;
        let live = BTreeSet::from(["f1".to_string()]);
        let node = Arc::new(fleet.manager("n9/g1"));
        let mut gate = GateLogs::new(node.clone());
        let bound = std::time::Duration::from_secs(5);
        let open = gate.look(&live, bound).await.unwrap();
        assert_eq!(open, Some(OpenLog::Recovering("n0/g1".into())));
        assert!(node.recovers("n0/g1"));

        drop(gate);
        crate::asyncrt::sleep(std::time::Duration::from_millis(500)).await;
        assert!(!node.recovers("n0/g1"));
        let folded = read_record(&fleet.bucket, "n0").await.unwrap().unwrap();
        assert_eq!(folded.record.state, LogState::Recovering);

        node.ensure_recovered(Some("n0")).await.unwrap();
        assert_eq!(fleet.restorable("c").await, Ok(2));
    });
}

/// Nobody can recover this log now, because a follower of it can still come back. The
/// gate says so after the first pass, also while the next one runs: it may open at its
/// deadline then.
#[test]
fn a_log_that_a_recovery_left_open_is_not_waited_for_without_an_end() {
    run(async {
        let mut stalls = [0; 12];
        stalls[6] = 3_600;
        let paces = vec![[0; 12], stalls, [0; 12], stalls, [0; 12], stalls];
        let fleet = behind_a_slow_link(paces).await;
        let live = BTreeSet::from(["f1".to_string()]);
        let mut gate = GateLogs::new(Arc::new(fleet.manager("n9/g1")));
        let bound = std::time::Duration::from_secs(5);
        let mut said = Vec::new();
        let limit = std::time::Duration::from_secs(25);
        let _ = crate::asyncrt::timeout(limit, async {
            while gate.begun < 2 || said.len() < 3 {
                let open = gate.look(&live, bound).await.unwrap();
                said.push(open.expect("nobody has sealed it"));
            }
        })
        .await;
        assert_eq!(said[0], OpenLog::Recovering("n0/g1".into()));
        assert_eq!(gate.begun, 2, "{said:?}");
        assert_eq!(said.last(), Some(&OpenLog::Open("n0/g1".into())));
    });
}

/// A disk that counts what is read from it.
#[derive(Default)]
struct CountingDisk {
    listings: std::sync::atomic::AtomicUsize,
    bytes: Arc<std::sync::atomic::AtomicUsize>,
    /// The reads after which the process has no descriptor left, or 0.
    descriptors: std::sync::atomic::AtomicUsize,
    /// The end of the path that the disk does not give.
    broken: Mutex<Option<&'static str>>,
    /// How long each read takes, in milliseconds.
    slow_ms: std::sync::atomic::AtomicU64,
}

impl CountingDisk {
    fn answers(&self, path: &Path) -> std::io::Result<()> {
        match *self.broken.lock().unwrap() {
            Some(end) if path.ends_with(end) => Err(std::io::Error::from_raw_os_error(libc::EIO)),
            _ => Ok(()),
        }
    }
}

struct CountingFile(celld_ltx::HostFile, Arc<std::sync::atomic::AtomicUsize>);

impl celld_ltx::HostFileIo for CountingFile {
    fn write_all(&mut self, bytes: &[u8]) -> std::io::Result<()> {
        self.0.write_all(bytes)
    }
    fn read_exact_at(&mut self, offset: u64, len: usize) -> std::io::Result<Vec<u8>> {
        self.1.fetch_add(len, Ordering::SeqCst);
        self.0.read_exact_at(offset, len)
    }
    fn sync_all(&mut self) -> std::io::Result<()> {
        self.0.sync_all()
    }
    fn file_len(&mut self) -> std::io::Result<u64> {
        self.0.file_len()
    }
}

impl celld_ltx::FileSystem for CountingDisk {
    fn read(&self, path: &Path) -> std::io::Result<Vec<u8>> {
        self.answers(path)?;
        let slow = self.slow_ms.load(Ordering::SeqCst);
        std::thread::sleep(std::time::Duration::from_millis(slow));
        let left = self.descriptors.load(Ordering::SeqCst);
        if left > 0 {
            self.descriptors.store(left.max(2) - 1, Ordering::SeqCst);
            if left == 1 {
                return Err(std::io::Error::from_raw_os_error(libc::EMFILE));
            }
        }
        let bytes = celld_ltx::DirectFileSystem.read(path)?;
        self.bytes.fetch_add(bytes.len(), Ordering::SeqCst);
        Ok(bytes)
    }
    fn read_dir(&self, path: &Path) -> std::io::Result<Vec<celld_ltx::HostDirEntry>> {
        self.answers(path)?;
        self.listings.fetch_add(1, Ordering::SeqCst);
        celld_ltx::DirectFileSystem.read_dir(path)
    }
    fn metadata(&self, path: &Path) -> std::io::Result<celld_ltx::HostMetadata> {
        self.answers(path)?;
        celld_ltx::DirectFileSystem.metadata(path)
    }
    fn create(&self, path: &Path) -> std::io::Result<celld_ltx::HostFile> {
        celld_ltx::DirectFileSystem.create(path)
    }
    fn open(&self, path: &Path) -> std::io::Result<celld_ltx::HostFile> {
        let file = celld_ltx::DirectFileSystem.open(path)?;
        let file = CountingFile(file, self.bytes.clone());
        Ok(celld_ltx::HostFile::from_io(file))
    }
    fn write(&self, path: &Path, bytes: &[u8]) -> std::io::Result<()> {
        celld_ltx::DirectFileSystem.write(path, bytes)
    }
    fn sync_all(&self, path: &Path) -> std::io::Result<()> {
        celld_ltx::DirectFileSystem.sync_all(path)
    }
    fn rename(&self, from: &Path, to: &Path) -> std::io::Result<()> {
        celld_ltx::DirectFileSystem.rename(from, to)
    }
    fn remove_file(&self, path: &Path) -> std::io::Result<()> {
        celld_ltx::DirectFileSystem.remove_file(path)
    }
    fn remove_dir_all(&self, path: &Path) -> std::io::Result<()> {
        celld_ltx::DirectFileSystem.remove_dir_all(path)
    }
    fn create_dir_all(&self, path: &Path) -> std::io::Result<()> {
        celld_ltx::DirectFileSystem.create_dir_all(path)
    }
}

/// A process of `f1` on its disk, which counts.
fn counted(fleet: &Fleet) -> (FollowerStore, Arc<CountingDisk>) {
    let disk = Arc::<CountingDisk>::default();
    let bucket = Some(fleet.bucket.clone());
    let mut follower = FollowerStore::new(&fleet.disk("f1"), bucket, "f1");
    follower.filesystem = disk.clone();
    (follower, disk)
}

/// Append one row of `bytes` bytes under its sequence.
async fn append(follower: &FollowerStore, seq: u64, truncate_to: u64, bytes: usize) {
    let answer = follower
        .append(AppendReq {
            leader: "n0/g1".into(),
            epoch: 1,
            truncate_to,
            entries: vec![Entry {
                seq,
                cell: "c".into(),
                cell_epoch: 1,
                txid: seq,
                bytes: vec![seq as u8; bytes],
            }],
        })
        .await;
    assert!(answer.ok);
}

/// While the bucket takes nothing, the directory holds the whole outage. An
/// append that reads it costs ever more.
#[test]
fn an_append_reads_the_directory_only_when_the_bucket_took_rows() {
    run(async {
        let fleet = Fleet::new();
        fleet.dead_lease("n0/g1", "n0:1", &["f1"]).await;
        let (follower, disk) = counted(&fleet);
        append(&follower, 1, 0, 10).await;
        let before = disk.listings.load(Ordering::SeqCst);
        for seq in 2..=9 {
            append(&follower, seq, 0, 10).await;
        }
        assert_eq!(disk.listings.load(Ordering::SeqCst), before);
        let batches = || {
            let files = walkdir(&fleet.disk("f1"));
            let batch = |path: &&PathBuf| path.extension().is_some_and(|ext| ext == "batch");
            files.iter().filter(batch).count()
        };
        assert_eq!(batches(), 9);
        append(&follower, 10, 7, 10).await;
        assert_eq!(batches(), 3);
    });
}

/// After a restart a seal reads the fragment once, and not again for the state,
/// for the proof and for the tail. The tail then reads each row once.
#[test]
fn a_seal_after_a_restart_reads_the_fragment_once() {
    run(async {
        let fleet = Fleet::new();
        fleet.dead_lease("n0/g1", "n0:1", &["f1"]).await;
        let (follower, _) = counted(&fleet);
        const ROW: usize = 100_000;
        for seq in 1..=10 {
            append(&follower, seq, 0, ROW).await;
        }
        let (follower, disk) = counted(&fleet);
        let leader = || "n0/g1".to_string();
        let seal = SealReq {
            leader: leader(),
            epoch: 1,
        };
        let sealed = follower.seal(&seal).await.unwrap();
        assert_eq!((sealed.fragment_epoch, sealed.end), (1, 10));
        let read = disk.bytes.swap(0, Ordering::SeqCst);
        assert!(read < 11 * ROW, "the seal read {read} bytes");

        assert_eq!(whole_tail(&follower, &leader()).await.len(), 10);
        let read = disk.bytes.swap(0, Ordering::SeqCst);
        assert!(read < 11 * ROW, "the tail read {read} bytes");

        // A second pass proves the disk again, because it can have failed since.
        follower.seal(&seal).await.unwrap();
        let read = disk.bytes.swap(0, Ordering::SeqCst);
        assert!((10 * ROW..11 * ROW).contains(&read), "{read}");
    });
}

/// Every row of a complete range, part by part.
async fn whole_tail(follower: &FollowerStore, leader: &str) -> Vec<Entry> {
    let (mut after, mut entries) = (0, Vec::new());
    loop {
        let request = TailReq::new(leader.into(), after, None);
        let answer = follower.answer_tail(&request).await.unwrap();
        let part = decode_tail_part(&answer).unwrap();
        assert!(part.range.complete);
        after = part.through;
        entries.extend(part.entries);
        if !part.more {
            return entries;
        }
    }
}

/// Runs before the nth request for a part, from 1. False loses the request.
type BeforePart = dyn Fn(usize) -> bool + Send + Sync;

/// A network that a test disturbs between two parts of a tail.
struct Disturbed {
    network: Arc<Network>,
    before: Box<BeforePart>,
    /// How long each answer takes.
    pause: std::time::Duration,
    /// Who was asked, and after which row, or 0 for a seal.
    asked: Mutex<Vec<(String, u64)>>,
}

impl LogTransport for Disturbed {
    fn post<'a>(
        &'a self,
        node: &'a str,
        addr: &'a str,
        path: &'a str,
        body: Vec<u8>,
        deadline: Option<std::time::Duration>,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = anyhow::Result<bytes::Bytes>> + Send + 'a>,
    > {
        Box::pin(async move {
            let request: serde_json::Value = serde_json::from_slice(&body)?;
            let after = request["after"].as_u64();
            let nth = {
                let mut asked = self.asked.lock().unwrap();
                asked.push((format!("{path} {node}"), after.unwrap_or(0)));
                asked
                    .iter()
                    .filter(|(path, _)| path.starts_with("/peer/log/tail"))
                    .count()
            };
            if path == "/peer/log/tail" {
                assert!(after.is_some(), "{request}");
                anyhow::ensure!((self.before)(nth), "the connection was lost");
            }
            crate::asyncrt::sleep(self.pause).await;
            self.network.post(node, addr, path, body, deadline).await
        })
    }
}

/// The dead session `n0/g1` with five rows on each follower, and a node that
/// recovers it over a disturbed network.
async fn disturbed(
    followers: &[&str],
    before: impl Fn(usize, &Fleet) -> bool + Send + Sync + 'static,
) -> (Arc<Fleet>, Arc<Disturbed>, NodeLogManager) {
    let fleet = Arc::new(Fleet::new());
    fleet.dead_lease("n0/g1", "n0:1", followers).await;
    for follower in followers {
        let address = format!("{follower}:1");
        let store = fleet.listen(follower, follower, &address);
        acknowledge(&store, &[1, 2, 3, 4, 5]).await;
        fleet
            .dead_lease(&format!("{follower}/g1"), &address, &[])
            .await;
        fleet.expire(follower, u64::MAX / 2).await;
    }
    let seen = fleet.clone();
    let disturbed = Arc::new(Disturbed {
        network: fleet.network.clone(),
        before: Box::new(move |nth| before(nth, &seen)),
        pause: std::time::Duration::ZERO,
        asked: Mutex::default(),
    });
    let mut manager = fleet.manager("n2/g1");
    manager.transport = disturbed.clone();
    (fleet, disturbed, manager)
}

impl Disturbed {
    fn parts(&self) -> Vec<u64> {
        let asked = self.asked.lock().unwrap();
        let parts = asked
            .iter()
            .filter(|(path, _)| path.starts_with("/peer/log/tail"));
        parts.map(|(_, after)| *after).collect()
    }
}

/// The fragment is sealed first, and then each part holds one row here.
#[test]
fn a_tail_is_read_in_parts_behind_the_seal() {
    run(async {
        let (fleet, network, manager) = disturbed(&["f1"], |_, _| true).await;
        manager.ensure_recovered(Some("n0")).await.unwrap();
        assert_eq!(network.asked.lock().unwrap()[0].0, "/peer/log/seal f1");
        assert_eq!(network.parts(), [0, 1, 2, 3, 4]);
        assert!(fleet.sealed("n0").await);
        assert_eq!(fleet.restorable("c").await, Ok(5));
        assert_eq!(fleet.losses().await, [""; 0]);
    });
}

/// Followers that answer in a form that this node does not know.
struct AnotherForm {
    network: Arc<Network>,
    /// What the seal says about the fragment.
    fragment_epoch: u64,
}

impl LogTransport for AnotherForm {
    fn post<'a>(
        &'a self,
        node: &'a str,
        addr: &'a str,
        path: &'a str,
        body: Vec<u8>,
        deadline: Option<std::time::Duration>,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = anyhow::Result<bytes::Bytes>> + Send + 'a>,
    > {
        Box::pin(async move {
            let answer = self.network.post(node, addr, path, body, deadline).await?;
            if path == "/peer/log/tail" {
                // No rows, in a layout from before the range.
                return Ok(bytes::Bytes::from_static(b"CLT1\0\0\0\0"));
            }
            let mut seal: serde_json::Value = serde_json::from_slice(&answer)?;
            seal["fragment_epoch"] = self.fragment_epoch.into();
            seal["held_fragment_epoch"] = self.fragment_epoch.into();
            Ok(serde_json::to_vec(&seal)?.into())
        })
    }
}

/// Such an answer is not an empty tail: the log stays as it is, whatever the
/// seal says about the fragment, and nothing is given up.
#[test]
fn an_answer_in_another_form_leaves_the_log_unsealed() {
    run(async {
        for fragment_epoch in [1, 0] {
            let (fleet, _, mut manager) = disturbed(&["f1"], |_, _| true).await;
            manager.transport = Arc::new(AnotherForm {
                network: fleet.network.clone(),
                fragment_epoch,
            });
            manager.ensure_recovered(Some("n0")).await.unwrap_err();
            assert!(!fleet.sealed("n0").await, "{fragment_epoch}");
            assert_eq!(fleet.losses().await, [""; 0], "{fragment_epoch}");
        }
    });
}

/// Only the part that was lost is asked again.
#[test]
fn a_lost_part_is_asked_again_and_the_others_are_not() {
    run(async {
        let (fleet, network, manager) = disturbed(&["f1"], |nth, _| nth != 3).await;
        manager.ensure_recovered(Some("n0")).await.unwrap();
        assert_eq!(network.parts(), [0, 1, 2, 2, 3, 4]);
        assert_eq!(fleet.restorable("c").await, Ok(5));
    });
}

/// A new process of the follower has only the disk, and listens elsewhere.
#[test]
fn a_follower_that_restarts_between_two_parts_goes_on() {
    run(async {
        let (fleet, network, manager) = disturbed(&["f1"], |nth, fleet| {
            if nth == 3 {
                fleet.listen("f1", "f1", "f1:1");
            }
            true
        })
        .await;
        manager.ensure_recovered(Some("n0")).await.unwrap();
        assert_eq!(network.parts(), [0, 1, 2, 3, 4]);
        assert!(fleet.sealed("n0").await);
        assert_eq!(fleet.restorable("c").await, Ok(5));
        assert_eq!(fleet.losses().await, [""; 0]);
    });
}

/// The rows that arrived prove nothing about those that did not. The pass
/// decides nothing, and the next one sees a follower that has no fragment.
#[test]
fn a_follower_that_loses_its_disk_between_two_parts_certifies_nothing() {
    run(async {
        let (fleet, _, manager) = disturbed(&["f1"], |nth, fleet| {
            if nth == 3 {
                fleet.listen("f1", "empty", "f1:1");
            }
            true
        })
        .await;
        let error = manager.ensure_recovered(Some("n0")).await.unwrap_err();
        assert!(error.to_string().contains("undecided"), "{error:#}");
        assert!(!fleet.sealed("n0").await);
        assert_eq!(fleet.losses().await, [""; 0]);

        manager.ensure_recovered(Some("n0")).await.unwrap();
        assert_eq!(fleet.losses().await, [FOLD_LOSS]);
        // The parts of the first pass are in the bucket.
        assert_eq!(fleet.restorable("c").await, Ok(2));
    });
}

/// A second complete follower stands in for one that stops in the middle.
#[test]
fn another_witness_takes_over_in_the_middle_of_a_tail() {
    run(async {
        let (fleet, network, manager) = disturbed(&["f1", "f2"], |nth, fleet| {
            if nth == 4 {
                fleet.network.0.lock().unwrap().remove("f1:1");
            }
            true
        })
        .await;
        manager.ensure_recovered(Some("n0")).await.unwrap();
        let asked = network.asked.lock().unwrap().clone();
        assert!(
            asked.contains(&("/peer/log/tail f2".into(), 4)),
            "{asked:?}"
        );
        assert!(fleet.sealed("n0").await);
        assert_eq!(fleet.restorable("c").await, Ok(5));
        assert_eq!(fleet.losses().await, [""; 0]);
    });
}

/// A file that breaks after the seal has proved it is no longer a proof.
#[test]
#[allow(clippy::disallowed_methods)] // Damages a file of a follower's disk.
fn a_file_that_is_damaged_between_two_parts_certifies_nothing() {
    run(async {
        let (fleet, _, manager) = disturbed(&["f1"], |nth, fleet| {
            if nth == 3 {
                for path in walkdir(&fleet.disk("f1")) {
                    if path.extension().is_some_and(|ext| ext == "batch") {
                        let mut bytes = std::fs::read(&path).unwrap();
                        let middle = bytes.len() / 2;
                        bytes[middle] ^= 1;
                        std::fs::write(&path, bytes).unwrap();
                    }
                }
            }
            true
        })
        .await;
        let error = manager.ensure_recovered(Some("n0")).await.unwrap_err();
        assert!(error.to_string().contains("undecided"), "{error:#}");
        assert!(!fleet.sealed("n0").await);
        assert_eq!(fleet.losses().await, [""; 0]);
    });
}

/// Each part arrives before the heartbeat is due, and all of them take longer
/// than it. The claim must not wait for a part that is slow.
/// After cnicolov/celld@88aed520.
#[test]
fn quick_parts_do_not_starve_the_heartbeat_of_the_claim() {
    run(async {
        let (fleet, network, mut manager) = disturbed(&["f1"], |_, _| true).await;
        manager.transport = Arc::new(Disturbed {
            network: network.network.clone(),
            before: Box::new(|_| true),
            pause: RECOVERY_HEARTBEAT / 4,
            asked: Mutex::default(),
        });
        let started = crate::ownership_store::now_ms();
        claimed(&fleet, "n2", 0).await;
        let mut beat = ClaimBeat::new();
        let mut reader = TailReader::new("f1", "f1:1", "n0/g1", true);
        let mut rows = 0;
        while let Some(part) = reader
            .next(&manager, Some(&mut beat))
            .await
            .unwrap()
            .unwrap()
        {
            rows += part.len();
        }
        assert_eq!(rows, 5);
        let folded = read_record(&fleet.bucket, "n0/g1").await.unwrap().unwrap();
        let renewed = folded.record.claimed_ms.unwrap();
        assert!(renewed >= started + 4_000, "{renewed} after {started}");
    });
}

/// Several rows in one part, several files, and a file larger than a part.
/// After cnicolov/celld@88aed520.
#[test]
fn parts_are_bounded_and_cover_a_sealed_range_once() {
    run(async {
        for part_bytes in [1, 1_500, 4_096, 5_000, 1 << 20] {
            let fleet = Fleet::new();
            fleet.dead_lease("n0/g1", "n0:1", &["f1"]).await;
            let bucket = Some(fleet.bucket.clone());
            let mut follower = FollowerStore::new(&fleet.disk("f1"), bucket, "f1");
            follower.part_bytes = part_bytes;
            for batch in 0..8 {
                let entries = (batch * 4 + 1..=batch * 4 + 4)
                    .map(|seq| Entry {
                        seq,
                        cell: "c".into(),
                        cell_epoch: 1,
                        txid: seq,
                        bytes: vec![seq as u8; 1024],
                    })
                    .collect();
                let request = AppendReq {
                    leader: "n0/g1".into(),
                    epoch: 1,
                    truncate_to: 0,
                    entries,
                };
                assert!(follower.append(request).await.ok);
            }
            let leader = || "n0/g1".to_string();
            let seal = SealReq {
                leader: leader(),
                epoch: 1,
            };
            let sealed = follower.seal(&seal).await.unwrap();
            let range = TailRange {
                fragment_epoch: sealed.fragment_epoch,
                base: sealed.base.unwrap(),
                end: sealed.end,
                complete: true,
            };
            assert_eq!((range.fragment_epoch, range.base, range.end), (1, 0, 32));
            let (mut after, mut seen, mut parts) = (0, Vec::new(), 0);
            loop {
                let request = TailReq::new(leader(), after, Some(32));
                let answer = follower.answer_tail(&request).await.unwrap();
                // One row can be larger than a part.
                assert!(
                    answer.len() <= part_bytes.max(1_100) + 64,
                    "{}",
                    answer.len()
                );
                let part = decode_tail_part(&answer).unwrap();
                assert_eq!(part.range, range);
                for entry in &part.entries {
                    assert_eq!(entry.bytes, vec![entry.seq as u8; 1024]);
                    seen.push(entry.seq);
                }
                after = part.through;
                parts += 1;
                if !part.more {
                    break;
                }
            }
            assert_eq!(seen, (1..=32).collect::<Vec<_>>());
            let expected = match part_bytes {
                1 | 1_500 => 32,
                4_096 | 5_000 => parts,
                _ => 1,
            };
            assert_eq!(parts, expected, "{part_bytes}");
        }
    });
}

/// The rows of the bundles are older than those of the followers, and a part of
/// the tail that fails is asked again. The tail must not hide the bundles.
/// After cnicolov/celld@88aed520.
#[test]
fn a_retried_tail_folds_behind_the_bundles() {
    run(async {
        let (fleet, network, manager) = disturbed(&["f1"], |nth, _| nth != 2).await;
        // The follower holds the rows 1 to 5 of `c`. This cell begins earlier.
        fleet.bundle_at("n0/g1", 1, "d", &[1, 2]).await;
        fleet.bundle_at("n0/g1", 2, "d", &[3]).await;
        let follower = fleet.network.0.lock().unwrap()["f1:1"].1.clone();
        for (seq, txid) in [(6, 3), (7, 4), (8, 5)] {
            let entry = Entry {
                seq,
                cell: "d".into(),
                cell_epoch: 1,
                txid,
                bytes: row(txid, txid),
            };
            let request = AppendReq {
                leader: "n0/g1".into(),
                epoch: 1,
                truncate_to: 0,
                entries: vec![entry],
            };
            assert!(follower.append(request).await.ok);
        }
        manager.ensure_recovered(Some("n0")).await.unwrap();
        assert_eq!(network.parts(), [0, 1, 1, 2, 3, 4, 5, 6, 7]);
        assert!(fleet.sealed("n0").await);
        assert_eq!(fleet.restorable("c").await, Ok(5));
        assert_eq!(fleet.restorable("d").await, Ok(5));
        assert_eq!(fleet.losses().await, [""; 0]);
    });
}

/// A leader that lives folds a cell whose rows fill many windows, from its
/// bundles and from its follower, while other rows arrive and the bucket covers
/// some of them.
#[test]
fn a_live_fold_goes_through_windows() {
    run(async {
        let leader = Leader::new(&["f1"]).await.bundled(&[1, 2]).await;
        leader.fleet.dead_lease("f1/g1", "f1:1", &[]).await;
        leader.fleet.expire("f1", u64::MAX / 2).await;
        let follower = leader.fleet.listen("f1", "f1", "f1:1");
        acknowledge(&follower, &[2, 3, 4, 5, 6]).await;
        leader.manager.fold_cell("c").await.unwrap();
        assert_eq!(leader.fleet.restorable("c").await, Ok(6));
        assert_eq!(leader.fleet.losses().await, [""; 0]);
        assert!(!leader.manager.has_uncovered_bundle_rows().await.unwrap());
    });
}

/// A node that starts asks itself for the log that lies on its own disk. The
/// lease record can still name the address of the process before it, and a part
/// that is asked again must not go there.
#[test]
fn a_retried_part_stays_at_the_own_address() {
    run(async {
        let (fleet, network, manager) = disturbed(&["f1"], |nth, _| nth != 3).await;
        fleet.dead_lease("f1/g1", "f1:0", &[]).await;
        let mut manager = NodeLogManager {
            node: "f1".into(),
            ..manager
        }
        .with_own_address("f1:1");
        manager.assumed_silence_ms = 0;
        manager.recover("n0/g1").await.unwrap();
        assert_eq!(network.parts(), [0, 1, 2, 2, 3, 4]);
        assert!(fleet.sealed("n0").await);
        assert_eq!(fleet.losses().await, [""; 0]);
        assert_eq!(fleet.restorable("c").await, Ok(5));
    });
}

/// A follower that restarted at a new address between two parts is asked there.
#[test]
fn a_retried_part_follows_a_follower_to_its_new_address() {
    run(async {
        let (fleet, network, manager) = disturbed(&["f1"], |nth, fleet| {
            if nth == 3 {
                fleet.network.0.lock().unwrap().remove("f1:1");
                fleet.listen("f1", "f1", "f1:2");
            }
            true
        })
        .await;
        let moves = async {
            while network.parts().len() < 3 {
                crate::asyncrt::sleep(std::time::Duration::from_millis(10)).await;
            }
            fleet.dead_lease("f1/g2", "f1:2", &[]).await;
        };
        let recovery = manager.ensure_recovered(Some("n0"));
        let (recovered, ()) = futures_util::join!(recovery, moves);
        recovered.unwrap();
        assert_eq!(network.parts(), [0, 1, 2, 2, 3, 4]);
        assert_eq!(fleet.losses().await, [""; 0]);
        assert_eq!(fleet.restorable("c").await, Ok(5));
    });
}

/// A pod that stops during its start asks which logs its disk is needed for. It
/// has seconds, and the logs can be larger than its memory.
#[test]
fn the_open_sessions_are_found_without_reading_their_rows() {
    run(async {
        let fleet = Fleet::new();
        fleet.dead_lease("n0/g1", "n0:1", &["f1"]).await;
        let (follower, _) = counted(&fleet);
        for seq in 1..=10 {
            append(&follower, seq, 0, 100_000).await;
        }
        let (follower, disk) = counted(&fleet);
        assert_eq!(follower.open_sessions().unwrap(), ["n0/g1"]);
        let read = disk.bytes.load(Ordering::SeqCst);
        assert!(read < 1_000, "{read} bytes");

        // Sealed, it still holds the rows, and after the GC it does not.
        let seal = SealReq {
            leader: "n0/g1".into(),
            epoch: 1,
        };
        follower.seal(&seal).await.unwrap();
        assert_eq!(counted(&fleet).0.open_sessions().unwrap(), ["n0/g1"]);
        let (bytes, _) = fleet.bucket.get(&lease_key("n0")).await.unwrap().unwrap();
        let mut lease: NodeLeaseWire = serde_json::from_slice(&bytes).unwrap();
        lease.log.as_mut().unwrap().state = "sealed".into();
        let body = serde_json::to_vec(&lease).unwrap();
        fleet.bucket.put(&lease_key("n0"), body).await.unwrap();
        follower.gc_fragments().await;
        assert_eq!(counted(&fleet).0.open_sessions().unwrap(), [""; 0]);
    });
}

/// The witness holds the rows after a hole, and the row in the hole lies on a
/// follower that was left with an earlier log epoch. It must be read before the
/// later rows are set aside, because the seal lets every follower delete its copy.
#[test]
fn a_follower_of_an_earlier_epoch_fills_a_hole() {
    run(async {
        let fleet = Fleet::new();
        fleet.dead_lease("n0/g1", "n0:1", &["f1", "f2"]).await;
        fleet.foreign("c", &[(1, 2)]).await;
        let entry = |seq, txid| Entry {
            seq,
            cell: "c".into(),
            cell_epoch: 1,
            txid,
            bytes: row(txid, txid),
        };
        for (node, epoch, entries) in [
            ("f1", 1, vec![entry(1, 4), entry(2, 5)]),
            ("f2", 7, vec![entry(1, 3)]),
        ] {
            let address = format!("{node}:1");
            let follower = fleet.listen(node, node, &address);
            let state = FollowerState {
                fragment_epoch: epoch,
                ..Default::default()
            };
            follower.persist("n0/g1", state).unwrap();
            let request = AppendReq {
                leader: "n0/g1".into(),
                epoch,
                truncate_to: 0,
                entries,
            };
            assert!(follower.append(request).await.ok);
            fleet.dead_lease(&format!("{node}/g1"), &address, &[]).await;
            fleet.expire(node, u64::MAX / 2).await;
        }
        let manager = fleet.manager("n2/g1");
        manager.ensure_recovered(Some("n0")).await.unwrap();
        assert!(fleet.sealed("n0").await);
        assert_eq!(fleet.losses().await, [""; 0]);
        assert_eq!(fleet.restorable("c").await, Ok(5));
    });
}

/// An append that failed left a torn batch above the end, and nobody was told
/// that it was kept. The seal has proved the rows below, so a restart between two
/// parts finds them whole, and no loss is recorded.
#[test]
#[allow(clippy::disallowed_methods)] // Damages a file of a follower's disk.
fn a_torn_batch_above_a_sealed_end_is_no_damage_after_a_restart() {
    run(async {
        let (fleet, network, manager) = disturbed(&["f1"], |nth, fleet| {
            if nth == 3 {
                fleet.listen("f1", "f1", "f1:1");
            }
            true
        })
        .await;
        let torn = fleet.disk("f1").join("peerlog/n0/g1/6-7.batch");
        std::fs::write(torn, b"torn").unwrap();
        manager.ensure_recovered(Some("n0")).await.unwrap();
        assert_eq!(network.parts(), [0, 1, 2, 3, 4]);
        assert_eq!(fleet.losses().await, [""; 0]);
        assert_eq!(fleet.restorable("c").await, Ok(5));
    });
}

/// The same after a seal that proved nothing: a row below the end was damaged
/// before it, and a restart must not forget that.
#[test]
#[allow(clippy::disallowed_methods)] // Damages a file of a follower's disk.
fn a_seal_over_damaged_rows_proves_nothing_after_a_restart() {
    run(async {
        let fleet = Fleet::new();
        fleet.dead_lease("n0/g1", "n0:1", &["f1"]).await;
        let (follower, _) = counted(&fleet);
        for seq in 1..=5 {
            append(&follower, seq, 0, 10).await;
        }
        let damaged = fleet.disk("f1").join("peerlog/n0/g1/4-4.batch");
        std::fs::write(damaged, b"damaged").unwrap();
        for _ in 0..3 {
            let seal = SealReq {
                leader: "n0/g1".into(),
                epoch: 1,
            };
            let sealed = counted(&fleet).0.seal(&seal).await.unwrap();
            assert_eq!(sealed.fragment_epoch, 0);
            assert_eq!(sealed.held_fragment_epoch, Some(1));
        }
    });
}

/// A follower whose lease ended long ago answers, and then a part of it does not
/// fit. It is there, so a fold waits for it and declares no loss.
#[test]
fn a_part_that_does_not_fit_is_an_answer() {
    run(async {
        let mut leader = Leader::new(&["f1"]).await.bundled(&[1, 2]).await;
        let fleet = &leader.fleet;
        fleet.dead_lease("f1/g1", "f1:1", &[]).await;
        let follower = fleet.listen("f1", "f1", "f1:1");
        acknowledge(&follower, &[3, 4, 5]).await;
        let empty = Arc::new(FollowerStore::new(
            &fleet.disk("empty"),
            Some(fleet.bucket.clone()),
            "f1",
        ));
        let network = fleet.network.clone();
        let disturbed = Disturbed {
            network: network.clone(),
            before: Box::new(move |nth| {
                if nth == 2 {
                    let empty = ("f1".into(), empty.clone());
                    network.0.lock().unwrap().insert("f1:1".into(), empty);
                }
                true
            }),
            pause: std::time::Duration::ZERO,
            asked: Mutex::default(),
        };
        leader.manager.transport = Arc::new(disturbed);
        let error = leader.manager.fold_cell("c").await.unwrap_err();
        assert!(error.to_string().contains("no final answer"), "{error:#}");
        assert_eq!(leader.fleet.losses().await, [""; 0]);
    });
}

/// A transaction that wrote one page, which a fold can merge with others.
fn page_row(txid: u64) -> Vec<u8> {
    let header = celld_ltx::ltx::Header {
        version: celld_ltx::ltx::VERSION,
        flags: celld_ltx::ltx::HEADER_FLAG_NO_CHECKSUM,
        page_size: 512,
        commit: 1,
        min_txid: celld_ltx::TXID(txid),
        max_txid: celld_ltx::TXID(txid),
        ..Default::default()
    };
    celld_ltx::ltx::encode_file(&header, &[(1, vec![txid as u8; 512])], 0).unwrap()
}

/// What a fold of a dead session uploads for each cell, over windows of a few
/// rows: `cells` cells that each wrote `rows` rows, by turns, into bundles of
/// `bundle` rows. Returns the objects of all cells and the bytes on the disk.
async fn folded(cells: usize, rows: u64, bundle: usize, sizes: Sizes) -> (usize, u64) {
    folded_on(Fleet::new(), None, cells, rows, bundle, sizes).await
}

async fn folded_on(
    fleet: Fleet,
    budget: Option<scratch::Budget>,
    cells: usize,
    rows: u64,
    bundle: usize,
    sizes: Sizes,
) -> (usize, u64) {
    fleet.dead_lease("n0/g1", "n0:1", &[]).await;
    let mut manager = fleet.manager("n2/g1");
    if let Some(budget) = budget {
        manager.scratch = Arc::new(budget);
    }
    let all: Vec<(String, u64)> = (1..=rows)
        .flat_map(|txid| (0..cells).map(move |cell| (format!("c{cell}"), txid)))
        .collect();
    let mut fold = RecoveryFold::new(&manager, None, sizes);
    for (seq, some) in all.chunks(bundle).enumerate() {
        let entries: Vec<_> = some
            .iter()
            .map(|(cell, txid)| celld_ltx::bundle::BundleEntry {
                cell: cell.clone(),
                cell_epoch: 1,
                txid: *txid,
                bytes: page_row(*txid),
            })
            .collect();
        let key = format!("log/n0/g1/bundle/e1-{seq:08}.ltxb");
        let body = celld_ltx::bundle::encode(&entries).unwrap();
        fleet.bucket.put(&key, body).await.unwrap();
        let footer = bundle_reader::read_footer(&fleet.bucket, &key).await;
        let footer = footer.unwrap().unwrap().unwrap();
        assert_eq!(footer.rows.len(), some.len());
        let lost = fold.take_bundle(&key, footer.rows, footer.data_len).await;
        assert!(lost.unwrap().unwrap().is_empty());
    }
    assert!(fold.finish().await.unwrap().is_empty());
    let spooled = fold.spooled_bytes;
    let mut objects = 0;
    for cell in 0..cells {
        let cell = format!("c{cell}");
        assert_eq!(fleet.restorable(&cell).await, Ok(rows), "{cell}");
        objects += fleet
            .keys(&format!("cells/{cell}/ltx/e1/0000/"))
            .await
            .len();
    }
    (objects, spooled)
}

/// Many cells with a little in each window collect on the disk, so that a restore
/// does not have to read one object for each window. A few cells need no disk.
#[test]
fn a_window_of_many_small_cells_goes_through_the_disk() {
    run(async {
        let bytes = page_row(1).len() as u64;
        let sizes = Sizes {
            window: 5 * bytes,
            spool: 1 << 30,
            object: 1 << 20,
            cells: 3,
        };
        let (objects, spooled) = folded(10, 8, 7, sizes).await;
        // Eight rows are more than one window, and less than two.
        assert_eq!(objects, 2 * 10);
        assert!(spooled > 0);
        // Each filling of the disk is one object for a cell, or two.
        let small = Sizes {
            spool: 30 * bytes,
            ..sizes
        };
        let (objects, _) = folded(10, 8, 7, small).await;
        assert!(objects <= 5 * 10, "{objects} objects");
        // Three cells are few, and a full object needs no disk either.
        assert_eq!(folded(3, 8, 7, sizes).await.1, 0);
        let full = Sizes { object: 1, ..sizes };
        assert_eq!(folded(10, 8, 7, full).await.1, 0);
    });
}

/// A leader of before the bounded flush put its whole backlog into one bundle. It
/// is read in ranges, and never whole.
#[test]
fn a_bundle_larger_than_a_window_is_read_in_ranges() {
    use celld_ltx::bundle::BundleRow;
    let row = |offset: u64, len| BundleRow {
        cell: "c".into(),
        cell_epoch: 1,
        txid: offset + 1,
        offset,
        len,
    };
    let rows = vec![
        row(0, 4),
        row(4, 4),
        row(8, 4),
        row(12, 50),
        row(70, 2),
        row(62, 2),
    ];
    let lengths = |max| {
        let ranges = bundle_reader::ranges(rows.clone(), max);
        let length = |range: &Vec<BundleRow>| range.iter().map(|row| row.len).sum::<u64>();
        ranges.iter().map(length).collect::<Vec<_>>()
    };
    // The bytes between two rows of another cell are not read.
    assert_eq!(lengths(8), [8, 4, 50, 2, 2]);
    assert_eq!(lengths(1_000), [64, 2]);
}

/// A footer that is longer than the first read, and one that is damaged.
#[test]
fn a_footer_is_read_whatever_its_length() {
    run(async {
        let fleet = Fleet::new();
        let entries: Vec<_> = (1..=6_000)
            .map(|txid| celld_ltx::bundle::BundleEntry {
                cell: "c".repeat(60),
                cell_epoch: 1,
                txid,
                bytes: vec![1; 10],
            })
            .collect();
        let whole = celld_ltx::bundle::encode(&entries).unwrap();
        fleet.bucket.put("long", whole.clone()).await.unwrap();
        let footer = bundle_reader::read_footer(&fleet.bucket, "long").await;
        let footer = footer.unwrap().unwrap().unwrap();
        assert_eq!((footer.rows.len(), footer.data_len), (6_000, 60_000));

        for (key, body) in [
            ("cut", whole[..whole.len() - 1].to_vec()),
            ("tiny", vec![1; 3]),
            ("huge", [&[0xff; 4][..], b"CLB1"].concat()),
        ] {
            fleet.bucket.put(key, body).await.unwrap();
            let footer = bundle_reader::read_footer(&fleet.bucket, key).await;
            assert!(footer.unwrap().unwrap().is_err(), "{key}");
        }
        let gone = bundle_reader::read_footer(&fleet.bucket, "gone").await;
        assert!(gone.unwrap().is_none());
    });
}

/// A disk without room costs requests, and no row: one that cannot be written,
/// one whose last free space belongs to the live cells, and a budget that other
/// recoveries of this node use, or that is over in the middle.
#[test]
#[allow(clippy::disallowed_methods)] // Blocks the directory of the cells.
fn a_recovery_goes_on_without_the_disk() {
    run(async {
        let window = 5 * page_row(1).len() as u64;
        let sizes = Sizes {
            window,
            spool: 1 << 30,
            object: 1 << 20,
            cells: 3,
        };
        let budget = || scratch::Budget::from_env();
        let blocked = Fleet::new();
        // A file where the directory of the cells should be.
        std::fs::write(blocked.disk("cells-n2"), b"").unwrap();
        let mut full = budget();
        full.free = u64::MAX / 2;
        let mut small = budget();
        small.limit = window * 5 / 2;
        for (fleet, budget, some) in [
            (blocked, budget(), false),
            (Fleet::new(), full, false),
            (Fleet::new(), small, true),
        ] {
            // `folded_on` checks that every cell has all of its rows.
            let (objects, spooled) = folded_on(fleet, Some(budget), 10, 8, 7, sizes).await;
            assert_eq!(spooled > 0, some);
            assert!(objects > 2 * 10, "{objects} objects");
        }
    });
}

/// The budget is the one of the node, and a file that ends gives its part back.
#[test]
fn scratch_files_share_one_budget_and_keep_their_hash() {
    run(async {
        let fleet = Fleet::new();
        let mut manager = fleet.manager("n2/g1");
        let mut budget = scratch::Budget::from_env();
        budget.limit = 100;
        manager.scratch = Arc::new(budget);
        let write = |byte: u8, count: usize| {
            move |writer: &mut scratch::Writer| {
                // In pieces, and read back at once.
                for _ in 0..count {
                    writer.put(&[byte])?;
                }
                writer.end();
                Ok(())
            }
        };
        let mut first = scratch::Scratch::open(&manager).unwrap();
        let mut second = scratch::Scratch::open(&manager).unwrap();
        let one = first.append(60, 0, write(1, 60)).await.unwrap()[0];
        assert!(second.append(60, 0, write(2, 60)).await.is_err());
        assert!(second.append(30, 20, write(2, 30)).await.is_err());
        let two = second.append(40, 0, write(2, 40)).await.unwrap()[0];
        assert!(first.append(1, 0, write(1, 1)).await.is_err());
        assert_eq!(first.read(one).await.unwrap(), [1; 60]);
        assert_eq!(second.read(two).await.unwrap(), [2; 40]);
        // The segment of another file is none of this one.
        assert!(second.read(one).await.is_err());
        drop(first);
        assert!(second.append(60, 0, write(3, 60)).await.is_ok());

        // A write that fails leaves the file as it was.
        let mut third = scratch::Scratch::open(&fleet.manager("n3/g1")).unwrap();
        let kept = third.append(8, 0, write(4, 8)).await.unwrap()[0];
        let fails = |writer: &mut scratch::Writer| {
            writer.put(&[5; 3 << 20])?;
            Err(std::io::ErrorKind::StorageFull.into())
        };
        assert!(third.append(3 << 20, 0, fails).await.is_err());
        let after = third.append(8, 0, write(6, 8)).await.unwrap()[0];
        assert_eq!(third.read(kept).await.unwrap(), [4; 8]);
        assert_eq!(third.read(after).await.unwrap(), [6; 8]);
    });
}

/// Zeros that a disk returns for a lost block read as rows without bytes, and
/// those look covered. The hash tells them from what was written.
#[test]
fn a_scratch_file_that_lost_a_block_fails_the_pass() {
    struct Zeros(celld_ltx::HostFile);
    impl celld_ltx::HostFileIo for Zeros {
        fn write_all(&mut self, bytes: &[u8]) -> std::io::Result<()> {
            self.0.write_all(bytes)
        }
        fn read_exact_at(&mut self, _: u64, len: usize) -> std::io::Result<Vec<u8>> {
            Ok(vec![0; len])
        }
        fn sync_all(&mut self) -> std::io::Result<()> {
            Ok(())
        }
        fn file_len(&mut self) -> std::io::Result<u64> {
            self.0.file_len()
        }
    }
    run(async {
        let fleet = Fleet::new();
        let manager = fleet.manager("n2/g1");
        let mut scratch = scratch::Scratch::open(&manager).unwrap();
        scratch.map_file_for_test(|file| celld_ltx::HostFile::from_io(Zeros(file)));
        let write = |writer: &mut scratch::Writer| {
            writer.put(&[7; 24])?;
            writer.end();
            Ok(())
        };
        let segment = scratch.append(24, 0, write).await.unwrap()[0];
        let error = scratch.read(segment).await.unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
    });
}

/// The row that fills a hole comes after the rows behind it, in another piece of
/// a cell that is larger than a window. It must not be called lost.
#[test]
fn a_late_row_moves_the_rows_behind_it() {
    run(async {
        let bytes = page_row(1).len() as u64;
        for spool in [1 << 30, 1] {
            let fleet = Fleet::new();
            let manager = fleet.manager("n2/g1");
            let sizes = Sizes {
                window: 4 * bytes,
                spool,
                object: 1 << 20,
                cells: 0,
            };
            let mut fold = RecoveryFold::new(&manager, None, sizes);
            for txid in [1, 2, 4, 5, 7, 8, 9, 10, 11, 12, 6, 3] {
                fold.add("c".into(), 1, txid, page_row(txid));
                if fold.is_full() {
                    fold.next_window().await.unwrap();
                }
            }
            let stranded = fold.finish().await.unwrap();
            assert!(stranded.is_empty(), "{} left", stranded.len());
            assert_eq!(fleet.restorable("c").await, Ok(12));
        }
    });
}

/// A node without a free descriptor cannot read the log that it holds. That is no
/// damage: the seal fails, nothing is decided, and the next one finds every row.
#[test]
fn a_log_that_cannot_be_opened_for_a_moment_is_not_damaged() {
    run(async {
        let fleet = Fleet::new();
        fleet.dead_lease("n0/g1", "n0:1", &["f1"]).await;
        let (follower, _) = counted(&fleet);
        for seq in 1..=4 {
            append(&follower, seq, 0, 10).await;
        }
        // One is left for the first, the second read, and so on: the state file
        // comes first, and then the batches.
        for free in 1..=5 {
            let (follower, disk) = counted(&fleet);
            let seal = SealReq {
                leader: "n0/g1".into(),
                epoch: 1,
            };
            // However long that lasts, it is no failure of the disk.
            follower.disk_grace_ms.store(0, Ordering::SeqCst);
            disk.descriptors.store(free, Ordering::SeqCst);
            for _ in 0..2 {
                assert!(follower.seal(&seal).await.is_err(), "{free}");
            }
            disk.descriptors.store(0, Ordering::SeqCst);
            let sealed = follower.seal(&seal).await.unwrap();
            assert_eq!((sealed.fragment_epoch, sealed.end), (1, 4), "{free}");
        }
    });
}

/// The disk of the follower fails for one path. Until the grace is over nothing
/// is decided and nothing is written, so the disk can come back with every row.
/// Then the recovery takes what can be read, and records the loss.
#[test]
#[allow(clippy::disallowed_methods)] // Reads the disk of a follower.
fn a_disk_that_fails_is_not_an_empty_one() {
    run(async {
        for (broken, kept) in [("state.json", 0), ("3-3.batch", 2), ("n0/g1", 0)] {
            for heals in [true, false] {
                let what = format!("{broken}, heals: {heals}");
                let fleet = Fleet::new();
                fleet.dead_lease("n0/g1", "n0:1", &["f1"]).await;
                fleet.dead_lease("f1/g1", "f1:1", &[]).await;
                fleet.expire("f1", u64::MAX / 2).await;
                // One file for each row.
                let writer = counted(&fleet).0;
                for seq in 1..=4 {
                    let entry = Entry {
                        seq,
                        cell: "c".into(),
                        cell_epoch: 1,
                        txid: seq,
                        bytes: page_row(seq),
                    };
                    let answer = writer.append(AppendReq {
                        leader: "n0/g1".into(),
                        epoch: 1,
                        truncate_to: 0,
                        entries: vec![entry],
                    });
                    assert!(answer.await.ok);
                }
                let state = fleet.disk("f1").join("peerlog/n0/g1/state.json");
                let before = std::fs::read(&state).unwrap();

                let (follower, disk) = counted(&fleet);
                let follower = Arc::new(follower);
                let address = ("f1".to_string(), follower.clone());
                fleet
                    .network
                    .0
                    .lock()
                    .unwrap()
                    .insert("f1:1".into(), address);
                *disk.broken.lock().unwrap() = Some(broken);
                let manager = fleet.manager("n2/g1");
                manager.ensure_recovered(Some("n0")).await.unwrap_err();
                assert!(!fleet.sealed("n0").await, "{what}");
                assert_eq!(std::fs::read(&state).unwrap(), before, "{what}");
                if heals {
                    *disk.broken.lock().unwrap() = None;
                } else {
                    follower.disk_grace_ms.store(0, Ordering::SeqCst);
                }
                manager.ensure_recovered(Some("n0")).await.unwrap();
                assert!(fleet.sealed("n0").await, "{what}");
                assert_eq!(fleet.losses().await.is_empty(), heals, "{what}");
                let kept = if heals { 4 } else { kept };
                assert_eq!(fleet.restorable("c").await.unwrap_or(0), kept, "{what}");
                if broken == "state.json" && !heals {
                    assert_eq!(std::fs::read(&state).unwrap(), before, "{what}");
                }
            }
        }
    });
}

/// A node that cannot look for the logs on its disk does not know that there is
/// none, and must not leave.
#[test]
fn a_disk_that_does_not_tell_its_logs_is_not_free_to_go() {
    run(async {
        let fleet = Fleet::new();
        fleet.dead_lease("n0/g1", "n0:1", &["f1"]).await;
        let (follower, disk) = counted(&fleet);
        assert_eq!(follower.open_sessions().unwrap(), [""; 0]);
        append(&follower, 1, 0, 10).await;
        let manager = fleet.manager("f1/g1");
        for broken in ["peerlog", "n0", "state.json"] {
            *disk.broken.lock().unwrap() = Some(broken);
            assert!(follower.open_sessions().is_err(), "{broken}");
            assert!(manager.last_copies(&follower).await.is_err(), "{broken}");
        }
        *disk.broken.lock().unwrap() = None;
        assert_eq!(follower.open_sessions().unwrap(), ["n0/g1"]);
    });
}

/// The pieces of a footer give the same rows as the whole, wherever they are cut.
#[test]
fn a_footer_is_read_in_pieces() {
    run(async {
        let fleet = Fleet::new();
        let entries: Vec<_> = (1..=40)
            .map(|txid| celld_ltx::bundle::BundleEntry {
                cell: format!("cell-{}", "x".repeat(txid as usize % 7)),
                cell_epoch: 1,
                txid,
                bytes: vec![1; 10],
            })
            .collect();
        let whole = celld_ltx::bundle::encode(&entries).unwrap();
        fleet.bucket.put("b", whole.clone()).await.unwrap();
        let expected = celld_ltx::bundle::decode_rows(&whole).unwrap();
        for piece in [1, 7, 45, 100, 1 << 20] {
            let reader = bundle_reader::FooterReader::open(&fleet.bucket, "b").await;
            let mut reader = reader.unwrap().unwrap().unwrap();
            assert_eq!(reader.data_len, 400);
            let mut rows = Vec::new();
            while let Some(some) = reader.next(&fleet.bucket, piece).await.unwrap() {
                rows.extend(some);
            }
            assert_eq!(rows, expected, "{piece}");
        }
        for (key, body) in [
            ("cut", whole[..whole.len() - 1].to_vec()),
            ("huge", [&[0xff; 4][..], b"CLB1"].concat()),
        ] {
            fleet.bucket.put(key, body).await.unwrap();
            let reader = bundle_reader::FooterReader::open(&fleet.bucket, key).await;
            assert!(reader.unwrap().unwrap().is_err(), "{key}");
        }
    });
}

/// Recover `n0`, whose log has bundles beside the tail, and take the follower
/// away with its disk when the first of them is in the layout of the cells.
async fn follower_leaves_during_the_fold(limit: u64) -> (anyhow::Result<()>, Result<u64, String>) {
    let (fleet, _, mut manager) = disturbed(&["f1"], |_, _| true).await;
    for seq in 1..=30 {
        fleet
            .bundle_at("n0/g1", seq, &format!("b{seq}"), &[1])
            .await;
    }
    let mut budget = scratch::Budget::from_env();
    budget.limit = limit;
    manager.scratch = Arc::new(budget);
    let leaves = async {
        while fleet.keys("cells/").await.is_empty() {
            crate::asyncrt::sleep(std::time::Duration::from_millis(1)).await;
        }
        fleet.network.0.lock().unwrap().remove("f1:1");
    };
    let (recovered, ()) = futures_util::join!(manager.recover("n0/g1"), leaves);
    assert_eq!(fleet.sealed("n0").await, recovered.is_ok());
    assert_eq!(fleet.losses().await, [""; 0]);
    (recovered, fleet.restorable("c").await)
}

/// The bundles of a large log take minutes to fold. A follower that is replaced
/// meanwhile has given its rows away before that.
#[test]
fn a_follower_may_leave_when_its_tail_is_copied() {
    run(async {
        let (recovered, rows) = follower_leaves_during_the_fold(1 << 40).await;
        recovered.unwrap();
        assert_eq!(rows, Ok(5));
        // Without room the rest is still with the follower. The pass fails, and
        // what this node has is in the bucket.
        let (recovered, rows) = follower_leaves_during_the_fold(SPOOL_BYTES).await;
        let error = recovered.unwrap_err();
        assert!(error.to_string().contains("undecided"), "{error:#}");
        assert_eq!(rows, Ok(1));
    });
}

/// A follower stops in the middle of its tail. The rows that it has returned are
/// folded behind the bundles before the pass fails, because they can be the only
/// copy now.
#[test]
fn the_rows_of_a_follower_that_stopped_are_kept() {
    run(async {
        let (fleet, _, manager) = disturbed(&["f1"], |nth, fleet| {
            if nth == 4 {
                fleet.network.0.lock().unwrap().remove("f1:1");
            }
            true
        })
        .await;
        fleet.bundle("n0/g1", "d", &[1, 2]).await;
        let error = manager.recover("n0/g1").await.unwrap_err();
        assert!(error.to_string().contains("undecided"), "{error:#}");
        assert!(!fleet.sealed("n0").await);
        assert_eq!(fleet.losses().await, [""; 0]);
        assert_eq!(fleet.restorable("c").await, Ok(3));
        assert_eq!(fleet.restorable("d").await, Ok(2));
    });
}

/// The parts of a tail that was copied come from the own disk and ask nobody. A
/// slow disk must not cost the claim, because the copy goes with it.
#[test]
fn the_claim_is_renewed_while_a_copy_is_folded() {
    run(async {
        let (fleet, _, manager) = disturbed(&["f1"], |_, _| true).await;
        claimed(&fleet, "n2", 0).await;
        let mut reader = TailReader::new("f1", "f1:1", "n0/g1", true);
        let mut beat = ClaimBeat::new();
        let first = reader
            .next(&manager, Some(&mut beat))
            .await
            .unwrap()
            .unwrap();
        let mut source = TailSource::new("f1", reader, first.unwrap(), 1, true);
        source.copy(&manager, &mut beat, 0).await.unwrap().unwrap();
        assert!(source.copied_bytes() > 0);

        claimed(&fleet, "n2", 20_000).await;
        beat.due_mono_ms = 0;
        let sizes = Sizes::of_window(1 << 20);
        let mut fold = RecoveryFold::new(&manager, Some(("n0/g1", beat)), sizes);
        fold.take_tail(&mut source).await.unwrap().unwrap();
        assert!(claim_age_ms(&fleet).await < 10_000);
    });
}

#[test]
fn a_disk_that_does_not_tell_its_free_space_costs_no_budget() {
    let mut budget = scratch::Budget::from_env();
    (budget.limit, budget.free) = (100, 0);
    let root = tempfile::tempdir().unwrap();
    assert!(budget.take(60, 0, &root.path().join("absent")).is_err());
    assert!(budget.take(100, 0, root.path()).is_ok());
}

/// The disk of `n2`, whose session `n2/g0` led a log that the follower `f1` had,
/// and was killed. `f1` never comes back.
struct Crashed {
    fleet: Fleet,
}

impl Crashed {
    /// The bucket has the first two rows of `c`, and the disk the rows 1 to 5.
    async fn new() -> Self {
        let fleet = Fleet::new();
        fleet.dead_lease("n2/g0", "n2:1", &["f1"]).await;
        fleet.dead_lease("f1/g1", "f1:1", &[]).await;
        fleet.foreign("c", &[(1, 2)]).await;
        let crashed = Self { fleet };
        crashed.owner("c", "n2", 1).await;
        crashed.files("c", 1, 1..=5);
        let before = crashed.fleet.manager("n2/g0");
        before.ltx.session_disk.begin("n2/g0");
        crashed
    }

    async fn owner(&self, cell: &str, node: &str, epoch: u64) {
        let body = serde_json::json!({ "node": node, "epoch": epoch });
        let key = format!("cells/{cell}/own.json");
        let body = serde_json::to_vec(&body).unwrap();
        self.fleet.bucket.put(&key, body).await.unwrap();
    }

    fn file(&self, cell: &str, epoch: u64, name: &str) -> PathBuf {
        let directory = format!("cells-n2/{cell}/ltx/e{epoch}/.db.sqlite-litestream/ltx/0");
        self.fleet.disk(&directory).join(name)
    }

    #[allow(clippy::disallowed_methods)] // Writes the disk of a node that is not there.
    fn files(&self, cell: &str, epoch: u64, txids: std::ops::RangeInclusive<u64>) {
        for txid in txids {
            let path = self.file(cell, epoch, &format!("{txid:016x}-{txid:016x}.ltx"));
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, page_row(txid)).unwrap();
        }
    }

    /// Start `session` on the disk of `n2`, in a moment or after the grace.
    async fn recovers(&self, session: &str, waited: bool) -> anyhow::Result<()> {
        let mut manager = self.fleet.manager("n2/g1");
        manager.session = session.into();
        manager.node = split_node(session).into();
        if !waited {
            manager.assumed_silence_ms = 0;
        }
        manager.ensure_predecessors_recovered().await
    }
}

/// The process ended, and the machine ran on. The disk has every row that was
/// acknowledged, so nobody has to wait for the follower.
#[test]
#[allow(clippy::disallowed_methods)] // Leaves a file of a cut write.
fn a_node_that_was_killed_finds_its_rows_on_its_own_disk() {
    run(async {
        let crashed = Crashed::new().await;
        // A write that the kill has cut never got its name.
        std::fs::write(
            crashed.file("c", 1, "0000000000000006-0000000000000006.ltx.tmp"),
            b"cut",
        )
        .unwrap();
        // A facet lies at the name of its cell.
        crashed.files("c/f", 1, 1..=3);
        crashed.recovers("n2/g1", false).await.unwrap();
        assert!(crashed.fleet.sealed("n2").await);
        assert_eq!(crashed.fleet.losses().await, [""; 0]);
        assert_eq!(crashed.fleet.restorable("c").await, Ok(5));
        assert_eq!(crashed.fleet.restorable("c/f").await, Ok(3));
        // From now on the disk belongs to the new session.
        let session = crashed.fleet.manager("n2/g2").ltx.session_disk.read();
        assert_eq!(session.unwrap().session, "n2/g1");
    });
}

/// A disk that proves nothing: the rows that it has are kept, the follower gets
/// its time, and the loss is on record.
#[test]
#[allow(clippy::disallowed_methods)] // Damages the disk of a node that is not there.
fn an_own_disk_without_a_proof_gives_its_rows_and_the_loss_is_recorded() {
    run(async {
        for (what, kept) in [
            ("no session", 5),
            ("another session", 5),
            ("another boot", 5),
            ("a damaged row", 3),
            ("a missing row", 3),
            ("a stopped cell", 5),
            ("no disk", 2),
        ] {
            let crashed = Crashed::new().await;
            let disk = crashed.fleet.disk("cells-n2");
            let session = disk.join("session.json");
            let row = crashed.file("c", 1, "0000000000000004-0000000000000004.ltx");
            match what {
                "no session" => std::fs::remove_file(&session).unwrap(),
                "another session" => {
                    let before = crashed.fleet.manager("n2/g9");
                    before.ltx.session_disk.begin("n2/g9");
                }
                "another boot" => {
                    let text = std::fs::read(&session).unwrap();
                    let mut text: serde_json::Value = serde_json::from_slice(&text).unwrap();
                    text["boot"] = "another".into();
                    std::fs::write(&session, text.to_string()).unwrap();
                }
                "a damaged row" => std::fs::write(&row, b"damaged").unwrap(),
                "a missing row" => std::fs::remove_file(&row).unwrap(),
                "a stopped cell" => {
                    crashed.owner("gone", "n2", 1).await;
                    let before = crashed.fleet.manager("n2/g0");
                    before.ltx.session_disk.begin("n2/g0");
                    before
                        .ltx
                        .session_disk
                        .stopped(crate::session_disk::Stopped {
                            cell: "gone".into(),
                            epoch: 1,
                            through: 7,
                        });
                }
                _ => std::fs::remove_dir_all(&disk).unwrap(),
            }
            let waits = crashed.recovers("n2/g1", false).await.unwrap_err();
            assert!(waits.to_string().contains("undecided"), "{what}: {waits:#}");
            assert_eq!(crashed.fleet.losses().await, [""; 0], "{what}");
            crashed.recovers("n2/g1", true).await.unwrap();
            assert_eq!(
                crashed.fleet.losses().await,
                ["log/n2/g0.e1.loss.json"],
                "{what}"
            );
            assert_eq!(crashed.fleet.restorable("c").await, Ok(kept), "{what}");
            let (loss, _) = crashed
                .fleet
                .bucket
                .get("log/n2/g0.e1.loss.json")
                .await
                .unwrap()
                .unwrap();
            let loss: serde_json::Value = serde_json::from_slice(&loss).unwrap();
            assert_eq!(loss["own_disk_rows"], kept - 2, "{what}");
        }
    });
}

/// Another node has recovered the log without this disk, and sealed it with a
/// loss. The rows here still go to the cells that nobody has taken since.
#[test]
fn the_own_disk_gives_its_rows_to_a_log_that_another_node_gave_up() {
    run(async {
        for proof in [true, false] {
            let crashed = Crashed::new().await;
            for (cell, owner, epoch) in [("taken", "n3", 2), ("c/f", "n2", 1)] {
                crashed.files(cell, 1, 1..=3);
                if cell == "taken" {
                    crashed.owner(cell, owner, epoch).await;
                }
            }
            let other = crashed.fleet.manager("n3/g1");
            other.ensure_recovered(Some("n2")).await.unwrap();
            assert!(crashed.fleet.sealed("n2").await);
            assert_eq!(crashed.fleet.restorable("c").await, Ok(2));

            if !proof {
                let before = crashed.fleet.manager("n2/g9");
                before.ltx.session_disk.begin("n2/g9");
            }
            // This node has seen the log sealed, and is about to take the cell.
            let seen = other.ownership.read_owner("c").await.unwrap().unwrap();
            crashed.recovers("n2/g1", false).await.unwrap();
            let guard = celld_logic::CasGuard::Match(seen.etag);
            let taken = other.ownership.cas_owner("c", guard, 2).await.unwrap();
            assert_eq!(taken, celld_logic::CasOutcome::Rejected);
            let owner = other.ownership.read_owner("c").await.unwrap().unwrap();
            assert_eq!((owner.node.as_deref(), owner.epoch), (Some("n2"), 1));
            assert!(crashed.fleet.sealed("n2").await);
            assert_eq!(crashed.fleet.restorable("c").await, Ok(5));
            assert_eq!(crashed.fleet.restorable("c/f").await, Ok(3));
            let keys = crashed.fleet.keys("cells/taken/ltx/").await;
            assert_eq!(keys, [""; 0]);
            let key = "log/n2/g0.e1.loss.json";
            let (loss, _) = crashed.fleet.bucket.get(key).await.unwrap().unwrap();
            let loss: serde_json::Value = serde_json::from_slice(&loss).unwrap();
            // `taken` lacks rows, so the disk is not the whole answer.
            assert_eq!(loss["own_disk_complete"], false);
            assert_eq!(loss["own_disk_rows"], 6);
            assert_eq!(loss["own_disk_left"][0]["cell"], "taken");
            assert_eq!(loss["own_disk_left"][0]["last_txid"], 3);
            let cases = crashed.fleet.cases().await;
            assert!(
                cases.contains(&"taken LogEpochLost Possible ?-3".into()),
                "{cases:?}"
            );
        }
    });
}

/// The boot ends after it has opened the log again. Whoever takes a cell now waits,
/// another node can seal the log once more, and the next boot still gives its rows.
/// The record of the loss never says less than before.
#[test]
fn a_boot_that_ends_after_it_opened_the_log_again_loses_nothing() {
    run(async {
        for stranger_seals in [true, false] {
            let crashed = Crashed::new().await;
            let other = crashed.fleet.manager("n3/g1");
            other.ensure_recovered(Some("n2")).await.unwrap();
            let possible = ["c LogEpochLost Possible 2-?"];
            assert_eq!(crashed.fleet.cases().await, possible);
            let reopened = |age_ms: u64| {
                let fleet = &crashed.fleet;
                async move {
                    let folded = read_record(&fleet.bucket, "n2").await.unwrap().unwrap();
                    let then = crate::ownership_store::now_ms() - age_ms;
                    let open = log_tier::reopen_recovery(&folded.record, "n2", then).unwrap();
                    let (wire, acks) = (&folded.wire, folded.may_have_fleet_acks);
                    let written =
                        write_dead_record(&fleet.bucket, "n2/g0", wire, &open, acks, &folded.token);
                    assert!(written.await.unwrap().is_some());
                }
            };
            reopened(0).await;
            let waits = std::time::Duration::from_secs(1);
            let takeover = other.ensure_recovered(Some("n2"));
            let takeover = crate::asyncrt::timeout(waits, takeover).await;
            assert!(!matches!(takeover, Ok(Ok(()))), "a takeover did not wait");
            if stranger_seals {
                // The claim is stale by now.
                let (bytes, _) = (crashed.fleet.bucket.get(&lease_key("n2")).await)
                    .unwrap()
                    .unwrap();
                let mut lease: NodeLeaseWire = serde_json::from_slice(&bytes).unwrap();
                lease.log.as_mut().unwrap().claimed_ms = Some(1);
                let body = serde_json::to_vec(&lease).unwrap();
                crashed
                    .fleet
                    .bucket
                    .put(&lease_key("n2"), body)
                    .await
                    .unwrap();
                other.ensure_recovered(Some("n2")).await.unwrap();
                assert!(crashed.fleet.sealed("n2").await);
            }
            crashed.recovers("n2/g1", true).await.unwrap();
            assert!(crashed.fleet.sealed("n2").await);
            assert_eq!(crashed.fleet.restorable("c").await, Ok(5));
            assert_eq!(crashed.fleet.losses().await, ["log/n2/g0.e1.loss.json"]);
            assert_eq!(crashed.fleet.cases().await, [""; 0]);
            // A boot after that finds nothing to add, and takes nothing back.
            crashed.recovers("n2/g2", true).await.unwrap();
            assert_eq!(crashed.fleet.restorable("c").await, Ok(5));
        }
    });
}

/// A stopped cell is no gap when its rows arrived since, or lie here. A cell
/// that went on elsewhere with all its rows is none either.
#[test]
fn a_cell_that_left_nothing_behind_does_not_spoil_the_own_disk() {
    run(async {
        let crashed = Crashed::new().await;
        let before = crashed.fleet.manager("n2/g0");
        before.ltx.session_disk.begin("n2/g0");
        for (cell, through) in [("arrived", 2), ("c", 5)] {
            before
                .ltx
                .session_disk
                .stopped(crate::session_disk::Stopped {
                    cell: cell.into(),
                    epoch: 1,
                    through,
                });
        }
        crashed.owner("given", "n3", 2).await;
        for cell in ["arrived", "given"] {
            crashed.fleet.foreign(cell, &[(1, 2)]).await;
        }
        crashed.files("given", 1, 1..=2);
        crashed.recovers("n2/g1", false).await.unwrap();
        assert_eq!(crashed.fleet.losses().await, [""; 0]);
        assert_eq!(crashed.fleet.restorable("c").await, Ok(5));
    });
}

/// Epoch GC has deleted an epoch that a later one replaced. The files that the killed node
/// left of it are no rows that anybody lacks.
#[test]
fn files_of_an_epoch_that_epoch_gc_deleted_do_not_spoil_the_own_disk() {
    run(async {
        let crashed = Crashed::new().await;
        crashed.owner("woken", "n2", 3).await;
        crashed.files("woken", 1, 1..=3);
        let mark = br#"{"retired_below":3,"replaced_below":0}"#;
        let key = "cells/woken/ltx/retired.json";
        crashed.fleet.bucket.put(key, mark.to_vec()).await.unwrap();
        crashed.recovers("n2/g1", false).await.unwrap();
        assert_eq!(crashed.fleet.losses().await, [""; 0]);
        assert_eq!(crashed.fleet.restorable("c").await, Ok(5));
    });
}

/// The record names another node, or a later epoch, and the bucket lacks rows.
/// They are not added to a cell that went on, and are not passed over in
/// silence. A cell that was released since has no other rows.
#[test]
fn rows_of_a_cell_that_went_on_are_a_loss_and_no_upload() {
    run(async {
        for (owner, epoch, taken) in [
            ("n3", 2, false),
            ("n3", 1, false),
            ("n2", 2, false),
            ("", 1, true),
        ] {
            let what = format!("{owner} at {epoch}");
            let crashed = Crashed::new().await;
            crashed.owner("moved", owner, epoch).await;
            crashed.files("moved", 1, 1..=3);
            let first = crashed.recovers("n2/g1", false).await;
            assert_eq!(first.is_ok(), taken, "{what}: {first:?}");
            if !taken {
                crashed.recovers("n2/g1", true).await.unwrap();
            }
            assert_eq!(crashed.fleet.losses().await.is_empty(), taken, "{what}");
            let keys = crashed.fleet.keys("cells/moved/ltx/").await;
            assert_eq!(keys.is_empty(), !taken, "{what}: {keys:?}");
            assert_eq!(crashed.fleet.restorable("c").await, Ok(5), "{what}");
        }
    });
}

/// The name of a node can change on the same disk. The disk names its session.
#[test]
fn a_node_with_a_new_name_recovers_the_last_session_of_its_disk() {
    run(async {
        let crashed = Crashed::new().await;
        crashed.recovers("n9/g1", false).await.unwrap();
        assert!(crashed.fleet.sealed("n2").await);
        assert_eq!(crashed.fleet.losses().await, [""; 0]);
        assert_eq!(crashed.fleet.restorable("c").await, Ok(5));
    });
}

/// The setting makes the wait for a silent follower longer, and never shorter.
#[test]
fn the_grace_of_a_follower_can_only_be_raised() {
    run(async {
        for (setting, waits) in [(0, false), (1_000, false), (3_600_000, true)] {
            let fleet = Fleet::new();
            fleet.dead_lease("n0/g1", "n0:1", &["f1"]).await;
            fleet.dead_lease("f1/g1", "f1:1", &[]).await;
            let mut manager = fleet.manager("n2/g1");
            assert_eq!(manager.member_grace_ms(), 20_000);
            manager.follower_grace_ms = setting;
            // Silent for a minute, and its lease over for longer.
            manager.assumed_silence_ms = 60_000;
            let recovered = manager.ensure_recovered(Some("n0")).await;
            assert_eq!(recovered.is_err(), waits, "{setting}: {recovered:?}");
            assert_eq!(fleet.losses().await.is_empty(), waits, "{setting}");
        }
    });
}

/// The tail of the follower is on this node when the bucket fails, and the
/// follower leaves. The next pass has everything that it needs.
#[test]
fn a_pass_that_fails_after_the_copy_does_not_need_the_follower_again() {
    run(async {
        let (fleet, network, manager) = disturbed(&["f1"], |_, _| true).await;
        // The bundles are read after the copy.
        let bundle = "log/n0/g1/bundle/e1-1.ltxb";
        fleet.bucket.put(bundle, b"damaged".to_vec()).await.unwrap();
        manager.ensure_recovered(Some("n0")).await.unwrap_err();
        assert_eq!(network.parts(), [0, 1, 2, 3, 4]);
        assert!(manager.scratch.used() > 0);

        fleet.network.0.lock().unwrap().clear();
        // A second failure costs nothing either.
        manager.ensure_recovered(Some("n0")).await.unwrap_err();
        fleet.bucket.delete(bundle).await.unwrap();
        manager.ensure_recovered(Some("n0")).await.unwrap();
        assert!(fleet.sealed("n0").await);
        assert_eq!(fleet.restorable("c").await, Ok(5));
        assert_eq!(fleet.losses().await, [""; 0]);
        assert_eq!(
            network.asked.lock().unwrap().len(),
            6,
            "nobody was asked again"
        );
        // The disk is free again.
        assert_eq!(manager.scratch.used(), 0);
    });
}

/// The copy counts against the disk of all recoveries, so it goes when another
/// node recovers the log, or when the log has another epoch.
#[test]
fn a_copy_of_a_tail_goes_when_this_node_has_no_use_for_it() {
    run(async {
        for what in ["sealed", "claimed", "lost beat", "epoch"] {
            let (fleet, _, manager) = disturbed(&["f1"], |_, _| true).await;
            let bundle = "log/n0/g1/bundle/e1-1.ltxb";
            fleet.bucket.put(bundle, b"damaged".to_vec()).await.unwrap();
            manager.ensure_recovered(Some("n0")).await.unwrap_err();
            manager.drop_old_tail_copies().await;
            assert!(
                manager.scratch.used() > 0,
                "{what}: this node still has the claim"
            );
            match what {
                "sealed" => {
                    fleet.bucket.delete(bundle).await.unwrap();
                    claimed(&fleet, "n3", 60_000).await;
                    fleet
                        .manager("n3/g1")
                        .ensure_recovered(Some("n0"))
                        .await
                        .unwrap();
                    assert!(fleet.sealed("n0").await);
                    manager.drop_old_tail_copies().await;
                }
                "claimed" => {
                    claimed(&fleet, "n3", 0).await;
                    manager.drop_old_tail_copies().await;
                }
                "lost beat" => {
                    claimed(&fleet, "n3", 0).await;
                    let mut beat = ClaimBeat::new();
                    beat.due_mono_ms = 0;
                    manager.beat_claim("n0/g1", &mut beat).await.unwrap_err();
                }
                _ => {
                    let copy = manager.tail_copies.lock().unwrap().remove("n0/g1").unwrap();
                    let mut copy = Arc::into_inner(copy).unwrap();
                    copy.epoch = 7;
                    let copy = Arc::new(copy);
                    manager
                        .tail_copies
                        .lock()
                        .unwrap()
                        .insert("n0/g1".into(), copy);
                    fleet.bucket.delete(bundle).await.unwrap();
                    manager.ensure_recovered(Some("n0")).await.unwrap();
                    assert_eq!(fleet.restorable("c").await, Ok(5));
                }
            }
            assert_eq!(manager.scratch.used(), 0, "{what}");
        }
    });
}

/// One read of the copy takes longer than a heartbeat may wait.
#[test]
fn the_claim_is_renewed_during_a_slow_read_of_a_copy() {
    struct Slow(celld_ltx::HostFile);
    impl celld_ltx::HostFileIo for Slow {
        fn write_all(&mut self, bytes: &[u8]) -> std::io::Result<()> {
            self.0.write_all(bytes)
        }
        fn read_exact_at(&mut self, offset: u64, len: usize) -> std::io::Result<Vec<u8>> {
            std::thread::sleep(RECOVERY_HEARTBEAT + std::time::Duration::from_secs(1));
            self.0.read_exact_at(offset, len)
        }
        fn sync_all(&mut self) -> std::io::Result<()> {
            self.0.sync_all()
        }
        fn file_len(&mut self) -> std::io::Result<u64> {
            self.0.file_len()
        }
    }
    run(async {
        let (fleet, _, manager) = disturbed(&["f1"], |_, _| true).await;
        claimed(&fleet, "n2", 0).await;
        let mut reader = TailReader::new("f1", "f1:1", "n0/g1", true);
        let mut beat = ClaimBeat::new();
        let first = reader.next(&manager, Some(&mut beat)).await.unwrap();
        let mut source = TailSource::new("f1", reader, first.unwrap().unwrap(), 1, true);
        source.copy(&manager, &mut beat, 0).await.unwrap().unwrap();
        let scratch = source.scratch.as_mut().unwrap();
        scratch.map_file_for_test(|file| celld_ltx::HostFile::from_io(Slow(file)));

        claimed(&fleet, "n2", 20_000).await;
        beat.due_mono_ms = 0;
        source
            .next(&manager, Some(&mut beat))
            .await
            .unwrap()
            .unwrap();
        assert!(claim_age_ms(&fleet).await < 10_000);
    });
}

/// A follower on a slow disk with ten rows of `n0/g1`, each in a file of its own,
/// and a runtime with one worker, as on a small node.
#[allow(clippy::disallowed_methods)] // The test has a runtime of its own.
fn on_one_worker<F: std::future::Future<Output = ()> + Send + 'static>(
    test: impl FnOnce(Arc<FollowerStore>, Arc<CountingDisk>) -> F + Send + 'static,
) {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async move {
        let fleet = Fleet::new();
        fleet.dead_lease("n0/g1", "n0:1", &["f1"]).await;
        let (follower, disk) = counted(&fleet);
        for seq in 1..=10 {
            append(&follower, seq, 0, 1024).await;
        }
        tokio::spawn(test(Arc::new(follower), disk)).await.unwrap();
    });
}

fn seal_of_n0() -> SealReq {
    SealReq {
        leader: "n0/g1".into(),
        epoch: 1,
    }
}

/// The proof of a large log must not stop what else the thread serves.
#[test]
#[allow(clippy::disallowed_methods)] // The test has a runtime of its own.
fn a_seal_leaves_the_thread_to_other_requests() {
    on_one_worker(|follower, disk| async move {
        disk.slow_ms.store(50, Ordering::SeqCst);
        let served = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let count = served.clone();
        let others = tokio::spawn(async move {
            loop {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                count.fetch_add(1, Ordering::SeqCst);
            }
        });
        follower.seal(&seal_of_n0()).await.unwrap();
        let served = served.load(Ordering::SeqCst);
        others.abort();
        assert!(served > 5, "{served} in half a second");
    });
}

/// The node that asked has given up and asks again. The proof goes on meanwhile,
/// and its answer is the one for both.
#[test]
#[allow(clippy::disallowed_methods)] // The test has a runtime of its own.
fn a_repeated_seal_takes_the_proof_that_runs() {
    on_one_worker(|follower, disk| async move {
        let whole = 10 * 1024;
        let read = |disk: &CountingDisk| disk.bytes.swap(0, Ordering::SeqCst);
        read(&disk);
        disk.slow_ms.store(30, Ordering::SeqCst);
        let seals = (0..3).map(|_| {
            let follower = follower.clone();
            tokio::spawn(async move { follower.seal(&seal_of_n0()).await.unwrap() })
        });
        for sealed in futures_util::future::join_all(seals).await {
            let sealed = sealed.unwrap();
            assert_eq!((sealed.fragment_epoch, sealed.end), (1, 10));
        }
        let bytes = read(&disk);
        assert!((whole..2 * whole).contains(&bytes), "{bytes}");

        // One that comes later proves the disk anew.
        follower.seal(&seal_of_n0()).await.unwrap();
        assert!(read(&disk) >= whole);

        // Unless nobody has heard the answer, and then only once.
        (follower.proofs.lock().unwrap().values_mut()).for_each(|proof| proof.unheard = true);
        follower.seal(&seal_of_n0()).await.unwrap();
        assert_eq!(read(&disk), 0);
        follower.seal(&seal_of_n0()).await.unwrap();
        assert!(read(&disk) >= whole);
    });
}

/// A cell that is packed whenever a bundle comes would have its rows on the followers for
/// ever. After five bundles without it, it goes up by itself.
#[test]
fn a_cell_that_no_bundle_takes_goes_up_by_itself() {
    run(async {
        let Leader {
            fleet,
            manager,
            shipper,
        } = Leader::new(&["f1"]).await;
        let manager = Arc::new(manager);
        let ltx = manager.ltx.clone();
        let _registration = ltx.register_durability(manager.clone());
        ltx.activate(crate::replication::ActivationOptions {
            cell: "c",
            epoch: 1,
            fresh: true,
            took_over: false,
            resume_local: false,
            prior: None,
        })
        .await
        .unwrap();
        let connection = rusqlite::Connection::open(ltx.db_path("c", 1)).unwrap();
        let write = |sql| {
            connection.execute_batch(sql).unwrap();
            let ltx = ltx.clone();
            crate::asyncrt::spawn(async move { ltx.await_durable("c", 1, 0).await })
        };
        let seconds = |count| crate::asyncrt::sleep(std::time::Duration::from_secs(count));
        write("CREATE TABLE t (value)").await.unwrap().unwrap();
        seconds(5).await;
        let bundles = fleet.keys("log/n0/g1/bundle/").await;
        assert!(!bundles.is_empty(), "no bundle has the cell");
        assert_eq!(fleet.keys("cells/c/").await, [""; 0]);

        // A bundle comes every two seconds.
        let packing = ltx.hold_packing("c", 1);
        write("INSERT INTO t VALUES (1)").detach();
        seconds(13).await;
        assert_eq!(fleet.keys("log/n0/g1/bundle/").await, bundles);
        drop(packing);
        seconds(3).await;
        assert_ne!(fleet.keys("cells/c/").await, [""; 0]);
        assert!(shipper.is_active(), "without followers each cell goes up");
    });
}

/// The bundle loop looks whether it may flush, reads the rows from the disk, and
/// uploads them. A stop can begin between the first and the last. The bundle then
/// lands after the look at the bucket that allows the seal, and before the lease
/// write that carries it, so its rows are acknowledged and nobody reads them.
#[test]
fn a_stop_does_not_seal_the_log_over_a_flush_that_has_begun() {
    run(async {
        let leader = Leader::new(&["f1"]).await;
        leader.shipper.degrade("no follower answers");
        let manager = &leader.manager;
        let flush = manager.begin_flush().unwrap();

        let (stopped, credited) = tokio::join!(
            crate::asyncrt::timeout(
                std::time::Duration::from_secs(6),
                manager.close_gracefully()
            ),
            async {
                // The renewal that carries the seal is slower than the upload.
                for _ in 0..40 {
                    if manager.ownership.own_log().unwrap().state == "sealed" {
                        break;
                    }
                    crate::asyncrt::sleep(std::time::Duration::from_millis(100)).await;
                }
                manager
                    .put_bundle(vec![celld_ltx::bundle::BundleEntry {
                        cell: "c".into(),
                        cell_epoch: 1,
                        txid: 1,
                        bytes: row(1, 1),
                    }])
                    .await
            }
        );
        drop((stopped, flush));
        let bucket = &leader.fleet.bucket;
        let (bytes, _) = bucket.get(&lease_key("n0")).await.unwrap().unwrap();
        let mut lease: NodeLeaseWire = serde_json::from_slice(&bytes).unwrap();
        (lease.log, lease.expires_ms) = (manager.ownership.own_log(), 1);
        let body = serde_json::to_vec(&lease).unwrap();
        bucket.put(&lease_key("n0"), body).await.unwrap();

        assert!(credited, "the row is acknowledged");
        let successor = leader.fleet.manager("n2/g1");
        successor.ensure_recovered(Some("n0")).await.unwrap();
        assert_eq!(leader.fleet.restorable("c").await, Ok(1));
        assert!(manager.begin_flush().is_none(), "the log closes");
    });
}

/// A part of its own log in the bucket is damaged. It says no more what it held, so any
/// cell can lack rows. When only one row lies outside of it, its cell is named.
/// The record says that all is done, so nobody looks at the bundle again. A process that
/// is killed before that must not leave a record without a case.
#[test]
fn the_case_of_a_bundle_is_there_before_its_record() {
    run(async {
        let s3 = crate::test_s3::S3::serve().await;
        let fleet = Fleet {
            bucket: Arc::new(s3.open()),
            ..Fleet::new()
        };
        let manager = fleet.manager("n0/g1");
        s3.misbehave(|call| match call.key.starts_with("losses/") {
            true => crate::test_s3::Fault::Hold,
            false => crate::test_s3::Fault::None,
        });
        let row = celld_ltx::bundle::BundleRow {
            cell: "c".into(),
            cell_epoch: 1,
            txid: 3,
            offset: 1 << 20,
            len: 9,
        };
        let key = "log/n0/g1/bundle/e1-00000002.ltxb";
        let killed = manager.declare_overrun(key, std::slice::from_ref(&row));
        let time = std::time::Duration::from_secs(2);
        assert!(crate::asyncrt::timeout(time, killed).await.is_err());
        assert_eq!(s3.keys("log/"), [""; 0]);

        s3.behave();
        let next = fleet.manager("n0/g1");
        next.declare_overrun(key, &[row]).await.unwrap();
        assert_eq!(fleet.cases().await, ["c BundleUnreadable Possible ?-?"]);
        assert_eq!(s3.keys("log/").len(), 1);
    });
}

#[test]
fn a_bundle_that_cannot_be_read_back_is_a_case() {
    run(async {
        let leader = Leader::new(&["f1"]).await;
        let (fleet, manager) = (&leader.fleet, &leader.manager);
        let damaged = "log/n0/g1/bundle/e1-00000001.ltxb";
        let bytes = b"damaged".to_vec();
        fleet.bucket.put(damaged, bytes).await.unwrap();
        for _ in 0..2 {
            assert!(!manager.has_uncovered_bundle_rows().await.unwrap());
            assert_eq!(fleet.cases().await, ["- BundleUnreadable Possible ?-?"]);
        }
        fleet.foreign("c", &[(1, 1), (2, 2)]).await;
        let row = celld_ltx::bundle::BundleRow {
            cell: "c".into(),
            cell_epoch: 1,
            txid: 3,
            offset: 1 << 20,
            len: 9,
        };
        let key = "log/n0/g1/bundle/e1-00000002.ltxb";
        manager.declare_overrun(key, &[row]).await.unwrap();
        let both = [
            "- BundleUnreadable Possible ?-?",
            "c BundleUnreadable Possible 2-?",
        ];
        assert_eq!(fleet.cases().await, both);
    });
}
