use celld_sim::known::excused;
use celld_sim::{run, Faults, Memory, Mutation, Operator, Outcome, SimConfig};

/// How many runs the long tests make at once.
const THREADS: usize = 4;

#[test]
fn calm_fleet_serves_every_request_and_breaks_nothing() {
    for seed in 0..20 {
        let outcome = run(seed, &SimConfig::calm());
        assert!(outcome.passed(), "seed {seed}: {outcome:?}");
        assert!(outcome.halts.is_empty(), "seed {seed}");
        // The audit killed the fleet; only the fresh node is left, and it
        // restored every cell from the bucket.
        assert_eq!(outcome.authoritative, ["n3"], "seed {seed}");
        assert!(
            outcome.stats.restored >= 6,
            "seed {seed}: {:?}",
            outcome.stats
        );
        // With no faults every request is answered, and the run did real
        // work: if nothing was acknowledged, the checks had nothing to see.
        assert_eq!(
            outcome.stats.answered, outcome.stats.requests,
            "seed {seed}"
        );
        assert!(outcome.stats.acked_writes > 100, "seed {seed}: {outcome:?}");
        // Clients pick a random ingress, so most requests run on a node
        // that is not their ingress.
        assert!(
            outcome.stats.forwarded > outcome.stats.requests / 2,
            "seed {seed}: {:?}",
            outcome.stats
        );
        // Handlers' calls left through the gate, Worker requests borrowed
        // resident isolates, and alarms fired.
        assert!(
            outcome.stats.effects > 20,
            "seed {seed}: {:?}",
            outcome.stats
        );
        assert!(
            outcome.stats.workers_resident > 20,
            "seed {seed}: {:?}",
            outcome.stats
        );
        assert!(
            outcome.stats.alarms_fired > 5,
            "seed {seed}: {:?}",
            outcome.stats
        );
    }
}

#[test]
fn a_full_fleet_makes_room_for_a_new_cell() {
    // Two slots for three cells, and a refusal that takes longer than the
    // interval of the load samples. Each new sample sent the placement back to
    // the peer that had just refused it, so the third cell was refused for
    // ever and no idle resident ever left for it.
    let config = SimConfig {
        nodes: 2,
        cells: 3,
        max_resident: 1,
        max_activations: 1,
        store_latency_ms: (300, 300),
        alarm_probability: 0.0,
        websocket_probability: 0.0,
        effect_probability: 0.0,
        worker_probability: 0.0,
        operator: Operator::default(),
        ..SimConfig::calm()
    };
    let outcome = run(0, &config);
    assert!(outcome.passed(), "{:?}", outcome.violations);
}

#[test]
fn crashes_and_pauses_lose_no_acknowledged_write() {
    // Processes die, some with their disks, or stall past their leases, and
    // other nodes take their cells over and restore them from the bucket.
    // Every restore must hold every write a client was told succeeded,
    // whether the bucket proved it or, in the fleet posture, the followers.
    let (mut restored, mut fleet_proofs, mut log_recoveries) = (0, 0, 0);
    let (mut retried_recoveries, mut failed) = (0, 0);
    let mut judge = Judge::default();
    for (seed, fleet) in (0..20).flat_map(|seed| [(seed, false), (seed, true)]) {
        let config = SimConfig {
            fleet,
            ..crashing_and_pausing()
        };
        let outcome = run(seed, &config);
        let name = if fleet { "crashes-fleet" } else { "crashes" };
        judge.check(seed, name, &config, &outcome);
        if !outcome.passed() {
            // A known core bug, as `crashing_and_pausing` describes.
            failed += 1;
            continue;
        }
        assert!(
            outcome.stats.crashes > 0,
            "seed {seed}: {:?}",
            outcome.stats
        );
        assert!(
            outcome.stats.acked_writes > 100,
            "seed {seed}: {:?}",
            outcome.stats
        );
        restored += outcome.stats.restored;
        fleet_proofs += outcome.stats.fleet_proofs;
        log_recoveries += outcome.stats.log_recoveries;
        retried_recoveries += outcome
            .coverage
            .get(&("recovering_owner_log", "waiting_owner_log_recovery"))
            .copied()
            .unwrap_or(0);
    }
    judge.finish();
    // Most runs must pass: a run a known bug stopped early proves nothing
    // about lost writes.
    assert!(failed <= 4, "{failed} of 40 runs failed on a known bug");
    // Takeovers happened, so the lost-write check had restores to judge;
    // followers proved writes, and dead leaders' logs were recovered.
    assert!(restored > 100, "only {restored} restores from the bucket");
    assert!(fleet_proofs > 1_000, "only {fleet_proofs} fleet proofs");
    assert!(log_recoveries > 20, "only {log_recoveries} log recoveries");
    // A recovery failed and the cell waited to retry it.
    assert!(retried_recoveries > 0, "no failed log recovery");
}

#[test]
fn a_bucket_slower_than_the_lease_never_grants_authority() {
    // A lease write that takes longer than the TTL lands already expired.
    // The core must notice and keep retrying, never believing it holds a
    // lease that peers already consider dead. With nothing held, there is
    // nothing to fence, so no node halts either, and nothing is served.
    // That breaks no safety property, but the liveness checks must say so:
    // a fleet that serves nothing is not working.
    let config = SimConfig {
        store_latency_ms: (1_600, 1_600),
        ..SimConfig::calm()
    };
    let outcome = run(7, &config);
    assert_eq!(outcome.panic, None);
    let kinds: Vec<_> = outcome.violations.iter().map(|v| v.kind).collect();
    // Every cell, once in the probe and once in the audit.
    assert_eq!(kinds, ["liveness"; 12], "{:?}", outcome.violations);
    assert!(outcome.authoritative.is_empty());
    assert!(outcome.halts.is_empty());
    assert_eq!(outcome.stats.answered, 0);
    assert_eq!(outcome.stats.acked_writes, 0);
}

#[test]
fn a_seed_replays_exactly() {
    for config in [SimConfig::calm(), SimConfig::crashing(6.0)] {
        let traced = SimConfig {
            trace: true,
            ..config.clone()
        };
        for seed in [0, 1, 17, 12_345] {
            let first = run(seed, &config);
            assert_eq!(first.trace_hash, run(seed, &config).trace_hash);
            // Tracing only records; it must not change the schedule.
            assert_eq!(first.trace_hash, run(seed, &traced).trace_hash);
        }
        // And the seed matters: a different seed draws a different run.
        assert_ne!(run(0, &config).trace_hash, run(1, &config).trace_hash);
    }
}

#[test]
fn a_swarm_seed_replays_its_configuration_and_its_run() {
    // In a swarm the seed also draws the configuration, so one number
    // still reproduces a failure.
    for seed in [0, 3, 1_562] {
        let first = run(seed, &SimConfig::swarm(seed));
        assert_eq!(
            first.trace_hash,
            run(seed, &SimConfig::swarm(seed)).trace_hash
        );
    }
    let shapes: std::collections::BTreeSet<_> = (0..20)
        .map(|seed| {
            let config = SimConfig::swarm(seed);
            (
                config.nodes,
                config.cells,
                config.ttl_ms,
                config.max_resident,
            )
        })
        .collect();
    assert!(shapes.len() > 10, "swarm barely varies: {shapes:?}");
}

/// The crashing fleet, whose processes also pause past their leases: an
/// owner that wakes up not knowing it lost its cells. Of its first 300
/// seeds, two read stale after a suspend (192 and 236), and two stop on the
/// known `is firing an alarm while not resident` (9 and 224): a paused owner
/// wakes, fires a stale alarm, and its ownership read fails while the
/// handler's re-arm waits on its arm gate.
/// It opens no WebSockets: a pause can reset a cell, and a reset of a cell
/// holding one trips a known core invariant.
fn crashing_and_pausing() -> SimConfig {
    let base = SimConfig::crashing(6.0);
    SimConfig {
        websocket_probability: 0.0,
        faults: Faults {
            pauses: 6.0,
            max_pause_ms: 2 * base.ttl_ms,
            suspend_probability: 0.3,
            ..base.faults.clone()
        },
        ..base
    }
}

#[test]
fn a_rolling_update_of_pods_without_a_disk_loses_nothing() {
    // Production: a new name and an empty disk for every pod, one at a time.
    // Each old pod drains, so not even a declared loss may forgive a write.
    let (mut replaced, mut acked, mut proofs) = (0, 0, 0);
    for seed in 0..12 {
        let mut config = SimConfig::rollout(seed);
        config.operator.killed = 0.0;
        let outcome = run(seed, &config);
        assert_eq!(excused(&config, &outcome), Ok(()), "seed {seed}");
        replaced += outcome.stats.replaced;
        acked += outcome.stats.acked_writes;
        proofs += outcome.stats.fleet_proofs;
    }
    assert!(replaced > 60, "only {replaced} pods were replaced");
    assert!(acked > 5_000, "only {acked} writes were acknowledged");
    assert!(proofs > 500, "only {proofs} proofs came from the fleet");
}

/// The store needs up to six seconds for a request now and then, and applies
/// renewals that nobody waits for any more. A lease of ten seconds outlasts that.
#[test]
fn a_slow_store_ends_no_pod() {
    let mut late = 0;
    for seed in 0..60 {
        let config = SimConfig {
            ttl_ms: 10_000,
            ..SimConfig::rollout(seed).slow_store()
        };
        let outcome = run(seed, &config);
        assert_eq!(outcome.halts, [""; 0], "seed {seed}");
        assert_eq!(excused(&config, &outcome), Ok(()), "seed {seed}");
        late += outcome.stats.late_renewals;
    }
    assert!(late > 20, "only {late} renewals landed late");
}

/// A rolling update of `nodes` pods, one old pod away before its new one
/// starts. Returns the pods replaced and the longest wait at a readiness gate.
fn update(nodes: usize, memory: Memory) -> (u64, u64) {
    let (mut replaced, mut longest) = (0, 0);
    for seed in 0..12 {
        let rollout = SimConfig::rollout(seed);
        let config = SimConfig {
            nodes,
            memory: Some(memory),
            operator: Operator {
                surge: false,
                pod_start_ms: (500, 3_000),
                ..rollout.operator.clone()
            },
            ..rollout
        };
        let outcome = run(seed, &config);
        assert_eq!(excused(&config, &outcome), Ok(()), "seed {seed}");
        assert_eq!(outcome.stats.fleet_losses, 0, "seed {seed}");
        replaced += outcome.stats.replaced;
        longest = longest.max(outcome.stats.longest_gate_ms);
    }
    (replaced, longest)
}

#[test]
fn a_new_pod_does_not_wait_for_the_page_cache_of_its_neighbours() {
    let memory = Memory {
        page_cache: true,
        ..Memory::with_room(8)
    };
    for nodes in [2, 3, 5] {
        let (replaced, longest) = update(nodes, memory);
        assert!(longest < 30_000, "{nodes} nodes: waited {longest} ms");
        assert!(replaced > 60, "{nodes} nodes: only {replaced} replaced");
    }
}

#[test]
fn a_new_pod_of_a_pair_does_not_wait_for_a_full_neighbour() {
    for room in [1, 3] {
        let (replaced, longest) = update(2, Memory::with_room(room));
        assert!(longest < 30_000, "room {room}: waited {longest} ms");
        assert!(replaced > 60, "room {room}: only {replaced} replaced");
    }
}

#[test]
fn a_node_that_drains_while_it_swaps_loses_nothing() {
    // The swap stop proves nothing, so a drain that starts between the two
    // halves of a swap has to prove the cell before it releases the record
    // (4750da3). The swarm needs 100,000 seeds to meet that moment.
    let config = SimConfig {
        nodes: 3,
        cells: 8,
        fleet: true,
        max_resident: 8,
        websocket_probability: 0.0,
        alarm_probability: 0.0,
        request_gap_ms: (2, 20),
        operator: Operator {
            deploys: 240.0,
            drains: 12.0,
            ..Operator::default()
        },
        ..SimConfig::crashing(0.0)
    };
    for seed in 0..80 {
        let outcome = run(seed, &config);
        let hits = outcome.violations.iter().chain(&outcome.watched);
        let broken: Vec<_> = hits.filter(|v| v.kind != "claim-during-shutdown").collect();
        assert!(broken.is_empty(), "seed {seed}: {broken:?}");
    }
}

/// Judges each run and fails once, at the end, with every failure that no
/// documented bug explains.
#[derive(Default)]
struct Judge {
    new: Vec<String>,
}

impl Judge {
    fn check(&mut self, seed: u64, name: &str, config: &SimConfig, outcome: &Outcome) {
        if let Err(new) = excused(config, outcome) {
            self.new.push(format!("{name} {seed}: {new}"));
        }
    }

    fn finish(self) {
        assert!(self.new.is_empty(), "{:#?}", self.new);
    }
}

/// Chaos with true clocks: no skew, no steps, no suspends.
fn chaos_with_true_clocks() -> SimConfig {
    let chaos = SimConfig::chaos();
    SimConfig {
        faults: Faults {
            max_skew_ms: 0,
            clock_steps: 0.0,
            suspend_probability: 0.0,
            ..chaos.faults.clone()
        },
        ..chaos
    }
}

#[test]
fn every_fault_at_once_breaks_nothing_but_the_known_core_bugs() {
    // Chaos runs every fault together, and once more with true clocks, so
    // no stale read is excused; the swarm draws a different mix and fleet
    // shape per seed. All must break no property, and the faults must
    // actually have happened, or the runs proved nothing.
    let configs = (0..20)
        .map(|seed| (seed, "chaos", SimConfig::chaos()))
        .chain((0..10).map(|seed| (seed, "true-clocks", chaos_with_true_clocks())))
        .chain((0..40).map(|seed| (seed, "swarm", SimConfig::swarm(seed))));
    let mut judge = Judge::default();
    let (mut clean, mut total) = (0, 0);
    let mut faulted = celld_sim::Stats::default();
    let mut entered = std::collections::BTreeSet::new();
    for (seed, name, config) in configs {
        let outcome = run(seed, &config);
        entered.extend(outcome.coverage.keys().map(|(_, to)| *to));
        judge.check(seed, name, &config, &outcome);
        total += 1;
        clean += u32::from(outcome.passed());
        faulted.pauses += outcome.stats.pauses;
        faulted.partitions += outcome.stats.partitions;
        faulted.store_failures += outcome.stats.store_failures;
        faulted.crashes += outcome.stats.crashes;
        faulted.cancelled += outcome.stats.cancelled;
        faulted.evicted += outcome.stats.evicted;
        faulted.drains += outcome.stats.drains;
        faulted.handed_off += outcome.stats.handed_off;
        faulted.resumed += outcome.stats.resumed;
        faulted.sockets += outcome.stats.sockets;
        faulted.deploys += outcome.stats.deploys;
        faulted.alarms_fired += outcome.stats.alarms_fired;
        faulted.alarms_proven += outcome.stats.alarms_proven;
        faulted.wake_hints += outcome.stats.wake_hints;
        faulted.shedding_samples += outcome.stats.shedding_samples;
        faulted.errors += outcome.stats.errors;
    }
    judge.finish();
    // Most seeds run to the end and through the liveness audit.
    assert!(
        clean * 4 > total * 3,
        "only {clean} of {total} seeds ran clean"
    );
    assert!(faulted.pauses > 20, "{faulted:?}");
    assert!(faulted.partitions > 10, "{faulted:?}");
    assert!(faulted.store_failures > 500, "{faulted:?}");
    assert!(faulted.crashes > 10, "{faulted:?}");
    // So did the operator's work: clients gave up, cells were evicted,
    // drained nodes handed cells to their peers, and preserved nodes'
    // replacements resumed databases in place, handlers opened WebSockets,
    // nodes moved their cells onto new application generations, alarms
    // fired, wake scans hinted cells whose alarms came due, nodes over
    // their memory ceiling shed cells, and handlers answered with errors.
    assert!(faulted.cancelled > 500, "{faulted:?}");
    assert!(faulted.evicted > 20, "{faulted:?}");
    assert!(faulted.drains > 10, "{faulted:?}");
    assert!(faulted.handed_off > 20, "{faulted:?}");
    assert!(faulted.resumed > 10, "{faulted:?}");
    assert!(faulted.sockets > 20, "{faulted:?}");
    assert!(faulted.deploys > 20, "{faulted:?}");
    assert!(faulted.alarms_fired > 100, "{faulted:?}");
    // Most handler commits were proven, so `lost-handler-write` had
    // something to judge.
    assert!(
        faulted.alarms_proven * 2 > faulted.alarms_fired,
        "{faulted:?}"
    );
    assert!(faulted.wake_hints > 100, "{faulted:?}");
    assert!(faulted.shedding_samples > 100, "{faulted:?}");
    assert!(faulted.errors > 100, "{faulted:?}");
    // And between them, the cores went through every phase a cell has, so
    // every check had each phase to judge. A failed log recovery is too rare
    // here; the crash test covers it.
    let never: Vec<&str> = celld_sim::coverage::PHASES
        .into_iter()
        .filter(|phase| *phase != "waiting_owner_log_recovery" && !entered.contains(phase))
        .collect();
    assert!(never.is_empty(), "phases never entered: {never:?}");
    // And `coverage::name` names no phase outside the list, which this
    // check would otherwise never ask about.
    let unlisted: Vec<&str> = (entered.iter().copied())
        .filter(|phase| !celld_sim::coverage::PHASES.contains(phase))
        .collect();
    assert!(
        unlisted.is_empty(),
        "phases missing from PHASES: {unlisted:?}"
    );
}

/// A rollout behind a slow bucket. Between the pods that go for good, others are told
/// to leave, and the operator takes that back, sometimes too late.
fn taken_back(seed: u64) -> SimConfig {
    let rollout = SimConfig::rollout(seed).slow_store();
    SimConfig {
        operator: Operator {
            drains: 6.0,
            stays: 1.0,
            ..rollout.operator.clone()
        },
        ..rollout
    }
}

/// A node that stays after all loses no write and no request, and its log takes the
/// acknowledgements of its followers again.
#[test]
fn a_shutdown_that_is_taken_back_loses_nothing() {
    let (mut stays, mut late) = (0, 0);
    for seed in 0..40 {
        let config = taken_back(seed);
        let outcome = run(seed, &config);
        assert_eq!(excused(&config, &outcome), Ok(()), "seed {seed}");
        let stuck = outcome.watched.iter().find(|v| v.kind == "reopen-stuck");
        assert!(stuck.is_none(), "seed {seed}: {stuck:?}");
        stays += outcome.stats.stays;
        late += outcome.stats.late_stays;
    }
    assert!(
        stays > 40 && late > 5,
        "{stays} taken back, {late} too late"
    );
}

/// A rollout behind a slow bucket whose control plane asks each pod first, and takes
/// half of them away with their disks once they said that they can go.
fn asked_first(seed: u64) -> SimConfig {
    let rollout = SimConfig::rollout(seed).slow_store();
    SimConfig {
        operator: Operator {
            asked: 1.0,
            ..rollout.operator.clone()
        },
        ..rollout
    }
}

/// A node that says that it can go is not needed any more, and one that nobody takes
/// away works on.
#[test]
fn a_node_that_said_that_it_can_go_is_not_missed() {
    let (mut left, mut stays) = (0, 0);
    for seed in 0..40 {
        let config = asked_first(seed);
        let outcome = run(seed, &config);
        assert_eq!(excused(&config, &outcome), Ok(()), "seed {seed}");
        let stuck = outcome.watched.iter().find(|v| v.kind == "reopen-stuck");
        assert!(stuck.is_none(), "seed {seed}: {stuck:?}");
        left += outcome.stats.left;
        stays += outcome.stats.left_stays;
    }
    assert!(left > 40 && stays > 5, "{left} left, {stays} opened again");
}

/// The replacement of a process in place opens its databases without a look at the
/// owner records. If the clock of a peer is ahead, that peer can have taken a cell
/// before the replacement renewed the lease. It is one run in some hundreds, so these
/// are pinned: if a change of the core moves them, look for others.
#[test]
fn a_replacement_in_place_loses_writes_when_a_clock_is_wrong() {
    for (seed, ttl_ms) in [(328, 5_000), (1_121, 5_000), (1_620, 5_000)] {
        let config = SimConfig {
            fleet: true,
            ttl_ms,
            duration_ms: 60_000,
            chaos_ms: 45_000,
            websocket_probability: 0.0,
            faults: Faults {
                max_skew_ms: 1_000,
                crashes: 4.0,
                partitions: 4.0,
                max_partition_ms: 2 * ttl_ms,
                ..Faults::default()
            },
            operator: Operator {
                preserves: 6.0,
                ..Operator::default()
            },
            ..SimConfig::calm()
        };
        let outcome = run(seed, &config);
        assert_eq!(excused(&config, &outcome), Ok(()), "seed {seed}");
        for kind in ["late-ack", "lost-write"] {
            let hit = outcome.violations.iter().any(|v| v.kind == kind);
            assert!(hit, "seed {seed} has no {kind}");
        }
    }
}

/// These runs have wrong clocks and replacements in place, and a bug that has nothing
/// to do with either loses a write in them.
#[test]
fn a_fault_that_a_run_allows_does_not_excuse_another_bug() {
    for (mutation, seeds) in [
        (Mutation::StaleRestore, [80, 114, 197]),
        (Mutation::NewestBase, [84, 195, 197]),
        (Mutation::SkipLogRecovery, [3, 8, 69]),
    ] {
        for seed in seeds {
            let config = SimConfig {
                mutation: Some(mutation),
                ..SimConfig::swarm(seed)
            };
            let outcome = run(seed, &config);
            assert!(outcome.stats.resumed > 0 && config.fleet, "seed {seed}");
            let lost = (outcome.violations.iter()).any(|v| v.kind == "lost-write");
            assert!(lost, "{mutation:?} loses nothing in seed {seed}");
            let excuse = excused(&config, &outcome);
            assert!(excuse.is_err(), "{mutation:?} is excused in seed {seed}");
        }
    }
}

/// Transactions of many megabytes on small nodes.
fn large_uploads() -> SimConfig {
    SimConfig {
        large_uploads: 0.3,
        duration_ms: 90_000,
        ..SimConfig::calm()
    }
}

/// A fleet without a fault, in which one write in a hundred takes long to pack.
fn packings() -> SimConfig {
    SimConfig {
        packings: 0.01,
        fleet: true,
        duration_ms: 90_000,
        ..SimConfig::calm()
    }
}

/// The log packs a large write beside its rounds, so the small writes of the other cells
/// have their proofs in time.
#[test]
fn a_large_write_that_is_packed_holds_back_no_other_cell() {
    let (mut beside, mut passed_over) = (0, 0);
    for seed in 0..40 {
        let outcome = run(seed, &packings());
        assert!(outcome.passed(), "seed {seed}: {:?}", outcome.violations);
        beside += outcome.stats.packed_beside;
        passed_over += outcome.stats.passed_over;
    }
    assert!(beside > 100 && passed_over > 100, "{beside} {passed_over}");
}

/// A write waits for longer than one budget while its upload moves, and gives up when it
/// does not. Nothing that was acknowledged is lost by either, also when nodes end.
#[test]
fn a_large_upload_is_waited_for_while_it_moves() {
    let (mut long, mut refused) = (0, 0);
    let crashing = SimConfig {
        faults: SimConfig::crashing(4.0).faults,
        chaos_ms: 45_000,
        ..large_uploads()
    };
    for (seed, config) in (0..60).map(|seed| {
        (
            seed,
            if seed % 2 == 0 {
                large_uploads()
            } else {
                crashing.clone()
            },
        )
    }) {
        let outcome = run(seed, &config);
        assert!(outcome.passed(), "seed {seed}: {:?}", outcome.violations);
        long += outcome.stats.long_proofs;
        refused += outcome.stats.refused_parts;
    }
    assert!(long > 50 && refused > 50, "{long} {refused}");
}

/// Cells that wait for the places of others, whose uploads all move, are served late, and
/// so is one whose handler throws between two large uploads of its own.
#[test]
fn the_probe_waits_for_large_uploads_that_move() {
    for seed in [30842003530, 30842006990, 30842007473, 30842007827] {
        let config = SimConfig {
            large_uploads: 0.2,
            ..SimConfig::swarm(seed)
        };
        let outcome = run(seed, &config);
        assert_eq!(excused(&config, &outcome), Ok(()), "seed {seed}");
        assert!(outcome.stats.longer_probes > 0, "seed {seed} needs no time");
    }
}

/// Both nodes sleep past their leases, one of them until the probe begins, and their
/// machines start them again half a minute later. In the second run a moving upload holds
/// the last place besides.
#[test]
fn the_probe_waits_for_nodes_that_slept_past_their_leases() {
    let pair = SimConfig {
        fleet: true,
        nodes: 2,
        ..SimConfig::swarm(30835022976)
    };
    let uploads = SimConfig {
        large_uploads: 0.2,
        ..SimConfig::swarm(31042003615)
    };
    for (seed, config) in [(30835022976, pair), (31042003615, uploads)] {
        let outcome = run(seed, &config);
        assert_eq!(excused(&config, &outcome), Ok(()), "seed {seed}");
    }
}

/// More time hides no bug: the probe went on in these runs, for uploads or for a node that
/// slept past its lease, and still finds what nobody serves. The same run without the bug
/// passes.
#[test]
fn a_probe_that_goes_on_still_finds_what_nobody_serves() {
    let uploads = |seed| SimConfig {
        large_uploads: 0.2,
        ..SimConfig::swarm(seed)
    };
    let pauses = || SimConfig {
        nodes: 2,
        ttl_ms: 5_000,
        duration_ms: 30_000,
        chaos_ms: 30_000,
        faults: Faults {
            pauses: 20.0,
            max_pause_ms: 30_000,
            ..Faults::default()
        },
        ..SimConfig::calm()
    };
    let (unserved, unfired) = ("liveness", "alarm-not-fired");
    for (mutation, kind, seed, base) in [
        (
            Mutation::CleanupRetriesUnreadable,
            unserved,
            30843008386,
            uploads(30843008386),
        ),
        (
            Mutation::AlarmsUnreported,
            unfired,
            30842027369,
            uploads(30842027369),
        ),
        (Mutation::RejectClaims, unserved, 18, pauses()),
        (Mutation::AlarmsUnreported, unfired, 20, pauses()),
    ] {
        assert_eq!(excused(&base, &run(seed, &base)), Ok(()), "seed {seed}");
        let planted = SimConfig {
            mutation: Some(mutation),
            ..base
        };
        let outcome = run(seed, &planted);
        assert!(outcome.stats.longer_probes > 0, "seed {seed}: no more time");
        let found = outcome.violations.iter().any(|v| v.kind == kind);
        assert!(found, "seed {seed}: {mutation:?} is not found");
    }
}

/// The clock of an owner is set back after it wrote its lease, and a peer takes a cell
/// from it while the lease still runs by that clock.
#[test]
fn a_clock_that_is_set_back_explains_a_stale_read() {
    let mut config = SimConfig::swarm(30813060495);
    // A shutdown that is taken back is a run of its own, and has no stale read.
    config.operator.stays = 0.0;
    config.operator.asked = 0.0;
    let outcome = run(30813060495, &config);
    let stale = (outcome.violations.iter()).any(|v| v.kind == "stale-read");
    assert!(stale, "the run has no stale read any more");
    assert_eq!(excused(&config, &outcome), Ok(()));
}

/// Clocks that are set back do not excuse an owner that trusts its lease for too long.
#[test]
fn a_clock_that_is_set_back_hides_no_lease_held_too_long() {
    let config = SimConfig {
        mutation: Some(Mutation::SlowMonoClock),
        faults: Faults {
            clock_steps: 4.0,
            max_clock_step_ms: 3_000,
            max_skew_ms: 1_000,
            partitions: 3.0,
            max_partition_ms: 15_000,
            ..Faults::default()
        },
        ..SimConfig::calm()
    };
    let found = (0..20).filter(|seed| {
        let outcome = run(*seed, &config);
        let mut stale = outcome.violations.iter().filter(|v| v.kind == "stale-read");
        stale.any(|v| v.cause.is_none())
    });
    assert!(found.count() > 3);
}

/// The kinds that `mutation` must cause and that did not fire in 40 seeds of
/// a fleet in which the same seed does not fire them without it.
fn uncaught(mutation: Mutation) -> Vec<&'static str> {
    // Every kind listed must fire, so each check is pinned by a bug.
    let expected: &[&str] = match mutation {
        Mutation::IgnoreCasGuard => &["two-writers"],
        Mutation::PhantomClaim => &["unclaimed-runtime"],
        Mutation::SkipPublish => &["local-without-runtime"],
        Mutation::AckBeforeUpload => &["ack-before-durable", "read-before-durable"],
        Mutation::StaleRestore => &["lost-write"],
        Mutation::ReadsBypassGate => &["read-before-durable"],
        Mutation::BlindVerify => &["late-ack", "unverified-ack"],
        Mutation::RejectClaims => &["liveness"],
        Mutation::TornRestore => &["torn-restore"],
        Mutation::StaleEpoch => &["epoch-reused"],
        Mutation::SlowMonoClock => &["stale-read"],
        Mutation::StaleRegistry => &["evicted-but-serving"],
        Mutation::PhantomSocketClose => &["evicted-pinned"],
        Mutation::LostWakeEntry => &["uncovered-alarm", "crash-uncovered-alarm"],
        Mutation::AlarmsUnreported => &["alarm-not-fired"],
        Mutation::SkipLogRecovery => &["lost-write"],
        Mutation::FollowerIgnoresSeal => &["late-ack"],
        Mutation::ErrorsBypassGate => &["read-before-durable"],
        Mutation::FollowerCorrupts => &["unverified-ack", "fleet-proof-unbacked"],
        Mutation::AcceptUnclaimed => &["unclaimed-handoff"],
        Mutation::RetireUnproven => &["alarm-undiscoverable", "rearm-undiscoverable"],
        Mutation::StaleSnapshot => &["lost-write"],
        Mutation::GcUnlisted => &["base-deleted"],
        Mutation::CollectUnretired => &["alarm-undiscoverable"],
        Mutation::CreditAfterSeal => &["bundle-credit-unheld"],
        Mutation::ReopenUntiered | Mutation::UnmarkUntiered => &["lost-write"],
        Mutation::LossWithoutWaiting => &["unjustified-loss"],
        Mutation::CreditBeforeActivation => &["credit-before-activation"],
        Mutation::GcUncovered => &["bundle-deleted-uncovered"],
        Mutation::NewestBase => &["lost-write"],
        Mutation::GcChainHead => &["unrestorable"],
        Mutation::IgnoreDrainToken => &["donors-overlap"],
        Mutation::GateReadsReleasedClaim => &["ready-stuck"],
        Mutation::GateForgetsTheLease => &["ready-stuck"],
        Mutation::GateStopsAsking => &["ready-stuck"],
        Mutation::DropLeaseRetry => &["zombie-process"],
        Mutation::AlarmClockAhead => &["alarm-not-due"],
        Mutation::LostFetchRelease => &["unresolved"],
        Mutation::KeepConsumedAlarm => &["alarm-call-repeated"],
        Mutation::LinkByCut => &["torn-restore"],
        Mutation::CopyNamesItsEpoch => &["unrestorable"],
        Mutation::WriteTakenForNone => &["lost-write"],
        Mutation::LostAlarmAbort => &["alarm-copies"],
        Mutation::CleanupRetriesUnreadable => &["liveness"],
        Mutation::LostRelease => &["release-not-written"],
        Mutation::LeaveLastCopy => &["loss-after-kill"],
        Mutation::LeaveLiveLeader => &["rollout-loss"],
        Mutation::StayUntold => &["evicted-while-waiting"],
        Mutation::StayForgetsAlarms => &["alarm-not-fired"],
        Mutation::StayAfterClose | Mutation::LeftForGood => &["reopen-stuck"],
        Mutation::LeaveUnmarksEarly => &["lost-write"],
        Mutation::ForgetLogStamp => &["fenced-by-itself"],
        Mutation::FlushWhileClosing => &["sealed-over-bundle"],
        Mutation::RequestLostInEviction => &["evicted-while-waiting", "request-lost"],
        Mutation::KeepWakeEntries => &["wake-loop"],
        Mutation::SleepingAlarmLost | Mutation::ReleasedAlarmLost => &["alarm-late"],
        Mutation::EntryUnconfirmed => &["alarm-without-entry"],
        Mutation::IdleClockAhead => &["slept-early"],
        Mutation::SleepClosesSockets => &["socket-forgotten"],
        Mutation::DrainWindowOver => &["cut-in-window"],
        Mutation::BackgroundUnreported => &["work-cut-by-sleep"],
        Mutation::DeadCodeCalls | Mutation::DeadCallWithoutEpoch => &["dead-call"],
        Mutation::MailboxLost => &["request-lost"],
        Mutation::StopGivesUp => &["request-lost"],
        Mutation::StopWaitsForTurn => &["evictions-held-by-a-turn"],
        Mutation::PlaceNotReturned | Mutation::IdleForgotten => &["idle-not-evicted"],
        Mutation::RepeatedPartMoves | Mutation::LaterWriteMoves => &["proof-without-progress"],
        Mutation::RoundWaitsForTheLargest => &["refused-beside-a-packing"],
        Mutation::LaterWritesCredited => &["fleet-proof-unbacked"],
        Mutation::PassedOverCounts => &["bundle-credit-unheld"],
        Mutation::BundleWaitsForThePacking => &["only-on-the-nodes"],
    };
    let base = match mutation {
        // Only a drain closes a socket and then evicts its cell.
        Mutation::PhantomSocketClose => SimConfig {
            websocket_probability: 0.05,
            operator: Operator {
                drains: 6.0,
                ..SimConfig::calm().operator
            },
            ..SimConfig::calm()
        },
        // Only a drain or a rebalance offers cells to peers.
        Mutation::AcceptUnclaimed => SimConfig {
            operator: Operator {
                drains: 6.0,
                ..SimConfig::calm().operator
            },
            ..SimConfig::calm()
        },
        // Only the fleet posture has a log to recover or seal.
        Mutation::SkipLogRecovery
        | Mutation::FollowerIgnoresSeal
        | Mutation::FollowerCorrupts
        | Mutation::LossWithoutWaiting
        | Mutation::GcUncovered => SimConfig {
            fleet: true,
            ..crashing_and_pausing()
        },
        // An early credit is read only if its leader dies before the
        // activation's lease write applies: slow bucket calls hold
        // that write open, and crashes end leaders.
        Mutation::CreditBeforeActivation => SimConfig {
            fleet: true,
            websocket_probability: 0.0,
            faults: Faults {
                crashes: 10.0,
                store_spike_probability: 0.3,
                store_spike_ms: 3_000,
                ..SimConfig::crashing(6.0).faults
            },
            ..SimConfig::crashing(6.0)
        },
        // Only a shipper whose follower is cut off reopens its log, and
        // the rows below the new fragments are lost only if the leader
        // dies before a bundle covers them: lost bucket calls stall the
        // bundle loop, and crashes end leaders.
        Mutation::ReopenUntiered => SimConfig {
            ttl_ms: 3_000,
            fleet: true,
            websocket_probability: 0.0,
            faults: Faults {
                crashes: 6.0,
                partitions: 6.0,
                max_partition_ms: 6_000,
                store_lost_request: 0.1,
                ..Faults::default()
            },
            ..SimConfig::crashing(0.0)
        },
        // Only a pair has nobody to recruit, and the follower must be down
        // while its leader dies with rows that no bundle covers.
        Mutation::UnmarkUntiered => SimConfig {
            nodes: 2,
            ttl_ms: 3_000,
            fleet: true,
            websocket_probability: 0.0,
            faults: Faults {
                crashes: 12.0,
                partitions: 6.0,
                max_partition_ms: 6_000,
                store_lost_request: 0.2,
                ..Faults::default()
            },
            ..SimConfig::crashing(0.0)
        },
        // Only a bundle that lands after recovery sealed its session
        // credits late: a leader suspended past its lease wakes before
        // it notices, with its peer's recovery already done.
        Mutation::CreditAfterSeal => SimConfig {
            nodes: 2,
            cells: 4,
            ttl_ms: 2_000,
            fleet: true,
            websocket_probability: 0.0,
            faults: Faults {
                pauses: 20.0,
                max_pause_ms: 4_000,
                suspend_probability: 1.0,
                ..Faults::default()
            },
            ..SimConfig::crashing(0.0)
        },
        // A stale snapshot loses writes only once its cell has moved
        // away and back: rebalances move cells, and a full node evicts.
        Mutation::StaleSnapshot => SimConfig {
            operator: Operator {
                rebalances: 14.0,
                ..SimConfig::calm().operator
            },
            max_resident: 2,
            sticky_eviction: true,
            ..crashing_and_pausing()
        },
        // Only a fleet that runs epoch GC deletes prefixes, and only an
        // epoch that has uploaded nothing yet is not its chain's base:
        // one a snapshot or a restore opened, with no write since. A
        // full node evicts often, so cells reopen often, and few
        // requests write, so a reopened epoch stays empty for a while.
        Mutation::GcUnlisted => SimConfig {
            write_probability: 0.2,
            epoch_gc_grace_ms: Some(0),
            sticky_eviction: true,
            max_resident: 2,
            ..crashing_and_pausing()
        },
        // Only drains that overlap contend for the token.
        Mutation::IgnoreDrainToken => SimConfig {
            nodes: 4,
            operator: Operator {
                drains: 12.0,
                ..SimConfig::calm().operator
            },
            ..SimConfig::calm()
        },
        // Only a fleet with a balancer runs the readiness gate, and only
        // a process that starts after another's drain reads its claim.
        Mutation::GateReadsReleasedClaim | Mutation::GateStopsAsking => SimConfig {
            operator: Operator {
                drains: 6.0,
                rebalances: 6.0,
                ..SimConfig::calm().operator
            },
            ..crashing_and_pausing()
        },
        // Only a donor that crashes leaves a claim behind. A handler that lasts keeps
        // it in its drain, and with few drains nobody takes the claim over.
        Mutation::GateForgetsTheLease => SimConfig {
            duration_ms: 90_000,
            long_handlers: 1.0,
            max_handler_ms: 10_000,
            faults: Faults {
                crashes: 30.0,
                ..SimConfig::crashing(6.0).faults
            },
            operator: Operator {
                drains: 1.0,
                rebalances: 6.0,
                ..SimConfig::calm().operator
            },
            ..SimConfig::crashing(6.0)
        },
        // Only a paged restore continues a chain.
        Mutation::NewestBase => SimConfig {
            paged: 1.0,
            ..crashing_and_pausing()
        },
        // And only a chain whose fill completed lets epoch GC plan over
        // it: cells move often, and each move pages the next epoch.
        Mutation::GcChainHead => SimConfig {
            paged: 1.0,
            epoch_gc_grace_ms: Some(0),
            sticky_eviction: true,
            ..crashing_and_pausing()
        },
        // Only a process whose first lease write fails retries it.
        Mutation::DropLeaseRetry => SimConfig {
            faults: Faults {
                store_definite: 0.2,
                ..crashing_and_pausing().faults
            },
            ..crashing_and_pausing()
        },
        // Only a handler that throws answers with an error.
        Mutation::ErrorsBypassGate => SimConfig {
            error_probability: 0.2,
            ..crashing_and_pausing()
        },
        // A full node evicts often, and few requests write. So a cell opens again and
        // again from the copy on this node, and somebody writes to it in the end.
        Mutation::CopyNamesItsEpoch | Mutation::WriteTakenForNone => SimConfig {
            paged: 1.0,
            max_resident: 2,
            sticky_eviction: true,
            write_probability: 0.2,
            fleet: true,
            ..SimConfig::crashing(0.5)
        },
        // Three owners overlap: the second restores before the last upload of
        // the first arrives, the third pages in with it, and the second then
        // uploads as many writes of its own.
        Mutation::LinkByCut => SimConfig {
            nodes: 4,
            cells: 3,
            ttl_ms: 2_000,
            paged: 0.5,
            websocket_probability: 0.0,
            alarm_probability: 0.0,
            faults: Faults {
                pauses: 30.0,
                max_pause_ms: 6_000,
                suspend_probability: 0.5,
                store_spike_probability: 0.2,
                store_spike_ms: 4_000,
                store_lost_response: 0.05,
                ..Faults::default()
            },
            ..SimConfig::crashing(0.0)
        },
        // Only a reset during a handler gives the firing up, and the
        // other copy runs only if the first one is still waiting.
        Mutation::LostAlarmAbort => SimConfig {
            alarm_probability: 0.3,
            long_alarms: 0.5,
            websocket_probability: 0.0,
            faults: Faults {
                store_lost_request: 0.1,
                store_definite: 0.1,
                ..Faults::default()
            },
            ..SimConfig::crashing(0.0)
        },
        // Only a failed start leaves a cleanup.
        Mutation::CleanupRetriesUnreadable => SimConfig {
            websocket_probability: 0.0,
            faults: Faults {
                cold_start_failures: 0.3,
                unreadable_cleanups: 0.5,
                ..Faults::default()
            },
            ..SimConfig::crashing(0.0)
        },
        // The check wants a run without a fault.
        Mutation::LostRelease => SimConfig {
            operator: Operator {
                release: 1.0,
                ..SimConfig::calm().operator
            },
            ..SimConfig::calm()
        },
        // The next pod has to go before the lease of the dead one is over.
        Mutation::LeaveLastCopy => {
            let rollout = SimConfig::rollout(0);
            SimConfig {
                nodes: 2,
                operator: Operator {
                    killed: 0.5,
                    pod_start_ms: (500, 3_000),
                    ..rollout.operator.clone()
                },
                ..rollout
            }
        }
        // The leader of a pair has rows that only its follower holds while the
        // bucket is slow, and a slow bucket ends its lease as well.
        Mutation::LeaveLiveLeader => {
            let rollout = SimConfig::rollout(0).slow_store();
            SimConfig {
                nodes: 2,
                ttl_ms: 10_000,
                operator: Operator {
                    pod_start_ms: (500, 3_000),
                    ..rollout.operator.clone()
                },
                faults: Faults {
                    store_spike_probability: 0.15,
                    store_spike_ms: 12_000,
                    ..rollout.faults.clone()
                },
                ..rollout
            }
        }
        Mutation::StayUntold | Mutation::StayForgetsAlarms | Mutation::StayAfterClose => {
            taken_back(0)
        }
        Mutation::LeftForGood => asked_first(0),
        // The rows of a pair are for a while on the other node alone, and nodes die.
        Mutation::LeaveUnmarksEarly => {
            let asked = asked_first(0);
            SimConfig {
                nodes: 2,
                ttl_ms: 10_000,
                operator: Operator {
                    pod_start_ms: (500, 3_000),
                    killed: 0.5,
                    ..asked.operator.clone()
                },
                faults: Faults {
                    crashes: 1.0,
                    store_spike_probability: 0.15,
                    store_spike_ms: 12_000,
                    ..asked.faults.clone()
                },
                ..asked
            }
        }
        // Only a slow store applies a renewal after its attempt has ended.
        Mutation::ForgetLogStamp => SimConfig {
            ttl_ms: 10_000,
            ..SimConfig::rollout(0).slow_store()
        },
        // Only a node that keeps its cells while it stops can take a write after
        // it has decided to seal, and only when the lease write with the seal
        // fails does a flush of the bundle loop come before it.
        Mutation::FlushWhileClosing => SimConfig {
            nodes: 3,
            cells: 4,
            fleet: true,
            alarm_probability: 0.3,
            faults: Faults {
                store_definite: 0.3,
                ..Faults::default()
            },
            operator: Operator {
                preserves: 8.0,
                ..SimConfig::calm().operator
            },
            ..SimConfig::calm()
        },
        // Each of these needs a cell that sleeps.
        Mutation::RequestLostInEviction
        | Mutation::KeepWakeEntries
        | Mutation::SleepClosesSockets => sleeping(),
        // Only a handler that lasts is still there when the handoff begins.
        Mutation::DrainWindowOver => SimConfig {
            long_handlers: 0.5,
            max_handler_ms: 10_000,
            operator: Operator {
                drains: 4.0,
                ..Operator::default()
            },
            ..sleeping()
        },
        // Only a swap starts a cell again at the same epoch.
        Mutation::DeadCodeCalls => SimConfig {
            long_tasks: 0.3,
            max_task_ms: 15_000,
            operator: Operator {
                deploys: 6.0,
                ..Operator::default()
            },
            ..sleeping()
        },
        Mutation::BackgroundUnreported | Mutation::DeadCallWithoutEpoch => SimConfig {
            long_tasks: 0.3,
            max_task_ms: 15_000,
            // Its instance ends before the work.
            pending_hold_ms: match mutation {
                Mutation::DeadCallWithoutEpoch => 2_000,
                _ => 900_000,
            },
            ..sleeping()
        },
        Mutation::MailboxLost => SimConfig {
            stalls: 20.0,
            max_stall_ms: 2_000,
            ..sleeping()
        },
        Mutation::StopWaitsForTurn => beside_a_long_turn(),
        Mutation::StopGivesUp | Mutation::IdleForgotten => SimConfig {
            failing_stops: 0.8,
            ..sleeping()
        },
        // Nothing asks for the cells for so long that stops fail until their limit, and
        // one node loses both of its places.
        Mutation::PlaceNotReturned => SimConfig {
            duration_ms: 240_000,
            cells: 12,
            request_gap_ms: (2, 10_000),
            alarm_probability: 0.0,
            websocket_probability: 0.0,
            failing_stops: 0.95,
            ..sleeping()
        },
        Mutation::RepeatedPartMoves | Mutation::LaterWriteMoves => large_uploads(),
        Mutation::RoundWaitsForTheLargest
        | Mutation::LaterWritesCredited
        | Mutation::BundleWaitsForThePacking
        | Mutation::PassedOverCounts => packings(),
        // Without the known failure, which is about alarms.
        Mutation::IdleClockAhead => SimConfig {
            alarm_probability: 0.0,
            ..sleeping()
        },
        // Its alarms ring after the wait for an entry has ended.
        Mutation::EntryUnconfirmed => SimConfig {
            alarm_ahead_ms: (60_000, 90_000),
            ..sleeping()
        },
        // The next request would bring the alarm back.
        Mutation::SleepingAlarmLost => SimConfig {
            request_gap_ms: (2, 20_000),
            websocket_probability: 0.0,
            ..sleeping()
        },
        Mutation::ReleasedAlarmLost => releasing(),
        _ => crashing_and_pausing(),
    };
    let config = SimConfig {
        mutation: Some(mutation),
        ..base.clone()
    };
    // A watched property counts too: its bug shows it can fire.
    let fired = |config: &SimConfig, seed: u64| -> Vec<&'static str> {
        let outcome = run(seed, config);
        let hits = outcome.violations.iter().chain(&outcome.watched);
        hits.map(|v| v.kind).collect()
    };
    let mut missing: Vec<&str> = expected.to_vec();
    // Three bugs need so rare an overlap that their seeds are pinned: the old link rule
    // shows in one run of a thousand, a lost mark in one of fifty, and a follower that
    // leaves a live leader in one of twenty to thirty.
    let first = match mutation {
        Mutation::LinkByCut => 920,
        Mutation::UnmarkUntiered => 140,
        Mutation::LeaveLiveLeader => 100,
        _ => 0,
    };
    for seed in first..first + 40 {
        let caught: Vec<&str> = (fired(&config, seed).into_iter())
            .filter(|kind| missing.contains(kind))
            .collect();
        if caught.is_empty() {
            continue;
        }
        // The bug did it only if the same seed without it does not.
        let unplanted = fired(&base, seed);
        missing.retain(|kind| !caught.contains(kind) || unplanted.contains(kind));
        if missing.is_empty() {
            break;
        }
    }
    missing
}

#[test]
fn every_planted_bug_is_caught_by_its_check() {
    // A check that never fires proves nothing by staying quiet. Each
    // mutation breaks one promise of the shell or bucket, and the check for
    // that property must catch it within a few seeds of a fleet that no
    // seed fails without it.
    let next = std::sync::atomic::AtomicUsize::new(0);
    let missed = std::sync::Mutex::new(Vec::new());
    std::thread::scope(|scope| {
        for _ in 0..THREADS {
            scope.spawn(|| loop {
                let i = next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                let Some(&mutation) = Mutation::ALL.get(i) else {
                    return;
                };
                let missing = uncaught(mutation);
                if !missing.is_empty() {
                    let line = format!("{mutation:?}: {missing:?}");
                    missed.lock().unwrap().push(line);
                }
            });
        }
    });
    let missed = missed.into_inner().unwrap();
    assert!(
        missed.is_empty(),
        "never fired in 40 seeds, on a seed it passes unplanted: {missed:#?}"
    );
}

/// The network of a node hangs, and comes back just after its readiness gate asked the
/// bucket. That one request has no answer for as long as the client waits, and the next
/// one is answered at once.
#[test]
fn one_read_that_hangs_does_not_keep_a_node_unready() {
    let config = SimConfig {
        fleet: true,
        nodes: 2,
        ..SimConfig::swarm(31032004170)
    };
    let outcome = run(31032004170, &config);
    let stuck: Vec<_> = (outcome.watched.iter())
        .filter(|v| v.kind == "ready-stuck")
        .collect();
    assert!(stuck.is_empty(), "{stuck:?}");
}

/// A bucket that needs seconds makes a stop take longer than the time between two
/// load samples. The sample within the stop hid what the stop gave back, and the
/// node shed for good: it kept idle cells and refused one that it owned. The three
/// seeds 114, 221 and 287 did so.
#[test]
fn a_node_that_sheds_opens_again() {
    let drawn = SimConfig::swarm(20_811_007_119);
    let config = SimConfig {
        trace: false,
        nodes: 3,
        max_resident: 8,
        cells_per_heap: 8,
        alarm_probability: 0.0,
        write_probability: 0.2,
        operator: SimConfig::calm().operator,
        faults: Faults {
            store_spike_probability: 0.1,
            store_spike_ms: 3_000,
            ..drawn.faults.clone()
        },
        ..drawn
    };
    let next = std::sync::atomic::AtomicU64::new(0);
    let shed = std::sync::atomic::AtomicU64::new(0);
    let stuck = std::sync::Mutex::new(Vec::new());
    std::thread::scope(|scope| {
        for _ in 0..THREADS {
            scope.spawn(|| loop {
                let seed = next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                if seed >= 300 {
                    return;
                }
                let outcome = run(seed, &config);
                shed.fetch_add(
                    outcome.stats.shedding_samples,
                    std::sync::atomic::Ordering::Relaxed,
                );
                let hits = outcome.violations.iter().chain(&outcome.watched);
                stuck.lock().unwrap().extend(
                    hits.filter(|v| ["liveness", "idle-not-evicted"].contains(&v.kind))
                        .map(|v| format!("seed {seed} t={} {}: {}", v.at_ms, v.kind, v.detail)),
                );
            });
        }
    });
    assert!(shed.into_inner() > 0, "no node was over its ceiling");
    let stuck = stuck.into_inner().unwrap();
    assert!(stuck.is_empty(), "{stuck:#?}");
}

/// A quiet fleet with a place for each object, which sleep after two seconds, also
/// with an alarm a few seconds ahead.
fn sleeping() -> SimConfig {
    SimConfig {
        duration_ms: 100_000,
        cells: 6,
        max_resident: 16,
        request_gap_ms: (2, 1_000),
        websocket_probability: 0.1,
        socket_life_ms: (1_000, 60_000),
        message_gap_ms: (1_000, 20_000),
        alarm_probability: 0.2,
        alarm_ahead_ms: (1_000, 20_000),
        idle_evict_ms: Some(2_000),
        operator: Operator::default(),
        ..SimConfig::calm()
    }
}

/// A fleet that sleeps, whose nodes keep a cell for an alarm of the next minute, and an
/// operator who takes the records of its cells back.
fn releasing() -> SimConfig {
    SimConfig {
        request_gap_ms: (2, 20_000),
        websocket_probability: 0.0,
        alarm_resident_ms: 60_000,
        operator: Operator {
            evictions: 20.0,
            release: 1.0,
            finds_the_cell: true,
            ..Operator::default()
        },
        ..sleeping()
    }
}

/// An operator gets the record of a cell also when its alarm is near, and the alarm rings
/// in time: here, or on the node that has the cell then.
#[test]
fn a_release_beside_a_near_alarm_loses_no_alarm() {
    let mut near = 0;
    for seed in 0..40 {
        let outcome = run(seed, &releasing());
        assert!(outcome.passed(), "seed {seed}: {:?}", outcome.violations);
        near += outcome.stats.near_releases;
    }
    assert!(near > 50, "only {near} releases met a near alarm");
}

/// Runs `seeds` of `config_of` on [`THREADS`] threads. Returns every failure that no
/// documented bug explains, and what the runs saw of sleeping objects.
fn sleep_runs(
    seeds: std::ops::Range<u64>,
    config_of: impl Fn(u64) -> SimConfig + Sync,
) -> (Vec<String>, celld_sim::Stats) {
    let next = std::sync::atomic::AtomicU64::new(seeds.start);
    let all = std::sync::Mutex::new((Vec::new(), celld_sim::Stats::default()));
    std::thread::scope(|scope| {
        for _ in 0..THREADS {
            scope.spawn(|| loop {
                let seed = next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                if seed >= seeds.end {
                    return;
                }
                let config = config_of(seed);
                let outcome = run(seed, &config);
                let mut all = all.lock().unwrap();
                if let Err(new) = excused(&config, &outcome) {
                    all.0.push(format!("seed {seed}: {new}"));
                }
                all.1.sleep.add(&outcome.stats.sleep);
                all.1.long_tasks += outcome.stats.long_tasks;
                all.1.dead_calls += outcome.stats.dead_calls;
                all.1.long_turns += outcome.stats.long_turns;
                all.1.stops_behind_a_turn += outcome.stats.stops_behind_a_turn;
                all.1.mailbox_waits += outcome.stats.mailbox_waits;
                let pause = &mut all.1.longest_stop_pause_ms;
                *pause = (*pause).max(outcome.stats.longest_stop_pause_ms);
                all.1.alarms_fired += outcome.stats.alarms_fired;
                all.1.answered += outcome.stats.answered;
            });
        }
    });
    all.into_inner().unwrap()
}

/// `CELLD_IDLE_EVICT_S` of 1 to 10 seconds, with alarms that keep an object in memory
/// for anything from a millisecond to an hour, and with activations that need longer
/// than the idle time and than the tick of the waker.
#[test]
fn objects_that_sleep_after_seconds_lose_nothing() {
    let (new, stats) = sleep_runs(0..160, SimConfig::short_sleep);
    assert!(new.is_empty(), "{new:#?}");
    // The runs prove nothing about what they did not meet.
    let sleep = stats.sleep;
    assert!(sleep.idle_sleeps > 4_000, "{sleep:?}");
    assert!(sleep.wakes_past_idle > 1_500, "{sleep:?}");
    assert!(sleep.wakes_past_tick > 2_000, "{sleep:?}");
    let (out, back) = (sleep.on_the_way_out, sleep.on_the_way_in);
    assert!(out.requests > 200 && back.requests > 2_000, "{sleep:?}");
    assert!(out.alarms > 100 && back.alarms > 1_000, "{sleep:?}");
    assert!(out.sockets > 4 && back.sockets > 12, "{sleep:?}");
    assert!(back.handoffs > 50 && back.drains > 100, "{sleep:?}");
    assert!(back.deaths > 50, "{sleep:?}");
    assert!(stats.long_tasks > 3_000, "{}", stats.long_tasks);
    assert!(stats.alarms_fired > 2_000, "{}", stats.alarms_fired);
    assert!(stats.dead_calls > 300, "{}", stats.dead_calls);
    assert!(stats.long_turns > 300, "{}", stats.long_turns);
    assert!(
        stats.stops_behind_a_turn > 30,
        "{}",
        stats.stops_behind_a_turn
    );
    assert!(stats.mailbox_waits > 5_000, "{}", stats.mailbox_waits);
    let pause = stats.longest_stop_pause_ms;
    assert!(
        pause >= 5_000,
        "the pause of a stop grew to {pause} ms only"
    );
}

/// Ten seconds and every other setting as it is by default, with an alarm that keeps
/// its object in memory for up to an hour, and with one that does not.
#[test]
fn objects_that_sleep_after_ten_seconds_lose_nothing() {
    for alarm_resident_ms in [3_600_000, 1_000] {
        let (new, stats) = sleep_runs(0..20, |_| SimConfig {
            duration_ms: 200_000,
            fleet: true,
            ttl_ms: 10_000,
            idle_evict_ms: Some(10_000),
            alarm_ahead_ms: (5_000, 60_000),
            alarm_resident_ms,
            request_gap_ms: (2, 6_000),
            faults: Faults {
                slow_wakes: 0.5,
                max_slow_wake_ms: 12_000,
                ..Faults::default()
            },
            ..sleeping()
        });
        assert!(new.is_empty(), "{alarm_resident_ms}: {new:#?}");
        let sleep = stats.sleep;
        assert!(sleep.idle_sleeps > 100, "{alarm_resident_ms}: {sleep:?}");
        assert!(sleep.wakes_past_idle > 20, "{alarm_resident_ms}: {sleep:?}");
        assert!(stats.alarms_fired > 100, "{alarm_resident_ms}: {stats:?}");
    }
}

/// Objects that are asked once in a while and have an alarm far ahead, so that no request
/// and no alarm soon repairs what the core believes. Deployments and requests start them
/// in place, and for a time the bucket fails.
#[test]
fn an_alarm_far_ahead_keeps_no_object() {
    let (new, stats) = sleep_runs(0..60, |seed| SimConfig {
        duration_ms: 240_000,
        chaos_ms: 90_000,
        cells: 12,
        alarm_probability: 0.6,
        alarm_ahead_ms: (300_000, 600_000),
        request_gap_ms: (2, 10_000),
        operator: Operator {
            deploys: 2.0,
            ..Operator::default()
        },
        faults: Faults {
            store_definite: if seed % 2 == 0 { 0.2 } else { 0.0 },
            ..Faults::default()
        },
        ..sleeping()
    });
    assert!(new.is_empty(), "{new:#?}");
    assert!(stats.sleep.idle_sleeps > 500, "{:?}", stats.sleep);
}

/// Isolates of four objects, one of which can run a turn of many seconds.
fn beside_a_long_turn() -> SimConfig {
    SimConfig {
        cells: 10,
        cells_per_heap: 4,
        long_turns: 0.05,
        max_turn_ms: 20_000,
        // Either can keep an idle cell in memory.
        alarm_probability: 0.0,
        websocket_probability: 0.0,
        ..sleeping()
    }
}

/// A stop does not keep its place for evictions while it waits for a long turn of its
/// isolate, so the idle cells of the others leave memory.
#[test]
fn stops_behind_a_long_turn_give_their_places_up() {
    let config = beside_a_long_turn();
    let mut refused = 0;
    for seed in 0..40 {
        let outcome = run(seed, &config);
        assert_eq!(excused(&config, &outcome), Ok(()), "seed {seed}");
        refused += outcome.stats.stops_refused;
    }
    assert!(refused > 30, "only {refused} stops met a long turn");
}

/// A busy actor reads that a socket has opened when it has reset the cell already. Few
/// seeds come to that: in these four the invariant fails without the refusal.
/// `crates/logic/tests/late_socket.rs` shows the same in one step.
#[test]
fn a_socket_that_opens_beside_a_reset_is_refused() {
    std::thread::scope(|scope| {
        for (stalls, seed) in [(30.0, 35), (60.0, 10), (60.0, 79), (60.0, 89)] {
            scope.spawn(move || {
                let config = SimConfig {
                    stalls,
                    websocket_probability: 0.5,
                    ..SimConfig::short_sleep(736)
                };
                let outcome = run(seed, &config);
                assert_eq!(excused(&config, &outcome), Ok(()), "seed {seed}");
            });
        }
    });
}
