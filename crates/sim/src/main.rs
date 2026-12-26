//! `celld-sim [--seed N | --seeds A..B] [--crashes PER_MINUTE | --chaos | --swarm | --rollout]
//! [--killed SHARE] [--pod-start LO..HI] [--nodes N] [--surge true|false] [--fleet] [--memory ROOM] [--page-cache] [--mutation NAME] [--coverage] [--trace]
//! [--strict] [--stays SHARE] [--slow-store] [--short-sleep] [--releases PER_MINUTE] [--packings]`
//!
//! One seed prints what happened. A range prints one line per failing seed,
//! with its first violation or panic, and one line per watched property a
//! seed hit, then counts. Watched hits never fail a seed. `--swarm` draws each
//! seed's configuration from the seed itself, and so does `--rollout`, which
//! replaces pods that keep no disk, one at a time. `--mutation` plants a known
//! bug, named as in `Mutation`, to watch a check catch it. `--memory` gives
//! each node a memory ceiling that about `ROOM` cells fit under, and
//! `--page-cache` makes the database of the first cell larger than that memory.
//! `--coverage` prints every phase transition a range took, with how many
//! seeds took it.
//!
//! `NEW` marks a failure that no documented bug explains (`known.rs`). With
//! `--strict` only such a failure makes the exit code 1.

// A developer tool's report, not celld's stdout contract.
#![allow(clippy::disallowed_macros)]

use celld_sim::known::excused;
use celld_sim::{run, Memory, Mutation, SimConfig};

fn main() {
    let mut seed = 0;
    let mut seeds = None;
    let mut config = SimConfig::calm();
    let (mut swarm, mut trace, mut fleet) = (false, false, false);
    let mut rollout = false;
    let mut releases = None;
    let (mut killed, mut pod_start) = (None::<f64>, None);
    let mut mutation = None;
    let mut stays = None;
    let mut asked = None;
    let mut coverage = false;
    let mut memory = None;
    let (mut nodes, mut surge, mut page_cache) = (None, None, false);
    let mut strict = false;
    let mut slow_store = false;
    let mut large_uploads = false;
    let mut packings = false;
    let mut short_sleep = false;
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--seed" => seed = args.next().and_then(|s| s.parse().ok()).expect("--seed N"),
            "--seeds" => {
                let range = args.next().expect("--seeds A..B");
                let (a, b) = range.split_once("..").expect("--seeds A..B");
                seeds = Some(a.parse::<u64>().unwrap()..b.parse::<u64>().unwrap());
            }
            "--mutation" => {
                let name = args.next().expect("--mutation NAME");
                let found = Mutation::ALL
                    .iter()
                    .find(|m| format!("{m:?}") == name)
                    .copied()
                    .unwrap_or_else(|| panic!("no mutation {name}: {:?}", Mutation::ALL));
                mutation = Some(found);
            }
            "--trace" => trace = true,
            // A sweep prints every phase transition its seeds took.
            "--coverage" => coverage = true,
            "--swarm" => swarm = true,
            // Pods without a disk, replaced one at a time.
            "--rollout" => rollout = true,
            // The share of replaced pods that die at once, and how long a new
            // one takes to start.
            "--killed" => killed = args.next().and_then(|s| s.parse().ok()),
            "--pod-start" => {
                let range = args.next().expect("--pod-start LO..HI");
                let (lo, hi) = range.split_once("..").expect("--pod-start LO..HI");
                pod_start = Some((lo.parse::<u64>().unwrap(), hi.parse::<u64>().unwrap()));
            }
            // The fleet posture for a fixed configuration; a swarm seed
            // draws its own.
            "--fleet" => fleet = true,
            // A memory model whose ceiling lets about ROOM cells stay open.
            "--memory" => {
                let room = args.next().and_then(|s| s.parse().ok());
                memory = Some(Memory::with_room(room.expect("--memory ROOM")));
            }
            "--page-cache" => page_cache = true,
            "--nodes" => nodes = args.next().and_then(|s| s.parse().ok()),
            "--surge" => surge = args.next().and_then(|s| s.parse().ok()),
            "--strict" => strict = true,
            "--asked" => asked = args.next().and_then(|s| s.parse().ok()),
            "--stays" => stays = args.next().and_then(|s| s.parse().ok()),
            // An operator evicts cells and releases their records.
            "--releases" => releases = args.next().and_then(|s| s.parse().ok()),
            // Objects that sleep after 1 to 10 seconds; each seed draws the rest.
            "--short-sleep" => short_sleep = true,
            // Some requests to the store take seconds.
            "--slow-store" => slow_store = true,
            // Uploads in parts, some of which the bucket refuses for a while.
            "--large-uploads" => large_uploads = true,
            // The log packs in rounds, and some writes take long to pack.
            "--packings" => packings = true,
            "--chaos" => config = SimConfig::chaos(),
            "--crashes" => {
                let rate = args.next().and_then(|s| s.parse().ok());
                config = SimConfig::crashing(rate.expect("--crashes PER_MINUTE"));
            }
            other => panic!("unknown argument {other}"),
        }
    }
    let config_for = |seed| {
        let base = if swarm {
            SimConfig::swarm(seed)
        } else if short_sleep {
            SimConfig::short_sleep(seed)
        } else if rollout {
            SimConfig::rollout(seed)
        } else {
            config.clone()
        };
        let base = if slow_store { base.slow_store() } else { base };
        let base = match releases {
            Some(per_minute) => base.releases(seed, per_minute),
            None => base,
        };
        let mut operator = base.operator.clone();
        // A rollout has no other shutdown that could be taken back.
        if let (Some(share), true) = (stays, rollout) {
            (operator.stays, operator.drains) = (share, 6.0);
        }
        operator.stays = stays.unwrap_or(operator.stays);
        operator.surge = surge.unwrap_or(operator.surge);
        operator.asked = asked.unwrap_or(operator.asked);
        operator.killed = killed.unwrap_or(operator.killed);
        operator.pod_start_ms = pod_start.unwrap_or(operator.pod_start_ms);
        SimConfig {
            trace,
            mutation,
            packings: if packings { 0.01 } else { base.packings },
            large_uploads: if large_uploads {
                0.2
            } else {
                base.large_uploads
            },
            operator,
            fleet: base.fleet || fleet,
            nodes: nodes.unwrap_or(base.nodes),
            memory: (memory.or(base.memory)).map(|m| Memory { page_cache, ..m }),
            ..base
        }
    };
    if let Some(seeds) = seeds {
        // A core panic is caught and reported per seed; the default hook
        // would also print each one to stderr.
        std::panic::set_hook(Box::new(|_| {}));
        let (total, mut failed, mut unexpected) = (seeds.end - seeds.start, 0, 0);
        let mut watched = std::collections::BTreeMap::<&str, u64>::new();
        // Per transition: the seeds that took it, and how often in all.
        let mut sum = celld_sim::Stats::default();
        let (mut slow_gates, mut halts) = (0, 0);
        let mut covered = std::collections::BTreeMap::<(&str, &str), (u64, u64)>::new();
        for seed in seeds {
            let outcome = run(seed, &config_for(seed));
            let s = &outcome.stats;
            sum.requests += s.requests;
            sum.answered += s.answered;
            sum.failed += s.failed;
            sum.acked_writes += s.acked_writes;
            sum.replaced += s.replaced;
            sum.dark_ms += s.dark_ms;
            sum.fleet_losses += s.fleet_losses;
            sum.longest_gate_ms = sum.longest_gate_ms.max(s.longest_gate_ms);
            halts += outcome.halts.len();
            sum.sleep.add(&s.sleep);
            sum.releases += s.releases;
            sum.near_releases += s.near_releases;
            sum.long_tasks += s.long_tasks;
            sum.dead_calls += s.dead_calls;
            sum.long_turns += s.long_turns;
            sum.stops_behind_a_turn += s.stops_behind_a_turn;
            sum.mailbox_waits += s.mailbox_waits;
            sum.longest_stop_pause_ms = sum.longest_stop_pause_ms.max(s.longest_stop_pause_ms);
            slow_gates += u64::from(s.longest_gate_ms > 30_000);
            for (transition, times) in &outcome.coverage {
                let entry = covered.entry(*transition).or_default();
                entry.0 += 1;
                entry.1 += times;
            }
            let mut kinds = std::collections::BTreeSet::new();
            for w in &outcome.watched {
                if kinds.insert(w.kind) {
                    *watched.entry(w.kind).or_default() += 1;
                    println!("WATCH {seed}: t={} {}: {}", w.at_ms, w.kind, w.detail);
                }
            }
            let first = outcome.panic.clone().or_else(|| {
                let v = outcome.violations.first()?;
                Some(format!("t={} {}: {}", v.at_ms, v.kind, v.detail))
            });
            if let Some(first) = &first {
                failed += 1;
                println!("FAIL {seed}: {first}");
            }
            // The first of each other kind: one frequent failure hides no other.
            let mut kinds: Vec<&str> = outcome
                .violations
                .first()
                .map(|v| v.kind)
                .into_iter()
                .collect();
            for v in &outcome.violations {
                if !kinds.contains(&v.kind) {
                    kinds.push(v.kind);
                    println!("FAIL {seed}: t={} {}: {}", v.at_ms, v.kind, v.detail);
                }
            }
            if let Err(new) = excused(&config_for(seed), &outcome) {
                unexpected += 1;
                println!("NEW {seed}: {new}");
            }
        }
        for (kind, seeds) in &watched {
            println!("{seeds} of {total} seeds hit watched {kind}");
        }
        if coverage {
            for ((from, to), (seeds, times)) in &covered {
                println!("COVER {from} -> {to}: {seeds} seeds, {times} times");
            }
        }
        let never: Vec<&str> = celld_sim::coverage::PHASES
            .into_iter()
            .filter(|phase| !covered.keys().any(|(_, to)| to == phase))
            .collect();
        println!(
            "{} phase transitions taken; phases never entered: {never:?}",
            covered.len()
        );
        println!(
            "requests {}, answered {}, failed {}, writes acknowledged {}, lost to a declared loss {}, \
             pods replaced {}, ms without a ready pod {}, longest wait at the gate {} ms, \
             seeds with a wait above 30 s {slow_gates}, processes that fenced themselves {halts}",
            sum.requests,
            sum.answered,
            sum.failed,
            sum.acked_writes,
            sum.fleet_losses,
            sum.replaced,
            sum.dark_ms,
            sum.longest_gate_ms
        );
        if sum.sleep.sleeps > 0 {
            println!(
                "sleep: {:?}, long tasks {}, dead calls {}, long turns {}, stops behind one {}, \
                 waits in a mailbox {}, longest pause of a stop {} ms",
                sum.sleep,
                sum.long_tasks,
                sum.dead_calls,
                sum.long_turns,
                sum.stops_behind_a_turn,
                sum.mailbox_waits,
                sum.longest_stop_pause_ms
            );
        }
        if sum.releases > 0 {
            println!(
                "records asked for {}, given back beside a near alarm {}",
                sum.releases, sum.near_releases
            );
        }
        println!("{failed} of {total} seeds failed");
        println!("{unexpected} of {total} seeds failed in a way that is not known");
        let bad = if strict { unexpected } else { failed };
        std::process::exit(i32::from(bad > 0));
    }
    let config = config_for(seed);
    if swarm || short_sleep {
        println!("{config:?}");
    }
    let outcome = run(seed, &config);
    for line in &outcome.trace {
        println!("{line}");
    }
    let stats = &outcome.stats;
    println!(
        "seed {seed}: {} events, hash {:016x}, authoritative {:?}, halted {:?}",
        stats.events, outcome.trace_hash, outcome.authoritative, outcome.halts
    );
    println!(
        "requests {}: answered {}, failed {}, cancelled {}, writes acknowledged {}, \
         forwarded {}, bounced {}",
        stats.requests,
        stats.answered,
        stats.failed,
        stats.cancelled,
        stats.acked_writes,
        stats.forwarded,
        stats.bounced
    );
    println!(
        "crashes {}, pauses {}, partitions {}, bucket failures {}, restores from the bucket {} \
         ({} paged, {} epochs passed by a marker's source), from an eviction snapshot {} \
         ({} went on with their chain)\n\
         clean stop retries {}, evictions abandoned {}, memory surges {}\n\
         drain token claims {}, bypassed {}, processes ready {}",
        stats.crashes,
        stats.pauses,
        stats.partitions,
        stats.store_failures,
        stats.restored,
        stats.paged,
        stats.passed_by_source,
        stats.reused,
        stats.went_on,
        stats.stop_retries,
        stats.stops_abandoned,
        stats.surges,
        stats.drain_claims,
        stats.drain_bypasses,
        stats.ready
    );
    println!(
        "evictions asked {}, evicted {}, drains {} ({} taken back, {} too late), cells handed off {}, preserves {}, \
         databases resumed {}, websockets {}\n\
         handler calls released {}, worker requests {} ({} on a resident), deploys {}\n\
         alarms set {}, alarms fired {} ({} proven), wake hints {}\n\
         fleet proofs {}, logs recovered {} ({} waited behind a claim, {} took one over), \
         writes lost to a declared loss {}, \
         epochs deleted {}, compactions {}, bundles deleted {}\n\
         load samples shedding on memory {}",
        stats.evictions,
        stats.evicted,
        stats.drains,
        stats.stays,
        stats.late_stays,
        stats.handed_off,
        stats.preserves,
        stats.resumed,
        stats.sockets,
        stats.effects,
        stats.workers,
        stats.workers_resident,
        stats.deploys,
        stats.alarms_set,
        stats.alarms_fired,
        stats.alarms_proven,
        stats.wake_hints,
        stats.fleet_proofs,
        stats.log_recoveries,
        stats.recovery_waits,
        stats.recovery_takeovers,
        stats.fleet_losses,
        stats.epochs_deleted,
        stats.compactions,
        stats.bundles_deleted,
        stats.shedding_samples
    );
    for w in &outcome.watched {
        println!("WATCH t={} {}: {}", w.at_ms, w.kind, w.detail);
    }
    for v in &outcome.violations {
        println!("VIOLATION t={} {}: {}", v.at_ms, v.kind, v.detail);
    }
    if !outcome.violations.is_empty() {
        std::process::exit(1);
    }
    if let Some(panic) = outcome.panic {
        println!("PANIC {panic}");
        std::process::exit(1);
    }
}
