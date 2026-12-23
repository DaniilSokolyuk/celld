//! Runs of the ownership model.
//!
//! The pass runs use a small configuration that fits a debug-build CI job.
//! `CARGO_PROFILE_RELEASE_DEBUG_ASSERTIONS=true cargo test --release
//! -p celld-logic --test ownership_explorer -- --ignored --nocapture` runs larger
//! ones, and each of them prints its state count, its depth, the bound it hit
//! and its run time. Without the assertions the core does not check its state.

mod explorer;

use explorer::ownership_model::*;
use explorer::{explore, Limits, Report};

fn limits(stop_at_first: bool) -> Limits {
    Limits {
        max_states: 400_000,
        max_depth: 400,
        stop_at_first,
        expected: &[STALLED_CREATE],
    }
}

fn config(requests: u8, writes: u8) -> ModelConfig {
    ModelConfig {
        requests,
        writes,
        ..ModelConfig::small()
    }
}

fn run(name: &str, cfg: ModelConfig, stop_at_first: bool) -> Report {
    let nodes = cfg.nodes;
    let line = format!(
        "{name} [{nodes} nodes, 1 cell, {} requests, {} writes, {} crashes, {} ambiguous, {} losses, {} drains, {} evicts, {:?}, {:?}]",
        cfg.requests, cfg.writes, cfg.crashes, cfg.ambiguous, cfg.losses, cfg.drains, cfg.evicts, cfg.durability, cfg.token
    );
    let report = explore(&Ownership::new(cfg), limits(stop_at_first));
    eprintln!("{line}\n  {}", report.summary("result"));
    report
}

/// The pass runs: today's design must hold every invariant.
fn pass_configs() -> Vec<(&'static str, ModelConfig)> {
    vec![
        (
            // The first write opens the log, so a second one can meet the seal.
            "fleet proofs, a log that is open at the expiry",
            ModelConfig {
                durability: Durability::Fleet,
                crashes: 0,
                ambiguous: 0,
                evicts: 0,
                ..config(3, 2)
            },
        ),
        (
            "mixed proofs, one crash, one lease expiry",
            ModelConfig {
                ambiguous: 0,
                evicts: 1,
                ..config(2, 1)
            },
        ),
        (
            "fleet proofs, ambiguous claims",
            ModelConfig {
                durability: Durability::Fleet,
                crashes: 0,
                evicts: 0,
                ..config(2, 1)
            },
        ),
        (
            "drain of the owner, mixed proofs",
            ModelConfig {
                drains: 1,
                crashes: 0,
                evicts: 0,
                ambiguous: 0,
                ..config(2, 1)
            },
        ),
        (
            "a runtime that breaks, mixed proofs, one eviction",
            ModelConfig {
                breaks: 1,
                crashes: 0,
                evicts: 1,
                ambiguous: 0,
                ..config(2, 1)
            },
        ),
        (
            "preserved restart of the owner, mixed proofs",
            ModelConfig {
                preserved: 1,
                crashes: 0,
                evicts: 0,
                ambiguous: 0,
                ..config(2, 1)
            },
        ),
        (
            "body-hash tokens, ambiguous claims",
            ModelConfig {
                token: TokenKind::BodyHash,
                crashes: 0,
                evicts: 0,
                durability: Durability::Fleet,
                ..config(2, 1)
            },
        ),
        (
            "bucket proofs, ambiguous claims",
            ModelConfig {
                durability: Durability::Bucket,
                crashes: 0,
                evicts: 0,
                ..config(2, 1)
            },
        ),
    ]
}

/// Events the adversary must reach across the pass runs. A pass over a model
/// that never reaches them proves nothing.
const REQUIRED_LABELS: &[&str] = &[
    "acknowledged",
    "ambiguous_after_apply",
    "bucket_proof",
    "fleet_proof",
    "late_landing",
    "log_recovered",
    "preserved_restart",
    "released",
    "replaced",
    "restart",
    "resumed",
    "takeover_applied",
    "verify_refused",
];

#[test]
fn baseline_holds_every_invariant() {
    let mut reached = std::collections::BTreeSet::new();
    for (name, cfg) in pass_configs() {
        let report = run(name, cfg, false);
        report.print_labels();
        report.print_violations();
        assert!(report.passed(), "{name}");
        assert!(report.complete(), "{name} hit a bound");
        reached.extend(report.labels.keys().copied());
    }
    let missing: Vec<_> = REQUIRED_LABELS
        .iter()
        .filter(|label| !reached.contains(*label))
        .collect();
    assert!(
        missing.is_empty(),
        "the pass runs never reached {missing:?}"
    );
}

#[test]
/// Only the run of three nodes is exhaustive. The other two stop at the limit
/// of worlds, which keeps the run below 6 GB and a minute.
#[ignore = "takes 6 GB; run nightly in release with --ignored"]
fn explore_large() {
    let bigger = [
        (
            "three requests, ambiguous claims, one crash",
            ModelConfig {
                ambiguous: 1,
                ..config(3, 1)
            },
        ),
        (
            "two writes, an eviction, a drain",
            ModelConfig {
                writes: 2,
                drains: 1,
                crashes: 0,
                ..config(2, 2)
            },
        ),
        (
            "three nodes",
            ModelConfig {
                nodes: 3,
                crashes: 0,
                ambiguous: 0,
                evicts: 0,
                ..config(3, 1)
            },
        ),
    ];
    for (name, cfg) in bigger {
        let report = explore(
            &Ownership::new(cfg.clone()),
            Limits {
                max_states: 500_000,
                max_depth: 400,
                stop_at_first: false,
                expected: &[STALLED_CREATE],
            },
        );
        eprintln!(
            "{name} [{} nodes, 1 cell, {} requests, {} writes, {} crashes, {} ambiguous, {} drains, {} evicts]\n  {}",
            cfg.nodes, cfg.requests, cfg.writes, cfg.crashes, cfg.ambiguous, cfg.drains, cfg.evicts,
            report.summary("result")
        );
        report.print_violations();
        assert!(report.passed_except(&[STALLED_CREATE]), "{name}");
    }
}

fn mutant_config(mutant: ShellMutant) -> ModelConfig {
    let base = ModelConfig {
        mutant,
        crashes: 0,
        ambiguous: 0,
        evicts: 0,
        ..config(2, 1)
    };
    match mutant {
        ShellMutant::SkipVerifyOwnership => ModelConfig {
            durability: Durability::Bucket,
            ..base
        },
        // The log has to be open before the lease expires, so the write that
        // meets the takeover is the second one.
        ShellMutant::SkipLogRecovery | ShellMutant::SealedLogStillProves => ModelConfig {
            durability: Durability::Fleet,
            requests: 3,
            writes: 2,
            ..base
        },
        ShellMutant::AbsentIsNew => ModelConfig {
            durability: Durability::Bucket,
            losses: 1,
            ..base
        },
        ShellMutant::ReleaseWithoutFlush => ModelConfig {
            durability: Durability::Fleet,
            evicts: 1,
            ..base
        },
        _ => base,
    }
}

#[test]
fn each_shell_mutant_breaks_an_invariant_its_control_keeps() {
    let cases = [
        (ShellMutant::SkipVerifyOwnership, "stale_ack"),
        (ShellMutant::SkipLogRecovery, "stale_ack"),
        (ShellMutant::AbsentIsNew, "new_over_data"),
        (ShellMutant::IgnoreGuard, "epoch_two_claims"),
        (ShellMutant::SealedLogStillProves, "stale_ack"),
        (ShellMutant::ReleaseWithoutFlush, "lost_ack"),
    ];
    let mut survivors = Vec::new();
    for (mutant, expected) in cases {
        let control = run(
            &format!("control of {mutant:?}"),
            ModelConfig {
                mutant: ShellMutant::None,
                ..mutant_config(mutant)
            },
            false,
        );
        assert!(
            control.passed_except(&[STALLED_CREATE]),
            "the control of {mutant:?} fails"
        );
        assert!(control.complete(), "the control of {mutant:?} hit a bound");
        let report = run(&format!("{mutant:?}"), mutant_config(mutant), false);
        report.print_violations();
        if !report.violations.contains_key(expected) {
            survivors.push(mutant);
        }
    }
    assert!(survivors.is_empty(), "survivors: {survivors:?}");
}

/// The window of today's design that the model finds: a record lost while a
/// first claim that read it as absent is in flight, or before any row reached
/// the bucket.
#[test]
fn a_stalled_first_claim_lands_over_a_lost_record() {
    let cfg = ModelConfig {
        durability: Durability::Bucket,
        losses: 1,
        crashes: 0,
        ambiguous: 0,
        evicts: 0,
        ..config(2, 1)
    };
    let report = run("record loss", cfg, false);
    report.print_violations();
    // Nothing else breaks: a lost record is refused whenever the claimer read
    // it after the cell had data, and only this window lets a first claim land.
    assert!(report.passed_except(&[STALLED_CREATE]));
    assert!(report.violations.contains_key(STALLED_CREATE));
}

/// A takeover claims at once from an owner whose lease expired without a log.
/// It is safe only because an expired node cannot open one. Without that rule
/// the old owner acknowledges a write that its successor never sees.
#[test]
fn a_takeover_without_a_log_rests_on_the_expiry_of_the_lease() {
    let base = ModelConfig {
        durability: Durability::Fleet,
        crashes: 0,
        ambiguous: 0,
        evicts: 0,
        ..config(2, 1)
    };
    let report = run("an expired node opens no log", base.clone(), false);
    assert!(report.passed() && report.complete());
    let late = ModelConfig {
        open_past_expiry: true,
        ..base
    };
    let report = run("an expired node opens a log", late, false);
    report.print_violations();
    assert!(report.violations.contains_key("stale_ack"));
    assert!(report.violations.contains_key("lost_ack"));
}
