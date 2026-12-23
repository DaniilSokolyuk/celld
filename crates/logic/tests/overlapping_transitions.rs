//! What the core must keep consistent when two transitions of one cell overlap:
//! a reset under open sockets, a second release beside the first, a fence or a
//! preserve during a startup read or a move, and an eviction during a drain.

mod scripted;

use celld_logic::*;
use scripted::{config, Shell};

#[test]
fn a_second_release_retires_the_one_still_in_flight() {
    let mut shell = Shell::new(Config {
        max_resident: 1,
        ..config()
    });
    let a = shell.request("a");
    shell.finish(a);

    // A request for "b" finds the node full and takes the slot from "a",
    // which is released for the fleet.
    let b = shell.request("b");
    shell.finish_eviction("a");
    let first = shell.expect("the first release of a", |effect| match effect {
        Effect::ReleaseOwner { op, cell, .. } if cell == "a" => Some(*op),
        _ => None,
    });
    shell.settle();
    shell.finish(b);

    // "a" is wanted again before its release answers, and takes the slot
    // back from "b".
    let a = shell.request("a");
    shell.finish_eviction("b");
    shell.settle();
    assert!(matches!(
        shell.state.phase("a"),
        Some(Phase::Resident { epoch: 2 })
    ));
    shell.finish(a);

    // "b" is wanted once more, so "a" is released again.
    shell.request("b");
    shell.finish_eviction("a");

    let second = shell.expect("the second release of a", |effect| match effect {
        Effect::ReleaseOwner { op, cell, .. } if cell == "a" => Some(*op),
        _ => None,
    });
    assert_ne!(first, second);

    // The first release answers late. It is no longer the cell's release.
    shell.send(Event::OwnerReleased {
        op: first,
        result: Ok(CasOutcome::Applied),
    });
    assert!(matches!(
        shell.state.phase("a"),
        Some(Phase::Dormant { epoch: 2 })
    ));
    shell.send(Event::OwnerReleased {
        op: second,
        result: Ok(CasOutcome::Applied),
    });
    assert!(matches!(shell.state.phase("a"), Some(Phase::Inactive)));
}

/// The cell comes back at a new epoch while its release is in flight, and its
/// next eviction keeps the record. The answer of the release is about the
/// earlier epoch, so it says nothing about the record that the node holds now.
#[test]
fn a_late_release_does_not_forget_the_epoch_that_followed_it() {
    let mut shell = Shell::new(Config {
        max_resident: 1,
        ..config()
    });
    let a = shell.request("a");
    shell.finish(a);
    let b = shell.request("b");
    shell.finish_eviction("a");
    let release = shell.expect("the release of a", |effect| match effect {
        Effect::ReleaseOwner { op, cell, .. } if cell == "a" => Some(*op),
        _ => None,
    });
    shell.settle();
    shell.finish(b);
    let a = shell.request("a");
    shell.finish_eviction("b");
    shell.settle();
    shell.finish(a);

    shell.send(Event::Evict { cell: "a".into() });
    shell.finish_eviction("a");
    shell.send(Event::OwnerReleased {
        op: release,
        result: Ok(CasOutcome::Applied),
    });

    assert_eq!(shell.state.phase("a"), Some(&Phase::Dormant { epoch: 2 }));
    assert_eq!(shell.state.releasing(), 1, "only the release of b is left");
}
