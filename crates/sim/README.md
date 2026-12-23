# The core simulator

It runs several `celld-logic` cores in one thread, on one simulated clock,
against one simulated bucket, and carries out their effects as
`crates/celld/actor.rs` does. A seed fixes the whole run, so a failing seed
replays exactly. V8, SQLite and HTTP are not part of it. The module comments say
how each part follows production; `src/checks.rs`, `src/checks/` and
`src/world/judges.rs` hold the properties.

It comes from meln1k/cellDST at 677a09da, with the later corrections of its
model that fit this core. Added here: pods that are replaced by one with a new
name and an empty disk, handlers of alarms that outlive the operation deadline,
the grace of a silent follower, the last copy of a dead log, and
`/evict?release`.

## Run it

```sh
crates/sim/sweep.sh ci                      # the suite, for every change
THREADS=4 MINUTES=30 crates/sim/sweep.sh night

cargo build --profile sim -p celld-sim
target/sim/celld-sim --swarm --seeds 0..1000
target/sim/celld-sim --swarm --seed 42 --trace
target/sim/celld-sim --rollout --killed 0.5 --pod-start 500..3000 --seeds 0..100
```

`--swarm` draws the fleet, its settings and its faults from the seed.
`--rollout` is our production: a small fleet of pods without a disk, replaced
one at a time. The profile `sim` checks `State::validate` after each event;
`sim-unvalidated` is the core as it ships.

`FAIL` is a broken property. `WATCH` is a property that never fails a run. `NEW`
is a failure that no rule in `src/known.rs` explains; the night fails on it.
Trace a new kind before you add a rule. A check must be able to fail, so each
has a planted bug (`Mutation`) that the suite requires it to catch.

## Known failures

- `stale-read`: a read needs no look at the owner record, so a stepped clock, a
  suspended machine or an in-place restart lets an old owner answer.
- `lost-write` after an in-place restart (`POST /shutdown?handoff=preserve`)
  with fleet durability: the replacement claims nothing, and a peer can already
  own the cell.
- `evicted-pinned`: a reset ends the runtime but not the sockets that it held.
- `uncovered-alarm`: work after a request sets an alarm between the proof of an
  eviction and its answer.
- `exceeds release ceiling`: `/evict?release` of a dormant cell during a drain
  takes no place in it. One more record write at a time, no other effect.

- `left the owner read in Inactive`: the last request for a cell is cancelled
  while a restarted node still confirms that it owns the cell.

In 198,000 seeds two more runs failed `liveness`, and the night reports such a
run as `NEW`: two nodes that took the recovery of one log from each other
(38500), and a node that kept shedding without relief (133631).

## What it cannot see

The code between the core and the outside: real SQLite and LTX files, HTTP,
isolates and their memory, the readiness endpoint, Kubernetes. The simulated
shell is a second description of `crates/celld`, and `src/chain.rs` a copy of the
epoch link rule in `crates/ltx`: a change there belongs here too. The simulator
does not model the sweep of dead sessions, facets, queues or D1.
