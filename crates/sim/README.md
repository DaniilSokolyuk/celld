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
the readiness gate that a rollout waits for, the file cache of a large
database, the grace of a silent follower, the last copy of a dead log, and
`/evict?release`.

## Run it

```sh
crates/sim/sweep.sh ci                      # the suite, for every change
THREADS=4 MINUTES=30 crates/sim/sweep.sh night

cargo build --profile sim -p celld-sim
target/sim/celld-sim --swarm --seeds 0..1000
target/sim/celld-sim --swarm --seed 42 --trace
target/sim/celld-sim --short-sleep --seeds 0..100
target/sim/celld-sim --rollout --killed 0.5 --pod-start 500..3000 --seeds 0..100
```

`--swarm` draws the fleet, its settings and its faults from the seed.
`--short-sleep` is a fleet whose cells sleep after 1 to 10 seconds, and in which waking
can take longer than that; a sweep of it prints how many slept and woke, and what came
meanwhile (`src/world/sleep.rs`).
`--rollout` is our production: a small fleet of pods without a disk, replaced
one at a time, each once the readiness gate of the last one has opened. With
`--memory ROOM --page-cache` the first database is larger than the memory. The profile `sim` checks `State::validate` after each event;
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

- `slept-after-alarm`, only watched: the core counts the idle time from the last request, so
  a cell that an alarm wakes leaves memory with the next load sample
  (`crates/logic/tests/idle_lifecycle.rs`).

- `dead-call-in-place`, only watched: code of a stopped instance goes on, and when the cell
  starts again at the same epoch, the core cannot tell its calls from those of the new one.
- `evictions-held-by-a-turn`, only watched: a stop that waits for a long turn of its
  isolate holds a place for evictions, and idle cells of other isolates stay in memory
  (`crates/celld/tests/stop_beside_a_long_turn.rs`).

## What it cannot see

The code between the core and the outside: real SQLite and LTX files, HTTP,
isolates and their memory, the readiness endpoint, Kubernetes. The simulated
shell is a second description of `crates/celld`, and `src/chain.rs` a copy of the
epoch link rule in `crates/ltx`: a change there belongs here too. The simulator
does not model the sweep of dead sessions, facets, queues or D1.
