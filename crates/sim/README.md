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
target/sim/celld-sim --short-sleep --releases 6 --seeds 0..100
target/sim/celld-sim --rollout --killed 0.5 --pod-start 500..3000 --seeds 0..100
target/sim/celld-sim --rollout --slow-store --asked 1 --seeds 0..100
```

`--swarm` draws the fleet, its settings and its faults from the seed.
`--short-sleep` is a fleet whose cells sleep after 1 to 10 seconds, and in which waking
can take longer than that; a sweep of it prints how many slept and woke, and what came
meanwhile (`src/world/sleep.rs`). With `--releases` an operator takes the records of cells
back at that rate, also of those whose alarm is near.
`--rollout` is our production: a small fleet of pods without a disk, replaced
one at a time, each once the readiness gate of the last one has opened. With
`--memory ROOM --page-cache` the first database is larger than the memory. The profile `sim` checks `State::validate` after each event;
`sim-unvalidated` is the core as it ships.

`FAIL` is a broken property. `WATCH` is a property that never fails a run. `NEW`
is a failure that no rule in `src/known.rs` explains; the night fails on it.
Trace a new kind before you add a rule. A check must be able to fail, so each
has a planted bug (`Mutation`) that the suite requires it to catch.

## Known failures

A run that allows a fault does not excuse a failure. The judge looks for the marks of
the fault on the cell itself (`src/checks/takeover.rs`): which lease the peer took the
cell on, whether that lease was over by true time, and which process committed the
write. What it cannot explain is `NEW`.

- `stale-read`: a read needs no look at the owner record, so an owner that lost a
  cell and does not know it answers from what it has. A peer takes the cell too
  early when its clock is ahead of the owner's, also because the owner's was set back
  after it wrote the lease; a suspended owner answers too late.
  What ends it depends on the durability. With a fleet the takeover seals the log in
  the lease record of the owner, so the next renewal fails and the owner fences
  itself. With the bucket nothing tells the owner: it renews its lease and goes on
  until the next proof of a write, which reads the owner record, or until the cell
  leaves memory. A suspended owner ends at its next renewal in both. After an in-place
  restart, see below, the replacement does not know of the peer, and has a lease and
  a log of its own: it goes on until a proof through the bucket, also in a fleet.
- `late-ack` and `lost-write` after an in-place restart
  (`POST /shutdown?handoff=preserve`) with fleet durability. The replacement opens
  its databases without a look at the owner records. If a peer took a cell on the
  lease of the old process, its recovery sealed the log of that process, and not the
  one of the replacement. So the followers of the replacement confirm its writes, and
  clients hear of success. `late-ack` is that moment. The lineage of the peer goes on
  without these writes: they are lost, and `lost-write` says so when the cell opens
  next. It lasts until the replacement has to prove a write through the bucket; in one run
  it still went on after 55 seconds. In the four runs that were read, the clock of the
  peer was 1 to 1.6 seconds ahead of the owner's, and by true time the lease of the old
  process had up to 1.6 seconds left when the peer took the cell.
  With bucket durability each acknowledgement reads the record, and nothing is lost.

## What it cannot see

The code between the core and the outside: real SQLite and LTX files, HTTP,
isolates and their memory, the readiness endpoint, Kubernetes. The simulated
shell is a second description of `crates/celld`, and `src/chain.rs` a copy of the
epoch link rule in `crates/ltx`: a change there belongs here too. The simulator
does not model the sweep of dead sessions, facets, queues or D1. The logs that keep a new
pod unready are recovered beside its readiness gate, by the rollout
(`src/world/replace.rs`), and no bound of the gate ends a recovery there: that one can cut
it off is a matter for the tests of `crates/celld/node_log/gate_logs.rs`.

**An open gap:** the log of a node sends several rounds at once, credits them in their
order, and throws away what came after one that failed (`apply_round` in `ltx_repl.rs`).
Here each frame is confirmed by itself, so a round that is credited before an earlier one
has failed would not show. Nothing else checks that against a fleet with faults.

Known differences, each left on purpose:

- An upload counts as a whole. celld goes in windows of 16 MB and keeps each one that has
  arrived, so here a node brings its rows later than in celld, never earlier.
- A bundle takes all rows at once. celld stops at 16 MB and goes on behind the last cell:
  a matter of speed, and each bundle counts by itself in both.
- There is no limit on uploads at the same time. celld has slots that all cells share, so
  a node with many cells waits longer than here.
- A follower that does not answer makes celld flush a bundle at once. Here it comes with
  the next tick, two seconds later at most.
- After a failed upload that nobody waits for celld pauses for up to a minute. Here the
  next try comes within 300 ms, which gives a wrong order more chances.
- A node knows at once that a leader is dead. celld learns it from silence and a question,
  which `crates/celld/tests/rolling_restart.rs` covers with real nodes.
- Without `--packings` a write is packed at once, and a follower gets a large one too.
- A bundle leaves a cell behind that takes long, at most four at a time, and has a time for
  all of them. Here each packing is left out at once and there is no such bound.
  `crates/celld/l0_retention_tests.rs` covers both.
