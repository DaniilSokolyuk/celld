#!/bin/sh
# Judge the core simulator over many seeds.
#
#   crates/sim/sweep.sh ci              the test suite, under one minute
#   crates/sim/sweep.sh night [FIRST]   30 minutes of new seeds, from FIRST
#
# THREADS (default 4) is how many processes run at once, and MINUTES (default
# 30) how long the night takes. The night starts at a seed that depends on the
# day, so each one sees new seeds; it prints the range. It fails on a seed
# whose failure no documented bug explains (`celld_sim::known::excused`).
set -eu
cd "$(dirname "$0")/../.."
threads=${THREADS:-4}
case "${1:-ci}" in
ci)
  exec cargo test --profile sim -p celld-sim
  ;;
night)
  first=${2:-$(($(date +%s) / 86400 * 1000000))}
  ;;
*)
  echo "usage: $0 ci | night [FIRST]" >&2
  exit 2
  ;;
esac
cargo build --profile sim -p celld-sim
cp target/sim/celld-sim target/celld-sim-validated
cargo build --profile sim-unvalidated -p celld-sim
end=$(($(date +%s) + ${MINUTES:-30} * 60))
out=$(mktemp -d)
trap 'rm -rf "$out"' EXIT
echo "seeds from $first"
# Each worker takes its own part of the seeds, and turns between the core with
# its invariants, the core as it ships, the rolling update of pods, uploads in parts, and
# objects that sleep after seconds.
worker() {
  seed=$(($1 + $2 * 100000))
  short=$seed
  turn=0
  while [ "$(date +%s)" -lt "$end" ]; do
    range=$seed..$((seed + 50))
    sweep target/celld-sim-validated --swarm
    sweep target/sim-unvalidated/celld-sim --swarm
    sweep target/sim-unvalidated/celld-sim --rollout
    sweep target/sim-unvalidated/celld-sim --swarm --large-uploads
    seed=$((seed + 50))
    # Its runs are longer, above all with the invariants. A part of a turn leaves the
    # others their seeds.
    range=$short..$((short + 20))
    case $((turn % 4)) in
    0) sweep target/celld-sim-validated --short-sleep ;;
    *) sweep target/sim-unvalidated/celld-sim --short-sleep ;;
    esac
    turn=$((turn + 1))
    short=$((short + 20))
  done
}
sweep() {
  echo "BEGIN $* $range"
  "$@" --strict --seeds "$range" || true
}
i=0
while [ "$i" -lt "$threads" ]; do
  worker "$first" "$i" >"$out/$i" 2>/dev/null &
  i=$((i + 1))
done
wait
cat "$out"/* | awk '/^(FAIL|WATCH) / {
  if (match($0, /t=[0-9]+:? [a-z-]+/)) { split(substr($0, RSTART, RLENGTH), a, " "); print $1, a[2] }
}' | sort | uniq -c | sort -rn
cat "$out"/* | awk '/ seeds failed$/ {f += $1; n += $3} END {print f + 0, "of", n + 0, "runs failed"}'
# How far the check of idle cells had to wait for slow stops and long turns.
cat "$out"/* | awk '/^WATCH .* idle-waits-for-a-place/ {
  runs[$2]; match($0, /unused for [0-9]+/); ms = substr($0, RSTART + 11, RLENGTH - 11) + 0
  if (ms > most) { most = ms; seed = $2 }
} END { for (run in runs) n++; print n + 0, "runs had an idle cell that waited, the longest", most + 0, "ms", seed }'
# A binary that dies prints no count, and its seeds have shown nothing.
begun=$(cat "$out"/* | grep -c '^BEGIN ' || true)
ended=$(cat "$out"/* | grep -c ' seeds failed$' || true)
echo "$ended of $begun ranges ran to the end"
if [ "$ended" -eq 0 ] || [ "$ended" -ne "$begun" ]; then
  echo "seeds are missing" >&2
  exit 1
fi
if cat "$out"/* | grep '^NEW '; then
  echo "failures that no documented bug explains" >&2
  exit 1
fi
