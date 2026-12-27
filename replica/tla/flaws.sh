#!/bin/bash
# Checks the checker: TLC has to find what each of these mistakes breaks.
# The numbers are the smallest worlds where that can happen: terms, log length, power cuts, damage, and
# whether the start of the log is dropped, and the machine that can take another one's place (- for none).
cd "$(dirname "$0")"
one() {
  read -r a b c d COPIES SPARES flaw <<< "$1"; [ "$SPARES" = - ] && SPARES=; export COPIES SPARES
  # That needs many events, so random walks find it sooner.
  [ "$flaw" = "changes before the last is certain" ] && export WALKS=100000000
  out=$(WORKERS=1 MEMORY=${MEMORY:-2500m} timeout ${LIMIT:-600} ./check.sh $a $b $c $d "$flaw")
  found=$(grep -oE "Invariant \w+ is violated" <<< "$out" | head -1)
  echo "${found:-NOT CAUGHT}: $flaw ($(grep -c '^State ' <<< "$out") steps)"
}
export -f one
grep -E "${ONLY:-.}" <<'L' | tr "\n" "\0" | xargs -0 -P${JOBS:-4} -I{} bash -c 'one "$1"' _ {}
1 1 0 0 FALSE - votes twice
2 1 0 0 FALSE - votes for a shorter log
1 1 1 0 FALSE - sends before flushing
2 2 1 0 FALSE - asks before flushing
2 1 1 0 FALSE - counts its own unflushed copy
2 1 0 1 FALSE - forgets what it vouched for
2 1 0 1 FALSE - leads while damaged
2 1 0 0 FALSE - trusts its unchecked tail
4 2 0 0 FALSE - commits an older term's entry
3 3 1 0 FALSE - ignores the chain
2 2 0 0 TRUE - drops before the copy is committed
2 2 1 0 TRUE - goes on before it has started over
2 2 0 0 FALSE d swaps in one step
2 3 0 0 FALSE d changes before the last is certain
L
