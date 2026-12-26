#!/bin/bash
# Checks the checker: TLC has to find what each of these mistakes breaks.
# The numbers are the smallest worlds where that can happen: terms, log length, power cuts, damage.
cd "$(dirname "$0")"
one() {
  read -r a b c d flaw <<< "$1"
  out=$(WORKERS=1 MEMORY=${MEMORY:-2500m} timeout ${LIMIT:-600} ./check.sh $a $b $c $d "$flaw")
  found=$(grep -oE "Invariant \w+ is violated" <<< "$out" | head -1)
  echo "${found:-NOT CAUGHT}: $flaw ($(grep -c '^State ' <<< "$out") steps)"
}
export -f one
tr '\n' '\0' <<'L' | xargs -0 -P${JOBS:-4} -I{} bash -c 'one "$1"' _ {}
1 1 0 0 votes twice
2 1 0 0 votes for a shorter log
1 1 1 0 sends before flushing
2 2 1 0 asks before flushing
2 1 1 0 counts its own unflushed copy
2 1 0 1 forgets what it vouched for
2 1 0 1 leads while damaged
2 1 0 0 trusts its unchecked tail
4 2 0 0 commits an older term's entry
3 3 1 0 ignores the chain
L
