#!/bin/bash
# check.sh TERMS LOG CRASHES DAMAGE [FLAW]: tries every order of events in a world of that size.
# COPIES=TRUE lets machines drop the start of the log. SPARES=d has one more machine, which can take the place of another.
# WALKS=N follows that many random orders, of up to 60 events, instead of trying all. That gets into worlds that are too big for that.
# Needs java, and tla2tools.jar from github.com/tlaplus/tlaplus in $TLA_JAR.
set -e
W=$(mktemp -d); trap 'rm -rf "$W"' EXIT; cp "$(dirname "$0")/Replica.tla" "$W"; cd "$W"
cat > Replica.cfg <<C
SPECIFICATION Spec
CONSTANTS Machines = {a, b, c${SPARES:+, $SPARES}}
          Spares = {${SPARES}}
          MaxTerm = $1
          MaxLog = $2
          MaxCrashes = $3
          MaxDamage = $4
          Copies = ${COPIES:-FALSE}
          Flaw = "${5:-none}"
SYMMETRY Same
INVARIANTS OneLeaderPerTerm OneHistory NewestLeaderHasAll LeaderHasWholeCopy
CHECK_DEADLOCK FALSE
C
java -XX:+UseParallelGC -Xmx${MEMORY:-4g} -cp "$TLA_JAR" tlc2.TLC ${WALKS:+-simulate num=$WALKS -depth 60} -workers ${WORKERS:-auto} -metadir "$W/states" Replica.tla 2>&1
