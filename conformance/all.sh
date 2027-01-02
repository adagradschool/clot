#!/bin/bash
# Builds clot and checks it from outside: real servers, workers and clients, many of which get killed.
#
#     conformance/all.sh          # everything, about 6 minutes on 4 cores
#     conformance/all.sh quick    # what every change should pass, a few minutes
#
# Needs blood, node, bun and python3, and `tsc` for the types of the examples. What each check said is in conformance/said.
# It's as many at once as there are cores. JOBS says otherwise, and NO_BUILD=1 takes what's in bin/.
set -uo pipefail
cd "$(dirname "$0")/.."
export C=$PWD/bin/clot PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 TSC=${TSC:-$(command -v tsc)}
mkdir -p bin conformance/said && rm -f conformance/said/*
if [ -z "${NO_BUILD:-}" ]; then
  blood pkg fetch && blood build program.main --release -o bin/clot && blood build shop.main --release -o bin/shop &&
    blood build conformance.main --release -o bin/conformance || exit 1
fi

one() {
  local name=$1 begin=$SECONDS; shift
  if timeout 300 env "$@" > "conformance/said/$name" 2>&1; then echo "ok    $name, $((SECONDS - begin)) s"; else echo "WRONG $name: $(tail -n 1 "conformance/said/$name" | cut -c1-300)"; return 1; fi
}
export -f one

quick="readme python3 conformance/readme_check.py $C $TSC
skill python3 conformance/skill_check.py $C $TSC
examples python3 conformance/examples_check.py $C bin/shop
apart python3 conformance/apart_check.py $C
sdk-python python3 conformance/sdk_check.py python
sdk-node python3 conformance/sdk_check.py typescript
sdk-bun python3 conformance/sdk_check.py bun
same-python python3 conformance/check.py bin/conformance same python 402 200
same-node python3 conformance/check.py bin/conformance same typescript 402 200
kill-bun python3 conformance/check.py bin/conformance kill bun
simulate-node CLOT_ENGINE=$C node --test conformance/simulate_check.ts
simulate-bun CLOT_ENGINE=$C bun test ./conformance/simulate_check.ts
simulate-python CLOT_ENGINE=$C PYTHONPATH=conformance:sdk/python python3 -m unittest simulate_check
tool python3 conformance/tool_check.py $C
dev-python python3 conformance/dev_check.py $C python
dev-node python3 conformance/dev_check.py $C node
http python3 conformance/http_check.py $C
guest python3 conformance/guest_check.py $C
open-node python3 conformance/open_check.py $C node
far-python python3 conformance/far_check.py $C python
many-python python3 conformance/many_check.py $C python"
rest="far-node python3 conformance/far_check.py $C typescript
far-bun python3 conformance/far_check.py $C bun
many-bun python3 conformance/many_check.py $C bun
slow-python python3 conformance/slow_check.py $C python
kill-python python3 conformance/check.py bin/conformance kill python
kill-node python3 conformance/check.py bin/conformance kill typescript
open-python python3 conformance/open_check.py $C python
dev-bun python3 conformance/dev_check.py $C bun
tool-3 python3 conformance/tool_check.py $C 3
http-3 python3 conformance/http_check.py $C 3
gone-python python3 conformance/gone_check.py $C python
gone-node python3 conformance/gone_check.py $C typescript
move-python python3 conformance/move_check.py $C python
move-node python3 conformance/move_check.py $C typescript
child-python python3 conformance/child_check.py $C python
child-node-3 python3 conformance/child_check.py $C typescript 3
child-bun python3 conformance/child_check.py $C bun
parts python3 conformance/parts_check.py $C
function-python python3 conformance/function_check.py $C python
function-node python3 conformance/function_check.py $C node
rolling-cluster CLUSTER=3 ENGINES=3 python3 conformance/rolling_check.py $C 18 5
look-cluster CLUSTER=3 ENGINES=3 python3 conformance/look_check.py $C 3000 6 2
engines-cluster CLUSTER=3 python3 conformance/engines_check.py $C 3 typescript 3000 10 4
engines python3 conformance/engines_check.py $C 3 python 1500 8 5
limit python3 conformance/limit_check.py $C python
pause python3 conformance/pause_check.py $C typescript
api python3 conformance/api_check.py $C typescript python 1000 6
results python3 conformance/results_check.py $C
forget python3 conformance/forget_check.py $C
queue-3 ENGINES=3 python3 conformance/queue_check.py $C 24000 8 41
queue-cluster CLUSTER=3 python3 conformance/queue_check.py $C 24000 8 42
park python3 conformance/park_check.py $C 15000 6
loop-python python3 conformance/loop_check.py $C python
loop-bun ENGINES=3 python3 conformance/loop_check.py $C bun
loop-cluster CLUSTER=3 ENGINES=3 python3 conformance/loop_check.py $C typescript 12 150 6 2
cluster python3 conformance/cluster_check.py $C typescript python 5000 60"

if [ "${1:-}" = quick ]; then all=$quick; else all="$quick
$rest"; fi
if echo "$all" | xargs -P "${JOBS:-$(nproc)}" -I{} bash -c 'one {}'; then echo "all $(echo "$all" | wc -l) checks passed"; else echo "something is WRONG, see conformance/said"; exit 1; fi
