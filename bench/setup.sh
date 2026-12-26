#!/bin/bash
# Fetches Restate's benchmark and server, and builds everything into bench/.work.
# Needs git, go, node and blood.
set -e
cd "$(dirname "$0")"; mkdir -p .work; W=$PWD/.work
[ -d $W/upstream ] || git clone -q --depth 1 https://github.com/restatedev/durable-execution-benchmark $W/upstream
(cd $W/upstream/loadgen && go build -o $W/loadgen .)
(cd $W/upstream/restate && npm ci --silent && npx tsc --noEmitOnError)
mkdir -p $W/server && (cd $W/server && npm init -y >/dev/null && npm i --silent @restatedev/restate-server@${RESTATE_VERSION:-1.8.2})
(cd .. && blood build bench.main --release -o $W/clot-server)
