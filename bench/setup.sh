#!/bin/bash
# Fetches Restate's benchmark and server, and builds everything into bench/.work.
# Needs git, go, node and blood. With TEMPORAL=1 also Temporal, which needs PostgreSQL 16 and takes a while to build.
set -e
cd "$(dirname "$0")"; mkdir -p .work; W=$PWD/.work
[ -d $W/upstream ] || git clone -q --depth 1 https://github.com/restatedev/durable-execution-benchmark $W/upstream
(cd $W/upstream/loadgen && go build -o $W/loadgen .)
(cd $W/upstream/restate && npm ci --silent && npx tsc --noEmitOnError)
mkdir -p $W/server && (cd $W/server && npm init -y >/dev/null && npm i --silent @restatedev/restate-server@${RESTATE_VERSION:-1.8.2})
(cd .. && blood pkg fetch && blood build bench.main --release -o $W/clot-server)

if [ -n "$TEMPORAL" ]; then
  T=$W/temporal; mkdir -p $T/bin
  [ -x $T/bin/server ] || GOFLAGS=-mod=mod GOBIN=$T/bin go install go.temporal.io/server/cmd/server@v1.32.2
  [ -x $T/bin/sql ] || GOFLAGS=-mod=mod GOBIN=$T/bin go install go.temporal.io/server/cmd/tools/sql@v1.32.2
  [ -d $T/app ] || cp -r $W/upstream/temporal $T/app
  (cd $T/app && npm ci --silent && npm run build)
  python3 temporal.py
fi
