# How clot is built

## How it works

The storage is one append-only log file, and a folder next to it with the [results](run.md#how-long-workflows-are-remembered) of workflows that have ended and with those that [wait for long](run.md#workflows-that-wait). What the engine knows about all others is in memory, and is rebuilt from the log on start. The log is [rewritten](run.md#how-long-workflows-are-remembered) when most of it is about the past.

A workflow runs again from the top whenever there's something to do, and past effects are answered from its history. Before a workflow touches the outside world, everything that led to it must be on disk. So it stops, waits for the next flush, and replays. All the workflows in a round share that flush.

Workers are other processes. They get a workflow's input and history, run it as far as it goes, and send back what to add to the history. The engine checks every record: a worker can only add to the workflow it was given. [PROTOCOL.md](../sdk/PROTOCOL.md) says how they talk, and what it takes to write another SDK.

**Why not green threads?** They make waiting cheap, and here waiting is already free: a workflow that waits is only a history, with no stack or thread. They wouldn't isolate anything, because they share one memory and one crash ends them all.

| | |
|---|---|
| `clot/engine.blood` | Starting, signalling and running workflows |
| `clot/journal.blood`, `clot/hand.blood`, `clot/doing.blood` | Replay, and what a workflow may do |
| `clot/state.blood` | The state, and the records that change it |
| `clot/file.blood`, `clot/copy.blood` | The log on disk, recovery, and rewriting it |
| `clot/box.blood`, `clot/park.blood`, `clot/shelf.blood` | The files next to it: results, workflows that wait, and a long queue |
| `clot/crew.blood`, `clot/desk.blood`, `clot/known.blood` | Workers, and what they have |
| `clot/lock.blood`, `clot/room.blood`, `clot/limit.blood`, `clot/lend.blood` | Locks, limits on steps, and limits on workflows |
| `clot/mail.blood`, `clot/split.blood` | Several engines, and what they tell each other |
| `clot/look.blood`, `clot/tally.blood`, `clot/trace.blood` | Lists, metrics and traces |
| `clot/derive.blood`, `clot/steps.blood`, `clot/flow.blood`, `clot/aside.blood` | [Workflows in Blood](blood.md) |
| `clot/web.blood`, `clot/courier.blood`, `courier/` | HTTP calls from the engine |
| `replica/` | Keeping the log on several machines |
| `program/`, `server/` | The program `clot`: the HTTP API, its commands, workers that connect, and [clusters](run.md#running-a-cluster) |
| `sdk/` | TypeScript and Python |

## Tests

```sh
blood test
blood test 'clot.anything can go wrong' --release --seeds 0:1000
```

`'clot.whatever is cancelled pays everything back'` is another one, for cancelling, killing, racing and starting later.

The second is a deterministic simulation. Each seed makes up random workflow programs, then runs them through disk errors, power cuts, restarts and dying workers and couriers, and checks every charge, email, message and sleep. A failing seed fails the same way every time.

`clot/restate_tests.blood` has tests ported from Restate's own suites. [design/restate-tests.md](design/restate-tests.md) lists all of them and what the missing ones wait for.

From outside, with real servers, workers and clients:

```sh
conformance/all.sh quick     # what every change should pass, a few minutes. GitHub runs it too
conformance/all.sh           # everything that ends by itself in a minute or two
```

These are the checks, to run one alone or for longer. Some take more machines, time or tools, so `all.sh` leaves them out: `network_check`, `peer_check`, `openapi_check`, `dashboard_check` and the clusters that lose disks. `check.py` runs random programs in an SDK and in Blood, which have to send the same bytes:

```sh
python3 conformance/check.py bin/conformance same python   # or typescript, or bun
python3 conformance/check.py bin/conformance kill typescript   # the same, with `kill -9`
python3 conformance/sdk_check.py python   # mistakes in workflows, and speed
python3 conformance/api_check.py bin/clot bun python   # clients and workflows over HTTP, with `kill -9`
python3 conformance/cluster_check.py bin/clot typescript python 5000 60   # three machines: kills, freezes and cut links
python3 conformance/forget_check.py bin/clot   # results kept for 3 seconds, with `kill -9`
REPLACE=1 python3 conformance/cluster_check.py bin/clot python python 9000 75   # and lost disks, with new machines for old ones
python3 conformance/network_check.py bin/clot   # three network stacks with a slow, lossy, broken network in between. Needs root
python3 conformance/child_check.py bin/clot python 3   # what becomes of the workflows that one started, when it is cancelled, killed or slow. Also typescript and bun
python3 conformance/peer_check.py bin/clot   # strangers, recordings and nonsense between machines. Needs `pip install noiseprotocol`
CLUSTER=3 python3 conformance/forget_check.py bin/clot   # and with machines that are away for long
python3 conformance/results_check.py bin/clot   # results on disk, with `kill -9`. With CLUSTER=3, disks damage files too
python3 conformance/queue_check.py bin/clot   # a queue that's too long for memory, with `kill -9`. Also with CLUSTER=3 and ENGINES=3
python3 conformance/loop_check.py bin/clot python   # chats that go on and on in a loop with checkpoints, with `kill -9`. Or typescript, or bun. Also with CLUSTER=3 and ENGINES=3
python3 conformance/park_check.py bin/clot   # workflows that wait on disk, with `kill -9`. Also with CLUSTER=3
python3 conformance/rolling_check.py bin/clot   # one new version after the other, with `kill -9`. Also with CLUSTER=3
python3 conformance/move_check.py bin/clot python   # moving workflows between versions, and commands with one. Or typescript
python3 conformance/function_check.py bin/clot   # functions on a pretend platform: how many get called, with `kill -9` for all
python3 conformance/open_check.py bin/clot   # programs with clot inside, with `kill -9` for them and for the engine
python3 conformance/partial_check.py bin/clot python,typescript,bun   # workers that each only have one workflow, with `kill -9`. Also with ENGINES=3 and CLUSTER=3
python3 conformance/engines_check.py bin/clot 3 typescript   # three engines that need each other, with `kill -9`. Or python, or bun
python3 conformance/busy_check.py bin/clot   # more work and more clients than there's room for, with both SDKs. Also with ENGINES=3
python3 conformance/slow_check.py bin/clot python   # slow steps, with `kill -9`. Or typescript, or bun. Also with CLUSTER=3, ENGINES=3 and POLITE=1
python3 conformance/many_check.py bin/clot python   # more slow steps at once than there's room for threads. Or typescript, or bun
python3 conformance/crowd_check.py bin/clot   # more connections than it may open files. Also with ENGINES=3 and 2000 files
python3 conformance/limit_check.py bin/clot   # never more at once than the limits allow, with `kill -9`. Also with CLUSTER=3
python3 conformance/look_check.py bin/clot   # lists, histories, restarts and metrics, with `kill -9`. Also with CLUSTER=3
python3 conformance/pause_check.py bin/clot   # pausing, and changing values from outside, with `kill -9`. Also with CLUSTER=3
python3 conformance/parts_check.py bin/clot   # a cluster with several engines, started the wrong way
python3 conformance/trace_check.py bin/clot python   # every span that a pretend collector gets. Or node, or bun. Also with ENGINES=3
python3 conformance/openapi_check.py bin/clot   # everything in the OpenAPI description, on a real server. Needs `pip install openapi-spec-validator jsonschema`
python3 conformance/readme_check.py bin/clot   # every example of the README, and all links. With the path of `tsc`, their types too
python3 conformance/tool_check.py bin/clot   # `clot list`, `show`, `retry` and `patches`, with workflows in every state. With a 3 at the end, for three engines
CLOT_ENGINE=bin/clot node --test conformance/simulate_check.ts   # `simulate`, the helper for tests of workflows. Also `bun test ./conformance/simulate_check.ts`
(cd conformance && CLOT_ENGINE=../bin/clot PYTHONPATH=../sdk/python python3 -m unittest simulate_check)   # the same in Python
node conformance/dashboard_check.mjs bin/clot   # the dashboard in a real browser, and other web pages that attack it. With a 3 at the end, for three engines. Needs `playwright`
python3 conformance/dev_check.py bin/clot python   # `clot dev`, with someone who changes, breaks and fixes the code. Or node, or bun
python3 conformance/http_check.py bin/clot   # rude clients, and answers only after the flush. With a 3 at the end, for three engines
python3 conformance/skill_check.py bin/clot   # the examples of the skill for coding agents, and those in docs/blood.md
python3 conformance/examples_check.py bin/clot bin/shop   # examples/, as someone would who just cloned this
python3 conformance/apart_check.py bin/clot   # clot as a package in a Blood project of its own
```

## Packages

`useclot` for npm and PyPI has the SDK and the engine in it, so there's nothing else to install. The engines for Linux are static and run on any distribution, and on any CPU of their kind:

```sh
BLOOD_CPU=generic blood build program.main --release --target x86_64-unknown-linux-musl -o clot-linux-x64       # needs musl-dev
BLOOD_CPU=generic blood build program.main --release --target aarch64-unknown-linux-musl -o clot-linux-arm64    # needs BLOOD_MUSL_SYSROOT too
BLOOD_CPU=generic MACOSX_DEPLOYMENT_TARGET=15.0 blood build program.main --release -o clot-darwin-arm64         # on a Mac
python3 packages/make.py dist tsc linux-x64=clot-linux-x64 linux-arm64=clot-linux-arm64 darwin-arm64=clot-darwin-arm64
python3 packages/check.py dist                  # installs them with npm, Bun, pnpm, pip and uv, and kills what they start
```

The first two need musl for that system: `BLOOD_MUSL_SYSROOT` is where Debian's `musl-dev` for arm64 was unpacked. The engine for ARM passes `check.py` with npm and pip on a real CPU, but HTTP calls for workflows are untested there. The one for Macs (`darwin-arm64`) has to be built on a Mac, and passes the same checks. `check.py` itself needs `/proc`, so on a Mac it has to be changed first. The version is in `server/options.blood` and in `clot.py`, and both have to be the same.

## Benchmark

```sh
blood build bench.main --release -o clot-bench && ./clot-bench check
```

`clot-bench check` shows what a crash, an endless loop, a memory leak and a stack overflow do to 5,000 other workflows. `bench/crew.py ./clot-bench` kills real workers and the engine at random, and checks that no email is sent twice. `bench/calls.py ./clot-bench` does the same to the courier, and compares every answer with what a real server saw.

[bench/](../bench/README.md) runs Restate's own benchmark against clot, Restate and Temporal, on one machine and as [clusters on the same three](../bench/README.md#clusters-of-clot-restate-and-temporal-28-december-2026).

## What's missing

- Making clusters bigger or smaller, and a number that lets others refuse a replaced leader. See [design/cluster.md](design/cluster.md).
- [Some workflows that wait](run.md#workflows-that-wait) stay in memory, however long that takes. The results of a workflow's children stay there until it ends.
- A crash of the engine can leave up to a round's worth of steps to be repeated or reported.
- [design/restate-tests.md](design/restate-tests.md) has what Restate's own tests ask for that clot can't do.
