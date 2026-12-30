# Running clot

## A server

```sh
blood pkg fetch    # once, after cloning
mkdir -p bin && blood build program.main --release -o bin/clot && export PATH=$PWD/bin:$PATH
clot --log shop.log --workers 4 -- node orders.ts
```

That starts your program four times as workers, and an [HTTP API](http.md) on `127.0.0.1:7878`. `clot --help` has the options. It can be killed at any time. Start it again with the same log, and everything carries on.

- **Nothing is answered before it's on disk.**
- **Without a token, only programs on this machine get in**, and of all web pages only [the dashboard](#the-dashboard). Set `CLOT_TOKEN` to change that. The server has no TLS, so put something in front of it that does if it leaves your machine.
- **`--private KIND`** keeps clients from starting that kind: only other workflows can. Someone who knows the token can still do everything else with it.
- **The engine is one thread.** Slow requests don't hold it up, but it can't use more than one core. There can be [several](#using-more-cores), and workers can be [anywhere](#workers-on-other-machines).

### While you write them

`clot dev orders.ts` starts an engine and your program, prints what the workflows do, and starts the program again whenever a file with code changes. The engine stays, so workflows go on with the new code, and stuck ones are tried again.

```
$ clot dev orders.ts
— clot is at http://127.0.0.1:7878, with orders.ts. Open that in a browser to see the workflows. What happened so far is in clot-dev.log
order-1  begins order: "dune"
order-1  charge "dune" failed: no answer. Again in 87 ms
order-1  charge "dune" → "txn-7"
order-1  waits for signal "approval", for 3 days at most
— orders.ts changed, so orders.ts starts again
```

- **The first time a step fails**, it also prints where in your code.
- **`--fresh`** forgets what happened before. Without it, everything is there again next time.
- **It runs `.py` files with `python3`, and `.ts` and `.js` files with `node`**, or with `bun` if there's a `bun.lock` or no `node`. For anything else, say how: `clot dev -- uv run orders.py`.
- **It looks at every code file below this folder**, but not in `node_modules`, `venv` or folders that begin with a dot.
- **It's not for a server.** There's one worker, and if the program ends, it stays that way until a file changes.

## Workers on other machines

The same program works anywhere. Start it yourself, and `serve` connects to the engine:

```sh
CLOT_TOKEN=... clot --log shop.log --listen 0.0.0.0:7878           # no command: it waits for workers
CLOT_TOKEN=... CLOT_URL=https://clot.example.com node orders.ts            # as many as you like, wherever you like
```

`serve([order], { url, token })` and `clot.serve([order], url=…, token=…)` say it in the program instead.

- **Workers connect to the engine**, never the other way around. So only the engine needs an address, and workers can be behind a firewall. [Functions](#functions-that-only-run-when-theres-work) get called first, and then do the same.
- **It's the same as over a pipe after that**: one workflow at a time for each connection, and the same rules when one crashes. A broken connection counts as a crash, because nobody can tell the difference.
- **If one vanishes, more steps can end as `Interrupted` than over a pipe.** Its last answers may have got lost, so nobody knows how far it got. That's why each connection has at most four workflows at a time that are about to do a `once` step.
- **Stopping one is safe.** On SIGTERM and SIGINT it finishes the steps it's on, and the engine gives the rest to others. So you can replace workers while everything runs.
- **They connect again by themselves**, after the engine or the network was away.
- **Let something restart them**, like systemd or Kubernetes. If a workflow never pauses for longer than `--limit`, its worker ends itself.
- **`atOnce` (`at_once`) opens several connections from one process.** You rarely need it: slow steps don't hold up others anyway. A crash takes down whatever they all were at, and after three in a row the engine may set aside a workflow that did nothing wrong.
- **Each worker only gets [the workflows it has](#workers-that-only-have-some-workflows).**
- **The engine speaks no TLS.** Put a proxy that does in front of it, one that lets `Upgrade` through, or use a private network. The token lets workers and clients in alike.

### Workers that only have some workflows

One program can handle the payments and another one the mails, in another language if you like. Every worker says which
workflows it has when it arrives, and only gets those. There's nothing to set.

- **They still work together.** An order can start a payment and a mail, and wait for both, wherever those run.
- **A name that no worker ever had is refused**, so a typo shows at once: `there's no workflow called "ordr". There's only mail, order and pay`. The engine remembers the names, also after a restart. Before the first worker came, it takes anything. It also does if there are [functions](#functions-that-only-run-when-theres-work): the engine can't tell what a function has before it calls it.
- **If a workflow's workers are gone, it waits** until one comes that has it. `GET /workflows?doing=no-worker` shows those. They don't hold up the others. It's the same if one workflow starts another one that nobody has.
- **[Versions](#versions-of-the-code) work as before.** Each program of a version says what it has. A workflow, and those that it starts, stay on one version, so give all programs the new one before you promote it.

## Functions that only run when there's work

On platforms like AWS Lambda or Vercel, nothing runs until someone calls. So the engine does, and then the function connects like any other worker, does what there is to do, and ends:

```ts
import { onLambda, onRequest } from "useclot";

export const POST = onRequest([order]);              // for platforms that take a Request and give a Response
export const handler = onLambda([order]);            // for AWS Lambda, with a function URL whose auth type is NONE
```

```python
handler = clot.on_lambda([order])           # app = clot.on_request([order]) for WSGI
```

```sh
CLOT_TOKEN=... clot --log shop.log --listen 0.0.0.0:7878 --function https://shop.example.com/work
```

The function needs `CLOT_URL`, where it reaches the engine, and the same `CLOT_TOKEN`.

- **One call can do a lot**: every step of a workflow, and several workflows at once (`atOnce`, 8). While they all sleep or wait for signals, nothing runs.
- **Busy means more calls.** If work waits for 0.25 s, one more is called, then two more, and so on, up to `--function-calls` (10) at once.
- **It ends after 0.3 s without work** (`idle`, `"300ms"`). You pay for those, but starting anew takes time too.
- **It stops taking work before its time is up** (`most`: `"50s"`, or on Lambda all but the last 10 s). What's left goes on in the next call. A step that takes longer than the platform allows is cut off every time.
- **If a call goes wrong, the engine waits longer each time**, from 1 s to 1 minute, and says why on stderr. What crashes a function counts like a crash of any worker.
- **The function has to be able to reach the engine.** An engine in a private network can't be reached from outside.
- **With several [engines](#using-more-cores), or in a [cluster](#running-a-cluster), nothing changes**, but each engine calls by itself. So it can be one call for each where a single engine would need one.
- **For a new version, add another function**: `--function v1=URL --function v2=URL`, each with its `CLOT_VERSION`. Then `promote("v2")`, [see below](#versions-of-the-code).
- **Only the token protects it.** The engine sends it with every call, so it insists on `https://`.
- **It hasn't run on a real platform yet**, only on pretend ones on the same machine.

## Versions of the code

A workflow runs again from the top whenever it carries on, so its code has to stay what it was when it began. [`patched`](../README.md#when-it-grows) lets the code itself decide. The other way is to keep the old workers until their workflows are done. Give every version of your code a name, such as its commit:

```ts
await serve([order], { version: "2026-05-01" });     // clot.serve([order], version="2026-05-01"), or CLOT_VERSION
```

`clot` is a `Client`:

1. Start workers with the new version, next to the old ones. Nothing changes yet.
2. `clot.promote("2026-05-01")`. From now on, new workflows get it. Those that began stay with theirs.
3. Stop the old workers once `clot.versions()` says that none of theirs are `unfinished`.

- **If the new one is no good, promote the old one again.** What began on the new one stays there.
- **To fix a bug in running workflows**, have a new version take them over: `moveVersion(from, to)` (`move_version`), or `move(id, to)` for one. Any that already did something the new code wouldn't have done get stuck, and nothing is lost: move them back and `retry`.
- **Without workers of its version, a workflow waits.** It isn't stuck, and `versions()` shows it as `ready`.
- **Children get their parent's version.**
- **The first version is current by itself.** So is that of `-- COMMAND`, whenever you start the engine with another one than the last time. The old version then needs workers that connect.
- **Without versions, nothing changes:** any worker gets any workflow. When you add them, workflows that began without one go to the current version.

In a [cluster](#running-a-cluster) it's all the same.

## Looking into it

```
$ clot list
order-17  stuck     2h  charge: input was {"id":"0.71"}, now {"id":"0.82"}
order-3   retrying  4m  charge, 9 tries: no answer (again in 41s)
order-22  waiting   2d  signal "approval", until 1 Jan

$ clot show order-22      # its steps, with what went in and what came out
$ clot show chat-3 --checkpoint 12    # what a loop did before that checkpoint
$ clot retry order-17     # it goes on, after a fix
$ clot patches            # which `patched` can go from the code
```

These work from anywhere that reaches the engine: `CLOT_URL` says where it is, or where they are if it's a cluster, and `CLOT_TOKEN` is its token. `clot list` puts first what needs someone, and shows 100. `--most`, `--doing`, `--kind`, `--version`, `--prefix` and `--status` choose others, and `--json` is for scripts. `clot --help` has them all.

The same from a program:

```ts
const clot = new Client();
for await (const w of clot.list({ status: "unfinished" })) console.log(w.id, w.doing, w.why);    // order-1 waiting signal "approval"

const h = await clot.history("order-1");
h?.steps;       // [{ step: 1, what: "charge", state: "done", input: "…", answer: "\"txn-7\"", at: 1798349493109 }, …]

await clot.pause("order-1");    // it does nothing until
await clot.resume("order-1");
await clot.retry("order-1");    // a stuck one, after the fix
await clot.kill("order-1");     // ends it at once. Nothing gets undone
```

- **`doing` says where it stands**: `running`, `retrying`, `waiting`, `no worker`, `paused` or `stuck`. `why` says why it isn't further, and `since` since when. Only `stuck` surely needs a person.
- **A list has everyone who's there the whole time**, in memory or on disk, in no useful order. One that ends meanwhile can come twice. A page with a filter can be empty and still have a `next`, because a page only looks at about 1,000 workflows.
- **`history` works while a workflow runs**, and doesn't wake it if it's on disk. Once it has ended, only those that failed keep their steps, for as long as their result. `--history all` keeps everyone's, `--history none` nobody's, and `--history payment=all` is for one kind. They're on disk, but they can be much bigger than results.
- **A `loop` only shows what came after its last checkpoint.** `checkpoints` in its history says how many there were, and `clot.history("chat-3", { checkpoint: 12 })` or `history("chat-3", checkpoint=12)` has what was before that one, for as long as it's kept.
- **`long` is there if a workflow goes through more than 2,000 steps** whenever something happens. `clot list` and the dashboard say so too. A [`loop`](../README.md#when-it-grows) doesn't get there.
- **Times are from the first engine that wrote them down.** Older workflows don't have any.
- **Looking doesn't slow the workflows down.** Lists and metrics get at most a tenth of the engine's time, and wait their turn if there are many.

**What to watch in `/metrics`:**

| | |
|---|---|
| `clot_workflows_stuck_total` | Goes up when a workflow needs someone to look at it |
| `clot_workflows_ready`, `clot_workflows_ready_on_disk` | Keep growing when there are too few workers |
| `clot_starts_refused_total` | There were `--most-waiting` in line, so new workflows didn't start |
| `clot_waits_sent_off_total`, `clot_connections_reclaimed_total` | Go up when more clients want to connect than there are places for |
| `clot_workflow_seconds`, `clot_workflows_ended_total` | How long each kind of workflow takes, and how many fail |
| `clot_limit`, `clot_limit_running`, `clot_limit_waiting` | For each [limit on a pool](http.md#limits-on-whole-workflows): how many may run, do, and would like to |
| `clot_workflows_bytes` | How much memory the workflows take that are in memory |
| `clot_flush_seconds`, `clot_round_seconds` | A slow disk, or an engine that's too busy |
| `clot_leader`, `clot_member_behind`, `clot_member_silent_seconds` | In a cluster: whether anyone leads, and whether the others keep up. Ask every machine, because each one answers for itself |

Counters start at 0 again when the engine does, or when another machine leads. At most 100 kinds of workflow get numbers of their own.

### The dashboard

Open the engine's address in a browser, like `http://127.0.0.1:7878`. It has the same list as `clot list`, and each workflow has a page with its steps, how long they took, and what went in and came out. There you can also try a stuck one again, send a signal, and pause or cancel. It has nothing that the [HTTP API](http.md) doesn't have, and no charts: `/metrics` is there for those.

- **With `CLOT_TOKEN` set, it asks for the token.** It stays in that browser tab until you close it. Whoever has it can do everything, so the dashboard has no accounts, and nobody who may only look.
- **Without a token, it only works on the engine's machine**, through `localhost` or `127.0.0.1`. Other websites that you visit can't use the engine: it checks where each request comes from.
- **In a cluster, open any machine.** The page asks the others itself, so your browser has to reach them at the addresses in `--members`. If the page comes over `https://`, those have to be `https://` too.
- **"Over time" shows when each step ended.** Clot doesn't write down when one began, so a bar starts where the one before it ended. It includes the time a step waited for a worker.
- **"Show what was before" loads what a `loop` did before its last checkpoint**, one checkpoint at a time.
- **A workflow that's done has no steps any more**, and one that failed does, unless you [keep them](#how-long-workflows-are-remembered).

### Traces

Clot sends [OpenTelemetry](https://opentelemetry.io) traces to whatever takes OTLP over HTTP: the OpenTelemetry Collector, Jaeger, Grafana Tempo and most services.

```sh
clot --log shop.log --traces http://localhost:4318/v1/traces -- node orders.ts
```

Each workflow is a span, and so is each thing it does: steps, sleeps, waits and children, which go on in the same trace. Nothing in a workflow has to change for that.

- **If your program uses OpenTelemetry, `start` joins the trace that it's in.** Inside a step, the step is the current span, so HTTP libraries that use OpenTelemetry show up below it. The SDKs find it by themselves, and don't need it. Bun's own `fetch` doesn't show up.
- **Otherwise, a workflow begins a trace of its own.** `--traced 5` only does that for 5% of them. Over HTTP, send a `traceparent` header.
- **It outlives crashes**, sleeps of months, and moving to another machine. But spans are sent about once a second, and a crash can lose those that weren't.
- **The span of a workflow is only sent when it ends**, so until then its steps have a parent that isn't there yet.
- **It costs little:** with every step of 6,000 ten-step workflows a second traced, the engine used 8% more CPU. Without `--traces` it costs nothing that
  we could measure.
- **If nobody takes the spans, workflows don't wait.** Clot keeps the last 20,000, tries again, and counts what it lost in `clot_spans_lost_total`.
- **Names and errors are in the traces, but no inputs or answers.**
- `OTEL_EXPORTER_OTLP_HEADERS` and `OTEL_SERVICE_NAME` work as usual.

## Pausing and stopping

- **A paused workflow first finishes what it's in the middle of.** It misses nothing: signals, results and timers wait until it goes on. It stays paused after a restart, and can still be cancelled, which it hears of when it goes on, or killed.
- **A cancelled one gets `Cancelled`** the next time it would have to wait, and so do the workflows it started and waits for. Those it doesn't wait for go on, and so does one that someone else had started. Every branch that waits is told, because each may have something to undo. In a `race`, the first one that's told ends it.
- **If it's cancelled and never waits again, it just finishes.** One that hasn't begun never does.
- **`kill` ends a workflow at once**, with the children it waits for. It's also the way to get rid of one that's stuck.

## How long workflows are remembered

Once a workflow has ended, its history is dropped, and its result is kept for 24 hours. Until then, starting it again does nothing and gives the same result. After that nobody remembers it, and **starting it again runs it again**.

```sh
clot --log shop.log --keep 6h --keep payment=30d -- node orders.ts    # by kind
```

Over HTTP, `keep` says it for one workflow.

- **Give outside services an id of your own too**, like the order's number. However long clot remembers, a payment service that knows it can catch a repeat that comes later still.
- **It counts from when the workflow ended.** Stuck ones haven't, so they stay.
- **A child is remembered for as long as its parent runs**, so the parent can always ask how it ended. Except in a `loop`: once there's a checkpoint after the round that started it, it's remembered like any other. So keep what you need from it in the state.
- **What a `loop` did before a checkpoint is kept for as long**, counted from that checkpoint. With `--history none` it isn't kept at all. `--checkpoint 100` has checkpoints more often than every 500 steps.
- **Results are on disk.** In memory, each takes about 5 bytes, so clot can tell almost always without the disk that it has never seen an id. Only real repeats read a file.

The results are in `shop.log.results`, in files that never change. Every few megabytes, clot writes the ones it still has in memory to new files, sorted by how long they have left, and deletes each file once everything in it has expired. The files belong to the log: **back up and move both together**. If one is damaged or missing, clot stops and says so, because it could no longer tell whether a workflow has run.

### Workflows that wait

A workflow that has done nothing for a minute goes to a file in the same folder, history and all. It comes back into memory when it's time to wake, or when someone sends it a signal or cancels it. Asking how it's doing doesn't bring it back. About 20 bytes of each stay in memory, so [a million of them](../bench/README.md#a-million-that-wait) fit in 30 MB.

`--idle 10m` keeps them in memory for longer. These always stay there: workflows that have started others, those that wait for others or are waited for, and those that wait for a lock or for room at a step.

### More than the workers can do

When workflows come in faster than they get done, the queue goes to disk as well. For each kind, about 8 to 16 MB of them stay in memory, and the rest wait in files until it's nearly their turn. So [a million in line](../bench/README.md#a-long-queue) take 35 MB of memory, and a kind that no worker has isn't in anyone's way.

- **They still go in order, more or less.** Up to 32,768 share a file, and within one file the order is lost. Workflows that have begun go first.
- **These stay in memory:** those in line for a [limit on a pool](http.md#limits-on-whole-workflows) or behind another one with the same [key](http.md#keys).
- **There's an end to it.** With `--most-waiting N` (10 million, for each engine) in line, starting a new workflow is refused with `503` and `"busy":true`. It didn't start then. Both SDKs try again for as long as the `Client`'s `patience`.

**The same goes for clients that wait for a result.** Each takes a connection. When places get short, the server tells some of them that their workflow is safe and when to ask again, in `later_ms`, and they leave. Both SDKs do that by themselves. If still more come, connections that nobody has used for a second are closed, and newcomers wait until there's a place. How many fit depends on how many files the program may open: check `ulimit -n`, and raise it if `clot_waits_sent_off_total` keeps growing.

### The log

The log is rewritten once it has doubled, while everything goes on: each round writes some of what's still needed to a new file, which replaces the old one in the end. If the disk is too full for that, clot carries on with the old one.

## What happens when a workflow goes wrong

A worker is a process of its own, and the engine never runs your code. So:

| A workflow | What happens |
|---|---|
| crashes its worker | The engine starts another one, and the workflow is tried again. After 3 in a row it's stuck |
| runs for ever | The same, after `--limit` (10 s). Steps don't count |
| uses too much memory | The same, at `--memory` (512 MB). Not on a Mac, which has no such limit |
| gets too big for the engine | It's stuck at once. See below |
| has a mistake in its code | It's stuck. Fix it, then `retry` |

What else that worker was at isn't lost: a step that was cut off is done again, or with `once` its workflow gets `Interrupted`. Such a crash counts as a try, but never as the last one.

**How big a workflow may get:** the engine keeps its input, its steps with what went in and came out, and its unread signals. If that's more than `--workflow-memory` (64 MB), it's stuck, and says so. Nothing it did is lost: start the engine with a higher limit and `retry` it, and it goes on. A signal that doesn't fit gets a `413` instead, and changes nothing. `history` says how many `bytes` a workflow has. There's no limit for all of them together, but those that wait go to disk.

**What it isn't:** a sandbox for hostile code. Workers run as the same user, so they can open the same files, the log included. And if the engine is killed, each worker may still finish the steps it's in.

## Using more cores

An engine is one thread. With `--engines 4`, there are four, each with its own part of the workflows, its own log and its own workers:

```sh
clot --log shop.log --engines 4 --workers 4 -- node orders.ts    # shop.log, shop.log.1, shop.log.2, shop.log.3
```

Nothing changes for workflows and clients. They reach every workflow, whichever engine has it.

- **When it helps:** when `clot` keeps one core busy. With 16 cores, 8 engines did [3.5 times as much](../bench/README.md#several-engines-on-real-servers-28-december-2026) as one. Before that, one engine is quicker, because every engine flushes for itself. [Numbers](../bench/README.md#several-engines-on-one-machine)
- **You can't change the number later**, because it decides where everything is. Clot refuses to start with another one. More engines than cores cost little.
- **Back up and restore all the logs together**, and their folders with results. If one is older than what the others know, Clot says so and stops.
- **A workflow's id decides which engine has it.** When a workflow starts, signals, cancels or waits for one of another engine, that takes messages between them. They're in the engines' logs, so that a crash loses nothing and nothing happens twice.
- **In a cluster, each engine has a leader of its own.** See [below](#several-engines-in-a-cluster).
- **Locks and limits hold for all engines together.** One of them keeps each, so taking one can take messages too. If an engine starts again and can't reach the one that lends the places of a pool for 3 seconds, it goes on without knowing what runs there.
- **`open` takes `engines` too**, and with `--function`, each engine calls the function when it has work. A function that was called works for all of them.

## Running a cluster

With three machines, clot goes on when one of them dies, and nothing it acknowledged is lost with it. Start the same program on each:

```sh
export CLOT_SECRET=...        # the same on all of them, and random, like from `openssl rand -hex 32`
export CLOT_TOKEN=...
M=10.0.0.1:7900=http://10.0.0.1:7878,10.0.0.2:7900=http://10.0.0.2:7878,10.0.0.3:7900=http://10.0.0.3:7878
clot --log shop.log --listen 0.0.0.0:7878 --members $M --member 1 --first-time    # 2 and 3 on the others
```

`--members` has the address where the machines talk to each other, and the URL where clients and workers reach it. Workers and clients get all the URLs, in `CLOT_URL` with commas between them, or as a list in `serve` and `Client`.

- **One machine leads and does the work.** The others keep the log, and send whoever asks them on to the leader. `GET /health` says who that is.
- **Nothing is answered before two of three have it on disk**, and before the leader has made sure that it still leads.
- **When the leader dies, another one takes over**, [in under a second here](../bench/README.md#when-the-leader-dies). It reads the log and carries on, like after a restart, so the more there is to remember, the longer that takes. Clients and workers find it by themselves.
- **Without a majority everything stops**, and goes on when it's back. Five machines survive two failures, and seven survive three.
- **The log is rewritten here too.** The copy goes into the log like anything else, so every machine gets it the same way. One that was away for longer than the log goes back starts over from the copy. There's no need for shared storage.
- **`--first-time` is only for the first machines of a new cluster.** Without it, a machine whose log is missing refuses to start. If it started with an empty one, it could forget what it had promised, and that can lose data. It has to be [replaced](#replacing-a-machine) instead.
- **A `once` step may still be happening when its workflow hears `Interrupted`.** On one machine, the program that did it is dead by then. In a cluster, the old leader's workers may only be cut off.
- **What the machines tell each other is encrypted**, with a new key for each connection. Only a machine with the secret gets in, and whoever finds out the secret later can't read what they recorded before. This is [Noise](https://noiseprotocol.org), on Blood's own cryptography, which nobody has audited yet. What clients and workers say isn't encrypted: put a proxy with HTTPS in front.
- **It runs on addresses, not names.** It has been tried with [real network stacks between the machines](../bench/README.md#with-a-network-in-between), slow and lossy ones too, and for an afternoon on [real servers in three cities](../bench/README.md#on-real-servers-27-december-2026). Try it with your own network before you trust it.
- **All machines need the same version of clot.** Different ones may refuse to talk to each other.

### A cluster of programs

Programs with [clot inside](../README.md#clot-inside-your-program) can be one too:

```ts
const members = ["10.0.0.1", "10.0.0.2", "10.0.0.3"].map((ip) => ({ peer: `${ip}:7979`, url: `http://${ip}:7878` }));
const clot = await open("app.log", [order], { cluster: { members, me: 1, firstTime: true } });    // cluster=clot.Cluster(...) in Python
```

All of them need the same `CLOT_TOKEN` and `CLOT_SECRET`, and each runs workflows of all. `close` only takes this machine out: the others go on as long as most of them are there.

### Several engines in a cluster

With `--engines 3` on every machine, each engine is copied to all of them, and has a leader of its own. So with three machines, all three do work,
where otherwise two only keep copies:

```sh
clot --log shop.log --listen 0.0.0.0:7878 --members $M --member 1 --engines 3 --first-time
```

- **The leaders spread by themselves.** Engine 0 belongs on machine 1, engine 1 on machine 2, and so on. When a machine dies, the others take over
  what it led. Once it's back and has had everything for 5 seconds, it gets that back.
- **Clients and workers find each leader by themselves**, with the same list of URLs. A worker connects to all engines. `GET /health?engine=1` says who leads one of them.
- **`GET /metrics` only has what the asked machine leads.** Add up those of all machines.
- **Give all machines the same number of engines, and never change it.** Clot refuses to start with fewer or more than it has logs for, and machines
  with different numbers don't talk to each other.
- **It pays when one engine isn't enough**: three small servers did [2.2 times as much](../bench/README.md#several-engines-on-real-servers-28-december-2026) as with one leader. Every message between engines may have to go to another machine now.
  When everything runs on one small computer, it's [slower than one engine](../bench/README.md#when-the-leader-dies).

### Replacing a machine

If a machine is gone for good, or has lost its disk, start an empty one in its place, with `--replace` and the same `--member`:

```sh
clot --log shop.log --listen 0.0.0.0:7878 --members $M --member 3 --replace
```

- It gets the place once the old one has been silent for 10 seconds, and counts once it has everything. Work goes on all the time.
- It can have another address. Put that in its own `--members`. The others find out by themselves, but change theirs too, for when they start again.
- `--replace` can stay there. Once the machine has a log, it does nothing.
- **If the old one comes back**, it hears that it was replaced, and stops. It can only come back as a new one, with an empty disk.
- Only do this one at a time, and never for a machine that will be back soon with its disk. Until the new one has everything, one more failure stops the cluster.
- There's no way yet to make a cluster bigger or smaller.

[design/cluster.md](design/cluster.md) has what it promises and why it's built like this.
