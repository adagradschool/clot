# clot

Durable workflows for [Blood](https://github.com/anomalyco/blood). Write ordinary code. If the process dies, it carries on where it left off.

```blood
fn order(item: str) -> str needs { DurableShop, Signals } fails { Stop, Interrupted, Failure } {
    let _ = DurableShop.charge()?
    let answer = Signals.wait_for("approval", std.time.seconds(3 * 86400))? ?? "timed out"
    if answer != "yes" { return "cancelled: $answer" }
    let _ = Signals.send("warehouse", "order", item)?
    "shipped"
}
```

- **Sleeps and waits** can last months. They hold no thread.
- **Signals** come from outside or from other workflows, and are read once, in order.
- **HTTP calls** wait outside the engine, thousands at once: `Web.fetch(Request { url }, .Safe)?`.
- **Branches** run side by side: `all<str>(3) { i => try { step(i)? } }?`. Or [race](#racing).
- **Cancelling** lets a workflow undo what it did first.
- **Workflows can start others** and wait for their results.
- **Keyed values** outlive the workflow. Workflows started with the same key take turns, so a counter needs no lock.
- **Side effects have to be declared.** A workflow that reads the clock or the network directly doesn't compile, because its signature doesn't allow it. (`std.perf.now_ns()` is a known hole.)
- **An effect cut off by a crash** is either repeated or reported to the workflow. You choose for each one.

This is a prototype, on a pre-alpha language. Don't trust it with anything real.

## How it works

The storage is one append-only log file, and a folder next to it with the [results](#how-long-workflows-are-remembered) of workflows that have ended and with those that [wait for long](#workflows-that-wait). What the engine knows about all others is in memory, and is rebuilt from the log on start. The log is [rewritten](#how-long-workflows-are-remembered) when most of it is about the past.

A workflow runs again from the top whenever there's something to do, and past effects are answered from its history. Before a workflow touches the outside world, everything that led to it must be on disk. So it stops, waits for the next flush, and replays. All the workflows in a round share that flush.

| File | |
|---|---|
| `clot/engine.blood` | Starting, signalling and running workflows |
| `clot/journal.blood` | Replay, and what a workflow may do |
| `clot/state.blood` | The state, and the records that change it |
| `clot/file.blood` | The log on disk, and recovery |
| `clot/box.blood`, `clot/park.blood` | The files next to it: results, and workflows that wait |
| `clot/crew.blood`, `clot/desk.blood` | Running workflows in other processes |
| `clot/web.blood`, `clot/courier.blood` | HTTP calls, from the engine's side |
| `courier/` | The process that makes them |
| `replica/` | Keeping the log on several machines |
| `server/` | The HTTP API, workers that connect, and [clusters](#running-a-cluster) |

## Failing and trying again

A workflow that can't do what it was asked fails, and ends as `Failed`. Catch it to undo what was done:

```blood
try { ship(order)? } catch {
    Failure { reason } => { refund(order)?; fail Failure { reason } }
    _ => ?
}
```

An effect can be tried until it works. Nothing runs in between, so that can take days:

```blood
let table = clot.run("book", .Safe, Backoff { first: std.time.seconds(1), attempts: 10 }) {
    book(Journal.key())     // Attempt.Did { answer }, .Again { reason } or .GiveUp { reason }
}?
```

- **Each wait is longer than the last**, up to `longest`, and cut short by up to half, so that everything that failed together doesn't come back together.
- **Attempts survive restarts.** They're counted in the log, in one step, so a long outage doesn't make the history longer. A crash in the middle of an attempt doesn't count as one.
- **After the last attempt the workflow gets `Failure`**, with the last reason. It gets the same one after every restart.
- **`.Never` effects can be tried again too**, because `.Again` says it didn't happen. If a crash leaves that unclear, it's still `Interrupted`.
- **Calls** take a `backoff` in the `Request`. They're tried again if they weren't sent, and with `.Safe` also if that's unsure or the server is busy or broken (408, 425, 429, 5xx). The last answer is what the workflow gets. If that's a 503, an earlier attempt may still have got through, unless the server looks at the `Idempotency-Key`.
- **A child's failure passes on** with `Workers.answer(id)?`. `Workers.result(id)?` lets you look at it instead.
- **A failure can carry data** for the code that handles it: `fail Failure { reason, data }`, or `throw new Failure("declined", { code: 7 })`. It's text, or in the SDKs anything that JSON can say. A child's data gets to its parent, and a client finds it in the failure that `result` throws.
- **`reject(id, name, reason)`** makes a workflow's wait for a signal fail.

`run_until_idle` doesn't wait for sleeps or the next attempt. `rest` does:

```blood
while true { run_until_idle()?; if !rest() { break } }
```

## Cancelling

```blood
let _ = clot.cancel("order-1")?     // or Workers.cancel(id)?, in a workflow
```

The next time the workflow would have to wait, that fails with `Failure`, and `clot.CANCELLED` as the reason. So whatever undoes
things after a failure works here too.

- **It's told once.** Cleaning up can take days, with sleeps and calls of its own, and cancelling again doesn't interrupt that. But if
  it's cleaning up for another reason, the first cancel still does. So if a wait in your cleanup fails with `CANCELLED`, go on cleaning up.
- **It never leaves a call in the air.** A `Web.fetch` that's on its way is waited for, so the workflow knows whether it has something to undo. It isn't tried again.
- **A child that it's waiting for is cancelled too.** Others it started go on.
- **If it never waits again, it just finishes.** One that hasn't had its turn never begins.
- **Every branch that waits is told**, because each may have something to undo. In a `race`, the first one that's told ends it. The
  branches after that aren't told, and nor are the children they wait for.
- **`kill(id)`** ends a workflow at once, with the children it waits for. Nothing gets undone. It's also the way to get rid of one that's stuck.

## Pausing

```ts
await client.pause("order-1");      // it does nothing until
await client.resume("order-1");
```

- **Whatever it's in the middle of gets finished first:** what a worker is doing, a call that's on its way, and a step it was about to do that mustn't be repeated.
- **It misses nothing.** Signals, results and timers wait until it goes on. It can still be cancelled, which it hears of when it goes on, or killed.
- **It keeps its `key`**, so those behind it wait too. It doesn't count for a [limit](#limiting-how-many-run-at-once).
- It stays paused after a restart. `list({ status: "paused" })` has all of them. In Blood, it's `clot.pause(id)?` and `clot.resume(id)?`.

## Keys

Workflows with the same `key` run one at a time, and share values. **A workflow belongs to its key**, so everything about it needs the key too:

```ts
await client.start("order-1", "order", item, { key: "alice" });
await client.result("order-1", { key: "alice" });       // key="alice" in Python, ?key=alice over HTTP
await ctx.send("order-1", "paid", "yes", { key: "alice" });     // the same from another workflow
```

- **Ids only have to differ within a key.** `order-1` of `bob` is another workflow, and so is an `order-1` without a key.
- **Its full id is `@alice/order-1`.** That's what lists, histories and `ctx.id` say, and it works everywhere without the key. In the key, `%` is
  written as `%25` and `/` as `%2F`. In Blood, that's `with_key("order-1", "alice")`.
- **So an id like `@alice/order-1` always means that key**, also if you start it without one.
- **For a child, use the id that `ctx.start` gives you.** With a key, that's `@KEY//` and then what it would be called without.
- **Older workflows keep their names.** Before this, one with a key was only called `order-1`. It still is, with the key or without, and starting it
  again is still a repeat. But anything that names a *new* one with a key has to say the key now: signals from other workflows too.

### Its values

```ts
await ctx.set("count", n);  await ctx.get("count");  await ctx.values();  await ctx.remove("count");  await ctx.clear();
```

From outside, for looking and for repairs:

```ts
await client.values("customer-7");                      // { count: "3" }
await client.setValue("customer-7", "count", 4);        // or removeValue(key, name), or removeValue(key) for all
```

**A workflow can rely on nobody changing the values while it has the key.** So if one has it, the change waits until that one has ended, and the call gives its id. Then it's
made before the next one begins. It's on disk by then, so it isn't lost.

## Racing

```blood
let first = race<str>(2) { i => try { if i == 0 { Workers.answer(kid)? } else { Timers.sleep(limit)?; "too late" } } }?
```

| | Ends with |
|---|---|
| `race` | the first one that ends, however it ends |
| `any` | the first that ends well, or `.None` if none does |
| `all_good` | everyone's answers, or `.None` as soon as one ends badly |
| `all` | everyone's answers, good and bad |

The winner is written down, so it stays the same whatever crashes. **The others stop where they are, and don't clean up.** A call that's
already on its way may still happen, and a child goes on unless you cancel it. If a loser could leave something half done, don't race it.

## Starting later

`start_after(wait, id, key, kind, input)` starts a workflow that begins after `wait`, and `Workers.start_after` does the same in a workflow. It gets in
line for its key when it's due, so it doesn't hold up the others until then.

## Limiting how many run at once

```ts
await client.limit("payment", 10);            // at most 10 payments at once
await client.limit("payment/*", 2);           // and at most 2 for each shop
await client.start("p-1", "payment", order, { pool: "payment/acme" });
await client.limits();                        // [{ pool: "payment", most: 10, running: 7, waiting: 0 }, …]
```

- **Every workflow is in a pool:** the one it was started with, or else the one named after its kind. A workflow in `payment/acme` counts for `payment` too. `payment/*` is a limit for each pool right below `payment`, on its own; one that has a limit of its own doesn't follow it.
- **A workflow counts while a worker has it or a `fetch` of its own is under way.** While it waits for anything else (a timer, a signal, another workflow, the next try) it makes room, and gets in line again afterwards. So workflows in the same pool can wait for each other without blocking for ever, but there can be more than 10 *unfinished* payments. For one at a time from beginning to end, use a `key`.
- **Those that have begun go before those that haven't.** Otherwise whoever came first goes first.
- **Limits are in the log**, so set them once. They can change at any time. Lowering one doesn't stop anyone who's running. `undefined` takes it away, and 0 holds everyone back.
- **`history` says `doing: "waiting"`**, why, and which pool it's `behind`. `clot_limit_waiting` in `/metrics` says how many that are.
- **With [several engines](#using-more-cores), "first come, first served" is about engines**: a free place goes to the engine that has waited longest, which then chooses. When a machine takes over an engine, it can take up to 3 seconds before that one lends places again, if another engine can't be reached.
- After a crash or when another machine takes over, workers and calls of the old engine may still be busy for a moment. The new one can't know about them, so there can be more than the limit until they're done. The same goes if an engine starts again and can't reach another one for 3 seconds: then it goes on without knowing what runs there.
- **Those that wait for room stay in memory.**

## How long workflows are remembered

Once a workflow has ended, its history is dropped, and its result is kept for 24 hours. Until then, starting it again does nothing and gives the same result. After that nobody remembers it, and **starting it again runs it again**.

```sh
./clot-server --log shop.log --keep 6h --keep payment=30d -- node orders.ts    # by kind
```
```ts
await clot.start("pay-7", "payment", order, { keep: 90 * 24 * 3600_000 });      // or for one of them
```

In Blood, that's `Options { keep, keep_kinds }` and `start_kept`.

- **Give outside services an id of your own too**, like the order's number. However long clot remembers, a payment service that knows it can catch a repeat that comes later still.
- **It counts from when the workflow ended.** Stuck ones haven't, so they stay.
- **A child is remembered for as long as its parent runs**, so the parent can always ask how it ended.
- **What a key keeps is never forgotten.** Those values stay until a workflow removes them.
- **Results are on disk.** In memory, each takes about 5 bytes, so clot can tell almost always without the disk that it has never seen an id. Only real repeats read a file.

The results are in `shop.log.results`, in files that never change. Every few megabytes, clot writes the ones it still has in memory to new files, sorted by how long they have left, and deletes each file once everything in it has expired. The files belong to the log: **back up and move both together**. If one is damaged or missing, clot stops and says so, because it could no longer tell whether a workflow has run.

### Workflows that wait

A workflow that has done nothing for a minute goes to a file in the same folder, history and all, and so do the values of a key that nobody uses. It comes back into memory when it's time to wake, or when someone sends it a signal, cancels it or wants its key. Asking how it's doing doesn't bring it back. About 20 bytes of each stay in memory, so [a million of them](bench/README.md#a-million-that-wait) fit in 30 MB.

`--idle 10m` keeps them in memory for longer. These always stay there: workflows that have started others, those that wait for others or are waited for, and those that share a key with another one that hasn't ended.

### More than the workers can do

When workflows come in faster than they get done, the queue goes to disk as well. For each kind, about 8 to 16 MB of them stay in memory, and the rest wait in files until it's nearly their turn. So [a million in line](bench/README.md#a-long-queue) take 35 MB of memory, and a kind that no worker has isn't in anyone's way.

- **They still go in order, more or less.** Up to 32,768 share a file, and within one file the order is lost. Workflows that have begun go first.
- **These stay in memory:** those in line for a [limit](#limiting-how-many-run-at-once) or behind another one with the same key.
- **There's an end to it.** With `--most-waiting N` (10 million, for each engine) in line, starting a new workflow is refused with `503` and `"busy":true`. It didn't start then. Both SDKs try again for as long as the client's `patience`.

**The same goes for clients that wait for a result.** Each takes a connection. When places get short, the server tells some of them that their workflow is safe and when to ask again, in `later_ms`, and they leave. Both SDKs do that by themselves. If still more come, connections that nobody has used for a second are closed, and newcomers wait until there's a place. How many fit depends on how many files the program may open: check `ulimit -n`, and raise it if `clot_waits_sent_off_total` keeps growing.

### The log

The log is rewritten once it has doubled, while everything goes on: each round writes some of what's still needed to a new file, which replaces the old one in the end. If the disk is too full for that, clot carries on with the old one.

## Isolation

By default workflows run inside the engine: fast, but one that crashes takes everything down with it. A crew runs them in other processes instead:

```blood
let crew = assemble(CrewOptions { command: this_program_as_a_worker, workers: 4 })?
defer dismiss(move crew)
run_until_idle_apart(mut crew)?
```

A worker runs one workflow at a time and answers before it starts the next. So:

| A workflow | What happens |
|---|---|
| crashes, or overflows the stack | It's tried again in a new process. After 3 in a row it's set aside as `Stuck` |
| runs for ever | The same, after `limit` (10 s). Slow steps in [TypeScript and Python](#workflows-in-typescript-and-python) don't count |
| uses too much memory | The same, at `megabytes` (512) |
| gets too big for the engine | It's set aside at once. See below |
| answers nonsense | It's set aside. The engine checks every record: a worker can only add to the history of the workflow it was given |

The others lose nothing and repeat nothing. If it died in the middle of an effect that mustn't be repeated, the workflow is told so.

**How big a workflow may get:** the engine keeps its input, its steps with their answers, its unread signals and the values of its key. If that's more than
`--workflow-memory` (64 MB), it's set aside as `stuck`, and says so. Nothing it did is lost: start the engine with a higher limit and `retry` it, and it goes on. A signal or a value from a client
that doesn't fit gets a `413` instead, and changes nothing. `history` says how many `bytes` a workflow has. There's no limit for all of them together, but those that wait go to disk.

**Compared with Restate's Node.js processes:** one Node process runs many workflows at once, so a crash or an endless loop there stops all of them. Here it stops one. Both can run several code versions side by side, and both can be serverless.

**Why not green threads?** They make waiting cheap, and here waiting is already free: a workflow that waits is only a history, with no stack or thread. They wouldn't isolate anything, because they share one memory and one crash ends them all.

**What it isn't:** a sandbox for hostile code. Workers run as the same user, so they can open the same files, the log included. And if the engine is killed, each worker may still finish the one effect it's in.

## Workflows in TypeScript and Python

```ts
import { serve, Failure } from "./sdk/typescript/clot.ts";   // Node 22.18+ or Bun, no build step

serve({
  async order(ctx, item) {
    const charge = await ctx.run("charge", { retry: "safe" }, key => pay(item, key));
    if ((await ctx.wait("approval", 3_600_000)) !== "yes") {
      await ctx.run("refund", { retry: "safe" }, key => refund(charge, key));
      throw new Failure("not approved");
    }
    return "shipped";
  },
});
```

```python
import clot                                                  # sdk/python/clot.py

def order(ctx, item):
    charge = ctx.run("charge", lambda key: pay(item, key), retry="safe")
    if ctx.wait("approval", timeout=3600) != "yes":
        ctx.run("refund", lambda key: refund(charge, key), retry="safe")
        raise clot.Failure("not approved")
    return "shipped"

clot.serve({"order": order})
```

Such a program is a worker, so give it to a crew: `CrewOptions { command: ["node", "orders.ts"] }`. Both can do
what Blood workflows can: effects, retries, sleeps, signals, children, values, branches, races and calls.

- **Each SDK is one file** without dependencies. [PROTOCOL.md](sdk/PROTOCOL.md) has what it takes to write another.
- **You always say what a crash should do**, with `retry`. In a `never` step, an error means `Interrupted`, unless you raise `NotDone`.
- **Nothing checks for hidden side effects** like Blood's compiler does. Use `ctx.now()` and `ctx.random()`, and do the rest in `ctx.run`.
- **A mistake in the code sets the workflow aside** as `Stuck`. Fix it, then `retry(id)`.
- **Cancelling throws `Cancelled`**, which is a `Failure`. Races are `ctx.race`, `ctx.any` and `ctx.allGood` (`all_good`).
- **Input and answers are text.** Anything else you return or send becomes JSON.
- **A slow step doesn't hold anything up.** If one takes longer than a moment (5 ms), it goes on by itself, and its process runs other workflows
  meanwhile. Steps in `ctx.all` and in races really go on side by side.
- **Each step has a time limit**: a minute, or what you say with `timeout`. That's in milliseconds in TypeScript, and in seconds in Python. After that it counts
  as failed and is tried again, or a `never` step ends as `Interrupted`. Nothing stops the old attempt, so it may still be going when the next begins.
- **In TypeScript, a step must not keep the whole process busy**, with a long calculation or `readFileSync`. Nothing else gets a turn then, and it counts as
  part of the workflow, which may take 10 s (`limit`). Python runs other code meanwhile.
- **If a process dies, its slow steps count as cut off**, up to 1,000 of them. `safe` steps are done again. That counts as an attempt, but never as the last one.
- **They're slower than Blood.** One process does about 40,000 one-step workflows a second in Python and 100,000 in Node or Bun, without the engine's part.

## Clot inside your program

With `open` there's no server to set up. It's a file, like SQLite:

```ts
import { open } from "./sdk/typescript/clot.ts";

const clot = await open("app.log", { order });             // with clot.open("app.log", {"order": order}) as c:   in Python
await clot.start("order-1", "order", "a book");
console.log(await clot.result("order-1"));
await clot.close();
```

It gives you everything the client has. The engine is `clot-server`, which `open` starts in the background and talks to on this machine only. It looks for it in `engine`, then in `CLOT_ENGINE`, then in the `PATH`.

- **Whatever was going on goes on**, after the next `open`, however the program ended.
- **A killed program loses little.** The engine outlives it by a moment, and writes down which `never` steps nobody had started on. So only those it was in the middle of can count as interrupted: `atOnce` of them at most (`at_once`), which is 16 in TypeScript and 8 in Python. If the engine dies too, as in a power cut, more can be reported.
- **If only the engine dies**, `open` starts it again.
- **One program for each file.** A second one gets an error. If you need more, run a server and use `connect`: the workflows stay the same.
- **Nothing is isolated.** Workflows run in your program, so one that crashes takes it down, and will again after the next start. An endless loop in TypeScript stops everything.
- **The disk has to stay**, so it's not for serverless functions, or containers without a volume.
- **Any option of `clot-server` works**, as `args`: `open("app.log", { order }, { args: ["--history", "all"] })`.
- **With `engines: 4`**, four threads share the work, each with a file of its own. See [below](#using-more-cores). The number can't change later.

**Several programs can be a [cluster](#running-a-cluster)**, so that a workflow goes on elsewhere when a machine dies:

```ts
const members = ["10.0.0.1", "10.0.0.2", "10.0.0.3"].map((ip) => ({ peer: `${ip}:7979`, url: `http://${ip}:7878` }));
const clot = await open("app.log", { order }, { cluster: { members, me: 1, firstTime: true } });    // cluster=clot.Cluster(...) in Python
```

All of them need the same `CLOT_TOKEN` and `CLOT_SECRET`, and each runs workflows of all. `close` only takes this machine out: the others go on as long as most of them are there.

## Workers on other machines

With `connect` instead of `serve`, you start the workers yourself, wherever you like:

```ts
await connect(workflows, "https://clot.example.com", { token });   // clot.connect(workflows, url, token) in Python
```

```sh
CLOT_TOKEN=... ./clot-server --log shop.log --listen 0.0.0.0:7878  # no command: it waits for workers
```

- **Workers connect to the engine**, never the other way around. So only the engine needs an address, and workers can be behind a firewall. [Functions](#functions-that-only-run-when-theres-work) get called first, and then do the same.
- **It's the same as over a pipe after that**: one workflow at a time for each connection, and the same rules when one crashes. A broken connection counts as a crash, because nobody can tell the difference.
- **If one vanishes, more steps can end as `Interrupted` than over a pipe.** Its last answers may have got lost, so nobody knows how far it got. That's why each connection has at most four workflows at a time that are about to do a `never` step.
- **Stopping one is safe.** On SIGTERM it finishes the steps it's on, and the engine gives the rest to others. So you can replace workers while everything runs.
- **They connect again by themselves**, after the engine or the network was away.
- **Let something restart them**, like systemd or Kubernetes. If a workflow never pauses for longer than `--limit`, its worker ends itself.
- **`atOnce` (`at_once`) opens several connections from one process.** You rarely need it: slow steps and `ctx.fetch` don't hold up others anyway. A crash takes down whatever they all were at, and after three in a row the engine may set aside a workflow that did nothing wrong.
- **Each worker only gets [the workflows it has](#workers-that-only-have-some-workflows).**
- **The engine speaks no TLS.** Put a proxy that does in front of it, one that lets `Upgrade` through, or use a private network. The token lets workers and clients in alike.

### Workers that only have some workflows

One program can handle the payments and another one the mails, in another language if you like. Every worker says which
workflows it has when it arrives, and only gets those. There's nothing to set.

- **They still work together.** An order can start a payment and a mail, and wait for both, wherever those run.
- **A name that no worker ever had is refused**, so a typo shows at once: `there's no workflow called "ordr". There's only mail, order and pay`. The engine remembers the names, also after a restart. Before the first worker came, it takes anything. It also does if there are [functions](#functions-that-only-run-when-theres-work): the engine can't tell what a function has before it calls it.
- **If a workflow's workers are gone, it waits** until one comes that has it. `GET /workflows?doing=no-worker` shows those. They don't hold up the others. It's the same if one workflow starts another one that nobody has.
- **[Versions](#changing-the-code) work as before.** Each program of a version says what it has. A workflow, and those that it starts, stay on one version, so give all programs the new one before you promote it.

## Functions that only run when there's work

On platforms like AWS Lambda or Vercel, nothing runs until someone calls. So the engine does, and then the function connects like any other worker, does what there is to do, and ends:

```ts
import { onRequest, onLambda } from "./sdk/typescript/clot.ts";

export const POST = onRequest({ order });            // for platforms that take a Request and give a Response
export const handler = onLambda({ order });          // for AWS Lambda, with a function URL whose auth type is NONE
```

```python
handler = clot.on_lambda({"order": order})           # app = clot.on_request({"order": order}) for WSGI
```

```sh
CLOT_TOKEN=... ./clot-server --log shop.log --listen 0.0.0.0:7878 --function https://shop.example.com/work
```

The function needs `CLOT_URL`, where it reaches the engine, and the same `CLOT_TOKEN`.

- **One call can do a lot**: every step of a workflow, and several workflows at once (`atOnce`, 8). While they all sleep or wait for signals, nothing runs.
- **Busy means more calls.** If work waits for 0.25 s, one more is called, then two more, and so on, up to `--function-calls` (10) at once.
- **It ends after 0.3 s without work** (`idle`). You pay for those, but starting anew takes time too.
- **It stops taking work before its time is up** (`most`: 50 s, or on Lambda all but the last 10 s). What's left goes on in the next call. A step that takes longer than the platform allows is cut off every time.
- **If a call goes wrong, the engine waits longer each time**, from 1 s to 1 minute, and says why on stderr. What crashes a function counts like a crash of any worker.
- **The function has to be able to reach the engine.** An engine in a private network can't be reached from outside.
- **With several [engines](#using-more-cores), or in a [cluster](#running-a-cluster), nothing changes**, but each engine calls by itself. So it can be one call for each where a single engine would need one.
- **For a new version, add another function**: `--function v1=URL --function v2=URL`, each with its `CLOT_VERSION`. Then `client.promote("v2")`. See below.
- **Only the token protects it.** The engine sends it with every call, so it insists on `https://`.
- **It hasn't run on a real platform yet**, only on pretend ones on the same machine.

## Changing the code

A workflow runs again from the top whenever it carries on, so its code has to stay what it was when it began. There are two ways to
change it anyway.

**Keep the old workers until their workflows are done.** Give every version of your code a name, such as its commit:

```ts
await connect(workflows, url, { token, version: "2026-05-01" });     // version="2026-05-01" in Python, or CLOT_VERSION
```

1. Start workers with the new version, next to the old ones. Nothing changes yet.
2. `client.promote("2026-05-01")`. From now on, new workflows get it. Those that began stay with theirs.
3. Stop the old workers once `client.versions()` says that none of theirs are `unfinished`.

- **If the new one is no good, promote the old one again.** What began on the new one stays there.
- **To fix a bug in running workflows**, have a new version take them over: `moveVersion(from, to)` (`move_version`), or `move(id, to)` for one. Any that already did something the new code wouldn't have done get stuck, and nothing is lost: move them back and `retry`.
- **Without workers of its version, a workflow waits.** It isn't stuck, and `versions()` shows it as `ready`.
- **Children get their parent's version**, except those that begin later (`after`). Those get what's current by then.
- **The first version is current by itself.** So is that of `-- COMMAND`, whenever you start the engine with another one than the last time. The old version then needs workers that connect.
- **Without versions, nothing changes:** any worker gets any workflow. When you add them, workflows that began without one go to the current version.

**Or let the code ask**, for workflows that run for months:

```ts
if (await ctx.patched("ask first")) await newWay(ctx); else await oldWay(ctx);
```

It's `true` for workflows that hadn't come this far when the code changed, and `false` for the others. The answer stays the same for as long
as they run. Once none from before are left, take out the call and the old way. In Blood it's `clot.patched("ask first")`.

In a [cluster](#running-a-cluster) it's all the same. Restate keeps old workers too; Temporal has both ways.

## Running it as a server

```sh
blood pkg fetch    # once, after cloning
blood build server.main --release -o clot-server
./clot-server --log shop.log --workers 4 -- node orders.ts
```

That starts your program as workers, and an HTTP API on `127.0.0.1:7878`. `./clot-server --help` has the options.
It can be killed at any time. Start it again with the same log, and everything carries on.

| Request | |
|---|---|
| `PUT /workflows/ID?kind=KIND&key=KEY&after=SECONDS&keep=SECONDS&pool=POOL` | Start a workflow. The body is its input, as it is. Only `kind` is required |
| `GET /workflows/ID` | `{"id":…,"status":…}`: `running`, `done` with a `result`, or `failed` or `stuck` with a `reason`, and `data` if the failure came with any |
| `POST /workflows/ID/signals/NAME` | Send it a signal. The body is what's in it |
| `POST /workflows/ID/rejections/NAME` | Tell it that a signal won't come. The body says why |
| `POST /workflows/ID/cancel` | Ask it to stop. It can undo what it did |
| `POST /workflows/ID/kill` | End it at once |
| `POST /workflows/ID/retry` | Run a stuck one again |
| `POST /workflows/ID/pause`, `…/resume` | Have it do nothing [for a while](#pausing) |
| `POST /workflows/ID/move?to=VERSION` | Run it on another [version](#changing-the-code) of the code |
| `GET /workflows/ID/history` | What it did, step by step, and what it waits for. See [Looking into it](#looking-into-it) |
| `GET /workflows/ID/progress` | How far it says it is, if it does |
| `POST /workflows/ID/restart?as=NEWID&steps=N` | Start one that has ended once more, as `NEWID`. It doesn't do the first `N` steps again |
| `GET /workflows` | List workflows, a page at a time: `?status=`, `kind=`, `key=`, `version=`, `prefix=`, `limit=`. `status=unfinished` is everything that hasn't ended. `doing=` takes what's in each one's `doing`: `running`, `retrying`, `waiting`, `no-worker`, `paused` or `stuck`. `why` says why it isn't further. `without_patch=NAME&before=MS`: those that never took that patch and began before then |
| `GET /metrics` | Numbers for Prometheus and the like |
| `GET /openapi.json` | All this as an [OpenAPI](https://www.openapis.org) 3.0 description, to make clients in other languages, or for tools like Postman |
| `GET /versions` | Every version with workers or unfinished workflows, how many of each, and which is current |
| `POST /versions/VERSION/promote` | New workflows get this version |
| `POST /versions/VERSION/move?to=OTHER` | Workers with `OTHER` run what began on `VERSION` |
| `PUT /limits?pool=POOL&most=N` | At most `N` of this [pool](#limiting-how-many-run-at-once) run at once. `DELETE /limits?pool=POOL` takes that away |
| `GET /limits` | All limits, how many run, and how many wait |
| `GET /locks/NAME` | Who has a lock, and how many wait for it |
| `GET /rooms/STEP` | How many are at a step that has a limit, and how many wait |
| `GET /patches?engine=N` | Which patches workflows took, when first and when last. Each engine only knows its own workflows |
| `GET /keys/KEY` | `{"values":{…}}`: what the workflows of a [key](#keys) keep |
| `GET /keys/KEY/NAME` | One of them, as it is |
| `PUT /keys/KEY/NAME` | Set it to the body. If a workflow has the key, the answer is 202, with its id as `after`: the change waits for it |
| `DELETE /keys/KEY/NAME`, `DELETE /keys/KEY` | Remove one, or all. The same goes for that |

If a workflow has a key, everything about it takes `key=KEY`, or its full id (`%40alice%2Forder-1`). The first two take `wait=SECONDS`, up to 60, to answer as soon as it ended. If the answer has `later_ms`, the server is too crowded for you to wait there: ask again after that long. A `503` with `"again":true` means nothing happened, so try again after a moment. Both SDKs have a client:

```ts
const clot = new Client();                             // or clot.Client() in Python
await clot.start("order-1", "order", "a book");
await clot.signal("order-1", "approval", "yes");
console.log(await clot.result("order-1"));
```

- **Nothing is answered before it's on disk.**
- **Starting is safe to repeat**, for as long as the workflow is [remembered](#how-long-workflows-are-remembered). The same id and key with the same input is the same workflow. With something else, it's refused with a 409.
- **Signals aren't.** Two are two. If the connection breaks while one is sent, the client raises `Unsure` rather than guess.
- **Without a token, only programs on this machine get in**, and web pages don't. Set `CLOT_TOKEN` to change that. The server has no TLS, so put something in front of it that does if it leaves your machine.
- **`--private KIND`** keeps clients from starting that kind: only other workflows can. Someone who knows the token can still do everything else with it, and restart it.
- **The engine is one thread.** Slow requests don't hold it up, but it can't use more than one core. Workers can be [anywhere](#workers-on-other-machines).

## Looking into it

```ts
for await (const w of client.list({ status: "failed", kind: "order" })) console.log(w.id, w.reason);

const h = await client.history("order-1");
h.waits_for;    // ["wait approval"]
h.steps;        // [{ step: 1, what: "charge", state: "done", answer: "\"txn-7\"", at: 1798349493109 }, …]

await client.restart("order-1", "order-1b", { steps: 1 });    // once the bug is fixed. It isn't charged again
```

- **A list has everyone who's there the whole time**, in memory or on disk, in no useful order. One that ends meanwhile can come twice. A page with a filter can be empty and still have a `next`, because a page only looks at about 1,000 workflows.
- **`history` works while a workflow runs**, and doesn't wake it if it's on disk. Once it has ended, only those that failed keep their steps, for as long as their result. `--history all` keeps everyone's, `--history none` nobody's, and `--history payment=all` is for one kind. They're on disk, but they can be much bigger than results.
- **`restart` needs the steps**, because the input is with them. The new workflow has the same kind, key and input, and runs on the current version. Its steps have ids of their own, so **everything you don't keep really happens again**. Steps that hadn't ended, or that started a child with a name of its own, can't be kept.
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
| `clot_limit`, `clot_limit_running`, `clot_limit_waiting` | For each [limit](#limiting-how-many-run-at-once): how many may run, do, and would like to |
| `clot_workflows_bytes` | How much memory the workflows take that are in memory |
| `clot_flush_seconds`, `clot_round_seconds` | A slow disk, or an engine that's too busy |
| `clot_leader`, `clot_member_behind`, `clot_member_silent_seconds` | In a cluster: whether anyone leads, and whether the others keep up. Ask every machine, because each one answers for itself |

Counters start at 0 again when the engine does, or when another machine leads. At most 100 kinds of workflow get numbers of their own.

### Traces

Clot sends [OpenTelemetry](https://opentelemetry.io) traces to whatever takes OTLP over HTTP: the OpenTelemetry Collector, Jaeger, Grafana Tempo and most services.

```sh
./clot-server --log shop.log --traces http://localhost:4318/v1/traces -- node orders.ts
```

Each workflow is a span, and so is each thing it does: steps, sleeps, waits, calls and children, which go on in the same trace.

```ts
await client.start("order-1", "order", "a book", { traceparent });    // part of your request's trace

await ctx.run("charge", { retry: "safe" }, (key) => pay(key, { headers: { traceparent: ctx.traceparent } }));    // goes on at the other end
```

- **`ctx.fetch` passes it on by itself**, unless you give it a `traceparent` header.
- **Without a `traceparent`, a workflow begins a trace of its own.** `--traced 5` only does that for 5% of them. Whoever gives one decides that themselves, with its last digit.
- **It outlives crashes**, sleeps of months, and moving to another machine. But spans are sent about once a second, and a crash can lose those that weren't.
- **The span of a workflow is only sent when it ends**, so until then its steps have a parent that isn't there yet.
- **It costs little:** with every step of 6,000 ten-step workflows a second traced, the engine used 8% more CPU. Without `--traces` it costs nothing that
  we could measure.
- **If nobody takes the spans, workflows don't wait.** Clot keeps the last 20,000, tries again, and counts what it lost in `clot_spans_lost_total`.
- **Names and errors are in the traces, but no inputs or answers.** Calls are there without what follows the `?` in their URL.
- `OTEL_EXPORTER_OTLP_HEADERS` and `OTEL_SERVICE_NAME` work as usual.
- Steps of workflows in Blood that run inside the engine only have rough times.

## Using more cores

An engine is one thread. With `--engines 4`, there are four, each with its own part of the workflows, its own log and its own workers:

```sh
./clot-server --log shop.log --engines 4 --workers 4 -- node orders.ts    # shop.log, shop.log.1, shop.log.2, shop.log.3
```

Nothing changes for workflows and clients. They reach every workflow and every key, whichever engine has it.

- **When it helps:** when `clot-server` keeps one core busy. With 16 cores, 8 engines did [3.5 times as much](bench/README.md#several-engines-on-real-servers-28-december-2026) as one. Before that, one engine is quicker, because every engine flushes for itself. [Numbers](bench/README.md#several-engines-on-one-machine)
- **You can't change the number later**, because it decides where everything is. Clot refuses to start with another one. More engines than cores cost little.
- **Back up and restore all the logs together**, and their folders with results. If one is older than what the others know, Clot says so and stops.
- **One busy key doesn't get faster**: everything with that key runs at one engine, one after the other.
- **A workflow with a key is where its key is.** So starting one takes no messages between engines.
- **Between different keys, it can take messages**: when a workflow starts a child with another key, signals it, cancels it or waits for it. They're in the
  engines' logs, so that a crash loses nothing and nothing happens twice. Children without a key stay with their parent.
- If a workflow has no key, `restart` only takes a new id that begins with the old one and a `/`.
- **In a cluster, each engine has a leader of its own.** See [below](#several-engines-in-a-cluster).
- **Limits hold for all engines together.** One of them keeps the places of each pool and lends them to the others, which takes a message each time that a place moves. So without limits it's faster.
- **`open` takes `engines` too**, and with `--function`, each engine calls the function when it has work. A function that was called works for all of them.

## Running a cluster

With three machines, clot goes on when one of them dies, and nothing it acknowledged is lost with it. Start the same program on each:

```sh
export CLOT_SECRET=...        # the same on all of them, and random, like from `openssl rand -hex 32`
export CLOT_TOKEN=...
M=10.0.0.1:7900=http://10.0.0.1:7878,10.0.0.2:7900=http://10.0.0.2:7878,10.0.0.3:7900=http://10.0.0.3:7878
./clot-server --log shop.log --listen 0.0.0.0:7878 --members $M --member 1 --first-time    # 2 and 3 on the others
```

`--members` has the address where the machines talk to each other, and the URL where clients and workers reach it. Workers and clients get all the URLs:

```ts
await connect(workflows, ["http://10.0.0.1:7878", "http://10.0.0.2:7878", "http://10.0.0.3:7878"], { token });
const clot = new Client([...]);
```

- **One machine leads and does the work.** The others keep the log, and send whoever asks them on to the leader. `GET /health` says who that is.
- **Nothing is answered before two of three have it on disk**, and before the leader has made sure that it still leads.
- **When the leader dies, another one takes over**, [in under a second here](bench/README.md#when-the-leader-dies). It reads the log and carries on, like after a restart, so the more there is to remember, the longer that takes. Clients and workers find it by themselves.
- **Without a majority everything stops**, and goes on when it's back. Five machines survive two failures, and seven survive three.
- **The log is rewritten here too.** The copy goes into the log like anything else, so every machine gets it the same way. One that was away for longer than the log goes back starts over from the copy. There's no need for shared storage.
- **`--first-time` is only for the first machines of a new cluster.** Without it, a machine whose log is missing refuses to start. If it started with an empty one, it could forget what it had promised, and that can lose data. It has to be [replaced](#replacing-a-machine) instead.
- **A `never` step may still be happening when its workflow hears `Interrupted`.** On one machine, the program that did it is dead by then. In a cluster, the old leader's workers may only be cut off.
- **What the machines tell each other is encrypted**, with a new key for each connection. Only a machine with the secret gets in, and whoever finds out the secret later can't read what they recorded before. This is [Noise](https://noiseprotocol.org), on Blood's own cryptography, which nobody has audited yet. What clients and workers say isn't encrypted: put a proxy with HTTPS in front.
- **It runs on addresses, not names.** It has been tried with [real network stacks between the machines](bench/README.md#with-a-network-in-between), slow and lossy ones too, and for an afternoon on [real servers in three cities](bench/README.md#on-real-servers-27-december-2026). Try it with your own network before you trust it.
- **All machines need the same version of clot.** Different ones may refuse to talk to each other.

### Several engines in a cluster

With `--engines 3` on every machine, each engine is copied to all of them, and has a leader of its own. So with three machines, all three do work,
where otherwise two only keep copies:

```sh
./clot-server --log shop.log --listen 0.0.0.0:7878 --members $M --member 1 --engines 3 --first-time
```

- **The leaders spread by themselves.** Engine 0 belongs on machine 1, engine 1 on machine 2, and so on. When a machine dies, the others take over
  what it led. Once it's back and has had everything for 5 seconds, it gets that back.
- **Clients and workers find each leader by themselves**, with the same list of URLs. A worker connects to all engines. `GET /health?engine=1` says who leads one of them.
- **`GET /metrics` only has what the asked machine leads.** Add up those of all machines.
- **Give all machines the same number of engines, and never change it.** Clot refuses to start with fewer or more than it has logs for, and machines
  with different numbers don't talk to each other.
- **It pays when one engine isn't enough**: three small servers did [2.2 times as much](bench/README.md#several-engines-on-real-servers-28-december-2026) as with one leader. Every message between engines may have to go to another machine now.
  When everything runs on one small computer, it's [slower than one engine](bench/README.md#when-the-leader-dies).

### Replacing a machine

If a machine is gone for good, or has lost its disk, start an empty one in its place, with `--replace` and the same `--member`:

```sh
./clot-server --log shop.log --listen 0.0.0.0:7878 --members $M --member 3 --replace
```

- It gets the place once the old one has been silent for 10 seconds, and counts once it has everything. Work goes on all the time.
- It can have another address. Put that in its own `--members`. The others find out by themselves, but change theirs too, for when they start again.
- `--replace` can stay there. Once the machine has a log, it does nothing.
- **If the old one comes back**, it hears that it was replaced, and stops. It can only come back as a new one, with an empty disk.
- Only do this one at a time, and never for a machine that will be back soon with its disk. Until the new one has everything, one more failure stops the cluster.
- There's no way yet to make a cluster bigger or smaller.

[DISTRIBUTED.md](DISTRIBUTED.md) has what it promises and why it's built like this.

## Slow calls

```blood
match Web.fetch(Request { method: "POST", url: "https://...", body: order }, .Never)? {
    .Got { status, body } => ...       // it answered, even if that's a 500
    .GotOther { status } => ...        // it answered, but not with text
    .NotSent { reason } => ...         // it certainly didn't happen
    .Unsure { reason } => ...          // it may have
}
```

One more process, the courier, makes every call on one thread. A workflow that waits for an answer is only a history, so 1,000 calls that each take a second are done in 1.2 seconds, and 5,000 in 3.5, with 2,000 at a time.

```blood
let c = call_courier(CourierOptions { command: this_program_as_a_courier })?
defer dismiss_courier(move c)
run_until_idle_with(mut c)?
```

- **`.Safe` calls are made again after a crash**, with the same `Idempotency-Key`. If the server doesn't look at that, it may do them twice.
- **`.Never` calls are never sent twice.** If a crash cut one off, the workflow gets `Interrupted`. Only calls that were already handed over can end like that, at most `most` (1,000) for each crash. Those still in line can't.
- **"Not sent" is a promise.** It's only said if the connection or its certificate failed, on every try. All else is `Unsure`.
- **`http://` and private addresses are refused** unless `courier.Rules` allows them.
- **Blood's TLS is pre-alpha and unaudited**, in its authors' own words. Don't send secrets with this.

A courier that crashes is replaced. A call that ended it 3 times in a row is given up as `Unsure`, and so are calls that were unlucky enough to be there each time.

With a crew too, use `run_until_idle_apart_with(mut crew, mut c)`. Then a worker is only busy while a workflow runs, and never while it waits for an answer.

In Blood, only `Web.fetch` works like this. Effects you write yourself still run where the workflow runs.

## Tests

```sh
blood test
blood test 'clot.anything can go wrong' --release --seeds 0:1000
```

`'clot.whatever is cancelled pays everything back'` is another one, for cancelling, killing, racing and starting later.

The second is a deterministic simulation. Each seed makes up random workflow programs, then runs them through disk errors, power cuts, restarts and dying workers and couriers, and checks every charge, email, message and sleep. A failing seed fails the same way every time.

`clot/restate_tests.blood` has tests ported from Restate's own suites. [RESTATE_TESTS.md](RESTATE_TESTS.md) lists all of them and what the missing ones wait for.

The SDKs run random programs side by side with Blood, and have to send the same bytes:

```sh
blood build conformance.main --release -o clot-conformance
python3 conformance/check.py clot-conformance same python       # or typescript, or bun
python3 conformance/check.py clot-conformance kill typescript   # the same, with `kill -9`
python3 conformance/sdk_check.py python                         # mistakes in workflows, and speed
python3 conformance/api_check.py ./clot-server bun python              # clients and workflows over HTTP, with `kill -9`
python3 conformance/cluster_check.py ./clot-server typescript python 5000 60   # three machines: kills, freezes and cut links
python3 conformance/forget_check.py ./clot-server                      # results kept for 3 seconds, with `kill -9`
REPLACE=1 python3 conformance/cluster_check.py ./clot-server python python 9000 75   # and lost disks, with new machines for old ones
python3 conformance/network_check.py ./clot-server                     # three network stacks with a slow, lossy, broken network in between. Needs root
python3 conformance/peer_check.py ./clot-server                        # strangers, recordings and nonsense between machines. Needs `pip install noiseprotocol`
CLUSTER=3 python3 conformance/forget_check.py ./clot-server            # and with machines that are away for long
python3 conformance/results_check.py ./clot-server                     # results on disk, with `kill -9`. With CLUSTER=3, disks damage files too
python3 conformance/queue_check.py ./clot-server                       # a queue that's too long for memory, with `kill -9`. Also with CLUSTER=3 and ENGINES=3
python3 conformance/park_check.py ./clot-server                        # workflows that wait on disk, with `kill -9`. Also with CLUSTER=3
python3 conformance/rolling_check.py ./clot-server                     # one new version after the other, with `kill -9`. Also with CLUSTER=3
python3 conformance/move_check.py ./clot-server python                 # moving workflows between versions, and commands with one. Or typescript
python3 conformance/function_check.py ./clot-server                    # functions on a pretend platform: how many get called, with `kill -9` for all
python3 conformance/open_check.py ./clot-server                        # programs with clot inside, with `kill -9` for them and for the engine
python3 conformance/partial_check.py ./clot-server python,typescript,bun   # workers that each only have one workflow, with `kill -9`. Also with ENGINES=3 and CLUSTER=3
python3 conformance/engines_check.py ./clot-server 3 typescript        # three engines that need each other, with `kill -9`. Or python, or bun
python3 conformance/busy_check.py ./clot-server                        # more work and more clients than there's room for, with both SDKs. Also with ENGINES=3
python3 conformance/slow_check.py ./clot-server python                 # slow steps, with `kill -9`. Or typescript, or bun. Also with CLUSTER=3, ENGINES=3 and POLITE=1
python3 conformance/crowd_check.py ./clot-server                       # more connections than it may open files. Also with ENGINES=3 and 2000 files
python3 conformance/limit_check.py ./clot-server                       # never more at once than the limits allow, with `kill -9`. Also with CLUSTER=3
python3 conformance/look_check.py ./clot-server                        # lists, histories, restarts and metrics, with `kill -9`. Also with CLUSTER=3
python3 conformance/pause_check.py ./clot-server                       # pausing, and changing values from outside, with `kill -9`. Also with CLUSTER=3
python3 conformance/upgrade_check.py OLD_SERVER ./clot-server 6000 OLD_SDK   # going on where an older version of clot stopped
python3 conformance/parts_check.py ./clot-server                       # a cluster with several engines, started the wrong way
python3 conformance/trace_check.py ./clot-server python                # every span that a pretend collector gets. Or node, or bun. Also with ENGINES=3
python3 conformance/openapi_check.py ./clot-server                     # everything in the OpenAPI description, on a real server. Needs `pip install openapi-spec-validator jsonschema`
python3 conformance/http_check.py ./clot-server                        # rude clients, and answers only after the flush. With a 3 at the end, for three engines
```

## Benchmark

```sh
blood build demo.main --release -o clot-demo && ./clot-demo bench.log 10000
blood build bench.main --release -o clot-bench && ./clot-bench check
```

`clot-bench check` shows what a crash, an endless loop, a memory leak and a stack overflow do to 5,000 other workflows. `bench/crew.py ./clot-bench` kills real workers and the engine at random, and checks that no email is sent twice. `bench/calls.py ./clot-bench` does the same to the courier, and compares every answer with what a real server saw.

[bench/](bench/README.md) runs Restate's own benchmark against clot, Restate and Temporal, on one machine and as [clusters on the same three](bench/README.md#clusters-of-clot-restate-and-temporal-28-december-2026).

## Limits

- An engine is one thread, and without `--engines` there's only one, in a [cluster](#running-a-cluster) too: more machines alone make it safer, not faster. There can be several [on one machine](#using-more-cores) and [in a cluster](#several-engines-in-a-cluster). In Blood, a slow effect that isn't a `Web.fetch` holds up every workflow, or with workers, that worker and what's queued for it.
- [Some workflows that wait](#workflows-that-wait) stay in memory, however long that takes: mostly those with children. The results of a workflow's children stay in memory until it ends.
- Without [versions](#changing-the-code), changing a workflow's code while one is running leaves it stuck until the code matches again.
- A crash of the engine can leave up to a round's worth of effects (1,000 by default) to be repeated or reported.

## Next, towards what Restate can do

1. Making clusters bigger or smaller, and a number that lets others refuse a replaced leader. See [DISTRIBUTED.md](DISTRIBUTED.md)
