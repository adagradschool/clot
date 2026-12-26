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
- **Branches** run side by side: `all<str>(3) { i => try { step(i)? } }?`.
- **Workflows can start others** and wait for their results.
- **Keyed values** outlive the workflow. Workflows started with the same key take turns, so a counter needs no lock.
- **Side effects have to be declared.** A workflow that reads the clock or the network directly doesn't compile, because its signature doesn't allow it. (`std.perf.now_ns()` is a known hole.)
- **An effect cut off by a crash** is either repeated or reported to the workflow. You choose for each one.

This is a prototype, on a pre-alpha language. Don't trust it with anything real.

## How it works

The only storage is one append-only log file. What the engine knows is in memory, and is rebuilt from the log on start.

A workflow runs again from the top whenever there's something to do, and past effects are answered from its history. Before a workflow touches the outside world, everything that led to it must be on disk. So it stops, waits for the next flush, and replays. All the workflows in a round share that flush.

| File | |
|---|---|
| `clot/engine.blood` | Starting, signalling and running workflows |
| `clot/journal.blood` | Replay, and what a workflow may do |
| `clot/state.blood` | The state, and the records that change it |
| `clot/file.blood` | The log on disk, and recovery |
| `clot/crew.blood`, `clot/desk.blood` | Running workflows in other processes |
| `clot/web.blood`, `clot/courier.blood` | HTTP calls, from the engine's side |
| `courier/` | The process that makes them |
| `replica/` | A protocol for keeping the log on several machines. Not connected yet |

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
- **`reject(id, name, reason)`** makes a workflow's wait for a signal fail.

`run_until_idle` doesn't wait for sleeps or the next attempt. `rest` does:

```blood
while true { run_until_idle()?; if !rest() { break } }
```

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
| runs for ever | The same, after `limit` (10 s) |
| uses too much memory | The same, at `megabytes` (512) |
| answers nonsense | It's set aside. The engine checks every record: a worker can only add to the history of the workflow it was given |

The others lose nothing and repeat nothing. If it died in the middle of an effect that mustn't be repeated, the workflow is told so.

**Compared with Restate's Node.js processes:** one Node process runs many workflows at once, so a crash or an endless loop there stops all of them. Here it stops one. But Restate's processes can be on other machines, and can run other code versions side by side. Workers here can't yet.

**Why not green threads?** They make waiting cheap, and here waiting is already free: a workflow that waits is only a history, with no stack or thread. They wouldn't isolate anything, because they share one memory and one crash ends them all.

**What it isn't:** a sandbox for hostile code. Workers run as the same user, so they can open the same files, the log included. And if the engine is killed, each worker may still finish the one effect it's in.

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

Only `Web.fetch` works like this. Effects you write yourself still run where the workflow runs.

## Tests

```sh
blood test
blood test 'clot.anything can go wrong' --release --seeds 0:1000
```

The second is a deterministic simulation. Each seed makes up random workflow programs, then runs them through disk errors, power cuts, restarts and dying workers and couriers, and checks every charge, email, message and sleep. A failing seed fails the same way every time.

`clot/restate_tests.blood` has tests ported from Restate's own suites. [RESTATE_TESTS.md](RESTATE_TESTS.md) lists all of them and what the missing ones wait for.

## Benchmark

```sh
blood build demo.main --release -o clot-demo && ./clot-demo bench.log 10000
blood build bench.main --release -o clot-bench && ./clot-bench check
```

`clot-bench check` shows what a crash, an endless loop, a memory leak and a stack overflow do to 5,000 other workflows. `bench/crew.py ./clot-bench` kills real workers and the engine at random, and checks that no email is sent twice. `bench/calls.py ./clot-bench` does the same to the courier, and compares every answer with what a real server saw.

[bench/](bench/README.md) runs Restate's own benchmark against clot and Restate on one machine.

## Limits

- The engine is one thread, on one machine. A slow effect that isn't a `Web.fetch` holds up every workflow, or with workers, that worker and what's queued for it.
- All histories are in memory, and finished workflows are never forgotten.
- The log only shrinks when it's opened.
- Changing a workflow's code while one is running leaves it stuck until the code matches again.
- A crash of the engine can leave up to a round's worth of effects (1,000 by default) to be repeated or reported.

## Next, towards what Restate can do

1. Cancelling, killing and restarting workflows
2. SDKs: workflows in TypeScript and Python, as workers, and an HTTP API to start and signal them
3. Races between branches
4. Delayed calls
5. Forgetting finished workflows, and shrinking the log while running
6. Code versions
7. Concurrency limits
8. Listing and inspecting workflows
9. Several machines: the [protocol](replica/README.md) is built and tested in simulation. Next are a real network, and connecting it to the engine. See [DISTRIBUTED.md](DISTRIBUTED.md)
