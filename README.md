# clot

Durable workflows for [Blood](https://github.com/anomalyco/blood). Write ordinary code. If the process dies, it carries on where it left off.

```blood
fn order(item: str) -> str needs { DurableShop, Signals } fails { Stop, Interrupted } {
    let _ = DurableShop.charge()?
    let answer = Signals.wait_for("approval", std.time.seconds(3 * 86400))? ?? "timed out"
    if answer != "yes" { return "cancelled: $answer" }
    let _ = Signals.send("warehouse", "order", item)?
    "shipped"
}
```

- **Sleeps and waits** can last months. They hold no thread.
- **Signals** come from outside or from other workflows, and are read once, in order.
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
| `replica/` | A protocol for keeping the log on several machines. Not connected yet |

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

**Compared with Restate's Node.js processes:** one Node process runs many workflows at once, so a crash or an endless loop there stops all of them. Here it stops one. But Restate's processes can be on other machines, can make thousands of slow calls at once, and can run other code versions side by side. Workers here can't yet.

**Why not green threads?** They make waiting cheap, and here waiting is already free: a workflow that waits is only a history, with no stack or thread. They wouldn't isolate anything, because they share one memory and one crash ends them all.

**What it isn't:** a sandbox for hostile code. Workers run as the same user, so they can open the same files, the log included. And if the engine is killed, each worker may still finish the one effect it's in.

## Tests

```sh
blood test
blood test 'clot.anything can go wrong' --release --seeds 0:1000
```

The second is a deterministic simulation. Each seed makes up random workflow programs, then runs them through disk errors, power cuts, restarts and dying workers, and checks every charge, email, message and sleep. A failing seed fails the same way every time.

`clot/restate_tests.blood` has tests ported from Restate's own suites. [RESTATE_TESTS.md](RESTATE_TESTS.md) lists all of them and what the missing ones wait for.

## Benchmark

```sh
blood build demo.main --release -o clot-demo && ./clot-demo bench.log 10000
blood build bench.main --release -o clot-bench && ./clot-bench check
```

`clot-bench check` shows what a crash, an endless loop, a memory leak and a stack overflow do to 5,000 other workflows. `bench/crew.py ./clot-bench` kills real workers and the engine at random, and checks that no email is sent twice.

[bench/](bench/README.md) runs Restate's own benchmark against clot and Restate on one machine.

## Limits

- The engine is one thread, on one machine. A slow effect holds up every workflow, or with workers, that worker and what's queued for it.
- All histories are in memory, and finished workflows are never forgotten.
- The log only shrinks when it's opened.
- Changing a workflow's code while one is running leaves it stuck until the code matches again.
- A crash of the engine can leave up to a round's worth of effects (1,000 by default) to be repeated or reported.

## Next, towards what Restate can do

1. Slow outside calls in parallel
2. Failing on purpose, and retries with backoff
3. Cancelling, killing and restarting workflows
4. Races between branches
5. Delayed calls
6. Forgetting finished workflows, and shrinking the log while running
7. Code versions
8. Concurrency limits
9. Listing and inspecting workflows
10. Several machines: the [protocol](replica/README.md) is built and tested in simulation. Next are a real network, and connecting it to the engine. See [DISTRIBUTED.md](DISTRIBUTED.md)
