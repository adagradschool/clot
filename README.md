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

## Tests

```sh
blood test
blood test 'clot.anything can go wrong' --release --seeds 0:1000
```

The second is a deterministic simulation. Each seed makes up random workflow programs, then runs them through disk errors, power cuts and restarts, and checks every charge, email, message and sleep. A failing seed fails the same way every time.

`clot/restate_tests.blood` has tests ported from Restate's own suites. [RESTATE_TESTS.md](RESTATE_TESTS.md) lists all of them and what the missing ones wait for.

## Benchmark

```sh
blood build demo.main --release -o clot-bench && ./clot-bench bench.log 10000
```

[bench/](bench/README.md) runs Restate's own benchmark against clot and Restate on one machine.

## Limits

- One process, one thread. A slow effect holds up every workflow.
- All histories are in memory, and finished workflows are never forgotten.
- The log only shrinks when it's opened.
- Changing a workflow's code while one is running leaves it stuck until the code matches again.
- A crash can leave up to a round's worth of effects (1,000 by default) to be repeated or reported.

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
10. Several machines: replication and failover, then partitions. See [DISTRIBUTED.md](DISTRIBUTED.md)
