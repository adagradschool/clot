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

## Benchmark

```sh
blood build demo.main --release -o bench && ./bench bench.log 10000
```

## Limits

- One process, one thread. A slow effect holds up every workflow.
- All histories are in memory, and finished workflows are never forgotten.
- The log only shrinks when it's opened.
- Changing a workflow's code while one is running leaves it stuck until the code matches again.
- A crash can leave up to a round's worth of effects (1,000 by default) to be repeated or reported.
