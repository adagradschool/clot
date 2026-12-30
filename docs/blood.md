# Workflows in Blood

The words are those of [TypeScript and Python](../README.md). A service says what a workflow does to the outside, and `@derive(clot.Step)` makes a step of each of its functions:

```blood
@derive(std.Json, Eq, Show) struct Item { id: str, book: str }
@derive(std.Json, Eq, Show) struct Receipt { txn: str }

@derive(clot.Step)
shareable service Shop {
    fn charge(item: Item, key: clot.Key) -> Receipt
    fn ship(item: Item) fails { clot.Failure }
    fn refund(receipt: Receipt)
    @clot.step(once: true)
    fn text(item: Item)
}

const approval: clot.Signal<bool> = clot.Signal<bool> { name: "approval" }
const orders: clot.Flow<Item, str> = clot.Flow<Item, str> { name: "order" }

fn order(item: Item) -> str needs { clot.Steps, clot.Signals } fails { clot.Stop, clot.Failure } {
    clot.log("new order: ${item.book}")
    if !(approval.wait_for(std.time.seconds(3 * 86400))? ?? false) { return "cancelled" }
    let receipt = Shop.Steps.charge(item)?
    try { Shop.Steps.ship(item)? } catch {
        clot.Failure { reason, data } => { Shop.Steps.refund(receipt)?; fail clot.Failure { reason, data } }
        _ => ?
    }
    try { Shop.Steps.text(item)?; "shipped" } catch { clot.Interrupted { .. } => "shipped, text unknown", _ => ? }
}

layer Orders: clot.Workflows needs { clot.Steps, clot.Signals } {
    fn run(kind: str, input: str) -> str fails { clot.Stop, clot.Interrupted, clot.Failure } {
        match kind { "order" => orders.write(order(orders.read(input)?)?), _ => clot.unknown(kind)? }
    }
}
```

[examples/blood](../examples/blood) is all of it, with tests, and a program to run. From outside it's `orders.start("order-1", item)?` and `approval.send("order-1", true)?`.

- **The compiler catches more.** A workflow that reads the clock or the network directly doesn't compile, because its signature doesn't allow it. Nor does a `once` step without handling `Interrupted`, or a signal with the wrong type. `std.perf.now_ns()` is a known hole.
- **A workflow needs `clot.Steps`, whatever services its steps are from.** `Shop.Work` does the steps of `Shop`, and goes where the program says what it's made of. If it's forgotten, that only shows when a workflow gets there: it's stuck, says what to add, and goes on after a `retry`.
- **`@clot.step(once: true, timeout: "5m", tries: 5, limit: 10)`** says the same as in the SDKs. A parameter of type `clot.Key` gets the key, and the workflow doesn't pass it.
- **Don't catch everything.** `Stop` is how clot pauses a workflow, so pass on what you don't know with `_ => ?`. `blood lint` warns about it.
- **If the compiler asks for `clot.Journal` or `clot.StepTaker`, add `clot.Steps`.** It stands for both. `clot.Signals`, `clot.Timers` and `clot.Workers` are separate.

The rest needs nothing else either:

```blood
fn trip(guest: str) -> str needs { clot.Steps, clot.Timers } fails { clot.Stop, clot.Failure } {
    clot.log("booking for $guest")                      // printed the first time only, on stderr
    let today = clot.now()?                             // the same on every run
    clot.progress("rooms")?                             // for whoever asks how far it is
    if clot.patched("ask first")? { Hotel.Steps.ask(guest)? }
    let room = clot.lock("room 12") { Hotel.Steps.book(guest)? }?
    let both = clot.all<str>(2) { i => try { Hotel.Steps.extra(i)? } }?         // [.Some("..."), .None]: .None is one that failed
    let first = clot.race<str>(2) { i => try { if i == 0 { Hotel.Steps.confirm(guest)? } else { clot.Timers.sleep(std.time.seconds(60))?; "nobody" } } }?
    let extra = both[0].clone() ?? "nothing extra"
    "$room, $extra, ${first.answer ?? "failed"}, see /trips/${clot.id()}, asked at ${today.ns}"
}
```

A workflow that goes on for ever, like a chat, does it in `rounds`. That's `loop` in TypeScript and Python, which is a word of Blood's own:

```blood
fn chat(user: str) -> str needs { clot.Steps, clot.Signals } fails { clot.Stop, clot.Failure } {
    let last = clot.rounds<Chat, Chat>(Chat { user: user.clone(), messages: [] }) { state =>
        let text = message.wait()?
        if text == "bye" { return clot.Round<Chat, Chat>.Done { result: state.clone() } }
        clot.Round<Chat, Chat>.Again { state: Desk.Steps.reply(state.clone(), text)? }
    }?
    "${last.messages.len()} messages"
}
```

Every 500 steps or so, clot writes down the state between two rounds, and later runs begin there. So [everything that a round needs](../README.md#when-it-grows) from the ones before has to be in it. In tests, `clot.Options { checkpoint: 1 }` does that after every round.

To use it in a program of your own: `blood pkg add github:adagradschool/clot@TAG --path clot --caps Fs,Clock,Process,Stdio,Scheduler`, with a tag or a commit of this repository.

## Testing it

In a test, days pass in no time, and the engine keeps its files in memory:

```blood
test "no answer in 3 days is a no" {
    let crashes = clot.Crashes.everywhere()
    defer crashes.done()
    while crashes.next() {
        provide {
            clot.Simulated, clot.FileLog("/test.log", clot.Options {}), clot.Ledger(clot.Options {}), clot.CrashesAt(crashes),
            FakeShop, clot.NoWork, Shop.Work, clot.SimulatedSteps, Orders,
        } {
            let _ = orders.start("o1", Item { id: "1", book: "Dune" })?
            assert orders.result("o1")? == "cancelled"
        }
    }
}
```

- **`crashes`** runs it once without a crash, and then once more for each place where one could hurt: before and after each step. If it fails, the last line above the failure says where the crash was: `it crashes right after "charge" (o1#2)`. With `clot.NoCrashes` instead of `clot.CrashesAt(crashes)` it runs once, without the loop.
- **Time only moves in `result` and `clot.pass(std.time.seconds(3600))`**, once no workflow has anything to do. `std.sys.Clock` is the same clock, so `FakeShop` can have it too.
- **`result` fails with `NeverEnds`** if nothing can happen any more, or if a step has failed 100 times in a row. It says who waits for what.

[examples/blood](../examples/blood/shop_tests.blood) has more.

## Running it

A program with workflows in Blood can be a worker of the [server](run.md), like one in TypeScript or Python: `clot --log shop.log -- ./shop`, or while you write it `clot dev --pipe -- ./shop`, which starts it again whenever you've built it.

```blood
provide {
    std.tasks.PoolTasks, MyShop, clot.NoWork, Shop.Work, clot.OwnWatch, clot.WorkerDesk, clot.OwnHands, clot.WorkerSteps,
    clot.DurableSignals, Orders,
} { clot.serve("", ["order"], ["approval"])? }
```

The server has to start it. It can't connect from another machine yet.

Or the engine is part of the program, and workflows run inside it. That's what `clot.FileLog`, `clot.Ledger` and `clot.run_until_idle()` do. It's fast, but one that crashes takes everything down with it. A crew runs them in other processes:

```blood
let crew = assemble(CrewOptions { command: this_program_as_a_worker, workers: 4 })?
defer dismiss(move crew)
run_until_idle_apart(mut crew)?
```

**In a worker, each step gets a thread**, so a slow one holds up nothing. That costs about 35 µs of CPU for each. A thread can't be stopped: a step whose time is up may still be at it, and keeps its thread. A worker has 32. With `clot.DurableSteps`, steps run in place instead, for about 5 µs. Then `timeout` does nothing, and a workflow has its 10 s for everything.

`run_until_idle` doesn't wait for sleeps or the next try. `rest` does:

```blood
while true { run_until_idle()?; if !rest() { break } }
```

## Below that

`clot.Steps` is made of these, and they're there if you need them.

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
- **`reject(id, name, reason)`** makes a workflow's wait for a signal fail, with `Failure`.

### Racing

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

### HTTP calls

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
