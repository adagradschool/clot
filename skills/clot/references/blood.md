# clot in Blood

The words are those of TypeScript and Python. What a workflow does to the outside is a service, and `@derive(clot.Step)` makes a step of each of its functions. Blood is pre-alpha, so when the compiler and this page disagree, the compiler is right.

Add clot to a project with `blood pkg add github:adagradschool/clot@TAG --path clot --caps Fs,Clock,Process,Stdio,Scheduler`. TAG is a tag or a full commit of that repository. Only Blood 0.0.23 is known to work.

## A workflow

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

- **In a workflow, call `Shop.Steps.charge(item)?`, not `Shop.charge`.** The key isn't passed.
- **`needs` has `clot.Steps`**, and `clot.Signals`, `clot.Timers` or `clot.Workers` if it uses signals, sleeps or other workflows. Never `Shop`, a clock or the network: the compiler refuses those.
- **`_ => ?` in every `catch`.** `clot.Stop` is how clot pauses a workflow, and mustn't be caught.
- **`clot.Failure` is final**, as everywhere. For a step that should be tried again, `fail` with something else.

## The rest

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

Both are in the repository in `examples/blood`, with tests.

**For what goes on for ever, use `clot.rounds` instead of `loop`.** Each round gets the state that the one before gave. Everything that it needs from earlier rounds has to be in there, because clot drops the rest at a checkpoint:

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

## Its test

```blood
test "it ships after a yes" {
    let crashes = clot.Crashes.everywhere()
    defer crashes.done()
    while crashes.next() {
        provide {
            clot.Simulated, clot.FileLog("/test.log", clot.Options {}), clot.Ledger(clot.Options {}), clot.CrashesAt(crashes),
            FakeShop, clot.NoWork, Shop.Work, clot.SimulatedSteps, Orders,
        } {
            let _ = orders.start("o1", Item { id: "1", book: "Dune" })?
            clot.pass(std.time.seconds(48 * 3600))?
            assert approval.send("o1", true)?
            // A crash can leave it open whether the text went out, and then it isn't sent again.
            assert orders.result("o1")?.starts_with("shipped")
            assert Seen.did().starts_with(" charge(o1#2) ship")
        }
    }
}
```

`FakeShop` is a layer that does something harmless. The loop runs the test again for each place where a crash could hurt.

## A worker

```blood
    provide {
        std.tasks.PoolTasks, PretendShop, clot.NoWork, Shop.Work, clot.OwnWatch, clot.WorkerDesk, clot.OwnHands, clot.WorkerSteps,
        clot.DurableSignals, Orders,
    } { clot.serve("", ["order"], ["approval"])? }
```

- **Each service with steps has a `.Work`** that belongs in `provide`. If it's missing, workflows get stuck and say so.
- **`clot.serve` names every workflow and signal.**
- `blood build shop.main -o shop`, then `clot dev --pipe -- ./shop`, or `clot --log shop.log -- ./shop`. The engine has to start it: a worker in Blood can't connect to one elsewhere yet.
- It writes to stdout to talk to the engine, so print with `clot.log`, or to stderr.
