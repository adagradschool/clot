# How clot should feel to use

The design of the SDKs, the command line and what clot says when something is wrong. It was written before most of it was built, so "today" in here is the time before. Nearly all of it is built now, apart from what [Later](#later) lists, and the [README](../../README.md) says how to use it.

## The rules

1. **There's one way to do each thing**, like in Go. When there are two, one goes.
2. **It's learned a little at a time.** Whoever stops at a level has code that works, except that money needs level 3.
3. **Mistakes are caught early:** in the editor, or else at the call, or else before the next step.
4. **Clot stops when it knows that something is wrong. Otherwise it shows what it's waiting for, and for how long.** It says facts, and gives advice only when it's certain.

## Two words: workflow and step

Both are ordinary functions. There's no `ctx`.

```ts
const charge = step("charge", (item: Item) => pay(item, key()));   // key() lets them spot a repeat
const ship = step("ship", (item: Item) => post(item));

const order = workflow("order", async (item: Item) => {
  const receipt = await charge(item);
  await ship(item);
  return receipt;
});
```

```python
@clot.step
def charge(item: Item) -> Receipt:
    return pay(item, clot.key())

@clot.workflow
def order(item: Item) -> Receipt:
    receipt = charge(item)
    ship(item)
    return receipt
```

- **This is the only way to write a step.** `ctx.run` goes, and so do names and lambdas at the place of the call.
- **Outside a workflow, a step just runs.** So it can be tested like any function.
- **What goes into a step is kept, and compared when the workflow runs again.** If it's something else, the workflow gets stuck there.
- TypeScript needs the name as text, because minifiers change the names of functions. Python takes the function's name.

- **Everything is JSON**, with types from the function. Python turns it into dataclasses and back.
- **Python workflows are plain `def`.** Steps can be `async def`. An `async def` workflow is refused when the program starts.

**A handle does everything with one workflow**, from outside and for children: `send`, `result`, `progress` and `cancel`. An id says what the work is, so starting `order-1` twice gives one order.

```ts
const h = await clot.start(order, "order-1", item);      // or clot.get(order, "order-1")
await h.send(approval, true);
const receipt = await h.result();
```

## Four levels

| | What | When |
|---|---|---|
| 1 | `workflow`, `step`, `start(order, "order-1", item)`, `log` | The first five minutes |
| 2 | `sleep("3d")`, `approval.wait("1h")`, `now()`, `id()` | Something has to wait |
| 3 | `Failure`, `key()`, `once`, `timeout`, `tries` | Money is involved |
| 4 | `lock`, `limit`, `all`, `race`, `progress`, child workflows, `patched` | It grows |

The docs follow this order. Something new has to fit into a level, or needs a very good reason.

### Level 1

**`log(...)`** in a workflow only prints the first time. `console.log` and `print` do on every run.

### Level 2

**Times have a unit**, `"90s"`, `"1h"`, `"3d"`, in both languages and on the command line.

**The docs explain a signal** in one sentence: *a signal is a message for a workflow that's running, and the workflow gets it where it waits for it.* The first example is an approval.

**A signal is declared once, with its type. The verbs are `send` and `wait`.** One that comes early is kept, and each is read once, in order. `reject` goes: send one that says no.

```ts
const approval = signal<boolean>("approval");
const approved = await approval.wait("3d");                 // in the workflow. undefined if none came
await clot.get(order, "order-1").send(approval, true);      // from outside
```

**`id()` is the workflow's own id**, for a link in an email, or for a service that calls back.

**`now()` is the time, and the same on every run.** It gives a `datetime` in UTC, or a `Date` in TypeScript.

### Level 3

**After a crash, a step runs again, unless it says `once`:** `step("text", sendSms, { once: true })`, `@clot.step(once=True)`. With `once`, the workflow hears that nobody knows whether it happened. `key()` is the same every time a step runs, so the other side can spot a repeat. The docs never show a payment without it, not in level 1 either. `retry: "safe" | "never"` goes.

**Any error in a step is tried again, and the workflow doesn't see it. `Failure` is final** and reaches the `catch`. Once a step has used up its `tries`, that's a `Failure` too, and so is being cancelled. Any other error in the workflow itself makes it stuck. Throw `Failure` only if the workflow can't go on without this step. A receipt that bounces doesn't undo a paid order, so that step returns `"not sent"`:

```ts
const order = workflow("order", async (item: Item) => {
  const receipt = await charge(item);
  await start(sendReceipt, `receipt-${item.id}`, { item, receipt });   // on its own, so it doesn't hold up the order
  try {
    await ship(item);              // throws Failure("out of stock")
  } catch (e) {
    await refund(receipt);
    throw e;
  }
  return receipt;
});
```

**A step says how long it may take, and how often it's tried:** `step("ask", askAi, { timeout: "5m", tries: 5 })`, `@clot.step(timeout="5m", tries=5)`. Without them it's a minute, and as often as it takes. After that time it's tried again like after any error, or it's `Interrupted` with `once`. A program can't always stop what it has begun, so the old try may still end. The limit of 10 s for a whole workflow is then only for its own code, against endless loops: today a step that takes 14 s is done three times, and then the workflow is stuck.

### Level 4

**A lock goes around the part of a workflow that needs it.** It replaces the `key` that a workflow is started with, so a workflow's address is only its id.

```python
with clot.lock("dune"):
    reserve(item)
    charge(item)
```

```ts
await lock("dune", async () => {
  await reserve(item);
  await charge(item);
});
```

- **Only one workflow has it at a time**, also through crashes and while it waits inside. It's released when the part ends, however it ends, and when the workflow ends or is killed. A workflow that's stuck keeps it.
- **First come, first served**, counted from when they get to the lock. The docs have to say so, because locks elsewhere don't promise that.
- **One at a time.** A lock inside a lock is refused, so two workflows can't wait for each other.
- In `clot list`: `for lock "dune", held by order-1`.

**A limit goes on the step that needs it:** `step("charge", pay, { limit: 10 })`, `@clot.step(limit=10)`. At most 10 of them run at once, across all workers and engines, and the rest wait their turn. In `clot list`: `for room in "charge", 10 of 10 running`.

- It's in the code, so changing it is a deploy. If workers disagree, the newest version wins.
- After a crash there can be more for a moment, as with today's limits.
- The SDKs don't have pools (`client.limit`, `limits`, `pool`). The engine keeps them.

**`all` and `race` do things side by side**, really at the same time. They take functions: arrow functions in TypeScript, lambdas in Python. In Python, `all` takes them one after the other, like `asyncio.gather`, because with a list around them type checkers can't tell their types apart:

```python
user, stock = clot.all(lambda: get_user(id), lambda: get_stock(id))
clot.all(*[lambda item=item: charge(item) for item in items])
```

Without `item=item`, each of them would charge the last item. Clot refuses that before anything runs, and says what to write. They're different objects with the same `__code__`, the same cells in `__closure__` and the same defaults, tried in Python 3.11 to 3.13. `*[ask] * 3` is fine, because that's one object, so it's on purpose.

**A workflow says how far it is with `clot.progress("packing")`**, `progress("packing")`, and `c.get(order, "order-1").progress()` reads it. It's anything that's JSON, and only the last one counts. It's kept through crashes, and doesn't go back while the workflow runs again from the top. Clients ask again when they want to know more. Clot doesn't send changes by itself yet, and it isn't for streaming text word by word.

**A child is a workflow with a life of its own:** `start(sendReceipt, "receipt-1", input)` in a workflow gives the same kind of handle.

**`patched` is the one way to change the code of workflows that are running:**

```python
if clot.patched("check first"):     # no for those that had already come past here
    check(item)
charge(item)
```

- What a step does inside can always change, and so can anything that a workflow hasn't reached yet.
- There can be several in a workflow. Each workflow gets its own answers and keeps them, because a yes is in its history. If two places belong together, ask once and keep the answer in a variable. `clot show` lists them.
- Once nobody with a no is left, the `if` can go, also while others that got a yes are running.
- Forgetting it can be fixed: the workflow is stuck, and goes on after adding `patched` and `retry`, without doing anything twice. The message has to help: `the code now begins with "check", but this workflow began with "charge". If you added "check", put it in: if clot.patched("…")`.
- Keeping old workers for old versions stays in the engine and in the docs about running clot. It needs nothing in a workflow.
- **For bigger changes, one `patched` at the top** that picks between the old workflow and the new one, as two ordinary functions. So there's one `if` for each version that still has workflows, instead of many in the middle.
- **`clot patches` says which ones can go:** `order  check first  can go`, or `3 may still need it, the oldest is order-17, 12 days`. These are the workflows that have no yes and began before the patch was first used, or up to a day after that, because old workers can still be there then. That can be too careful, but never the other way round.

## What gets caught, and when

| Mistake | Caught |
|---|---|
| `Math.random()`, `crypto.randomUUID()` or `fetch()` in a workflow | At the call: `Math.random() in a workflow: call it in a step` |
| The same in Python: `random.random()`, `uuid.uuid4()` and the like | At the call, unless it was imported by name before clot, or it's a `random.Random()` of their own |
| Anything else that changes from run to run | Before the next step, because a step got something else |
| A workflow or a signal that doesn't exist | When it's started or sent, with the names that do exist |
| The wrong input | In the editor, and when it arrives |
| A step inside a step, or `Promise.all` | At the call |
| Python lambdas from a loop that all use the last item | At the call of `all` or `race` |

**A `catch` can't turn a mistake into something else.** Once clot has refused something, the workflow is stuck, and no step runs any more in this run, also not in a `catch` or `finally`. Otherwise `Math.random()` in a `try` would give a customer their money back. After the fix it goes on from there. In TypeScript the code in the `catch` still runs, because `Math.random()` has to throw something, but its steps do nothing. In Python the error isn't an `Exception`, so only a bare `except:` sees it, and the same goes for its steps.

This is only about what clot refuses. A bug in the workflow's own code, like a `TypeError`, still gets to its `catch`. So only calls of steps belong in the `try`, and in Python it's `except clot.Failure`.

Refusing is better than quietly making these repeatable: in Python that can't be done for all of them, and then nobody would know which calls are safe.

**The clock isn't refused**, because loggers read it all the time, and Python's `datetime.now` can't be replaced safely. So the right way has to be the easy one: `clot.now()` is the same on every run. It gives a `datetime` in UTC, or a `Date` in TypeScript, and in tests it follows their clock. There's nothing like it for random numbers: those come from a step.

**It isn't caught** when a workflow writes to a database outside a step, or when the first step that gets a wrong value has already run.

## Seeing what's going on

```
$ clot list
order-17  stuck      2h   charge: input was {"id":"0.71"}, now {"id":"0.82"}
order-22  retrying   40m  charge, 12 tries: card service: 503
order-31  no worker  3h   refund
order-40  waiting    6d   signal "approval", until 2 Jan
```

- **Everything that hasn't ended, and why it isn't moving.** Only `stuck` surely needs a person. For the rest it says how long, because clot can't know what's normal.
- **It doesn't guess.** Changed code and hidden randomness look the same to clot, so it doesn't say which it was. It doesn't claim that a step ran twice either, because it doesn't know.
- `clot show order-22` has the steps, with what went in and came out. `clot retry order-17` goes on after a fix.
- **A stuck workflow still takes signals and cancels.** It acts on them once it goes on.
- **Every command that shows something has `--json`**, for scripts and coding agents.

**A small dashboard**, built into the engine as one page: the list, and one workflow with its steps over time. It has buttons for what the API does already: retry, cancel, pause and signal. No charts, because `/metrics` is there for that, and no accounts. Away from this machine it needs the token. No other website can use the engine: without a token, only a page that comes from the engine itself gets in, and only through `localhost`. With one, every request needs the token, and a browser never sends that by itself.

In this order: the API gives all the facts, then `list` and `show`, then the dashboard.

## Running it

- **`npm install useclot` and `pip install useclot` bring the engine along**, ready built. `clot` is taken on both. The command is `clot`, Python has `import clot`, and TypeScript `import { workflow, step } from "useclot"`. Both names were free on 29 December 2026, and have to be registered. `packages/make.py` makes both, so far with engines for Linux on x64 and ARM. The one for Macs has to be built on a Mac.
- **`clot dev orders.ts`** starts everything, restarts on changes and prints each step. After a change, it tries the stuck ones again.
- **There's one `serve`**, whether the engine started it or it connects by itself. `open` stays for clot inside a program, and so do the functions for serverless.
- **A worker does many steps at once**, unless told otherwise.
- **Tracing works by itself.** You only say where traces go (`--traces`), and nothing in a workflow changes. `start` joins the trace that's running in the caller, and inside a step the step is the current trace, so HTTP libraries that use OpenTelemetry show up below it. Bun's own `fetch` doesn't. Without OpenTelemetry in the program nothing happens, and it isn't a dependency. `traceparent` goes from the SDKs.

## Testing

**One helper, on the real engine:**

- Time only moves while the test waits, like in Go's `synctest`, and `now()` follows it.
- Steps can be replaced.
- If nothing can happen any more, the test fails and says why.
- With `crashes: true` the test runs again for each place where it could crash. That finds steps that ignore `key()`.

It's `simulate([order], async t => { … }, { crashes: true })`, in Python the decorator `@clot.simulate([order], crashes=True)`, and in Blood the layers `clot.Simulated` and `clot.SimulatedSteps`.

## Blood

**Blood has the same words and tools as TypeScript and Python**, and the compiler catches what the other two only notice later. A service says what a workflow does to the outside, and `@derive(clot.Step)` makes a step of each of its functions, as `@derive(http.Api)` makes calls from a service:

```blood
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
    if !(approval.wait_for(std.time.seconds(3 * 86400))? ?? false) { return "cancelled" }
    let receipt = Shop.Steps.charge(item)?
    try { Shop.Steps.ship(item)? } catch {
        clot.Failure { reason, data } => { Shop.Steps.refund(receipt)?; fail clot.Failure { reason, data } }
        _ => ?
    }
    ...
}

layer Orders: clot.Workflows needs { clot.Steps, clot.Signals } {
    fn run(kind: str, input: str) -> str fails { clot.Stop, clot.Interrupted, clot.Failure } {
        match kind { "order" => orders.write(order(orders.read(input)?)?), _ => clot.unknown(kind)? }
    }
}
```

[examples/blood](../../examples/blood) is all of it, with tests. From outside it's `orders.start("order-1", item)?` and `approval.send("order-1", true)?`.

- **A workflow needs `clot.Steps`, whatever services its steps are from.** A derive in Blood can't make a service, so there can't be a `Shop.Steps` of its own.
- **`Shop.Work` does the steps of `Shop`**, and goes where the program says what it's made of: `provide { MyShop, clot.NoWork, Shop.Work, ... }`. If it's forgotten, that only shows when a workflow gets there: it's stuck, says what to add, and goes on after a `retry`.
- **`@clot.step(once: true, timeout: "5m", tries: 5, limit: 10)`** is as in the other languages. A parameter of type `clot.Key` gets the key, and the workflow doesn't pass it. Any other error than `Failure` is tried again. `clot.NotDone` says that it certainly didn't happen, so that even a `once` step can be tried again.
- **In a worker, `clot.OwnHands` and `clot.WorkerSteps` do each step in a thread**, so a slow one holds up nothing. That costs about 35 µs of CPU for each step. `clot.DurableSteps` does steps in place, for about 5 µs. Then `timeout` does nothing, and a workflow has its 10 s for everything. It's also the one for tests and for clot inside of a program.
- A thread can't be stopped. A step whose time is up may still be at it, and it keeps its thread. A worker has 32.
- **Python does about 50 slow steps at once with 512 MB**, because each has a thread that reserves 8 MB. The others wait for their turn. **And one workflow can have about 1,000 of them**, because it goes through the workflow again after each of them. With more, the run takes longer than its 10 s and the workflow gets stuck. TypeScript did 2,000 in half a second. Blood did them too, 32 at a time.

Each of these mistakes was tried, and doesn't compile:

| Mistake | |
|---|---|
| The clock, or `Shop` itself instead of `Shop.Steps`, in a workflow | No authority for it. Writing `std.sys.Clock` into its `needs` doesn't help, because the layer that runs workflows doesn't have it |
| A `once` step without handling `Interrupted` | Only these steps have it in their `fails`, so the others don't ask for it |
| The wrong input, a signal's wrong type, a misspelled step | Said at the call |
| A step with a list as `[Item]`, or with `mut` or `move` | The derive says why: what goes into a step is kept as JSON |
| `timeout: "5"`, `tries: 0`, `once: "yes"`, `retry: 5` | The derive says what's allowed |

A `catch` that takes everything compiles, and only `blood lint` warns. It also catches `Stop`, which is clot's own way to pause a workflow. `std.perf.now_ns()` is still a hole.

`clot.lock`, `all`, `race`, `progress`, `patched`, `log`, `now` and `id` need nothing else than `clot.Steps`, which stands for two services: the one that does steps, and the journal.

## What goes

- **From the SDKs, because there's another way:** `ctx`, `ctx.run`, `retry: "safe" | "never"`, `reject`, `connect`, `ctx.fetch` (a step), starting with `after` (a `sleep`), `restart`, a workflow's `key` (a `lock`), pools (a `limit`), `traceparent`.
- **Values that a key keeps** (`ctx.get`, `set`, `values`, `remove`, `clear`, and the client's). People have a database, and a step can write there, with `key()` to spot a repeat.
- The engine can keep all of these.

## What it costs

- `await charge(item)` doesn't show that it's a step.
- Changing what a step gets is a change of the code, so running workflows need `patched` sooner.
- What goes into a step is stored and shown. Clot does nothing special for private data. The docs say so, and that passwords and keys are read inside a step, and that an id is better than the data.
- A signal that exists, but that this workflow never waits for, isn't noticed.

## What the engine and the protocol need

- **A step's input**, next to its name. The SDK compares, since it has both. The reason for `stuck` says what it was and what it is.
- **Every worker says which workflows and signals it has.** Then the engine can refuse what doesn't exist, and `partial` can go. Before any worker has connected, it takes everything, and the list says `no worker`.
- **The last error of a step that's tried again**, in the API. It's in the log already, but `history` leaves it out.
- **`retrying`, `waiting` and `no worker` in the list**, with since when and why. Today all of them are `running`.
- **Locks that a workflow takes and gives back while it runs**, also with several engines. Today a key lasts from beginning to end.
- **Limits that count steps**, also with several engines. Today they count workflows that a worker has.
- **A time limit for each step.**
- **A place for the last `progress`** of each workflow, and when each patch was first used.
- **`all` and `race` that really run side by side.** Today three steps of 300 ms take 908 ms.
- **For tests:** an engine whose clock and crashes the test decides, in memory, and that stops quickly. Today that takes 200 ms.
- Not `the code changed at step 1`, because often it didn't.

## What was tried

- Two sketches, in TypeScript and Python, did steps as functions on today's SDKs and engine. A value that changed on every run, and that no guard knew about, went into two steps. It was stopped before the second one in 40 of 40 runs, in both languages. Today it's never caught.
- `patched`, on today's engine: two in one workflow, taking them out while workflows run, and adding a forgotten one.
- [examples/blood](../../examples/blood), for Blood. It began as a sketch with what the derive would write done by hand, and uses the real one now.
- Locks around a part, limits on steps, tracing by itself, and a test engine whose clock can be moved. All four work, and are built.

## Later

Nothing in the design is in their way, and there's something to do meanwhile.

| | Until then |
|---|---|
| Fuzzing with random trouble from a seed | `crashes: true` goes through all places once, one at a time |
| `clot replay order-1 orders.ts`: run local code against a real history | A workflow that doesn't fit gets stuck, and `patched` and `retry` fix that |
| Workflows at fixed times | cron starts one with the date in its id, so twice does no harm |
| Going back to an earlier checkpoint of a `loop`, for example when a bug has spoiled the state | The old steps say what happened |
| Seeing that a child waits for its parent's lock | `clot list` says who holds it |
| A schema that checks input in TypeScript | Check it in a step |
| Limits for each customer, or per second | |
| MCP, which only reads at first | `--json` |
| Encryption | Pass an id instead of the data |
