# How clot should feel to use

The plan for the SDKs, the command line and what clot says when something is wrong. Nothing of this is built. Breaking changes are fine, because nobody uses clot yet.

**[Decided](#decided)** can be built. **[Proposed](#proposed)** has been talked about, but nobody has said yes to it, so ask first. **[Open](#open)** needs a decision.

## Decided

### The rules

1. **There's one way to do each thing**, like in Go. When there are two, one goes.
2. **It's learned a little at a time.** Whoever stops at a level has code that works, except that money needs level 3.
3. **Mistakes are caught early:** in the editor, or else at the call, or else before the next step.
4. **Clot stops when it knows that something is wrong. Otherwise it shows what it's waiting for, and for how long.** It says facts, and gives advice only when it's certain.

### Two words: workflow and step

Both are ordinary functions. There's no `ctx`.

```ts
const charge = step("charge", (item: Item) => pay(item));
const ship = step("ship", (item: Item) => post(item));

const order = workflow("order", async (item: Item) => {
  const receipt = await charge(item);
  await ship(item);
  return receipt;
});
```

```python
@clot.step
def charge(item: Item) -> Receipt: ...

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

### Four levels

| | What | When |
|---|---|---|
| 1 | `workflow`, `step`, `start(order, "order-1", item)` | The first five minutes |
| 2 | `sleep("3d")`, `approval.wait("1h")` | Something has to wait |
| 3 | `Failure`, `key()`, `once` | Money is involved |
| 4 | `lock`, `limit`, `all`, `race`, `progress`, child workflows, `patched` | It grows |

**A signal is called a signal**, because Temporal and Restate call it that too. The docs explain it in one sentence: *a signal is a message for a workflow that's running, and the workflow gets it where it waits for it.* The first example is an approval.

**A signal is declared once, with its type. The verbs are `send` and `wait`.** One that comes early is kept, and each is read once, in order. `reject` goes: send one that says no.

```ts
const approval = signal<boolean>("approval");
const approved = await approval.wait("3d");                 // in the workflow. undefined if none came
await clot.get(order, "order-1").send(approval, true);      // from outside
```

**After a crash, a step runs again, unless it says `once`:** `step("text", sendSms, { once: true })`, `@clot.step(once=True)`. With `once`, the workflow hears that nobody knows whether it happened. `key()` is the same every time a step runs, so the other side can spot a repeat. The docs never show a payment without it, not in level 1 either. `retry: "safe" | "never"` goes.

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
- The SDKs don't have pools (`client.limit`, `limits`, `pool`). The engine keeps them. A limit for each customer and limits per second wait until someone asks.

**Tracing works by itself.** You only say where traces go (`--traces`), and nothing in a workflow changes. `start` joins the trace that's running in the caller, and inside a step the step is the current trace, so HTTP libraries that use OpenTelemetry show up below it. Without OpenTelemetry in the program nothing happens, and it isn't a dependency. `traceparent` goes from the SDKs. Nobody has tried this yet.

**A workflow says how far it is with `clot.progress("packing")`**, `progress("packing")`, and `c.get(order, "order-1").progress()` reads it. It's anything that's JSON, and only the last one counts. It's kept through crashes, and doesn't go back while the workflow runs again from the top. Clients ask again when they want to know more. Clot doesn't send changes by itself yet, and it isn't for streaming text word by word.

**`patched` is the one way to change the code of workflows that are running:**

```python
if clot.patched("check first"):     # no for those that had already come past here
    check(item)
charge(item)
```

- What a step does inside can always change, and so can anything that a workflow hasn't reached yet.
- There can be several in a workflow. Each workflow gets its own answers and keeps them, because a yes is in its history. If two places belong together, ask once and keep the answer in a variable. `clot show` lists them.
- Once nobody with a no is left, the `if` can go, also while others that got a yes are running. (Tried on today's engine, with two patches.)
- Forgetting it can be fixed: the workflow is stuck, and goes on after adding `patched` and `retry`, without doing anything twice. (Tried too.) The message has to help: `the code now begins with "check", but this workflow began with "charge". If you added "check", put it in: if clot.patched("…")`.
- Keeping old workers for old versions stays in the engine and in the docs about running clot. It needs nothing in a workflow.
- **For bigger changes, one `patched` at the top** that picks between the old workflow and the new one, as two ordinary functions. So there's one `if` for each version that still has workflows, instead of many in the middle.
- **`clot patches` says which ones can go:** `order  check first  can go`, or `3 may still need it, the oldest is order-17, 12 days`. These are the workflows that began before the patch was first used, and have no yes. That can be too careful, but never the other way round.

**The SDKs don't have the values that a key keeps today** (`ctx.get`, `set`, `values`, `remove`, `clear`, and the client's). People have a database, and a step can write there, with `key()` to spot a repeat. The engine keeps them, in case someone asks.

**Python uses lambdas for what runs side by side**, like TypeScript its arrow functions. `all` takes them one after the other, like `asyncio.gather`, because with a list around them type checkers can't tell their types apart:

```python
user, stock = clot.all(lambda: get_user(id), lambda: get_stock(id))
clot.all(*[lambda item=item: charge(item) for item in items])
```

Without `item=item`, each of them would charge the last item. Clot refuses that before anything runs, and says what to write. They're different objects with the same `__code__`, the same cells in `__closure__` and the same defaults, tried in Python 3.11 to 3.13. `*[ask] * 3` is fine, because that's one object, so it's on purpose.

The docs follow this order. Something new has to fit into a level, or needs a very good reason.

### What gets caught, and when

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

### Seeing what's going on

```
$ clot list
order-17  stuck      2h   charge: input was {"id":"0.71"}, now {"id":"0.82"}
order-22  retrying   40m  charge, 12 tries: card service: 503
order-31  no worker  3h   refund
order-40  waiting    6d   signal "approval", until 2 Jan
```

- **Everything that hasn't ended, and why it isn't moving.** Only `stuck` surely needs a person. For the rest it says how long, because clot can't know what's normal.
- **It doesn't guess.** Changed code and hidden randomness look the same to clot, so it doesn't say which it was. It doesn't claim that a step ran twice either, because it doesn't know.
- `clot show order-22` has the steps, with what went in and came out.
- **Every command that shows something has `--json`**, for scripts and coding agents.

**A small dashboard**, built into the engine as one page: the list, and one workflow with its steps over time. It has buttons for what the API does already: retry, cancel, pause and signal. No charts, because `/metrics` is there for that, and no accounts. Away from this machine it needs the token. Today the engine turns web pages away so that no website can start workflows here, so the dashboard needs a safe way in.

**MCP comes later**, if people ask. An agent with a terminal has `--json`. When it's built, it only reads at first, because text in a workflow's input could try to talk an agent into something.

In this order: the API gives all the facts, then `list` and `show`, then the dashboard.

### Blood

**Blood is built along with TypeScript and Python**, with the same words and tools, and the compiler catches what the other two only notice later. A service says what a workflow does to the outside, and `@derive(clot.Steps)` makes the steps from it, as `@derive(http.Api)` does for HTTP:

```blood
@derive(clot.Steps)
service Shop {
    fn charge(item: Item) -> Receipt
    fn ship(item: Item) fails { clot.Failure }
    @clot.step(once: true)
    fn text(item: Item)
}

fn order(item: Item) -> str needs { Shop.Steps, clot.Signals } fails { clot.Stop, clot.Failure } {
    if !(wait_for(approval, std.time.seconds(3 * 86400))? ?? false) { return "cancelled" }
    let receipt = Shop.Steps.charge(item)?
    try { Shop.Steps.ship(item)? } catch {
        clot.Failure { reason, data } => { Shop.Steps.refund(receipt)?; fail clot.Failure { reason, data } }
        _ => ?
    }
    ...
}
```

`dx/shop` is a sketch of it on today's clot. `generated.blood` is what the derive would write, by hand. Its three tests pass (add `dx/shop` to the workspace to run them). Each of these mistakes was tried, and doesn't compile:

| Mistake | |
|---|---|
| The clock, random numbers, a file, or `Shop` itself instead of `Shop.Steps`, in a workflow | No authority for it. Writing `std.sys.Clock` into its `needs` doesn't help, because what runs workflows doesn't have it |
| A `once` step without handling `Interrupted` | Only these steps have it in their `fails`, so the others don't ask for it |
| A step that can fail, and nobody handles it | `unhandled_failure` |
| The wrong input, a signal's wrong type, a misspelled step | Said at the call |

A `catch` that takes everything compiles, and only `blood lint` warns. It also catches `Stop`, which is clot's own way to pause a workflow. `std.perf.now_ns()` is still a hole.

The derive itself isn't written, and `lock`, `limit` and `progress` in Blood aren't sketched.

### The name

**The package is `useclot`**, on npm and PyPI, because `clot` is taken on both. Both were free on 29 December 2026, and nobody has registered them yet. The command is `clot`, and Python has `import clot`. TypeScript has `import { workflow, step } from "useclot"`.

### What it costs

- `await charge(item)` doesn't show that it's a step.
- Changing what a step gets is a change of the code, so running workflows need `patched` sooner.
- Inputs take space, and can be private. Clot does nothing about that for now: the docs say that everything that goes into a step is stored and shown, that passwords and keys are read inside a step, and that an id is better than the data.

### What the engine and the protocol need

- **A step's input**, next to its name. The SDK compares, since it has both. The reason for `stuck` says what it was and what it is.
- **Every worker says which workflows it has, and their signals.** Today only `partial` ones do, and only the names of the workflows. So then the engine can refuse what doesn't exist, and `partial` can go. To decide: what happens before any worker has connected.
- **The last error of a step that's tried again**, in the API. It's in the log already, but `history` leaves it out.
- **Locks that a workflow takes and gives back while it runs.** Today a key lasts from beginning to end. Nobody has tried this yet, also not with several engines.
- **Limits that count steps.** Today they count workflows that a worker has. Nobody has tried this yet, also not with several engines.
- **A place for the last `progress`** of each workflow.
- **`retrying`, `waiting` and `no worker` in the list**, with since when and why. Today all of them are `running`.
- Not `the code changed at step 1`, because often it didn't.

### Does it work?

[dx/sketch.ts](dx/sketch.ts) and [dx/sketch.py](dx/sketch.py) do the main part with today's SDKs and engine. A value that changed on every run, and that no guard knew about, went into two steps. It was stopped before the second one in 40 of 40 runs, in both languages. Today it's never caught.

## Proposed

What the first version needs on top of what's decided. Everything else is under *Later*.

**A handle for everything about one workflow**, from outside and for children, so there's no `clot.signal(id, …)` next to it: `send`, `result`, `progress` and `cancel`. Inside, `clot.id()` is the workflow's own id, for a link in an email or for a payment service that calls back.

```ts
const h = await clot.start(order, "order-1", item);
await h.send(approval, true);
const receipt = await h.result();
```

**Failing.** Any error in a step is tried again, and the workflow doesn't see it. `Failure` is final and reaches the `catch`. The docs say when to throw it: only if the workflow can't go on without this step. A receipt that bounces doesn't undo a paid order, so that step returns `"not sent"`:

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

**A step says how long it may take, and how often it's tried:** `step("ask", askAi, { timeout: "5m", tries: 5 })`, `@clot.step(timeout="5m", tries=5)`. Without them it's a minute, and as often as it takes. After that it's tried again like after any error, or it's `Interrupted` with `once`. A program can't always stop what it has begun, so the old try may still end. This replaces the limit of 10 s for a whole workflow, which is a trap: with today's defaults, a step that took 14 s was done three times, and then the workflow was stuck. With `open`, a step that hung was still the first try after 25 s. The limit stays for a workflow's own code, for endless loops.

**A worker does many steps at once**, unless told otherwise. Today it's one, so a few slow calls to an AI hold up everything else.

**Side by side is `all` and `race`**, with functions, and really at the same time. Today three steps of 300 ms take 908 ms.

**Times have a unit**, `"90s"`, `"1h"`, `"3d"`, in both languages and on the command line. Today `sleep(5)` is 5 ms in TypeScript and 5 s in Python.

**Everything is JSON**, with types from the function. Python turns it into dataclasses and back.

**Python workflows are plain `def`.** Steps can be `async def`. An `async def` workflow is refused when the program starts.

**One `serve`**, whether the engine started it or it connects by itself, so `connect` goes. `node orders.ts` alone prints `ELLO` and hangs today. `open` stays, and so do the functions for serverless.

**`npm install` and `pip install` bring the engine along**, ready built. `clot dev orders.ts` restarts on changes and prints each step.

**`log(...)`** in a workflow only prints the first time. `console.log` prints on every run, which is confusing on the first day.

**One test helper, on the real engine.** Time only moves while the test waits, like in Go's `synctest`. Steps can be replaced. If nothing can happen any more, the test fails and says why. With `crashes: true` the test runs again for each place where it could crash, which finds steps that ignore `key()`. It needs an engine whose clock and crashes the test decides, in memory, and that stops quickly: today that takes 200 ms.

**The SDKs don't have `ctx.fetch`**, starting with `after`, or `restart`. A step makes calls, a workflow can begin with a `sleep`, and the engine keeps all three.

## Later

Nothing in the design is in their way, and there's something to do meanwhile.

| | Until then |
|---|---|
| Fuzzing with random trouble from a seed | `crashes: true` goes through all places once, one at a time |
| `clot replay order-1 orders.ts` | A workflow that doesn't fit gets stuck, and `patched` and `retry` fix that |
| Workflows at fixed times, like cron | cron starts one with the date in its id, so twice does no harm |
| Starting over with an empty history, for those that never end | It gets slower with its length: one more message took 6 ms after 100, and 43 ms after 6,000 (today's SDK, one run) |
| Seeing that a child waits for its parent's lock | `clot list` says who holds it |
| A schema that checks input in TypeScript | Check it in a step |
| Encryption, MCP, limits for each customer or per second | See above |

**Gone:** listing a workflow's signals on it. They're declared once, so a program can tell the engine which there are. A signal that exists, but that this workflow never waits for, isn't noticed then.

## Open

Nothing, apart from what's under *Proposed*.
