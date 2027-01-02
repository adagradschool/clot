# clot

Durable workflows. Write ordinary functions. If the process dies, they carry on where they left off.

```ts
import { key, serve, signal, step, workflow } from "useclot";

const charge = step("charge", (item: Item) => pay(item, key()));
const refund = step("refund", (receipt: Receipt) => payBack(receipt, key()));
const ship = step("ship", (item: Item) => post(item));
const approval = signal<boolean>("approval");

const order = workflow("order", async (item: Item) => {
  const receipt = await charge(item);
  if (!(await approval.wait("3d"))) {
    await refund(receipt);
    return "cancelled";
  }
  await ship(item);
  return "shipped";
});

serve([order]);
```

```python
import clot

@clot.step
def charge(item: Item) -> Receipt:
    return pay(item, clot.key())

@clot.step
def refund(receipt: Receipt):
    pay_back(receipt, clot.key())

@clot.step
def ship(item: Item):
    post(item)

approval = clot.signal("approval", bool)

@clot.workflow
def order(item: Item) -> str:
    receipt = charge(item)
    if not approval.wait("3d"):
        refund(receipt)
        return "cancelled"
    ship(item)
    return "shipped"

clot.serve([order])
```

The three days can go by with nothing running. A crash, a deploy or a reboot in between changes nothing.

- **One program and one file.** No database and no broker. It can also [be part of your program](#clot-inside-your-program), like SQLite, or run on [three machines](docs/run.md#running-a-cluster) and go on when one dies.
- **Mistakes show early.** Code that would do something else on the next run is stopped, and [says why](#what-gets-caught). It goes on after the fix.
- **[Tests](#testing) that crash after every step**, against the real engine, with days that pass in milliseconds.
- **You can see what's going on:** a dashboard, `clot list` and `clot show`, metrics and traces.

> **This is a prototype**, on a pre-alpha language: the engine is written in [Blood](https://github.com/anomalyco/blood). Nobody has used it for real yet, and the format of its files can still change. Don't trust it with anything that matters.

| | |
|---|---|
| This page | Writing workflows in TypeScript and Python |
| [examples/](examples) | A small shop in TypeScript, Python and Blood, to run and change |
| [docs/run.md](docs/run.md) | Running it: servers, workers, versions, metrics, traces, clusters |
| [docs/http.md](docs/http.md) | The HTTP API, for every other language |
| [docs/blood.md](docs/blood.md) | Workflows in Blood |
| [docs/develop.md](docs/develop.md) | How clot works, and its tests |
| [bench/](bench/README.md) | How fast it is, next to Restate and Temporal, and what those numbers don't show |
| [skills/clot](skills/clot/SKILL.md) | The same for a coding agent. [How to give it to yours](#with-a-coding-agent) |

## How fast it is

[Restate's own benchmark](https://restate.dev/blog/durable-execution-benchmark) on clusters of clot, Restate and Temporal: the same three servers for each, with 4 cores apiece, and workers in TypeScript. The highest rate held for a minute, in workflows a second:

| | Clot | Restate | Temporal |
|---|---|---|---|
| 3 steps in a row | **42,609** | 4,734 | 124 |
| 10 steps in a row | **30,375** | 2,025 | 47 |
| 8 steps side by side | **32,273** | 3,375 | 93 |
| 8 branches of 3 steps | **28,477** | 1,519 | 40 |
| 8 child workflows of 3 steps | **5,625** | 417 | 5 |
| Keyed counters | **37,969** | 5,438 | 463 |

Then 10 steps in a row for ten minutes, at 80% of what each had held:

| | Rate | Half within | 99% within |
|---|---|---|---|
| Clot | 24,300 a second | 73 ms | 148 ms |
| Restate | 1,620 a second | 64 ms | 220 ms |
| Temporal | 38 a second | 578 ms | 2.1 s |

- **A million workflows that wait** take 29 MB of memory, and a new process answers after 0.05 s.
- **Nothing was lost** when we killed, froze and cut off real servers: all 1.2 million starts that were acknowledged meanwhile were still there.

**Read this before you quote it.** We made clot, and we ran all of this ourselves, once for each number, on small machines. Restate and Temporal are made for bigger ones, and have been used in earnest for years. Clot's numbers are from a second run, after we fixed what the first one found: there it held 4 to 17 times as much as Restate, not 7 to 19, and fell over in the ten minutes. The SDKs were rewritten since, and TypeScript workers need about 15% more CPU now. [bench/](bench/README.md#clusters-of-clot-restate-and-temporal-28-december-2026) has the rest: both runs, all workloads, the settings, and what the numbers don't show.

## The first five minutes

To try the examples, build clot. That takes [Blood](https://github.com/anomalyco/blood#readme) 0.0.27 and clang 16 or later, on Linux or a Mac with Apple silicon. Macs are new: the engine's tests and the quick checks pass there, but the long ones and clusters haven't been tried, and [`--memory`](docs/run.md) doesn't limit anything. The workflows need Node 22.18 or later, Bun, or Python 3.10 or later.

```sh
git clone https://github.com/adagradschool/clot && cd clot
blood pkg fetch
mkdir -p bin && blood build program.main --release -o bin/clot
export PATH=$PWD/bin:$PATH

clot dev examples/orders.ts                     # or examples/orders.py, with PYTHONPATH=sdk/python
```

That runs the workflows in the file, and starts it again when you change something. Order a book in another terminal, with `node examples/buy.ts 1 later` or `python3 examples/buy.py 1 later`, and it prints what happens:

```
order-1  begins order: {"id":"1","book":"Dune"}
order-1  charge {"id":"1","book":"Dune"} → {"txn":"txn-1-order-1#1"}
order-1  says: "paid"
order-1  waits for signal "approval", for 3 days at most
```

Now stop `clot dev` with Ctrl-C, or kill it, and start it again. Then approve the order with `node examples/buy.ts 1 yes`. It goes on where it was, and nobody pays twice.

**In a project of your own**, install `useclot`. It has the engine in it, for Linux on x64 and ARM and for Macs with Apple silicon, so there's nothing to build. It isn't on npm or PyPI yet, but in the [release](https://github.com/adagradschool/clot/releases):

```sh
npm install https://github.com/adagradschool/clot/releases/download/v0.1.0/useclot-0.1.0.tgz      # or bun add, or pnpm add
pip install https://github.com/adagradschool/clot/releases/download/v0.1.0/useclot-0.1.0-py3-none-manylinux_2_17_x86_64.manylinux2014_x86_64.musllinux_1_1_x86_64.whl      # Linux on x64
pip install https://github.com/adagradschool/clot/releases/download/v0.1.0/useclot-0.1.0-py3-none-macosx_15_0_arm64.whl      # a Mac, with macOS 15 or later
```

The `clot` command comes with it, for example as `npx clot dev orders.ts`. For Linux on ARM, take the Python package with `aarch64` in its name. Each SDK is also just one file without dependencies, [clot.ts](sdk/typescript/clot.ts) and [clot.py](sdk/python/clot.py), so you can import it by its path instead.

Any other program can start a workflow. It needs `order` too, so keep `serve` in a file of its own if others import it.

```ts
import { start } from "useclot";

const h = await start(order, "order-1", { id: "dune" });
console.log(await h.result());
```

```python
h = clot.start(order, "order-1", Item("dune"))
print(h.result())
```

**A workflow runs again from the top whenever there's something to do.** Each step it already did is answered from its history, so it isn't done again. That's the one thing to know, and the rules follow from it:

- **Whatever a workflow does to the outside, or learns from there, goes into a step**: calls, files, databases, random numbers.
- **The rest has to be the same on every run.** What clot can see that isn't, it refuses: [What gets caught](#what-gets-caught).

**Steps and workflows are ordinary functions.** Outside a workflow, a step just runs, so you can test it like any function.

**An id says what the work is.** Starting `order-1` twice gives one order. With another input, the second one is refused.

**Everything is JSON**, with the types from your functions. Python turns it into dataclasses, enums, dates and Pydantic models, and back.

**`log(…)` in a workflow only prints the first time.** `console.log` and `print` do on every run.

## Waiting

```ts
await sleep("3d");
const approved = await approval.wait("1h");     // undefined if none came. Without a time, it waits for as long as it takes
const today = now();
await sendMail(`https://shop.example.com/orders/${id()}`);
```

```python
clot.sleep("3d")
approved = approval.wait("1h")                  # None if none came
today = clot.now()
send_mail(f"https://shop.example.com/orders/{clot.id()}")
```

- **Times have a unit**: `ms`, `s`, `m`, `h` or `d`.
- **A signal is a message for a workflow that's running, and the workflow gets it where it waits for it.** One that comes early is kept, and each is read once, in order.
- **`now()` is the same on every run.** So use it instead of the clock. It gives a `Date`, or a `datetime` in UTC.
- **`id()` is the workflow's own id**, for a link in a mail or a service that calls back.

From outside, a handle does everything with one workflow. `start` gives one, and so does `get`:

```ts
const h = get(order, "order-1");
await h.send(approval, true);
await h.result("10s");          // throws TimedOut after that long. The workflow goes on
await h.cancel();
```

```python
h = clot.get(order, "order-1")
h.send(approval, True)
h.result("10s")
h.cancel()
```

`start` and `get` go to the engine at `CLOT_URL`, or on this machine. For any other, make a `Client`, which has the same two and more: `new Client(url, { token })`, `clot.Client(url, token=…)`.

## When it's about money

```ts
const charge = step("charge", (item: Item) => pay(item, key()), { tries: 5 });
const text = step("text", (item: Item) => sendSms(item), { once: true, timeout: "10s" });

const order = workflow("order", async (item: Item) => {
  const receipt = await charge(item);
  try {
    await ship(item);
  } catch (e) {
    await refund(receipt);
    throw e;
  }
  try {
    await text(item);
  } catch (e) {
    if (!(e instanceof Interrupted)) throw e;     // it may or may not have been sent
  }
  return receipt;
});
```

```python
@clot.step(tries=5)
def charge(item: Item) -> Receipt:
    return pay(item, clot.key())

@clot.step(once=True, timeout="10s")
def text(item: Item):
    send_sms(item)

@clot.workflow
def order(item: Item) -> Receipt:
    receipt = charge(item)
    try:
        ship(item)
    except clot.Failure:
        refund(receipt)
        raise
    try:
        text(item)
    except clot.Interrupted:
        pass                                        # it may or may not have been sent
    return receipt
```

- **After a crash, a step runs again.** So a step can happen twice. Give `key()` to the other side, so that it can spot the repeat: it's the same every time that this step runs.
- **With `once` it's never done twice.** If something cuts it off, the workflow gets `Interrupted`, because nobody knows whether it happened. Throw `NotDone` in the step if it surely didn't, and it's tried again.
- **Any error in a step is tried again**, after a while that grows from 0.1 s to a minute, and the workflow doesn't see it. That can go on for days, and restarts don't matter.
- **`Failure` is final.** Throw it in a step if trying again won't help: `throw new Failure("card declined")`. It reaches the workflow, and so it does when all `tries` are used up. If the workflow doesn't catch it, it ends as failed, and `result()` throws it.
- **`timeout` is how long one try may take**, and it's a minute if you don't say. A program can't always stop what it has begun, so the old try may still end.
- **Being cancelled is a `Failure` too**, called `Cancelled`. So whatever undoes things after a failure works for this as well. The next time that the workflow would have to wait, it gets that instead. It's told once, so it can still wait while it cleans up.
- **Any other error in a workflow makes it stuck.** That's a mistake in the code. It keeps what it has done, and after the fix it goes on with `clot.retry(id)` of a `Client`.
- **Only calls of steps belong in the `try`**, and in Python it's `except clot.Failure`.

Throw `Failure` only if the workflow can't go on without this step. A receipt that bounces doesn't undo a paid order, so that step returns `"not sent"`.

## When it grows

**One at a time.** A lock goes around the part of a workflow that needs it:

```ts
await lock("dune", async () => {
  await reserve(item);
  await charge(item);
});
```

```python
with clot.lock("dune"):
    reserve(item)
    charge(item)
```

Only one workflow has it, also through crashes and while it waits inside. First come, first served. It's released when that part ends, however it does. One that's stuck keeps it. There's no lock inside a lock, so two workflows can't wait for each other.

**At most so many at once** goes on the step: `step("charge", pay, { limit: 10 })`, `@clot.step(limit=10)`. That counts all workflows, workers and engines. The rest wait their turn. After a crash of the engine there can be more for a moment.

**Side by side:**

```ts
const [user, stock] = await all([() => getUser(id), () => getStock(id)]);
const first = await race([() => approval.wait(), () => sleep("1h")]);
```

```python
user, stock = clot.all(lambda: get_user(id), lambda: get_stock(id))
clot.all(*[lambda item=item: charge(item) for item in items])
first = clot.race(lambda: approval.wait(), lambda: clot.sleep("1h"))
```

They take functions. `all` waits until all of them ended, and then throws what the first of them threw. `race` ends with the first that ends, however it does. The others stop where they are, and nothing cleans up after them. So if a loser could leave something half done, don't race it.

**For ever**, like a chat, an agent or a subscription: use `loop` instead of `while (true)`.

```ts
const chat = workflow("chat", async (user: string) => {
  const last = await loop({ user, messages: [] } as Chat, async state => {
    const text = await message.wait();
    if (text === "bye") return done(state);
    return reply(state, text);               // the state for the next round
  });
  await sendSummary(last);
});
```

```python
@clot.workflow
def chat(user: str):
    def hear(state: Chat):
        text = message.wait()
        if text == "bye":
            return clot.done(state)
        return reply(state, text)               # the state for the next round
    last = clot.loop(Chat(user, []), hear)
    send_summary(last)
```

An ordinary loop gets slower with every round, because the workflow goes through all of them again each time. In a `loop`, clot writes down the state every 500 steps or so, always between two rounds. That's a checkpoint. From then on, runs begin there: message 20,000 takes as long as message 250.

- **Whatever a round needs from the ones before has to be in the state.** A list outside that rounds add to is gone after a checkpoint. `clot dev` and `simulate` have one after every round, so you see that right away and not after 500 steps.
- **The steps before a checkpoint aren't lost.** They go to disk for [24 hours](docs/run.md#how-long-workflows-are-remembered), and `clot show ID --checkpoint 3` and the dashboard show them.
- **The state is JSON**, and code that you deploy later has to be able to read it.

**How far it is:** `progress("packing")` in the workflow, and `await h.progress()` from outside. It's anything that's JSON, and only the last one counts.

**A workflow can start others.** Each has a life of its own, and `start` gives the same kind of handle:

```ts
const h = await start(sendReceipt, `receipt-${item.id}`, item);
await h.result();       // or don't wait for it
```

```python
h = clot.start(send_receipt, f"receipt-{item.id}", item)
h.result()
```

**Changing the code of workflows that are running** is what `patched` is for:

```ts
if (patched("check first")) await check(item);     // no for those that had already come past here
await charge(item);
```

```python
if clot.patched("check first"):
    check(item)
charge(item)
```

- What a step does inside can always change, and so can anything that a workflow hasn't reached yet.
- Each workflow keeps its answer. If two places belong together, ask once and keep it in a variable.
- **If you forget it, the workflow gets stuck and says what's different.** Add `patched`, `retry`, and it goes on without doing anything twice.
- Once nobody with a no is left, take the `if` out.
- For bigger changes, put one at the top that picks between the old workflow and the new one, as two functions.
- You can also [keep the old workers](docs/run.md#versions-of-the-code) until their workflows are done.

## What gets caught

| Mistake | |
|---|---|
| `Math.random()`, `crypto.randomUUID()` or `fetch()` in a workflow | At the call: `Math.random() in a workflow: call it in a step`. The same in Python for `random.random()`, `uuid.uuid4()` and the like |
| Anything else that changes from run to run | Before the next step: `charge: input was {"id":"0.71"}, now {"id":"0.82"}` |
| A workflow or a signal that doesn't exist | When it's started or sent, with the names that do exist |
| The wrong input | In the editor, and when it arrives |
| A step inside a step, or `Promise.all` | At the call |
| Python lambdas from a loop that all use the last item | At the call of `all` or `race` |

- **A `catch` can't turn a mistake into something else.** Once clot has refused something, the workflow is stuck, and no more steps run, also not in a `catch` or a `finally`. Otherwise `Math.random()` in a `try` could give a customer their money back.
- **The clock isn't refused**, because loggers read it all the time. Use `now()`.
- **Some things slip through:** a workflow that writes to a database outside of a step, names that were imported before clot in Python (`from random import random`), and in Bun `randomUUID` imported by name.
- **What goes into a step is stored and shown.** Clot does nothing special for private data. Read passwords and keys inside a step, and pass an id instead of the data.

## Testing

In a test, three days take a few milliseconds, and steps can do something harmless. This works with whatever runs your tests: `node --test`, `bun test`, Vitest, pytest or `unittest`.

```ts
import { simulate, start } from "useclot";

test("no answer in three days gives the money back", simulate([order], async t => {
  const paid = new Set<string>(), back = new Set<string>();
  t.replace(charge, item => { paid.add(key()); return { txn: item.id }; });
  t.replace(refund, () => void back.add(key()));

  const h = await start(order, "order-1", item);
  assert.equal(await h.result(), "cancelled");
  assert.deepEqual([paid.size, back.size], [1, 1]);
}, { crashes: true }));
```

```python
@clot.simulate([order], crashes=True)
def test_no_answer_in_three_days_gives_the_money_back(t):
    paid, back = set(), set()
    t.replace(charge, lambda item: paid.add(clot.key()) or Receipt(item.id))
    t.replace(refund, lambda receipt: back.add(clot.key()))

    h = clot.start(order, "order-1", item)
    assert h.result() == "cancelled"
    assert (len(paid), len(back)) == (1, 1)
```

- **It's the real engine**, with its files in memory. Each test has its own, so they can run side by side. It needs the program `clot`, [like `open`](#clot-inside-your-program).
- **Time only moves while the test waits**, in `result` or `t.sleep("2d")`, and only once no workflow has anything to do. Then it jumps to whatever comes next. `now()` follows, but `Date.now()` and Python's `time` don't.
- **With `crashes`, the test runs again for each place where a crash could hurt:** before and after each step. If you leave out `key()` above, or a bank doesn't look at it, the test says `if it crashes right after "charge" in order-1`. A test with 5 steps runs 11 times, for a few milliseconds each. The workflow starts anew after such a crash, but your program's memory stays, so what the test counts has to begin inside of it.
- **If nothing can happen any more, the test fails**, with everything that's still waiting and for what. So does a step that has failed 100 times in a row.
- `t.settle()` waits until no workflow has anything to do, without moving the time. `t.client` has `history`, `list` and the rest, and `now` says what time it is at first.

## Clot inside your program

With `open` there's no server to set up. It's a file, like SQLite:

```ts
const clot = await open("app.log", [order]);
const h = await clot.start(order, "order-1", item);
console.log(await h.result());
await clot.close();
```

```python
with clot.open("app.log", [order]) as c:
    h = c.start(order, "order-1", item)
    print(h.result())
```

The engine is the program `clot`, which `open` starts in the background and talks to on this machine only. It looks for it in `engine`, then in `CLOT_ENGINE`, then in the `PATH`.

- **Whatever was going on goes on**, after the next `open`, however the program ended.
- **A killed program loses little.** The engine outlives it by a moment, and writes down which `once` steps nobody had started on. So only those it was in the middle of can count as interrupted. If the engine dies too, as in a power cut, more can be.
- **One program for each file.** A second one gets an error. If you need more, [run a server](docs/run.md). The workflows stay the same.
- **Nothing is isolated.** Workflows run in your program, so one that crashes takes it down, and will again after the next start.
- **The disk has to stay**, so it's not for serverless functions, or containers without a volume.
- **Any option of `clot` works**, as `args`: `open("app.log", [order], { args: ["--history", "all"] })`.
- **Several programs can be a [cluster](docs/run.md#a-cluster-of-programs)**, so that a workflow goes on elsewhere when a machine dies.

## Limits

- **A worker is one program that does many slow steps at once.** In TypeScript, a step must not keep the whole program busy, with a long calculation or `readFileSync`. Nothing else gets a turn then. In Python, each slow step has a thread, or use `async def`, which is called without `await`.
- **A workflow's own code may take 10 s between two waits**, against endless loops. Steps don't count.
- **Python workflows are plain `def`**, and a worker does about 50 slow steps at once, also those that are `async def`. The others wait for their turn. Each has a thread that reserves 8 MB, so `--memory 4096` makes room for about 400.
- **Without [`loop`](#when-it-grows), a workflow gets slower as its history grows.** One more message, with a step for it, took 6 ms after 1,000 of them in TypeScript, and 36 ms after 6,000. In Python it was 18 ms after 1,000. `clot list` marks those with more than 2,000 steps.
- **Results are kept for 24 hours**, [unless you say otherwise](docs/run.md#how-long-workflows-are-remembered). After that, starting the same id runs it again.
- **On Node 22, `node --experimental-async-context-frame` takes about 10% off the CPU time of a worker.**
- An engine is one thread. There can be [several](docs/run.md#using-more-cores).

## With a coding agent

[skills/clot](skills/clot/SKILL.md) teaches an agent to write, test, change and repair workflows. For Claude Code, copy it to where it looks for skills. For others, tell them to read `SKILL.md` first.

```sh
mkdir -p ~/.claude/skills && cp -r skills/clot ~/.claude/skills/
```

## Taking part

[CONTRIBUTING.md](CONTRIBUTING.md) says how to build and check it, [SECURITY.md](SECURITY.md) how to report a hole, and [CHANGELOG.md](CHANGELOG.md) what's new.

## Licence

[MIT](LICENSE). [THIRD_PARTY.md](THIRD_PARTY.md) lists what comes from others.
