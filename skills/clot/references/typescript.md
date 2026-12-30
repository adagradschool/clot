# clot in TypeScript

Node 22.18 or later, or Bun. The package is `useclot`. `tsconfig` needs nothing special.

## A whole program

```ts
// orders.ts
import { Failure, Interrupted, key, progress, signal, step, workflow } from "useclot";

export type Item = { id: string; book: string };
export type Receipt = { txn: string };

// The bank spots a repeat by the key.
export const charge = step("charge", async (item: Item): Promise<Receipt> => {
  const r = await fetch("https://bank.example.com/charges", {
    method: "POST",
    headers: { "Idempotency-Key": key(), Authorization: `Bearer ${process.env.BANK_KEY}` },
    body: JSON.stringify({ for: item.id }),
  });
  if (r.status === 402) throw new Failure("card declined");     // final: the workflow hears of it
  if (!r.ok) throw new Error(`the bank says ${r.status}`);      // tried again
  return { txn: ((await r.json()) as { id: string }).id };
}, { timeout: "20s" });

export const refund = step("refund", async (receipt: Receipt) => {
  await fetch(`https://bank.example.com/charges/${receipt.txn}/refund`, { method: "POST", headers: { "Idempotency-Key": key() } });
});

export const ship = step("ship", async (item: Item) => {
  await fetch(`https://van.example.com/parcels/${item.id}`, { method: "PUT" });     // twice is the same as once
});

export const text = step("text", async (item: Item) => {
  await fetch("https://sms.example.com/send", { method: "POST", body: item.book });
}, { once: true });

export const approval = signal<boolean>("approval");

export const order = workflow("order", async (item: Item) => {
  const receipt = await charge(item);
  progress("paid");
  try {
    if (!(await approval.wait("3d"))) throw new Failure("nobody approved it");
    await ship(item);
  } catch (e) {
    await refund(receipt);       // also when it's cancelled
    throw e;
  }
  try {
    await text(item);
  } catch (e) {
    if (!(e instanceof Interrupted)) throw e;      // nobody knows whether it was sent, and that's fine
  }
  return receipt;
});
```

```ts
// worker.ts
import { serve } from "useclot";
import { order } from "./orders.ts";

await serve([order]);
```

```ts
// buy.ts
import { start } from "useclot";
import { approval, order } from "./orders.ts";

const h = await start(order, "order-17", { id: "17", book: "Dune" });
await h.send(approval, true);
console.log(await h.result("1m"));
```

`clot dev worker.ts`, and `node buy.ts` in another terminal.

## Its test

```ts
// orders.test.ts
import assert from "node:assert/strict";
import { test } from "node:test";
import { Failure, key, simulate, start } from "useclot";
import { approval, charge, order, refund, ship, text } from "./orders.ts";

const item = { id: "17", book: "Dune" };

test("a paid order is shipped once", simulate([order], async t => {
  const paid = new Set<string>(), shipped = new Set<string>();
  t.replace(charge, () => { paid.add(key()); return { txn: "t" }; });
  t.replace(ship, i => void shipped.add(i.id));
  t.replace(text, () => {});

  const h = await start(order, "order-17", item);
  await t.sleep("2d");
  await h.send(approval, true);
  assert.deepEqual(await h.result(), { txn: "t" });
  assert.deepEqual([paid.size, shipped.size], [1, 1]);
}, { crashes: true }));

test("no approval in three days gives the money back", simulate([order], async t => {
  const back = new Set<string>();
  t.replace(charge, () => ({ txn: "t" }));
  t.replace(refund, r => void back.add(r.txn));

  const h = await start(order, "order-17", item);
  await assert.rejects(h.result(), Failure);
  assert.deepEqual([...back], ["t"]);
}, { crashes: true }));
```

`node --test`, `bun test` or Vitest. The program `clot` has to be there: it's in the package, or `CLOT_ENGINE` says where.

- **`crashes: true` repeats the test for each place where a crash could hurt.** What the test counts has to begin inside of it. Count with `key()`, as a real service would, because a step may well run twice.
- **Time only moves while the test waits**, in `result` or `t.sleep`. Then days pass in no time. `now()` follows, `Date.now()` doesn't.
- A step that isn't replaced runs for real.

## Everything there is

| | |
|---|---|
| `step(name, act, { tries, timeout, once, limit })` | `timeout` is for one try, `"1m"` if you don't say. `limit` is how many of them may run at once, everywhere |
| `workflow(name, async input => …)` | One input, or none |
| `signal<T>(name)`, `await s.wait("3d")` | `undefined` if none came in that time. Without a time it waits for ever |
| `await sleep("3d")` | `ms`, `s`, `m`, `h`, `d` |
| `now()`, `id()`, `key()`, `log(…)` | A `Date`, the workflow's id, the step's key (in steps only), and printing once |
| `await all([() => a(), () => b()])` | Side by side. Takes functions. Waits for all, then throws what the first of them threw |
| `await race([() => a(), () => b()])` | The first that ends, however it does. The others just stop |
| `await lock(name, async () => …)` | One workflow at a time. Not inside another lock |
| `await loop(first, async state => next)` | For what goes on for ever, instead of `while (true)`. Each round gets the state that the one before returned, and `return done(result)` ends it. Everything that a round needs from earlier ones has to be in the state, because clot drops the rest at a checkpoint. `simulate` does that after every round |
| `progress(value)`, `await h.progress()` | How far it is. Only the last one counts |
| `patched(name)` | Whether this workflow takes the new way. Keep the answer in a variable if two places belong together |
| `await start(flow, id, input)`, `get(flow, id)` | A handle: `result("10s")`, `send(signal, value)`, `cancel()`, `progress()`. In a workflow, `start` starts another one |
| `new Client(url, { token })` | `start` and `get` for another engine, and `list`, `history`, `retry`, `pause`, `resume`, `kill` |
| `await serve([a, b])` | A worker. Connects to `CLOT_URL`, or works for the engine that started it |
| `await open("app.log", [a, b])` | The engine as part of this program, with a file, like SQLite |
| `Failure`, `Cancelled`, `Interrupted`, `NotDone` | Final, the same for being cancelled, may have happened, surely didn't happen |

**Everything is JSON.** So a `Date` that a step returns arrives in the workflow as a string, and the types say so.
