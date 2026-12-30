/** What `simulate` promises to those who test their workflows.
 *
 *     CLOT_ENGINE=bin/clot node --test conformance/simulate_check.ts      # or bun test ./conformance/simulate_check.ts */
import assert from "node:assert/strict";
import { test } from "node:test";
import { all, done, Failure, get, Interrupted, key, lock, loop, now, progress, race, simulate, signal, sleep, start, step, Stuck, TimedOut, workflow } from "../sdk/typescript/clot.ts";

type Item = { id: string };
const outside: string[] = [];
const charge = step("charge", async (item: Item) => (outside.push(item.id), { txn: `real ${item.id}` }));
const ship = step("ship", (item: Item) => void outside.push(`ship ${item.id}`));
const text = step("text", (to: string) => void outside.push(to), { once: true });
const slow = step("slow", async (ms: number) => (await new Promise(done => setTimeout(done, ms)), "slept"));
const approval = signal<boolean>("approval");

const order = workflow("order", async (item: Item) => {
  const receipt = await charge(item);
  if (!(await approval.wait("3d"))) return "cancelled";
  await ship(item);
  return receipt.txn;
});
const naps = workflow("naps", async (days: number) => {
  const began = now().getTime();
  for (let i = 0; i < days; i++) (await sleep("1d"), await progress(i + 1));
  return now().getTime() - began;
});
const texts = workflow("texts", async (to: string) => {
  try {
    await text(to);
  } catch (e) {
    if (e instanceof Interrupted) return "maybe";
    throw e;
  }
  return "sure";
});
const waits = workflow("waits", async () => approval.wait());
const parent = workflow("parent", async (n: number) => {
  const child = await start(naps, "child", n);
  const [first, second] = await all([() => child.result(), () => slow(20)]);
  return [first, second];
});
const holds = workflow("holds", async (n: number) => lock("dune", async () => (await sleep("1h"), await charge({ id: `${n}` }), n)));
const either = workflow("either", async () => race([() => sleep("5d"), () => approval.wait()]));
const mistaken = workflow("mistaken", async () => charge({ id: `${Math.random()}` }));
const said = signal<string>("said");
/** Goes on for ever, and gets it right. */
const chat = workflow("chat", async (name: string) => {
  const all = await loop([name], async heard => {
    const text = await said.wait("30d");
    if (text === undefined || text === "bye") return done(heard);
    await charge({ id: text });
    return [...heard, text];
  });
  await ship({ id: "summary" });
  return all.join(" ");
});
/** What isn't in the state is gone after a checkpoint. */
const forgets = workflow("forgets", async () => {
  const heard: string[] = [];
  const count = await loop(0, async n => {
    const text = await said.wait();
    if (text === "bye") return done(n);
    heard.push(text);
    return n + 1;
  });
  return { count, heard };
});
const note = step("note", (kind: string) => kind);
/** After a checkpoint, a date is a text, and it's one for this run as well as for all later ones. */
const dated = workflow("dated", async () =>
  loop({ kinds: [] as string[], when: "" as unknown as Date }, async s => {
    const kinds = [...s.kinds, await note(typeof s.when)];
    return kinds.length === 4 ? done(kinds) : { kinds, when: now() };
  }));
const flows = [chat, forgets, dated, order, naps, texts, waits, parent, holds, either, mistaken];

const fails = async (run: () => Promise<void>, ...parts: (string | RegExp)[]) => {
  const e = await run().then(() => undefined, (e: Error) => e);
  assert.ok(e, "it should fail");
  for (const p of parts) assert.match(e.message, typeof p === "string" ? new RegExp(p.replace(/[.*+?^${}()|[\]\\]/g, "\\$&")) : p);
  return e;
};
const DAY = 86_400_000;

test("days pass in no time", async () => {
  const began = Date.now();
  await simulate(flows, async t => {
    const h = await start(naps, "n", 400);
    await t.sleep("36h");
    assert.equal(await h.progress(), 1);
    await t.sleep("48h");
    assert.equal(await h.progress(), 3);
    assert.equal(await h.result(), 400 * DAY);
    assert.equal(Math.round((now().getTime() - began) / DAY), 400);
  })();
  assert.ok(Date.now() - began < 5000, `${Date.now() - began} ms`);
});

test("it begins when it should", simulate(flows, async t => {
  assert.equal(now().toISOString(), "2020-02-28T12:00:00.000Z");
  await t.sleep("1d");
  assert.equal(now().toISOString(), "2020-02-29T12:00:00.000Z");
}, { now: new Date("2020-02-28T12:00:00Z") }));

test("a step does something else, and nothing gets outside", simulate(flows, async t => {
  outside.length = 0;
  const did: string[] = [];
  t.replace(charge, item => ({ txn: `fake ${item.id}` }));
  t.replace(ship, async item => void did.push(item.id));
  const h = await start(order, "o", { id: "dune" });
  await t.sleep("2d");
  assert.equal(await h.send(approval, true), true);
  assert.equal(await h.result(), "fake dune");
  assert.deepEqual([did, outside], [["dune"], []]);
  // Also if the test calls it by itself.
  assert.deepEqual(await charge({ id: "x" }), { txn: "fake x" });
}));

test("no answer in time", simulate(flows, async t => {
  const h = await start(order, "o", { id: "dune" });
  await assert.rejects(h.result("2d"), TimedOut);
  assert.equal(await h.result(), "cancelled");
  assert.equal((await t.client.status("o"))?.status, "done");
}, { crashes: true }));

test("what waits for ever is found", async () => {
  await fails(simulate(flows, async () => void (await (await start(waits, "w")).result())), "nothing can happen any more, and w hasn't ended", 'w  waiting  signal "approval"');
});

test("what never works is found", async () => {
  await fails(simulate(flows, async t => {
    t.replace(charge, () => { throw new Error("no money"); });
    await (await start(order, "o", { id: "dune" })).result();
  }), "o fails again and again", "no money");
});

test("it's tried again without waiting", simulate(flows, async t => {
  let tries = 0;
  t.replace(charge, () => { if (++tries < 12) throw new Error("not yet"); return { txn: `${tries}` }; });
  const h = await start(order, "o", { id: "dune" });
  await h.send(approval, true);
  assert.equal(await h.result(), "12");
}));

test("a failure and a mistake say what they are", simulate(flows, async t => {
  t.replace(charge, () => { throw new Failure("sold out"); });
  await assert.rejects((await start(order, "o", { id: "dune" })).result(), (e: Error) => e instanceof Failure && e.message === "sold out");
  await assert.rejects((await start(mistaken, "m")).result(), Stuck);
}));

test("a crash finds a step that ignores its key", async () => {
  let runs = 0;
  const e = await fails(simulate(flows, async t => {
    runs++;
    let charged = 0;
    t.replace(charge, () => ({ txn: `${++charged}` }));
    const h = await start(order, "o", { id: "dune" });
    await h.send(approval, true);
    await h.result();
    assert.equal(charged, 1);
  }, { crashes: true }), 'if it crashes right after "charge" in o: ');
  assert.ok(e.stack?.includes("simulate_check"));
  // Once without, once before, once after.
  assert.equal(runs, 3);
});

test("a crash finds nothing if the key is used", async () => {
  let runs = 0;
  await simulate(flows, async t => {
    runs++;
    const charged = new Map<string, number>();
    let shipped = 0;
    t.replace(charge, () => (charged.set(key(), 1), { txn: "t" }));
    t.replace(ship, () => void shipped++);
    const h = await start(order, "o", { id: "dune" });
    await h.send(approval, true);
    assert.equal(await h.result(), "t");
    assert.equal(charged.size, 1);
    assert.ok(shipped >= 1 && shipped <= 2);
  }, { crashes: true })();
  assert.equal(runs, 5);
});

test("with once, nobody knows after a crash", async () => {
  const ends: string[] = [];
  await simulate(flows, async t => {
    let sent = 0;
    t.replace(text, () => void sent++);
    const end = await (await start(texts, "t", "me")).result();
    ends.push(`${end} ${sent}`);
  }, { crashes: true })();
  assert.deepEqual(ends, ["sure 1", "maybe 0", "maybe 1"]);
});

test("a test that fails anyway doesn't blame a crash", async () => {
  const e = await fails(simulate(flows, async () => assert.equal(1, 2), { crashes: true }));
  assert.doesNotMatch(e.message, /crash/);
});

test("others, locks and races, with crashes", simulate(flows, async t => {
  const seen: string[] = [];
  t.replace(charge, item => (seen.includes(item.id) || seen.push(item.id), { txn: "" }));
  assert.deepEqual(await (await start(parent, "p", 3)).result(), [3 * DAY, "slept"]);
  const hs = [];
  for (const n of [1, 2, 3]) (hs.push(await start(holds, `h${n}`, n)), await t.settle());
  assert.deepEqual(await Promise.all(hs.map(h => h.result())), [1, 2, 3]);
  assert.deepEqual(seen, ["1", "2", "3"]);
  const e = await start(either, "e");
  await t.sleep("1d");
  await e.send(approval, true);
  assert.equal((await e.result() as { index?: number } | unknown) !== undefined, true);
  await t.settle();
  assert.equal((await t.client.status("e"))?.status, "done");
}, { crashes: true }));

test("a loop goes on after every checkpoint", simulate(flows, async t => {
  const charged = new Map<string, string>();
  t.replace(charge, item => (charged.set(key(), item.id), { txn: "t" }));
  t.replace(ship, () => {});
  const h = await start(chat, "c", "hi");
  for (const word of "abc") (await h.send(said, word), await t.sleep("1d"));
  await h.send(said, "bye");
  assert.equal(await h.result(), "hi a b c");
  assert.deepEqual([...charged.values()].sort(), ["a", "b", "c"]);
}, { crashes: true }));

test("a loop that keeps something elsewhere is found", simulate(flows, async t => {
  const h = await start(forgets, "f");
  for (const word of ["a", "b", "bye"]) (await h.send(said, word), await t.settle());
  // A test that expects `["a", "b"]` fails here, long before there would be a checkpoint in production.
  assert.deepEqual(await h.result(), { count: 2, heard: [] });
}));

test("a round gets what JSON makes of its state", simulate(flows, async () => {
  assert.deepEqual(await (await start(dated, "d")).result(), ["string", "string", "string", "string"]);
}, { crashes: true }));

test("a cancel", simulate(flows, async t => {
  const h = await start(waits, "w");
  await t.settle();
  await get(waits, "w").cancel();
  await assert.rejects(h.result(), Failure);
}));

test("several tests side by side", async () => {
  await Promise.all([1, 2, 3, 4, 5].map(n => simulate(flows, async t => {
    t.replace(charge, () => ({ txn: `${n}` }));
    const h = await start(order, "o", { id: "same" });
    await h.send(approval, true);
    assert.equal(await h.result(), `${n}`);
  })()));
});
