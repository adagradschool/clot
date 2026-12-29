/** A sketch of the design in DX.md, on top of today's SDK and engine, to see whether it works. Not for use.
 *
 *     CLOT_ENGINE=./clot-server node dx/sketch.ts
 *
 * A step's input is checked by putting a hash of it into the step's name. The real thing should have a field for it,
 * so that the message can show what it was and what it is now. */
import { AsyncLocalStorage } from "node:async_hooks";
import { createHash } from "node:crypto";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { open, type Clot, type Context } from "../sdk/typescript/clot.ts";

type Time = `${number}${"ms" | "s" | "m" | "h" | "d"}`;
/** `stop` ends this run as stuck, whatever the workflow does with the error. */
type Run = { over: boolean; stop: (why: Error) => void };
type Place = { in: "workflow"; ctx: Context; run: Run } | { in: "step"; key: string };
const place = new AsyncLocalStorage<Place>();

const inWorkflow = (what: string): Context => {
  const at = place.getStore();
  if (at?.in !== "workflow") throw new Error(`${what} only works in a workflow`);
  return at.ctx;
};
const never = () => new Promise<never>(() => {});
const UNITS = { ms: 1, s: 1000, m: 60_000, h: 3_600_000, d: 86_400_000 };
const millis = (t: Time) => parseFloat(t) * UNITS[t.replace(/^[\d.]+/, "") as keyof typeof UNITS];

export function step<A extends unknown[], R>(name: string, act: (...input: A) => R | Promise<R>): (...input: A) => Promise<R> {
  return async (...input) => {
    const at = place.getStore();
    if (!at) return act(...input);
    if (at.in === "step") throw new Error(`${name} is a step inside a step`);
    // Someone caught a mistake and wants to go on, for example with a refund.
    if (at.run.over) return never();
    const hash = createHash("sha256").update(JSON.stringify(input)).digest("hex").slice(0, 12);
    return at.ctx.run(`${name} ${hash}`, { retry: "safe" }, key => place.run({ in: "step", key }, () => act(...input)));
  };
}
export const key = (): string => {
  const at = place.getStore();
  if (at?.in !== "step") throw new Error("key() only works in a step");
  return at.key;
};
export const sleep = async (t: Time) => inWorkflow("sleep").sleep(millis(t));
export const all = async <T>(branches: (() => Promise<T>)[]): Promise<T[]> =>
  inWorkflow("all").all(branches.map(b => ctx => place.run({ ...(place.getStore() as Place & { in: "workflow" }), ctx }, b)));

type Flow<I, O> = { name: string; run: (ctx: Context, input: string) => Promise<O> };
export const workflow = <I, O>(name: string, act: (input: I) => Promise<O>): Flow<I, O> =>
  ({
    name,
    run: (ctx, input) => new Promise<O>((done, broken) => {
      const run: Run = { over: false, stop: why => ((run.over = true), broken(why)) };
      place.run({ in: "workflow", ctx, run }, () => act(JSON.parse(input))).then(done, broken);
    }),
  });
export async function start<I, O>(clot: Clot, flow: Flow<I, O>, id: string, input: I) {
  await clot.start(id, flow.name, JSON.stringify(input));
  return { result: async (): Promise<O> => JSON.parse(await clot.result(id, 5000)) };
}

function refuse(on: object, name: string, say: string) {
  const real = Reflect.get(on, name) as (...a: unknown[]) => unknown;
  Reflect.set(on, name, function (this: unknown, ...a: unknown[]) {
    const at = place.getStore();
    if (at?.in === "workflow") {
      const why = new Error(`${say} in a workflow: call it in a step`);
      at.run.stop(why);
      throw why;
    }
    return real.apply(this, a);
  });
}
refuse(Math, "random", "Math.random()");
refuse(globalThis, "fetch", "fetch()");

// ---- What a user writes

type Item = { id: string; qty: number };
const emails: string[] = [];
const charge = step("charge", (item: Item) => ({ txn: `t-${item.qty}`, key: key() }));
const email = step("email", (id: string) => void emails.push(id));

const good = workflow("good", async (item: Item) => {
  const receipt = await charge(item);
  await sleep("20ms");
  await all([() => charge({ id: "a", qty: 1 }), () => charge({ id: "b", qty: 2 })]);
  await email("good");
  return receipt;
});
const random = workflow("random", async (item: Item) => charge({ ...item, id: String(Math.random()) }));
const fetches = workflow("fetches", async (_: Item) => void (await fetch("http://127.0.0.1:1")));
/** A mistake isn't a reason to give money back. */
let refunds = 0;
const refund = step("refund", () => void refunds++);
const caught = workflow("caught", async (item: Item) => {
  try {
    await charge({ ...item, id: String(Math.random()) });
  } catch {
    await refund();
  }
});
/** Something that changes on every run, and that no guard knows about. */
const hidden = workflow("hidden", async (item: Item) => {
  const id = String(process.hrtime.bigint());
  await charge({ ...item, id });
  await email(id);
});

// ---- Does it work?

const dir = mkdtempSync(join(tmpdir(), "clot-dx-"));
const flows = [good, random, fetches, caught, hidden];
const clot = await open(join(dir, "s.log"), Object.fromEntries(flows.map(f => [f.name, f.run])));
const book: Item = { id: "Dune", qty: 1 };
const says = async (flow: Flow<Item, unknown>, id: string) => {
  try {
    return JSON.stringify(await (await start(clot, flow, id, book)).result());
  } catch (e) {
    return (e as Error).message;
  }
};
// It says what's stuck on stderr, and here that's expected.
console.error = () => {};
for (const f of [good, random, fetches, caught]) console.log(`${f.name}: ${await says(f, f.name)}`);
console.log(`refunds after a mistake: ${refunds}`);
emails.length = 0;
let stopped = 0;
for (let i = 0; i < 40; i++) if ((await says(hidden, `hidden-${i}`)).includes("changed")) stopped++;
console.log(`hidden: stopped ${stopped} of 40, emails sent: ${emails.length}`);
await email("plain");
console.log(`a step outside a workflow just runs: ${emails.at(-1)}`);
await clot.close();
rmSync(dir, { recursive: true });
// @ts-expect-error the wrong input doesn't compile
void (() => start(clot, good, "x", { id: "Dune" }));
