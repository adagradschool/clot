/** Workflows with mistakes in them, for `sdk_check.py`. */
import { randomUUID } from "node:crypto";
import { all, done, id, key, loop, now, serve, signal, sleep, step, workflow } from "../sdk/typescript/clot.ts";

const rest = (ms: number) => new Promise(done => setTimeout(done, ms));
const never = signal("never");
const named = <A extends unknown[], R>(act: (...a: A) => R, options = {}) => step("a", act, options);

const one = named(() => 1);
const more = step("more", () => 1);
const late = named(async () => (await rest(30), "done"));
const quick = step("b", () => new Promise(done => setImmediate(done, 1)));

await serve([
  workflow("swallow", async () => {
    try {
      await never.wait();
    } catch {}
    await more();
    return "carried on";
  }),
  workflow("swallow_all", async () => {
    try {
      await never.wait();
    } finally {
      return "carried on";
    }
  }),
  workflow("nested", named(() => more())),
  workflow("json", named(() => ({ b: [1, null], é: "☃", gone: undefined }))),
  workflow("bug", () => (undefined as unknown as string[]).length),
  workflow("step_bug", named(() => (undefined as unknown as string[]).length)),
  workflow("unsure", named(() => Promise.reject(new Error("oops")), { once: true })),
  workflow("branches", async () => {
    await all(Array.from({ length: 8 }, () => async () => (await one(), await never.wait())));
  }),
  workflow("nothing", () => {}),
  workflow("nap", () => sleep("1s")),
  workflow("late_nap", async () => (await rest(101), await sleep("1s"))),
  workflow("slow", named(async () => (await rest(201), "done"))),
  workflow("slow_bad", named(async () => { await rest(201); throw new Error("who knows"); }, { once: true, timeout: "2s" })),
  // The slow step ends while the other branches still keep the run going.
  workflow("slow_beside", async () => {
    await all([
      () => late(),
      ...Array.from({ length: 10 }, () => async () => {
        await quick();
        for (const until = performance.now() + 10; performance.now() < until; );
        await never.wait();
      }),
    ]);
  }),
  workflow("fast", one),
  // Catching these doesn't help, and no step runs after them.
  workflow("random", async () => {
    try {
      return Math.random();
    } catch {
      return await more();
    }
  }),
  workflow("uuid", async () => {
    try {
      return crypto.randomUUID();
    } finally {
      await more();
    }
  }),
  // Bun can't notice this one.
  workflow("uuid_by_name", () => randomUUID()),
  workflow("key", () => key()),
  workflow("wait_in_step", named(async () => { try { await sleep("1s"); } catch {} return now(); })),
  workflow("time", () => sleep("3 days" as "3d")),
  workflow("not_json", named(() => new Map([[1, 2]]))),
  workflow("id", () => `${id()} ${now() instanceof Date}`),
  workflow("round_nothing", () => loop(0, (async () => {}) as never)),
  workflow("round_not_json", () => loop<unknown, unknown>(0, () => new Map())),
  workflow("round_no_function", () => loop(0, 5 as never)),
  workflow("rounds", async () => [await loop(0, n => (n === 3 ? done(n) : n + 1)), (await loop("", () => done(undefined))) ?? null]),
  // Only here:
  workflow("no_await", async () => {
    void late();
    return "done";
  }),
  workflow("two_at_once", () => Promise.all([one(), more()])),
]);
