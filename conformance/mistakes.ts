/** Workflows with mistakes in them, for `sdk_check.py`. */
import { serve, type Context } from "../sdk/typescript/clot.ts";

const safe = { retry: "safe" } as const;

serve({
  async swallow(ctx) {
    try {
      await ctx.wait("never comes");
    } catch {}
    await ctx.run("more", safe, () => 1);
    return "carried on";
  },
  async "swallow all"(ctx) {
    try {
      await ctx.wait("never comes");
    } finally {
      return "carried on";
    }
  },
  nested: ctx => ctx.run("a", safe, () => ctx.run("b", safe, () => 1)),
  outer: ctx => ctx.all([() => ctx.now()]),
  json: ctx => ctx.run("a", safe, () => ({ b: [1, null], é: "☃", gone: undefined })),
  bug: () => (undefined as unknown as string[]).length,
  "step bug": ctx => ctx.run("a", safe, () => (undefined as unknown as string[]).length),
  "no retry": ctx => ctx.run("a", { retry: "perhaps" as "safe" }, () => 1),
  unsure: ctx => ctx.run("a", { retry: "never" }, () => Promise.reject(new Error("oops"))),
  branches: ctx =>
    ctx.all(
      Array.from({ length: 8 }, () => async own => {
        await own.run("a", safe, () => 1);
        await own.wait("never comes");
      }),
    ),
  nothing: () => {},
  nap: ctx => ctx.sleep(1000),
  "late nap": async ctx => {
    await new Promise(done => setTimeout(done, 101));
    await ctx.sleep(1000);
  },
  slow: ctx => ctx.run("a", safe, () => new Promise(done => setTimeout(done, 201, "done"))),
  "slow bad": ctx => ctx.run("a", { retry: "never", timeout: 2000 }, () => new Promise((_, fail) => setTimeout(fail, 201, new Error("who knows")))),
  // The slow step ends while the other branches still keep the run going.
  "slow beside": ctx =>
    ctx.all([
      own => own.run("a", safe, () => new Promise(done => setTimeout(done, 30, "done"))),
      ...Array.from({ length: 10 }, () => async (own: Context) => {
        await own.run("b", safe, () => new Promise(done => setImmediate(done, 1)));
        for (const until = performance.now() + 10; performance.now() < until; );
        await own.wait("never comes");
      }),
    ]),
  fast: ctx => ctx.run("a", safe, () => 1),
  // Only here:
  "no await": async ctx => {
    ctx.run("a", safe, () => new Promise(done => setTimeout(done, 5, 1)));
    return "done";
  },
  "two at once": ctx => Promise.all([ctx.run("a", safe, async () => 1), ctx.run("b", safe, async () => 2)]),
});
