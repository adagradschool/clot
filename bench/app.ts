/** The workloads again, in TypeScript, so that clot and Restate run the same language on the same Node.js. The
 * steps are the benchmark's own function. See restate/src/app.ts in .work/upstream for the other side. */
import { step } from "./.work/upstream/restate/dist/bench.js";
import { connect, type Context, serve, type Workflow } from "../sdk/typescript/clot.ts";

const safe = { retry: "safe" } as const;
const eight = [0, 1, 2, 3, 4, 5, 6, 7];
const json = JSON.stringify;

async function threeSteps(ctx: Context, i: number): Promise<string> {
  await ctx.run("1", safe, () => step(i));
  await ctx.run("2", safe, () => step(i));
  return ctx.run("3", safe, () => step(i));
}

const workflows: Record<string, Workflow> = {
  // W1a, W1b
  async seq(ctx, n) {
    let r = "";
    for (let i = 0; i < Number(n); i++) r = await ctx.run(`s${i}`, safe, () => step(i));
    return json(r);
  },
  // W3a
  fanout: async ctx => json(await ctx.all(eight.map(i => own => own.run("s", safe, () => step(i))))),
  // W3b
  fanoutLocal: async ctx => json(await ctx.all(eight.map(i => own => threeSteps(own, i)))),
  // W4
  async fanoutRemote(ctx) {
    const ids: string[] = [];
    for (const i of eight) ids.push(await ctx.start(`${i}`, "branch", `${i}`));
    const out: string[] = [];
    for (const id of ids) out.push(await ctx.answer(id));
    return json(out);
  },
  branch: (ctx, i) => threeSteps(ctx, Number(i)),
  // W2a, W2b: each step is a workflow of its own, so that a worker somewhere else could have it
  async seqRemote(ctx, n) {
    let r = "";
    for (let i = 0; i < Number(n); i++) r = await ctx.answer(await ctx.start(`s${i}`, "one", `${i}`));
    return json(r);
  },
  one: (_, i) => Promise.resolve(step(Number(i))),
  // A1
  async init(ctx, vals) {
    for (const [i, v] of vals.split(",").entries()) await ctx.set(`c${i}`, v);
    return "null";
  },
  async add(ctx, input) {
    const [idx, delta] = input.split(" ").map(Number);
    const value = Number((await ctx.get(`c${idx}`)) ?? 0) + delta;
    await ctx.set(`c${idx}`, `${value}`);
    return `${value}`;
  },
};
// Started by clot, or on its own like Restate's.
if (process.env.ENGINE) void connect(workflows, process.env.ENGINE.split(","));
else void serve(workflows);
