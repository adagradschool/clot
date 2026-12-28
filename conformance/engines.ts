// The same workflows as in `engines_check.py`.
import { appendFileSync } from "node:fs";
import { connect, Interrupted, serve } from "../sdk/typescript/clot.ts";

const where = process.argv[2];
const workflows = {
  async pay(ctx: any) {
    const n = Number((await ctx.get("n")) ?? "0") + 1;
    await ctx.set("n", String(n));
    // If a crash leaves it unsure, it goes on. What matters is that nothing is charged twice.
    try { await ctx.run("charge", { retry: "never" }, (key: string) => appendFileSync(`${where}/charges`, `${key}\n`)); } catch (e) { if (!(e instanceof Interrupted)) throw e; }
    return `${n}`;
  },
  async order(ctx: any, input: string) {
    const [a, b, partner, watched, key, other] = input.split(" ").map(w => w.replace(/^-/, ""));
    const first = await ctx.start("a", "pay", input, { key: a });
    const second = await ctx.start("b", "pay", input, { key: b });
    const told = await ctx.send(partner, "from", input, { key });
    const r = await ctx.result(watched, { key: other });
    return `${await ctx.answer(first)} ${await ctx.answer(second)} ${told} ${r.text}`;
  },
  async partner(ctx: any) { return await ctx.wait("from"); },
  async watched(ctx: any) { await ctx.sleep(300); return "seen"; },
};
if (process.argv[3]) await connect(workflows, process.argv[3], { atOnce: 2 }); else await serve(workflows);
