/** The workflows of `slow_check.py`. */
import { appendFileSync } from "node:fs";
import { serve, connect, Failure, Interrupted, type Context } from "../sdk/typescript/clot.ts";

const [folder, url] = process.argv.slice(2);
type Part = { id: string; ms: number; once: boolean; how: "ok" | "fails" | "late" };

/** Says when it begins and when it ends. */
async function step(ctx: Context, p: Part): Promise<string> {
  const late = p.how === "late" ? { timeout: 100, backoff: { first: 10, attempts: 2 } } : {};
  try {
    return await ctx.run(p.id, { retry: p.once ? "never" : "safe", ...late }, async key => {
      appendFileSync(`${folder}/did`, `B ${key}\n`);
      if (p.ms) await new Promise(done => setTimeout(done, p.ms));
      appendFileSync(`${folder}/did`, `E ${key}\n`);
      if (p.how === "fails") throw new Failure("no");
      return p.id;
    });
  } catch (e) {
    if (e instanceof Interrupted) return "?";
    if (e instanceof Failure) return "!";
    throw e;
  }
}

const workflows = {
  mix: async (ctx: Context, input: string) => {
    const [before, beside, after] = JSON.parse(input) as Part[][];
    const said = [];
    for (const p of before) said.push(await step(ctx, p));
    said.push(...(await ctx.all(beside.map(p => (own: Context) => step(own, p)))));
    for (const p of after) said.push(await step(ctx, p));
    return said.join(" ");
  },
};
if (url) await connect(workflows, url.split(","), { atOnce: 2 });
else await serve(workflows);
