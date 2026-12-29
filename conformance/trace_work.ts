// What trace_check.py runs, in TypeScript.
import { Failure, serve } from "../sdk/typescript/clot.ts";

const rest = (ms: number) => new Promise(done => setTimeout(done, ms));
/** In each worker, the first try fails. */
const tried = new Set<string>();
serve({
  async order(ctx, url) {
    const inside = await ctx.run("charge", { retry: "safe" }, async () => (await rest(60), ctx.traceparent ?? ""));
    const kid = await ctx.start("kid", "ship", "", { key: "k" });
    const seen = await ctx.fetch(`${url}/seen?secret=1`, { retry: "safe" });
    const both = await ctx.all([1, 2].map(i => (c: typeof ctx) => c.run(`side ${i}`, { retry: "safe" }, async () => (await rest(20), c.traceparent ?? ""))));
    await ctx.sleep(150);
    const said = await ctx.wait("go");
    const r = await ctx.result(kid);
    return { own: ctx.traceparent ?? "", inside, seen: seen.kind === "got" ? seen.body : "", both, said, kid: r.text };
  },
  async ship(ctx) {
    await ctx.run("pack", { retry: "safe", backoff: { first: 50 } }, () => {
      if (!tried.has(ctx.id)) { tried.add(ctx.id); throw new Error("no box"); }
    });
    return ctx.traceparent ?? "";
  },
  async broken(ctx) {
    await ctx.run("try", { retry: "safe" }, () => { throw new Failure("no luck"); });
  },
});
