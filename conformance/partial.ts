// The same workflows as in `partial_check.py`, of which this worker only takes one: KIND FOLDER [URLS]
import { appendFileSync } from "node:fs";
import { connect, Interrupted, serve } from "../sdk/typescript/clot.ts";

const [kind, where, urls] = process.argv.slice(2);
const ran = (what: string) => appendFileSync(`${where}/ran`, `${what} ${kind}\n`);
const all: Record<string, any> = {
  async order(ctx: any, input: string) {
    ran("order");
    const paid = await ctx.start("pay", "pay", input, { key: input });
    const sent = await ctx.start("mail", "mail", input);
    return `${await ctx.answer(paid)} ${await ctx.answer(sent)}`;
  },
  async pay(ctx: any) {
    ran("pay");
    const n = Number((await ctx.get("n")) ?? "0") + 1;
    await ctx.set("n", String(n));
    try { await ctx.run("charge", { retry: "never" }, (key: string) => appendFileSync(`${where}/charges`, `${key}\n`)); } catch (e) { if (!(e instanceof Interrupted)) throw e; }
    return `${n}`;
  },
  async mail(ctx: any, input: string) {
    ran("mail");
    await ctx.sleep(100);
    return await ctx.run("send", { retry: "safe" }, () => `to-${input}`);
  },
};
const mine = { [kind]: all[kind] };
if (urls) await connect(mine, urls.split(","), { atOnce: 2, partial: true }); else await serve(mine, { partial: true });
