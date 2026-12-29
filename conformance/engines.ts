// The same workflows as in `engines_check.py`.
import { appendFileSync } from "node:fs";
import { get, Interrupted, key, lock, serve, signal, sleep, start, step, workflow } from "../sdk/typescript/clot.ts";

const [where, url] = process.argv.slice(2);
const note = (file: string, line: string) => appendFileSync(`${where}/${file}`, `${line}\n`);

const enter = step("enter", (k: string, who: string) => note("locks", `in ${k} ${who}`));
const leave = step("leave", (k: string, who: string) => note("locks", `out ${k} ${who}`));
const charge = step("charge", () => note("charges", key()), { once: true });
const from = signal<string>("from");

const pay = workflow("pay", async ([k, who]: string[]) => {
  await lock(k, async () => {
    await enter(k, who);
    // If a crash leaves it unsure, it goes on. What matters is that nothing is charged twice.
    try { await charge(); } catch (e) { if (!(e instanceof Interrupted)) throw e; }
    await leave(k, who);
  });
  return who;
});
const partner = workflow("partner", () => from.wait());
const watched = workflow("watched", async () => { await sleep("300ms"); return "seen"; });
const order = workflow("order", async ([me, a, b, other, seen]: string[]) => {
  const first = await start(pay, `${me}/a`, [a, `${me}/a`]);
  const second = await start(pay, `${me}/b`, [b, `${me}/b`]);
  const told = await get(partner, other).send(from, me);
  return [told, await get(watched, seen).result(), await first.result(), await second.result()];
});
await serve([pay, order, partner, watched], url ? { url: url.split(","), atOnce: 2 } : {});
