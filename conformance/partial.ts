// The same workflows as in `partial_check.py`, of which this worker only takes one: KIND FOLDER [URLS]
import { appendFileSync } from "node:fs";
import { Interrupted, key, serve, sleep, start, step, workflow } from "../sdk/typescript/clot.ts";

const [kind, where, urls] = process.argv.slice(2);
const note = (file: string, line: string) => appendFileSync(`${where}/${file}`, `${line}\n`);
const charge = step("charge", () => note("charges", key()), { once: true });
const send = step("send", (to: string) => `to-${to}`);

const pay = workflow("pay", async (what: string) => {
  note("ran", `pay ${kind}`);
  try { await charge(); } catch (e) { if (!(e instanceof Interrupted)) throw e; }
  return `paid ${what}`;
});
const mail = workflow("mail", async (to: string) => {
  note("ran", `mail ${kind}`);
  await sleep("100ms");
  return await send(to);
});
const order = workflow("order", async ([me, what]: string[]) => {
  note("ran", `order ${kind}`);
  const paid = await start(pay, `${me}/pay`, what);
  const sent = await start(mail, `${me}/mail`, what);
  return [await paid.result(), await sent.result()];
});
await serve([{ order, pay, mail }[kind]!], urls ? { url: urls.split(","), atOnce: 2 } : {});
