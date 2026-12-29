/** The same as `api.py`. */
import { appendFileSync } from "node:fs";
import { Client, Failure, id, Interrupted, serve, signal, start, step, Unsure, workflow } from "../sdk/typescript/clot.ts";

const rest = (ms: number) => new Promise(done => setTimeout(done, ms));
const effect = async (name: string) => {
  appendFileSync(process.env.EFFECTS!, name + "\n");
  await rest(2);
};

const m = signal<string>("m");
const napping = step("nap", async who => {
  await rest(500);
  appendFileSync(process.env.EFFECTS!, `nap ${who}\n`);
  return "ok";
});
const once = step("once", effect, { once: true });
const noted = step("noted", effect);

const echo = workflow("echo", (name: string) => name);
const collect = workflow("collect", async (n: number) => {
  try {
    await once(`${n}`);
  } catch (e) {
    if (!(e instanceof Interrupted)) throw e;
    await noted(`${n} unsure`);
  }
  const got: string[] = [];
  for (let next; (next = await m.wait()) !== "end"; ) got.push(next);
  // With several engines, this one is often at another, so what they tell each other has to arrive.
  const other = await start(echo, `echo/${n}`, `${n}`);
  if ((await other.result()) !== `${n}`) throw new Failure("the echo is wrong");
  if (n % 10 === 7) throw new Failure("seven", got);
  return got;
});

async function one(c: Client, n: number) {
  const id = `w/${n} é`;
  const sent: [string, boolean | null][] = [];
  const h = await c.start(collect, id, n);
  for (let i = Math.floor(Math.random() * 4); i > 0; i--) {
    await rest(Math.random() * 50);
    try {
      sent.push([`${i} ☃`, await h.send(m, `${i} ☃`)]);
    } catch (e) {
      if (!(e instanceof Unsure)) throw e;
      sent.push([`${i} ☃`, null]);
    }
  }
  while ((await c.status(id))!.status === "running") {
    try {
      await h.send(m, "end");
      break;
    } catch (e) {
      if (!(e instanceof Unsure)) throw e;
    }
  }
  let out: unknown, kept: unknown;
  try {
    out = kept = await h.result();
  } catch (e) {
    if (!(e instanceof Failure)) throw e;
    [out, kept] = [e.message, e.data];
  }
  // It has ended, so another one with the same id and input is this one.
  await c.start(collect, id, n);
  console.log(JSON.stringify([n, sent, out, kept, (await c.status(id))!.status === "running"]));
}

/** For other checks. */
const others = [
  workflow("spin", () => { for (;;); }),
  workflow("nap", () => napping(id())),
  workflow("once", step("once", async () => (await rest(300), "ok"), { once: true })),
  workflow("big", (two: string) => two.repeat(150000)),
];

if (process.argv[2] === "worker") await serve([collect, echo, ...others]);
else if (process.argv[2] === "far") await serve([collect, echo, ...others], { url: process.argv[3].split(","), atOnce: Number(process.argv[4]) });
else {
  const c = new Client(process.argv[3].split(","));
  let next = 0;
  const count = Number(process.argv[4]);
  for (let i = 0; i < 16; i++) (async () => { while (next < count) await one(c, next++); })();
}
