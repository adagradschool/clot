/** The same as `api.py`. */
import { appendFileSync } from "node:fs";
import { Client, connect, Failure, Interrupted, serve, Unsure, type Workflow } from "../sdk/typescript/clot.ts";

const sleep = (ms: number) => new Promise(done => setTimeout(done, ms));
const effect = async (name: string) => {
  appendFileSync(process.env.EFFECTS!, name + "\n");
  await sleep(2);
};

async function one(c: Client, n: number) {
  const id = `w/${n} é`;
  const key = `k${n}`;
  const sent: [string, boolean | null][] = [];
  const start = () => c.start(id, "collect", `${n}`, { key });
  await start();
  for (let i = Math.floor(Math.random() * 4); i > 0; i--) {
    await sleep(Math.random() * 50);
    try {
      sent.push([`${i} ☃`, await c.signal(id, "m", `${i} ☃`, { key })]);
    } catch (e) {
      if (!(e instanceof Unsure)) throw e;
      sent.push([`${i} ☃`, null]);
    }
  }
  while ((await c.status(id, { key }))!.status === "running") {
    try {
      await c.signal(id, "m", "end", { key });
      break;
    } catch (e) {
      if (!(e instanceof Unsure)) throw e;
    }
  }
  let out: unknown;
  try {
    out = JSON.parse(await c.result(id, { key }));
  } catch (e) {
    if (!(e instanceof Failure)) throw e;
    out = e.message;
  }
  console.log(JSON.stringify([n, sent, out, JSON.parse((await c.value(key, "got"))!), await start()]));
}

const workflows: Record<string, Workflow> = {
    async collect(ctx, name) {
      try {
        await ctx.run("once", { retry: "never" }, () => effect(name));
      } catch (e) {
        if (!(e instanceof Interrupted)) throw e;
        await ctx.run("noted", { retry: "safe" }, () => effect(`${name} unsure`));
      }
      const got: string[] = [];
      for (let m; (m = await ctx.wait("m")) !== "end"; ) got.push(m!);
      await ctx.set("got", JSON.stringify(got));
      // With several engines, this one is often at another, so what they tell each other has to arrive.
      if ((await ctx.answer(await ctx.start("echo", "echo", name, { key: `e${name}` }))) !== name) throw new Failure("the echo is wrong");
      if (name.endsWith("7")) throw new Failure("seven");
      return got;
    },
    echo: (_, name) => name,
    spin: () => { for (;;); },
    nap: ctx => ctx.run("nap", { retry: "safe" }, () => (effect(`nap ${ctx.id}`), sleep(500).then(() => "ok"))),
    once: ctx => ctx.run("once", { retry: "never" }, () => sleep(300).then(() => "ok")),
    big: (_, two) => two.repeat(150000),
};
if (process.argv[2] === "worker") void serve(workflows);
else if (process.argv[2] === "far") void connect(workflows, process.argv[3].split(","), { atOnce: Number(process.argv[4]) });
else {
  const c = new Client(process.argv[3].split(","));
  let next = 0;
  const count = Number(process.argv[4]);
  for (let i = 0; i < 16; i++) (async () => { while (next < count) await one(c, next++); })();
}
