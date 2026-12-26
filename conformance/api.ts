/** The same as `api.py`. */
import { appendFileSync } from "node:fs";
import { Client, Failure, Interrupted, serve, Unsure } from "../sdk/typescript/clot.ts";

const sleep = (ms: number) => new Promise(done => setTimeout(done, ms));
const effect = async (name: string) => {
  appendFileSync(process.env.EFFECTS!, name + "\n");
  await sleep(2);
};

async function one(c: Client, n: number) {
  const id = `w/${n} é`;
  const sent: [string, boolean | null][] = [];
  const start = () => c.start(id, "collect", `${n}`, { key: `k${n}` });
  await start();
  for (let i = Math.floor(Math.random() * 4); i > 0; i--) {
    await sleep(Math.random() * 50);
    try {
      sent.push([`${i} ☃`, await c.signal(id, "m", `${i} ☃`)]);
    } catch (e) {
      if (!(e instanceof Unsure)) throw e;
      sent.push([`${i} ☃`, null]);
    }
  }
  while ((await c.status(id))!.status === "running") {
    try {
      await c.signal(id, "m", "end");
      break;
    } catch (e) {
      if (!(e instanceof Unsure)) throw e;
    }
  }
  let out: unknown;
  try {
    out = JSON.parse(await c.result(id));
  } catch (e) {
    if (!(e instanceof Failure)) throw e;
    out = e.message;
  }
  console.log(JSON.stringify([n, sent, out, JSON.parse((await c.value(`k${n}`, "got"))!), await start()]));
}

if (process.argv[2] === "worker")
  serve({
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
      if (name.endsWith("7")) throw new Failure("seven");
      return got;
    },
  });
else {
  const c = new Client(process.argv[3]);
  let next = 0;
  const count = Number(process.argv[4]);
  await Promise.all(Array.from({ length: 16 }, async () => { while (next < count) await one(c, next++); }));
}
