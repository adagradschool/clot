// Pretends to be a platform for functions, on one machine: `node function.ts PORT DIR`. Every request runs one.
import { appendFileSync, existsSync } from "node:fs";
import { createServer } from "node:http";
import { onLambda, onRequest, Interrupted, type Workflow } from "../sdk/typescript/clot.ts";

const [port, dir] = [Number(process.argv[2]), process.argv[3]];
const note = (to: string, what: string) => appendFileSync(`${dir}/${to}`, `${what}\n`);
const flows: Record<string, Workflow> = {
  async steps(ctx, input) {
    const [count, ms] = input.split(" ").map(Number);
    for (let i = 0; i < count; i++) {
      try {
        await ctx.run(`step ${i}`, { retry: "never" }, async () => { note("began", `${ctx.id}.${i}`); await new Promise(d => setTimeout(d, ms)); return "ok"; });
      } catch (e) {
        if (!(e instanceof Interrupted)) throw e;
        await ctx.run(`tell ${i}`, { retry: "safe" }, () => note("told", `${ctx.id}.${i}`));
      }
    }
    return process.env.CLOT_VERSION ?? "";
  },
  async nap(ctx, input) { await ctx.run("a", { retry: "safe" }, () => "ok"); await ctx.sleep(Number(input)); return "rested"; },
};
const options = { idle: Number(process.env.IDLE ?? 200), most: Number(process.env.MOST ?? 50000) };
const [web, lambda] = [onRequest(flows, options), onLambda(flows, { idle: options.idle })];
let running = 0;
createServer(async (q, r) => {
  if (existsSync(`${dir}/down`)) return void r.writeHead(500).end("down for maintenance");
  note("calls", `${++running}`);
  await new Promise(d => setTimeout(d, 30));
  let [status, text] = [0, ""];
  if (q.url === "/lambda") {
    const got = await lambda({ headers: q.headers as Record<string, string>, requestContext: { http: { method: q.method } } }, { getRemainingTimeInMillis: () => 2 * options.most });
    [status, text] = [got.statusCode, got.body];
  } else {
    const got = await web(new Request(`http://localhost${q.url}`, { method: q.method, headers: q.headers as Record<string, string> }));
    [status, text] = [got.status, await got.text()];
  }
  running--;
  note("ended", `${status} ${text}`);
  r.writeHead(status).end(text);
}).listen(port, "127.0.0.1");
