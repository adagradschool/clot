// Pretends to be a platform for functions, on one machine: `node function.ts PORT DIR`. Every request runs one.
import { appendFileSync, existsSync } from "node:fs";
import { createServer } from "node:http";
import { Interrupted, key, onLambda, onRequest, sleep, step, workflow } from "../sdk/typescript/clot.ts";

const [port, dir] = [Number(process.argv[2]), process.argv[3]];
const note = (to: string, what: string) => appendFileSync(`${dir}/${to}`, `${what}\n`);
const its = () => key().split("#")[0];
const act = step("do", async (i: number, ms: number) => { note("began", `${its()}.${i}`); await new Promise(d => setTimeout(d, ms)); return "ok"; }, { once: true });
const tell = step("tell", (i: number) => note("told", `${its()}.${i}`));
const quick = step("quick", () => "ok");
const flows = [
  workflow("steps", async ([count, ms]: number[]) => {
    for (let i = 0; i < count; i++) {
      try { await act(i, ms); } catch (e) {
        if (!(e instanceof Interrupted)) throw e;
        await tell(i);
      }
    }
    return process.env.CLOT_VERSION ?? "";
  }),
  workflow("nap", async (ms: number) => { await quick(); await sleep(`${ms}ms`); return "rested"; }),
];
const most = Number(process.env.MOST ?? 50000), idle = `${Number(process.env.IDLE ?? 200)}ms` as const;
const [web, lambda] = [onRequest(flows, { idle, most: `${most}ms` }), onLambda(flows, { idle })];
let running = 0;
createServer(async (q, r) => {
  if (existsSync(`${dir}/down`)) return void r.writeHead(500).end("down for maintenance");
  note("calls", `${++running}`);
  await new Promise(d => setTimeout(d, 30));
  let [status, text] = [0, ""];
  if (q.url === "/lambda") {
    const got = await lambda({ headers: q.headers as Record<string, string>, requestContext: { http: { method: q.method } } }, { getRemainingTimeInMillis: () => 2 * most });
    [status, text] = [got.statusCode, got.body];
  } else {
    const got = await web(new Request(`http://localhost${q.url}`, { method: q.method, headers: q.headers as Record<string, string> }));
    [status, text] = [got.status, await got.text()];
  }
  running--;
  note("ended", `${status} ${text}`);
  r.writeHead(status).end(text);
}).listen(port, "127.0.0.1");
