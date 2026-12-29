// What trace_check.py runs, in TypeScript. With OTEL_FROM, a folder with a package.json, it uses the OpenTelemetry installed there.
import { AsyncLocalStorage } from "node:async_hooks";
import { createRequire } from "node:module";
import { all, Failure, id, serve, signal, sleep, start, step, workflow } from "../sdk/typescript/clot.ts";

const SPAN = Symbol.for("OpenTelemetry Context Key SPAN"), OTEL = Symbol.for("opentelemetry.js.api.1");
if (process.env.OTEL_FROM) {
  const need = createRequire(process.env.OTEL_FROM);
  const { context } = need("@opentelemetry/api"), { AsyncLocalStorageContextManager } = need("@opentelemetry/context-async-hooks");
  context.setGlobalContextManager(new AsyncLocalStorageContextManager().enable());
} else {
  // As little of it as will do.
  class Context {
    readonly has: Map<symbol, unknown>;
    constructor(has = new Map<symbol, unknown>()) { this.has = has; }
    getValue(key: symbol) { return this.has.get(key); }
    setValue(key: symbol, value: unknown) { return new Context(new Map(this.has).set(key, value)); }
  }
  const place = new AsyncLocalStorage<Context>(), none = new Context();
  (globalThis as Record<symbol, unknown>)[OTEL] = { context: { active: () => place.getStore() ?? none, with: (c: Context, act: () => unknown) => place.run(c, act) } };
}
/** What's current, also after an `await`. */
function current(): string {
  const all = (globalThis as Record<symbol, { context: { active(): { getValue(key: symbol): unknown } } }>)[OTEL]!;
  const s = (all.context.active().getValue(SPAN) as { spanContext(): { traceId: string; spanId: string; traceFlags: number } } | undefined)?.spanContext();
  return s ? `00-${s.traceId}-${s.spanId}-0${s.traceFlags}` : "";
}

const rest = (ms: number) => new Promise(done => setTimeout(done, ms));
/** In each worker, the first try fails. */
const tried = new Set<string>();
const charge = step("charge", async () => (await rest(60), current()));
const side = step("side", async (_: number) => (await rest(20), current()));
const look = step("look", async (url: string) => await (await fetch(`${url}/seen`, { headers: { traceparent: current() } })).text());
const pack = step("pack", (who: string) => {
  if (!tried.has(who)) { tried.add(who); throw new Error("no box"); }
  return current();
});
const attempt = step("attempt", () => { throw new Failure("no luck"); });
const go = signal<string>("go");

const ship = workflow("ship", async () => await pack(id()));
await serve([
  workflow("order", async (url: string) => {
    const inside = await charge();
    const kid = await start(ship, `${id()}/kid`);
    const seen = await look(url);
    const both = await all([1, 2].map(i => () => side(i)));
    await sleep("150ms");
    const said = await go.wait();
    return { inside, seen, both, said, kid: await kid.result() };
  }),
  ship,
  workflow("broken", async () => { await attempt(); }),
  workflow("nothing", async () => {}),
]);
