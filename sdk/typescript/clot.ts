/** Write clot workflows in TypeScript. No packages and no build step: Node 22.18 or later,
 * and Bun, run it as it is.
 *
 *     import { serve, Failure } from "./clot.ts";
 *
 *     serve({
 *       async order(ctx, item) {
 *         const charge = await ctx.run("charge", { retry: "safe" }, key => pay(item, key));
 *         if (await ctx.wait("approval", 3_600_000) !== "yes") {
 *           await ctx.run("refund", { retry: "safe" }, key => refund(charge, key));
 *           throw new Failure("not approved");
 *         }
 *         return "shipped";
 *       },
 *     });
 *
 * A workflow runs again from the top whenever there's something to do, and every step it already did is
 * answered from its history. So all it does to the outside, and all it learns from there, has to go
 * through `ctx`. The engine starts this program and talks to it as PROTOCOL.md says. With `connect` instead
 * of `serve`, you start it yourself, on any machine that can reach the engine.
 *
 * When a run has to wait, the step it's at never settles, and the run is dropped there. So nothing can
 * catch that by mistake, and `finally` doesn't run either.
 */
import { writeSync } from "node:fs";
import inspector from "node:inspector";
import { spawn, type ChildProcess } from "node:child_process";
import { createHash, randomBytes, timingSafeEqual } from "node:crypto";
import net from "node:net";
import tls from "node:tls";
import { Worker as Thread } from "node:worker_threads";

/** It can't be done, and trying again won't help. A workflow that throws this ends as failed.
 *
 * `data` is for whoever looks into it with code. It's kept as text: what isn't text already, as JSON. */
export class Failure extends Error {
  name = "Failure";
  data: string;
  constructor(reason = "", data: unknown = "") {
    super(reason);
    this.data = asText(data).toWellFormed();
  }
}

/** The workflow was asked to stop. It's a `Failure`, so whatever undoes things after one works for this too. */
export class Cancelled extends Failure {}

/** A `never` step was cut off, and nobody knows whether it happened. */
export class Interrupted extends Error {
  name = "Interrupted";
}

/** Throw this in a `never` step if it surely didn't happen. Then it can be tried again. */
export class NotDone extends Error {
  name = "NotDone";
}

/** Waits between attempts, in milliseconds: `first`, then `factor` times as long each time, up to
 * `longest`. `attempts` counts the first one too. */
export interface Backoff {
  first?: number;
  factor?: number;
  longest?: number;
  attempts?: number;
}

/** What to do if a crash gets in between. `safe` does it again: use that if repeating is harmless, or if
 * whoever does it can spot the repeat by its key. With `never` you get `Interrupted`. */
export type Retry = "safe" | "never";

export interface RunOptions {
  retry: Retry;
  /** Without one, it's tried for ever. */
  backoff?: Backoff;
  /** How long it may take, in milliseconds. Without it that's a minute. After that it's tried again like after any error, or with `never`
   * it's `Interrupted`. This program can't stop what the step has begun, so the old try may still end. */
  timeout?: number;
}

export interface FetchOptions {
  retry: Retry;
  method?: string;
  headers?: Record<string, string>;
  body?: string;
  /** For all of it, in milliseconds. */
  timeout?: number;
  /** A longer answer counts as `unsure`. */
  mostBytes?: number;
  /** Without one, there's one attempt. */
  backoff?: Backoff;
}

/** `other`: it answered, but not with text. `not sent`: it certainly didn't happen. `unsure`: it may have. */
export type Response =
  | { kind: "got"; status: number; body: string }
  | { kind: "other"; status: number }
  | { kind: "not sent" | "unsure"; reason: string };

/** How another workflow ended: its answer, or if `failed`, the reason. */
export interface Result {
  failed: boolean;
  text: string;
  /** What the failure came with. */
  data?: string;
}

export type Settled<T> = { ok: true; value: T } | { ok: false; error: Failure | Interrupted };
export type Workflow = (ctx: Context, input: string) => unknown;

const CANCELLED = "cancelled";
const FOREVER = 2n ** 63n - 1n;
const NOWHERE = 0xffffffff;
const HAS_DATA = "\u0001";
const Step = { Begun: 0, Done: 1, Lost: 2, Asked: 3, Waiting: 4, Failed: 5, Cancelled: 6, Patched: 7, Posted: 8, Away: 9 } as const;
const How = { Suspended: 0, Saving: 1, Diverged: 2, Ended: 3 } as const;

type Stop = { how: number; detail: bigint };
type Entry = { what: string; answer: string; state: number; fresh: boolean; tries: bigint };
type Lane = { history: Entry[]; last: number };
type Letter = { name: string; payload: string; bad: boolean };
type Change =
  | { tag: 3; what: string; answer: string; state: number }
  | { tag: 4; what: string; name: string }
  | { tag: 8; what: string; count: number }
  | { tag: 10; what: string; name: string; value: string }
  | { tag: 13; what: string; answer: string; tries: bigint }
  | { tag: 45; what: string; name: string }
  | { tag: 46; what: string };

/** Never settles. A new one each time: whatever waits for a promise lives as long as that promise. */
const never = () => new Promise<never>(() => {});

/** Thrown inside a step, and never let out of it. */
class Halted {}

/** A mistake that trying again won't fix. */
class Misuse extends Error {}

/** One workflow: what the engine said about it, and what happened since. */
class Desk {
  id = "";
  key = "";
  kind = "";
  input = "";
  lanes: Lane[] = [{ history: [], last: 0 }];
  inbox: Letter[] = [];
  values = new Map<string, string>();
  cancelled = false;
  count = 0;
  saved = 0;
  asked = 0;
  stop: Stop | undefined;
  /** What it's part of, if it's traced: see `Context.traceparent`. */
  trace = "";
  line: Line;
  constructor(line: Line) {
    this.line = line;
  }
  /** Counts runs, so that one that was dropped can't change anything later. */
  run = 0;

  /** Applies a record, the way the engine will, and sends it along. */
  change(lane: number, step: number, c: Change) {
    const w = this.line.pending.entry(c.tag, lane, step, c.what);
    if (c.tag === 3) w.text(c.answer).u8(c.state);
    else if (c.tag === 4) w.text(c.name);
    else if (c.tag === 8) w.u32(c.count);
    else if (c.tag === 10) w.text(c.name).text(c.value);
    else if (c.tag === 45) w.text(c.name);
    else if (c.tag === 13) w.text(c.answer).u64(c.tries);
    this.apply(lane, step, c);
  }

  /** What time it is at the engine, in nanoseconds. */
  get now(): bigint {
    return this.line.at(performance.now());
  }

  /** Whether anyone wants to know how long things take. */
  get sampled(): boolean {
    return this.trace !== "" && (parseInt(this.trace.slice(53), 16) & 1) === 1;
  }

  /** From when to when it was busy with a step, on the engine's clock. Belongs right before the step itself. */
  took(lane: number, step: number, from: number) {
    this.line.pending.u8(58).u32(lane).u32(step).u64(this.line.at(from)).u64(this.now);
  }

  apply(lane: number, step: number, c: Change) {
    this.count++;
    if (c.tag === 3) this.write(lane, step, c.what, c.answer, c.state);
    else if (c.tag === 4) {
      const [m] = this.inbox.splice(this.inbox.findIndex(m => m.name === c.name), 1);
      this.write(lane, step, c.what, (m.bad ? "!" : "+") + m.payload, Step.Done);
    } else if (c.tag === 8) {
      const last = this.lanes[lane].last;
      this.write(lane, step, c.what, String(this.lanes.length), Step.Done);
      for (let i = 0; i < c.count; i++) this.lanes.push({ history: [], last });
    } else if (c.tag === 10) {
      this.write(lane, step, c.what, "", Step.Done);
      if (this.key) this.values.set(c.name, c.value);
    } else if (c.tag === 45 || c.tag === 46) {
      this.write(lane, step, c.what, "", Step.Done);
      if (c.tag === 45) this.values.delete(c.name);
      else this.values.clear();
    } else {
      this.write(lane, step, c.what, c.answer, Step.Waiting);
      this.lanes[lane].history[step - 1].tries = c.tries;
    }
  }

  write(lane: number, step: number, what: string, answer: string, state: number) {
    const l = this.lanes[lane];
    l.history[step - 1] = { what, answer, state, fresh: false, tries: l.history[step - 1]?.tries ?? 0n };
    l.last = this.count;
  }

  /** With its length in front. */
  reply(status: number, text: string): Uint8Array {
    const stop = this.stop ?? { how: How.Ended, detail: 0n };
    const { pending, asks, reply } = this.line;
    const w = reply.clear().u32(0).u8(stop.how).u64(stop.detail).u8(6).u64(0n).u8(status).text(text);
    const count = w.u32(0).at;
    let fresh = 0;
    for (const [lane, l] of this.lanes.entries()) {
      for (let i = 0; i < l.history.length; i++) {
        if (!l.history[i].fresh || l.history[i].state !== Step.Begun) continue;
        w.u32(lane).u32(i + 1);
        fresh++;
      }
    }
    w.set32(count - 4, fresh);
    w.u32(this.asked).append(asks).append(pending);
    w.set32(0, w.at - 4);
    return w.done();
  }
}

// ---- OpenTelemetry, if this program has it. Its API keeps these two symbols the same in all of its versions, so nothing has to be imported.

type Active = { getValue(key: symbol): unknown; setValue(key: symbol, value: unknown): Active };
type Holder = { active(): Active; with<T>(context: Active, act: () => T): T };
const OTEL = Symbol.for("opentelemetry.js.api.1");
const SPAN = Symbol.for("OpenTelemetry Context Key SPAN");
const holder = () => (globalThis as { [OTEL]?: { context?: Holder } })[OTEL]?.context;

/** What the program is in the middle of, as a W3C `traceparent`. */
function runningTrace(): string | undefined {
  const span = holder()?.active().getValue(SPAN) as { spanContext(): { traceId: string; spanId: string; traceFlags: number } } | undefined;
  if (!span) return undefined;
  const { traceId, spanId, traceFlags } = span.spanContext();
  return /^0*$/.test(traceId) || /^0*$/.test(spanId) ? undefined : `00-${traceId}-${spanId}-${(traceFlags & 255).toString(16).padStart(2, "0")}`;
}

/** Does it as a part of this `traceparent`. The engine reports that span itself, so what's put in place here only has its name. */
function within<T>(traceparent: string | undefined, act: () => T): T {
  const h = holder();
  if (!h || !traceparent) return act();
  const its = { traceId: traceparent.slice(3, 35), spanId: traceparent.slice(36, 52), traceFlags: parseInt(traceparent.slice(53), 16), isRemote: true };
  const span: Record<string, unknown> = { spanContext: () => its, isRecording: () => false, end() {}, recordException() {} };
  for (const f of ["setAttribute", "setAttributes", "addEvent", "addLink", "addLinks", "setStatus", "updateName"]) span[f] = () => span;
  return h.with(h.active().setValue(SPAN, span), act);
}

/** What a workflow uses to do things that last. */
export class Context {
  /** The workflow's id. */
  readonly id: string;
  /** It has been told that it's cancelled. That follows from its history. */
  #knows = false;
  /** Whoever started this branch has gone on after it ended. */
  #past = false;
  #desk: Desk;
  #lane: number;
  #step = 0;
  #busy = false;
  /** It ended or had to stop, so whatever still uses it gets nowhere. */
  #over = false;
  #run: number;
  #stopped: () => void = () => {};
  /** It's inside a step right now. */
  #inside = false;

  /** @internal */
  constructor(desk: Desk, lane = 0, knows = false, past = false) {
    this.#knows = knows;
    this.#past = past;
    this.id = desk.id;
    this.#desk = desk;
    this.#lane = lane;
    this.#run = desk.run;
  }

  /** For OpenTelemetry: what everything done here is part of, as a W3C `traceparent`. Inside a step it's that step, and
   * otherwise the workflow. `undefined` if it isn't traced. `ctx.fetch` and workflows started from here pass it on by themselves. */
  get traceparent(): string | undefined {
    const t = this.#desk.trace;
    if (t === "") return undefined;
    const trace = t.slice(3, 35);
    const name = this.#inside ? `${trace} ${this.id} ${this.#lane} ${this.#step}` : `${trace} ${this.id}`;
    return `00-${trace}-${(hash(Buffer.from(name), 0n) || 1n).toString(16).padStart(16, "0")}-${t.slice(53)}`;
  }

  // ---- Steps

  /** Does `what` once and remembers what it returned, which has to fit in JSON.
   *
   * If it throws, it's tried again after a while. `Failure` ends that at once. A `never` step is only tried
   * again after `NotDone`; anything else could mean that it happened, so that's `Interrupted` too. */
  run<T>(what: string, options: RunOptions, act: (key: string) => T | Promise<T>): Promise<T> {
    const once = isNever(options.retry);
    const backoff = options.backoff ? nanos(options.backoff) : USUAL;
    const limit = options.timeout ?? 60_000;
    if (!(limit > 0)) throw new Misuse("a step's timeout has to be more than 0");
    what = what.toWellFormed();
    return this.#enter(() => {
      const known = this.#begin(what, once);
      return known === undefined ? this.#act(what, once, backoff, limit, act) : JSON.parse(known);
    });
  }

  async #act<T>(what: string, once: boolean, backoff: Nanos, limit: number, act: (key: string) => T | Promise<T>): Promise<T> {
    let answer: string;
    const from = performance.now();
    this.#inside = true;
    try {
      const value = within(this.traceparent, () => act(this.#key()));
      if (value instanceof Promise && !(await isSoon(value, this.#lane === 0))) this.#handOver(what, once, backoff, limit, value, from);
      answer = asJson(await value);
    } catch (why) {
      if (why instanceof Halted) throw why;
      this.#inside = false;
      this.#alive();
      if (why instanceof Misuse) throw why;
      const reason = (why instanceof Error ? why.message || why.name : String(why)).toWellFormed();
      if (why instanceof Failure) {
        if (this.#desk.sampled) this.#desk.took(this.#lane, this.#step, from);
        return this.#giveUp(what, fromFailure(why, reason));
      }
      if (once && !(why instanceof NotDone)) {
        if (this.#desk.sampled) this.#desk.took(this.#lane, this.#step, from);
        this.#set(what, "", Step.Lost);
        throw new Interrupted(`interrupted at step ${this.#step}`, { cause: why });
      }
      return this.#again(what, reason, backoff, why instanceof Error ? why.name : "threw");
    }
    this.#inside = false;
    this.#alive();
    if (this.#desk.sampled) this.#desk.took(this.#lane, this.#step, from);
    this.#set(what, answer, Step.Done);
    // What a later run gets too.
    return JSON.parse(answer);
  }

  /** It takes longer than a moment. So the run ends here, and the step goes on without it. The engine hears when it ends, and then the
   * workflow runs again. So this process can do other things meanwhile, and branches go on side by side. */
  #handOver(what: string, once: boolean, b: Nanos, limit: number, work: Promise<unknown>, from: number): never {
    this.#alive();
    const { line } = this.#desk;
    if (this.#entry()?.state !== Step.Begun) this.#set(what, "", Step.Begun);
    const key = this.#key();
    const ticket = line.leave();
    const end = (how: number, text: string) => {
      clearTimeout(timer);
      line.ended(ticket, how, text, from);
    };
    const again = (why: string, kind: string) => {
      console.error(`clot: ${key} ${what}: ${kind}: ${why}`);
      end(1, why);
    };
    const timer = setTimeout(() => (once ? end(3, "") : again(`it took longer than ${limit / 1000} s`, "timeout")), Math.min(Math.max(limit - (performance.now() - from), 0), 2 ** 31 - 1));
    work.then(asJson).then(
      answer => end(0, answer),
      why => {
        const reason = (why instanceof Error ? why.message || why.name : String(why)).toWellFormed();
        if (why instanceof Misuse) end(4, reason);
        else if (why instanceof Failure) end(2, fromFailure(why, reason));
        else if (once && !(why instanceof NotDone)) end(3, "");
        else again(reason, why instanceof Error ? why.name : "threw");
      },
    );
    this.#desk.asked++;
    line.asks.entry(9, this.#lane, this.#step, what).u64(BigInt(ticket)).u64(toNanos(limit)).u8(once ? 0 : 1).u64(b.first).u64(b.factor).u64(b.longest).u64(b.attempts);
    this.#halt(How.Suspended, FOREVER);
  }

  sleep(ms: number): Promise<void> {
    return this.#enter(() => {
      const ns = toNanos(ms);
      const due = BigInt(this.#record(`sleep ${ns}`, () => String(this.#desk.now + ns)));
      if (this.#desk.now < due) this.#rest(due);
    });
  }

  /** The next signal called `name`. `Failure` if it was rejected. */
  wait(name: string): Promise<string>;
  /** The same, or `undefined` after `timeout` milliseconds. */
  wait(name: string, timeout: number): Promise<string | undefined>;
  wait(name: string, timeout?: number): Promise<string | undefined> {
    name = name.toWellFormed();
    return this.#enter(() => {
      const d = this.#desk;
      const ns = timeout === undefined ? FOREVER : toNanos(timeout);
      const what = `wait ${name} ${ns}`;
      if (!this.#advance(what)) this.#set(what, String(ns >= FOREVER - d.now ? FOREVER : d.now + ns), Step.Begun);
      if (this.#entry().state !== Step.Done) {
        const due = BigInt(this.#entry().answer);
        if (d.inbox.some(m => m.name === name)) d.change(this.#lane, this.#step, { tag: 4, what, name });
        else if (d.now < due) this.#rest(due);
        else this.#set(what, "-", Step.Done);
      }
      const got = this.#entry().answer;
      if (got[0] === "!") throw new Failure(got.slice(1));
      return got[0] === "+" ? got.slice(1) : undefined;
    });
  }

  /** Changes the code of a workflow while some of them run. `true` for those that hadn't come this far, and from
   * then on it stays that way. `false` for those that did something else here:
   *
   *     if (await ctx.patched("ask first")) newWay(); else oldWay();
   *
   * Once no workflow from before is left, take out the call and the old way. Don't use the same name twice. */
  patched(name: string): Promise<boolean> {
    return this.#enter(() => {
      const what = `patched ${name}`.toWellFormed();
      const history = this.#desk.lanes[this.#lane].history;
      let at = this.#step;
      while (history[at]?.state === Step.Patched) {
        if (history[at++].what === what) {
          this.#step = at;
          return true;
        }
      }
      // It did something else here, or this branch had ended and what came after it depends on what it said.
      if (at < history.length || this.#past) return false;
      this.#step = at + 1;
      this.#set(what, "", Step.Patched);
      return true;
    });
  }

  /** Signals another workflow, exactly once. `false` if it isn't running. If it was started with a key, say which. */
  send(to: string, name: string, payload: unknown = "", { key = "" }: Key = {}): Promise<boolean> {
    return this.#enter(() => {
      to = withKey(to, key);
      const text = asText(payload);
      const what = `send ${to} ${name} ${text}`.toWellFormed();
      if (!this.#advance(what)) this.#ask(1, to, w => w.text(name).text(text));
      this.#hearFirst();
      return this.#entry().answer === "sent";
    });
  }

  /** Starts another workflow, exactly once, and gives its id. Those with the same `key` run one at a time, and it's in
   * their id. With `after`, it only begins after that many milliseconds. With `pool`, limits for that pool count for it,
   * and not those for its kind. */
  start(name: string, kind: string, input: unknown = "", { key = "", after = 0, pool = "" } = {}): Promise<string> {
    return this.#enter(() => {
      const id = this.#childId(name, kind, key);
      if (!this.#advance(`call ${id} ${kind}`.toWellFormed())) this.#ask(pool ? 8 : after > 0 ? 5 : 2, id, w => {
        w.text(key).text(kind).text(asText(input));
        if (after > 0 || pool) w.u64(after > 0 ? this.#desk.now + toNanos(after) : 0n);
        if (pool) w.text(pool);
      });
      return id;
    });
  }

  /** Before a child's key was in its id, it was called like one without. If that's what's written down, it still is. */
  #childId(name: string, kind: string, key: string): string {
    const old = `${this.id}/${name}`.toWellFormed();
    if (key === "") return old;
    const history = this.#desk.lanes[this.#lane].history;
    let at = this.#step;
    while (history[at]?.state === Step.Patched) at++;
    return history[at]?.what === `call ${old} ${kind}`.toWellFormed() ? old : `@${escaped(key)}//${old}`;
  }

  /** Cancels another workflow, as `Client.cancel` does. `false` if it isn't running. */
  cancel(id: string, { key = "" }: Key = {}): Promise<boolean> {
    return this.#enter(() => {
      id = withKey(id, key);
      if (!this.#advance(`cancel ${id}`)) this.#ask(6, id, () => {});
      this.#hearFirst();
      return this.#entry().answer === "sent";
    });
  }

  /** Waits for a workflow to end. The id that `start` gave has the key in it already. */
  result(id: string, { key = "" }: Key = {}): Promise<Result> {
    return this.#enter(() => this.#result(withKey(id, key)));
  }

  /** The same, but if that one failed, so does this. */
  answer(id: string, { key = "" }: Key = {}): Promise<string> {
    return this.#enter(() => {
      const r = this.#result(withKey(id, key));
      if (r.failed) throw new Failure(r.text, r.data);
      return r.text;
    });
  }

  /** A value that belongs to this workflow's key. */
  get(name: string): Promise<string | undefined> {
    name = name.toWellFormed();
    return this.#enter(() => {
      const got = this.#record(`get ${name}`, () => {
        const v = this.#desk.values.get(name);
        return v === undefined ? "-" : `+${v}`;
      });
      return got[0] === "+" ? got.slice(1) : undefined;
    });
  }

  set(name: string, value: unknown): Promise<void> {
    name = name.toWellFormed();
    return this.#enter(() => {
      const text = asText(value);
      const what = `put ${name} ${text}`;
      if (!this.#advance(what)) this.#desk.change(this.#lane, this.#step, { tag: 10, what, name, value: text });
    });
  }

  /** All values that belong to this workflow's key. */
  values(): Promise<Record<string, string>> {
    return this.#enter(() => {
      const t = splitTexts(this.#record("values", () => joinTexts([...this.#desk.values].flat())));
      const all: [string, string][] = [];
      for (let i = 0; i < t.length; i += 2) all.push([t[i], t[i + 1]]);
      return Object.fromEntries(all);
    });
  }

  remove(name: string): Promise<void> {
    name = name.toWellFormed();
    return this.#enter(() => {
      const what = `remove ${name}`;
      if (!this.#advance(what)) this.#desk.change(this.#lane, this.#step, { tag: 45, what, name });
    });
  }

  /** Removes all values that belong to this workflow's key. */
  clear(): Promise<void> {
    return this.#enter(() => {
      const what = "clear values";
      if (!this.#advance(what)) this.#desk.change(this.#lane, this.#step, { tag: 46, what });
    });
  }

  /** Milliseconds since 1970, the same on every run. */
  now(): Promise<number> {
    return this.#enter(() => Number(this.#record("now", () => String(this.#desk.now / 1000000n))));
  }

  /** At least 0 and less than 1, the same on every run. */
  random(): Promise<number> {
    return this.#enter(() => Number(this.#record("random", () => String(Math.random()))));
  }

  /** An HTTP call that the engine makes, so this process is free meanwhile. It carries an
   * `Idempotency-Key` that's the same on every try. */
  fetch(url: string, options: FetchOptions): Promise<Response> {
    const { method = "GET", headers = {}, body = "", timeout = 30000, mostBytes = 1048576 } = options;
    const once = isNever(options.retry);
    const b = nanos(options.backoff ?? { attempts: 1 });
    return this.#enter(() => {
      const what = `fetch ${method} ${url}`.toWellFormed();
      if (this.#advance(what)) {
        const e = this.#entry();
        if (e.state === Step.Done) return toResponse(e.answer);
        this.#stoppedForGood(e);
        if (e.state === Step.Waiting && this.#desk.now < dueOf(e)) {
          if (this.#cancelled()) {
            // It isn't tried again. The workflow learns what's known about this one, and that it's cancelled
            // when it waits for something else.
            const maybe = e.answer.split(" ")[1].startsWith("+");
            this.#set(what, joinTexts([maybe ? "unsure" : "not sent", CANCELLED]), Step.Done);
            return toResponse(this.#entry().answer);
          }
          this.#halt(How.Suspended, dueOf(e));
        }
      }
      const limit = toNanos(timeout);
      const request = joinTexts([method, url, String(limit), String(mostBytes), body, ...Object.entries(headers).flat()]);
      this.#ask(4, what, w => w.text(request).u64(limit).u8(once ? 0 : 1).u64(b.first).u64(b.factor).u64(b.longest).u64(b.attempts));
    });
  }

  // ---- Side by side

  /** Runs functions side by side, each with a context of its own. While one waits for the engine, the
   * others carry on; `run` steps happen one after another. Gives their answers, or throws the first one's
   * `Failure` or `Interrupted` once all of them ended. */
  async all<T>(branches: ((ctx: Context) => T | Promise<T>)[]): Promise<T[]> {
    return (await this.allSettled(branches)).map(o => {
      if (!o.ok) throw o.error;
      return o.value;
    });
  }

  /** The same, with the errors among the answers. */
  allSettled<T>(branches: ((ctx: Context) => T | Promise<T>)[]): Promise<Settled<T>[]> {
    return this.#enter(async () => {
      const first = this.#split(branches.length);
      const out: Settled<T>[] = [];
      let worst: Stop | undefined;
      let anyKnows = this.#knows;
      for (const [i, branch] of branches.entries()) {
        const [ended, stop, knows] = await this.#branch(first + i, branch);
        if (ended) out.push(ended);
        worst = worse(worst, stop);
        anyKnows ||= knows;
      }
      this.#join(worst, anyKnows, first, branches.length);
      return out;
    });
  }

  /** Runs functions side by side until the first one ends, and gives its answer or throws its error. The others
   * stop where they are, and nothing cleans up after them. A workflow that one of them started or waited for
   * goes on, unless you cancel it. */
  race<T>(branches: ((ctx: Context) => T | Promise<T>)[]): Promise<T> {
    return this.#enter(async () => {
      const first = await this.#contest(`first of ${branches.length}`, () => true, branches);
      if (!first) throw new Misuse("a race needs someone in it");
      if (!first.ok) throw first.error;
      return first.value;
    });
  }

  /** The same, but until the first one ends well. If none of them does, that's `Failure`. */
  any<T>(branches: ((ctx: Context) => T | Promise<T>)[]): Promise<T> {
    return this.#enter(async () => {
      const first = await this.#contest(`first good of ${branches.length}`, o => o.ok, branches);
      if (!first?.ok) throw new Failure("none of them ended well");
      return first.value;
    });
  }

  /** Runs functions side by side until the first one fails, and throws its error. Then the others stop where they
   * are, as in `race`. Otherwise gives everyone's answers. */
  allGood<T>(branches: ((ctx: Context) => T | Promise<T>)[]): Promise<T[]> {
    return this.#enter(async () => {
      const out: T[] = [];
      const bad = await this.#contest(`first bad of ${branches.length}`, o => {
        if (o.ok) out.push(o.value);
        return !o.ok;
      }, branches);
      if (bad && !bad.ok) throw bad.error;
      return out;
    });
  }

  /** Runs branches until `wins` says so, and gives that one. `undefined` if they all ended without. */
  async #contest<T>(what: string, wins: (o: Settled<T>) => boolean, branches: ((ctx: Context) => T | Promise<T>)[]): Promise<Settled<T> | undefined> {
    const first = this.#split(branches.length);
    // Once it's decided, only the winner runs again, to get at its answer.
    const known = this.#desk.lanes[this.#lane].history[this.#step];
    const winner = known?.what === what ? Number(known.answer) : undefined;
    // If they all ended and none of them won, that isn't written down. Running them again shows it.
    if (known?.what.startsWith("first ") && winner === undefined) this.#halt(How.Diverged, BigInt(this.#step + 1));
    let worst: Stop | undefined;
    let anyKnows = this.#knows;
    for (const [i, branch] of branches.entries()) {
      if (winner !== undefined && winner !== i) continue;
      const [ended, stop, knows] = await this.#branch(first + i, branch);
      worst = worse(worst, stop);
      anyKnows ||= knows;
      if (!ended || !wins(ended)) continue;
      this.#record(what, () => String(i));
      this.#join(undefined, knows, first + i, 1);
      return ended;
    }
    this.#join(worst, anyKnows, first, branches.length);
  }

  /** Gives the number of the first branch's lane. */
  #split(count: number): number {
    const what = `split ${count}`;
    if (!this.#advance(what)) this.#desk.change(this.#lane, this.#step, { tag: 8, what, count });
    return Number(this.#entry().answer);
  }

  async #branch<T>(lane: number, branch: (ctx: Context) => T | Promise<T>): Promise<[Settled<T> | undefined, Stop | undefined, boolean]> {
    const d = this.#desk;
    const own = new Context(d, lane, this.#knows, this.#past || d.lanes[this.#lane].history.length > this.#step);
    const ended = await own.attempt(branch);
    this.#alive();
    const stop = d.stop;
    d.stop = undefined;
    return [ended, stop, own.#knows];
  }

  /** What comes next depends on everything that these lanes did. */
  #join(stop: Stop | undefined, knows: boolean, first: number, count: number) {
    if (stop) this.#halt(stop.how, stop.detail);
    this.#knows = knows;
    const { lanes } = this.#desk;
    const own = lanes[this.#lane];
    for (const l of lanes.slice(first, first + count)) own.last = Math.max(own.last, l.last);
  }

  /** @internal Runs `act` until it ends, or has to stop. */
  attempt<T>(act: (ctx: Context) => T | Promise<T>): Promise<Settled<T> | undefined> {
    return new Promise((done, broken) => {
      this.#stopped = () => done(undefined);
      const ended = (out: Settled<T>) => {
        if (this.#over) return;
        this.#over = true;
        if (this.#busy) broken(new Misuse("it ended while a step was still going: `await` every step"));
        else done(out);
      };
      const threw = (error: unknown) => {
        if (error instanceof Failure || error instanceof Interrupted) return ended({ ok: false, error });
        if (this.#over) return;
        this.#over = true;
        broken(error);
      };
      try {
        const value = act(this);
        Promise.resolve(value).then(value => ended({ ok: true, value }), threw);
      } catch (e) {
        threw(e);
      }
    });
  }

  // ---- Inside

  /** Every step goes through here. If it has to stop, it never settles. */
  async #enter<T>(step: () => T | Promise<T>): Promise<Awaited<T>> {
    if (this.#over || this.#run !== this.#desk.run) return never();
    if (this.#busy) throw new Misuse("one step at a time: `await` each one, and use `ctx.all` for steps side by side");
    this.#busy = true;
    try {
      return await step();
    } catch (e) {
      if (!(e instanceof Halted)) throw e;
      this.#over = true;
      this.#stopped();
      return never();
    } finally {
      this.#busy = false;
    }
  }

  /** After waiting for someone else's code: the run may be over. */
  #alive() {
    if (this.#over || this.#run !== this.#desk.run) throw new Halted();
  }

  #halt(how: number, detail = 0n): never {
    this.#desk.stop = { how, detail };
    throw new Halted();
  }

  #cancelled(): boolean {
    return this.#desk.cancelled && !this.#knows;
  }

  /** Tells the workflow that it's cancelled, instead of waiting. Only once, so it can wait while it cleans up. */
  #giveIn(what: string): never {
    this.#set(what, CANCELLED, Step.Cancelled);
    this.#knows = true;
    throw new Cancelled(CANCELLED);
  }

  /** Has nothing to do before then. */
  #rest(until: bigint): never {
    if (this.#cancelled()) this.#giveIn(this.#entry().what);
    this.#halt(How.Suspended, until);
  }

  /** Another engine was asked, and hasn't answered yet. Being cancelled changes nothing about that. */
  #hearFirst() {
    if (this.#entry().state === Step.Posted) this.#halt(How.Suspended, FOREVER);
  }

  #entry(): Entry {
    return this.#desk.lanes[this.#lane].history[this.#step - 1];
  }

  #key(): string {
    return this.#lane === 0 ? `${this.id}#${this.#step}` : `${this.id}#${this.#lane}.${this.#step}`;
  }

  /** Moves to the next step. `true` if it has been here before. */
  #advance(what: string): boolean {
    const history = this.#desk.lanes[this.#lane].history;
    this.#step++;
    // The code doesn't ask for these changes any more.
    while (history[this.#step - 1]?.state === Step.Patched) this.#step++;
    const e = history[this.#step - 1];
    if (!e) return false;
    if (e.what !== what) this.#halt(How.Diverged, BigInt(this.#step));
    if (e.state === Step.Cancelled) {
      this.#knows = true;
      throw new Cancelled(CANCELLED);
    }
    return true;
  }

  #set(what: string, answer: string, state: number) {
    this.#desk.change(this.#lane, this.#step, { tag: 3, what, answer, state });
  }

  #record(what: string, first: () => string): string {
    if (!this.#advance(what)) this.#set(what, first(), Step.Done);
    return this.#entry().answer;
  }

  #ask(tag: number, what: string, rest: (w: Writer) => void): never {
    this.#desk.asked++;
    rest(this.#desk.line.asks.entry(tag, this.#lane, this.#step, what));
    this.#halt(How.Suspended, FOREVER);
  }

  #result(id: string): Result {
    if (!this.#advance(`result ${id}`)) this.#ask(this.#cancelled() ? 7 : 3, id, () => {});
    if (this.#entry().state === Step.Posted) this.#rest(FOREVER);
    const got = this.#entry().answer;
    if (got[0] === "+") return { failed: false, text: got.slice(1) };
    const why = toFailure(got[0] === "-" ? got.slice(1) : "no such workflow");
    return { failed: true, text: why.message, ...(why.data && { data: why.data }) };
  }

  /** Nothing may reach the outside before everything that led to it is on disk. */
  #settle() {
    if (this.#desk.lanes[this.#lane].last > this.#desk.saved) this.#halt(How.Saving);
  }

  #untilDue(e: Entry) {
    if (this.#desk.now < dueOf(e)) this.#rest(dueOf(e));
  }

  #stoppedForGood(e: Entry) {
    if (e.state === Step.Lost) throw new Interrupted(`interrupted at step ${this.#step}`);
    if (e.state === Step.Failed) throw toFailure(e.answer);
  }

  /** The recorded answer, or `undefined` to do it now. */
  #begin(what: string, once: boolean): string | undefined {
    if (this.#advance(what)) {
      const e = this.#entry();
      if (e.state === Step.Done) return e.answer;
      this.#stoppedForGood(e);
      if (e.state === Step.Away) this.#halt(How.Suspended, FOREVER);
      if (e.state === Step.Asked) this.#halt(How.Diverged, BigInt(this.#step));
      if (e.state === Step.Begun) {
        this.#settle();
        if (!once || e.fresh) {
          e.fresh = false;
          return undefined;
        }
        this.#set(what, "", Step.Lost);
        throw new Interrupted(`interrupted at step ${this.#step}`);
      }
      this.#untilDue(e);
    }
    if (once) {
      this.#set(what, "", Step.Begun);
      this.#entry().fresh = true;
    }
    this.#settle();
    return undefined;
  }

  #again(what: string, why: string, b: Nanos, kind: string): never {
    const d = this.#desk;
    const tries = 1n + (this.#entry()?.tries ?? 0n);
    if (tries >= b.attempts) this.#giveUp(what, why);
    if (this.#cancelled()) this.#giveIn(what);
    const wait = waitAfter(b, tries, `${this.id}#${this.#lane}.${this.#step}`);
    const due = wait > FOREVER - d.now ? FOREVER : d.now + wait;
    // Or a mistake in the code would be tried for ever, and nobody would know.
    console.error(`clot: ${this.#key()} ${what}, attempt ${tries}: ${kind}: ${why}. Again in ${(Number(wait) / 1e9).toFixed(1)} s`);
    d.change(this.#lane, this.#step, { tag: 13, what, answer: `${due} -${why}`, tries });
    this.#halt(How.Suspended, due);
  }

  #giveUp(what: string, why: string): never {
    this.#set(what, why, Step.Failed);
    throw toFailure(why);
  }
}

// ---- Values

type Nanos = { first: bigint; factor: bigint; longest: bigint; attempts: bigint };

/** Longer than this, and a step isn't worth waiting for. In a branch it's not even that, because the others are waiting too. */
const MOMENT = 5;

/** Whether it settles within a moment. */
function isSoon(value: Promise<unknown>, patient: boolean): Promise<boolean> {
  return new Promise(done => {
    const timer = patient ? setTimeout(done, MOMENT, false) : undefined;
    const next = patient ? undefined : setImmediate(done, false);
    const settled = () => (clearTimeout(timer), clearImmediate(next), done(true));
    value.then(settled, settled);
  });
}

function isNever(retry: Retry): boolean {
  if (retry !== "safe" && retry !== "never") throw new Misuse('retry has to be "safe" or "never"');
  return retry === "never";
}

function toNanos(ms: number): bigint {
  return BigInt(Math.round(ms * 1000)) * 1000n;
}

function nanos({ first = 100, factor = 2, longest = 60000, attempts }: Backoff = {}): Nanos {
  return { first: toNanos(first), factor: BigInt(Math.trunc(factor)), longest: toNanos(longest), attempts: attempts === undefined || attempts === Infinity ? 2n ** 64n - 1n : BigInt(attempts) };
}

const USUAL = nanos();

/** When a step that failed is due again. */
function dueOf(e: Entry): bigint {
  return BigInt(e.answer.split(" ")[0]);
}

function least(a: bigint, b: bigint): bigint {
  return a < b ? a : b;
}

/** Which key a workflow was started with, if any. */
export type Key = { key?: string };

/** The first `/` is where the key ends, so it can't have one itself. */
function escaped(key: string): string {
  return key.toWellFormed().replaceAll("%", "%25").replaceAll("/", "%2F");
}

/** What the workflow `id` of `key` is called everywhere. The key may be in there already. */
function withKey(id: string, key: string): string {
  id = id.toWellFormed();
  const its = `@${escaped(key)}/`;
  return key === "" || id.startsWith(its) ? id : its + id;
}

function waitAfter(b: Nanos, n: bigint, key: string): bigint {
  const longest = b.longest < 0n ? 0n : b.longest;
  const factor = least(b.factor, 1000000n);
  let ns = least(b.first < 0n ? 0n : b.first, longest);
  for (let i = 1n; i < n; i++) {
    if (ns === 0n || factor <= 1n || ns >= longest) break;
    ns = ns > longest / factor ? longest : ns * factor;
  }
  return ns - (BigInt(crc32c(utf8.encode(`${key} ${n}`))) % (ns / 2n + 1n));
}

/** Which of two stops the whole run ends with. */
function worse(a: Stop | undefined, b: Stop | undefined): Stop | undefined {
  if (!a || !b) return a ?? b;
  for (const how of [How.Diverged, How.Saving]) {
    if (a.how === how) return a;
    if (b.how === how) return b;
  }
  return b.detail < a.detail ? b : a;
}

/** Text goes as it is, and anything else as JSON. */
function asText(value: unknown): string {
  return typeof value === "string" ? value.toWellFormed() : asJson(value);
}

/** A failure as one text. Most have no data, and then it's just the reason. */
function fromFailure(e: Failure, reason: string): string {
  return e.data || reason.startsWith(HAS_DATA) ? `${HAS_DATA}${utf8.encode(reason).length}:${reason}${e.data}` : reason;
}

function toFailure(text: string): Failure {
  const colon = text.indexOf(":");
  const bytes = utf8.encode(text.slice(colon + 1));
  const size = /^\d+$/.test(text.slice(1, colon)) ? Number(text.slice(1, colon)) : Infinity;
  if (!text.startsWith(HAS_DATA) || size > bytes.length || (bytes[size] & 0xc0) === 0x80) return new Failure(text);
  return new Failure(text8.decode(bytes.subarray(0, size)), text8.decode(bytes.subarray(size)));
}

function asJson(value: unknown): string {
  return JSON.stringify(value) ?? "null";
}

// ---- Bytes

const utf8 = new TextEncoder();
const text8 = new TextDecoder("utf-8", { ignoreBOM: true });

function joinTexts(texts: string[]): string {
  return texts.map(t => t.toWellFormed()).map(t => `${utf8.encode(t).length}:${t}`).join("");
}

function splitTexts(joined: string): string[] {
  const data = utf8.encode(joined);
  const t: string[] = [];
  for (let at = 0; at < data.length; ) {
    const from = data.indexOf(58, at) + 1;
    const to = from + Number(text8.decode(data.subarray(at, from - 1)));
    t.push(text8.decode(data.subarray(from, to)));
    at = to;
  }
  return t;
}

function toResponse(joined: string): Response {
  const t = splitTexts(joined);
  if (t[0] === "got") return { kind: "got", status: Number(t[1]), body: t[2] };
  if (t[0] === "other") return { kind: "other", status: Number(t[1]) };
  return { kind: t[0] as "not sent" | "unsure", reason: t[1] };
}

const table = Uint32Array.from({ length: 256 }, (_, n) => {
  for (let i = 0; i < 8; i++) n = (n >>> 1) ^ (n & 1 ? 0x82f63b78 : 0);
  return n >>> 0;
});

function crc32c(data: Uint8Array): number {
  let c = 0xffffffff;
  for (const b of data) c = table[(c ^ b) & 255] ^ (c >>> 8);
  return (c ^ 0xffffffff) >>> 0;
}

/** Grows as needed, and is used again and again: new buffers cost more than what goes into them. */
class Writer {
  at = 0;
  #data = Buffer.allocUnsafeSlow(4096);

  clear() {
    // One big answer shouldn't keep its memory.
    if (this.#data.length > 1048576) this.#data = Buffer.allocUnsafeSlow(4096);
    this.at = 0;
    return this;
  }
  #room(n: number): Buffer {
    if (this.at + n > this.#data.length) {
      const more = Buffer.allocUnsafeSlow(Math.max(this.#data.length * 2, this.at + n));
      this.#data.copy(more, 0, 0, this.at);
      this.#data = more;
    }
    return this.#data;
  }
  u8(n: number) {
    this.#room(1)[this.at++] = n;
    return this;
  }
  u32(n: number) {
    this.#room(4);
    this.set32(this.at, n);
    this.at += 4;
    return this;
  }
  set32(at: number, n: number) {
    const d = this.#data;
    d[at] = n;
    d[at + 1] = n >>> 8;
    d[at + 2] = n >>> 16;
    d[at + 3] = n >>> 24;
  }
  u64(n: bigint) {
    if (n === 0n) return this.u32(0).u32(0);
    this.at = this.#room(8).writeBigUInt64LE(n, this.at);
    return this;
  }
  text(s: string) {
    const d = this.#room(4 + s.length * 3);
    const from = this.at + 4;
    let i = 0;
    // Most texts are short and plain, and then this is faster than asking the encoder.
    if (s.length <= 64) for (let c: number; i < s.length && (c = s.charCodeAt(i)) < 128; i++) d[from + i] = c;
    const size = i === s.length ? i : d.write(s, from, "utf8");
    this.set32(this.at, size);
    this.at = from + size;
    return this;
  }
  entry(tag: number, lane: number, step: number, what: string) {
    return this.u8(tag).u64(0n).u32(lane).u32(step).text(what);
  }
  append(w: Writer) {
    w.#data.copy(this.#room(w.at), this.at, 0, w.at);
    this.at += w.at;
    return this;
  }
  done(): Uint8Array {
    return this.#data.subarray(0, this.at);
  }
}

/** What one connection to the engine needs. It has one job at a time, so each can have one of these. */
class Line {
  /** The records since the last reply. */
  pending = new Writer();
  asks = new Writer();
  reply = new Writer();
  /** The workflow it's running. */
  now: Desk | undefined;
  /** Workflows that the engine asked to keep. */
  desks = new Map<number, Desk>();
  #ahead: bigint | undefined;
  #sent = 0n;
  #read = 0;
  #tickets = 0;
  #away = new Map<number, { told: boolean; end?: Uint8Array }>();
  #untold: number[] = [];
  /** Sends something that isn't an answer to a job. */
  say: (data: Uint8Array) => void = () => {};
  /** Called when the number of steps that go on outside of a run has changed. */
  changed: (by: number) => void = () => {};

  /** How many steps go on outside of a run. */
  get away(): number {
    return this.#away.size;
  }

  /** Gives a number to a step that goes on outside of the run. */
  leave(): number {
    this.#away.set(++this.#tickets, { told: false });
    this.#untold.push(this.#tickets);
    this.changed(1);
    return this.#tickets;
  }

  /** The engine has the answer in which these steps were handed over. So now it can hear how they end. */
  told() {
    if (!this.#untold.length) return;
    for (const ticket of this.#untold.splice(0)) {
      const a = this.#away.get(ticket)!;
      a.told = true;
      if (a.end) this.#close(ticket, a.end);
    }
  }

  /** Only the first one counts: a step can still end after it took too long. */
  ended(ticket: number, how: number, text: string, from: number) {
    const a = this.#away.get(ticket);
    if (!a || a.end) return;
    const w = new Writer().u32(0).u8(4).u64(BigInt(ticket)).u8(how).text(text).u64(this.at(from)).u64(this.at(performance.now()));
    w.set32(0, w.at - 4);
    a.end = Buffer.from(w.done());
    if (a.told) this.#close(ticket, a.end);
  }

  #close(ticket: number, end: Uint8Array) {
    this.#away.delete(ticket);
    this.say(end);
    this.changed(-1);
  }

  /** A job says when it was sent, but it may have waited here behind others, and steps take time too. Without counting
   * that, a sleep after them would end too soon. The job that waited least knows best. */
  hear(sent: bigint) {
    const read = performance.now();
    const fresh = sent - toNanos(read);
    // Clocks don't run at exactly the same speed, so what was known only holds for a while.
    const known = this.#ahead === undefined ? fresh : this.#ahead - toNanos((read - this.#read) / 4096);
    // Jobs come in order, so if this was sent earlier than the last one, the engine's clock was set back.
    this.#ahead = sent < this.#sent || fresh > known ? fresh : known;
    [this.#sent, this.#read] = [sent, read];
  }

  /** What time it was at the engine when `performance.now()` was `ms` here. */
  at(ms: number): bigint {
    return toNanos(ms) + (this.#ahead ?? 0n);
  }
}

class Reader {
  at: number;
  #data: Buffer;
  #end: number;
  constructor(data: Buffer, at: number, end: number) {
    [this.#data, this.at, this.#end] = [data, at, end];
  }
  get left() {
    return this.#end - this.at;
  }
  u8() {
    return this.#data[this.at++];
  }
  u32() {
    return this.#data.readUInt32LE((this.at += 4) - 4);
  }
  u64() {
    return this.#data.readBigUInt64LE((this.at += 8) - 8);
  }
  text() {
    const n = this.u32();
    return n === 0 ? "" : this.#data.toString("utf8", this.at, (this.at += n));
  }
  places() {
    const out: [number, number][] = [];
    for (let n = this.u32(); n > 0; n--) out.push([this.u32(), this.u32()]);
    return out;
  }
}

function unpack(r: Reader, line: Line): Desk {
  const d = new Desk(line);
  const fresh = r.places();
  const unsaved = r.places();
  if (r.u8() !== 1) throw new Error("a job starts with its workflow");
  [d.id, d.key, d.kind, d.input] = [r.text(), r.text(), r.text(), r.text()];
  while (r.left > 0) {
    const tag = r.u8();
    if (tag === 2 || tag === 12) {
      r.u64();
      d.inbox.push({ name: r.text(), payload: r.text(), bad: tag === 12 });
    } else if (tag === 11) {
      r.text();
      d.values.set(r.text(), r.text());
    } else if (tag === 16) {
      r.u64();
      d.cancelled = true;
    } else if (tag === 57) {
      r.u64();
      d.trace = r.text();
    } else {
      r.u64();
      const [lane, step, what] = [r.u32(), r.u32(), r.text()];
      if (tag === 3) d.apply(lane, step, { tag, what, answer: r.text(), state: r.u8() });
      else if (tag === 8) d.apply(lane, step, { tag, what, count: r.u32() });
      else if (tag === 13) d.apply(lane, step, { tag, what, answer: r.text(), tries: r.u64() });
      else throw new Error(`record ${tag} is new to this version`);
    }
  }
  for (const l of d.lanes) l.last = 0;
  for (const [lane] of unsaved) d.lanes[lane].last = d.count + 1;
  for (const [lane, step] of fresh) d.lanes[lane].history[step - 1].fresh = true;
  return d;
}

async function runJob(r: Reader, line: Line, workflows: Record<string, Workflow>): Promise<Uint8Array> {
  r.u64();
  line.pending.clear();
  line.asks.clear();
  const place = r.u32();
  line.hear(r.u64());
  const carryOn = r.u8();
  let d: Desk;
  if (carryOn) {
    d = line.desks.get(place)!;
    [d.asked, d.stop] = [0, undefined];
    // The job before may have said that some lanes weren't saved. That's over, even if nothing was added since.
    for (const l of d.lanes) l.last = 0;
  } else {
    d = unpack(r, line);
    if (place !== NOWHERE) line.desks.set(place, d);
  }
  line.now = d;
  d.saved = d.count;
  d.run++;
  let [status, text] = [3, ""];
  try {
    if (!Object.hasOwn(workflows, d.kind)) throw new Error(`no workflow called ${JSON.stringify(d.kind)}`);
    const ended = await new Context(d).attempt(ctx => workflows[d.kind](ctx, d.input));
    if (ended) [status, text] = ended.ok ? [0, ended.value === undefined ? "" : asText(ended.value)] : [1, ended.error instanceof Failure ? fromFailure(ended.error, ended.error.message.toWellFormed()) : ended.error.message.toWellFormed()];
  } catch (e) {
    // A mistake in the code. Set aside, so that it can be fixed and tried again.
    console.error(e);
    [status, text, d.stop] = [2, (e instanceof Misuse ? e.message : String(e)).toWellFormed(), undefined];
  }
  // Whatever is still going on belongs to a run that's over.
  d.run++;
  return d.reply(status, text);
}

function say(data: Uint8Array) {
  while (data.length > 0) {
    try {
      data = data.subarray(writeSync(1, data));
    } catch (e) {
      const { code } = e as NodeJS.ErrnoException;
      // The engine is gone, and it has all that matters.
      if (code === "EPIPE") process.exit(0);
      if (code !== "EAGAIN") throw e;
      Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, 1);
    }
  }
}

export type ServeOptions = {
  /** Which version of the code this is, for example its commit. If it isn't given, it's `CLOT_VERSION`. A workflow stays with
   * the version that it began on, so give it another name whenever the workflows change. */
  version?: string;
};

/** How a worker says that it's here, which version of the workflows it has, and which workflows. */
function helloOf(version: string | undefined, workflows: string[]): Uint8Array {
  version ??= process.env.CLOT_VERSION ?? "";
  const name = utf8.encode(version);
  if (name.length > 200 || name.some(b => b < 33 || b === 127)) throw new Error(`"${version}" can't be a version: at most 200 bytes, without spaces`);
  if (!workflows.length || workflows.length > 10000) throw new Error("a worker needs at least one workflow, and at most 10000");
  const parts = [Buffer.from("ELLO"), u32(name.length), Buffer.from(name), u32(workflows.length)];
  for (const kind of workflows) parts.push(u32(Buffer.byteLength(kind)), Buffer.from(kind));
  // It doesn't say which signals there are.
  parts.push(u32(0xffffffff));
  const all = Buffer.concat(parts);
  if (all.length > 1 << 20) throw new Error("the names of these workflows are too long");
  return all;
}

function u32(n: number): Buffer {
  const b = Buffer.alloc(4);
  b.writeUInt32LE(n);
  return b;
}

/** Runs workflows for the engine that started this program, until it goes away. */
export async function serve(workflows: Record<string, Workflow>, options: ServeOptions = {}): Promise<void> {
  const hello = helloOf(options.version, Object.keys(workflows));
  // Anything else that prints would garble what the engine hears, so that goes to stderr.
  process.stdout.write = process.stderr.write.bind(process.stderr) as typeof process.stdout.write;
  // Bun's console doesn't go through there.
  console.log = console.info = console.debug = console.error;
  say(hello);
  const line = new Line();
  line.say = say;
  let have: Buffer = Buffer.alloc(0);
  for await (const chunk of process.stdin) {
    have = have.length ? Buffer.concat([have, chunk]) : chunk;
    let at = 0;
    while (have.length - at >= 4) {
      const end = at + 4 + have.readUInt32LE(at);
      if (have.length < end) break;
      // Before the next one starts, because that might be the last thing this process does.
      say(await runJob(new Reader(have, at + 4, end), line, workflows));
      line.told();
      at = end;
    }
    have = have.subarray(at);
  }
  // A step that never settles can't keep it, but a timer or a socket could.
  process.exit(0);
}

const PROTOCOL = "clot-worker-1";
/** Instead of a length: "still here", and "I won't start on anything I haven't answered". */
const HERE = Buffer.alloc(4);
const GOODBYE = Buffer.alloc(4, 255);

const PRIME = [0x9e3779b185ebca87n, 0xc2b2ae3d27d4eb4fn, 0x165667b19e3779f9n, 0x85ebca77c2b2ae63n, 0x27d4eb2f165667c5n];
const low64 = (n: bigint) => BigInt.asUintN(64, n);
const turn = (n: bigint, by: bigint) => low64(n << by) | (n >> (64n - by));

/** XXH64. */
function hash(b: Buffer, seed: bigint): bigint {
  const round = (sum: bigint, v: bigint) => low64(turn(low64(sum + v * PRIME[1]), 31n) * PRIME[0]);
  let [h, at] = [low64(seed + PRIME[4]), 0];
  if (b.length >= 32) {
    const v = [seed + PRIME[0] + PRIME[1], seed + PRIME[1], seed, seed - PRIME[0]].map(low64);
    for (; at + 32 <= b.length; at += 32) for (let i = 0; i < 4; i++) v[i] = round(v[i], b.readBigUInt64LE(at + 8 * i));
    h = low64(turn(v[0], 1n) + turn(v[1], 7n) + turn(v[2], 12n) + turn(v[3], 18n));
    for (const n of v) h = low64((h ^ round(0n, n)) * PRIME[0] + PRIME[3]);
  }
  h = low64(h + BigInt(b.length));
  for (; at + 8 <= b.length; at += 8) h = low64(turn(h ^ round(0n, b.readBigUInt64LE(at)), 27n) * PRIME[0] + PRIME[3]);
  if (at + 4 <= b.length) {
    h = low64(turn(h ^ low64(BigInt(b.readUInt32LE(at)) * PRIME[0]), 23n) * PRIME[1] + PRIME[2]);
    at += 4;
  }
  for (; at < b.length; at++) h = low64(turn(h ^ low64(BigInt(b[at]) * PRIME[4]), 11n) * PRIME[0]);
  h = low64((h ^ (h >> 33n)) * PRIME[1]);
  h = low64((h ^ (h >> 29n)) * PRIME[2]);
  return h ^ (h >> 32n);
}

/** Which engine has it, if there are several. This only saves a detour: whichever machine is asked knows where to go. */
export function homeOf(path: string[], key: string | undefined, engines: number): number {
  const withKey = (k: string) => `@${k.replace(/%/g, "%25").replace(/\//g, "%2F")}`;
  const own = path[0] === "keys" ? withKey(path[1]) : key && !path[1].startsWith(`${withKey(key)}/`) ? withKey(key) : path[1].split("/")[0];
  return Number(hash(Buffer.from(own), 1n) % BigInt(engines));
}

/** Where the engine is. Any machine of a cluster says which one leads. If there are several engines, each has its own leader. */
class Where {
  all: string[];
  /** For each engine, where it was last. */
  ats: string[] = [];
  #headers: Record<string, string>;
  #looks = new Map<string, { when: number; gone: Promise<boolean>; was?: boolean }>();
  constructor(urls: string | string[], token?: string) {
    this.#headers = token ? { Authorization: `Bearer ${token}` } : {};
    this.all = [urls].flat().map(u => new URL(u).href.replace(/\/+$/, ""));
    for (const u of this.all) if (!/^https?:/.test(u)) throw new TypeError(`${u} isn't the address of an engine`);
    if (!this.all.length) throw new TypeError("there's no address");
  }
  at(engine = 0): string {
    return this.ats[engine] ?? this.all[0];
  }
  /** Whether the machine at `at` is gone while another one works. One that lost its power never closes a connection, so
   * whoever hears nothing asks this. A slow one still says that it's there,
   * and it gets enough time for that from the other side of the world. */
  gone(at: string, engine = 0): Promise<boolean> {
    if (this.all.length < 2) return Promise.resolve(false);
    let look = this.#looks.get(`${engine} ${at}`);
    if (!look || performance.now() - look.when > 1000) {
      const now = { when: performance.now(), gone: this.#look(at, engine), was: look?.was };
      now.gone = now.gone.then(gone => (now.was = gone));
      this.#looks.set(`${engine} ${at}`, (look = now));
    }
    return look.gone;
  }
  async #look(at: string, engine: number): Promise<boolean> {
    const ask = async (url: string): Promise<{ leader?: unknown } | undefined> => {
      try {
        const r = await fetch(`${url}/health${engine ? `?engine=${engine}` : ""}`, { headers: this.#headers, keepalive: false, redirect: "manual", signal: AbortSignal.timeout(2000) });
        return ((await r.json().catch(() => undefined)) as { leader?: unknown } | null | undefined) ?? {};
      } catch {}
    };
    if (await ask(at)) return false;
    return (await Promise.all(this.all.filter(u => u !== at).map(ask))).some(said => said?.leader);
  }
  /** Where to try after `at`. Without an `engine`, nobody remembers it. A machine that was gone just now is left out, because it
   * takes seconds to find that out again. */
  next(at: string, engine?: number): string {
    // Someone else may have found it meanwhile.
    if (engine !== undefined && this.at(engine) !== at) return this.at(engine);
    const first = this.all.indexOf(at) + 1;
    const others = [...this.all.slice(first), ...this.all.slice(0, first)].filter(u => u !== at);
    const isGone = (look?: { when: number; was?: boolean }) => look?.was && performance.now() - look.when < 10000;
    const next = others.find(u => !isGone(this.#looks.get(`${engine ?? 0} ${u}`))) ?? others[0] ?? at;
    if (engine !== undefined) this.ats[engine] = next;
    return next;
  }
  /** After `at` has said to go to `to` for `target`. Gives where that is, and what to ask for there: another machine may need to know what
   * this one said. The token goes along, so never to an unsafe place. */
  follow(at: string, to: string | null | undefined, target: string, engine?: number): [string, string] | undefined {
    const path = target.split("?")[0];
    const its = to?.split("?")[0] ?? "";
    if (!to || !its.endsWith(path) || !/^https?:/.test(to) || (at.startsWith("https:") && !to.startsWith("https:"))) return;
    const base = its.slice(0, its.length - path.length);
    if (engine !== undefined) this.ats[engine] = base;
    return [base, to.slice(base.length)];
  }
}

export type ConnectOptions = ServeOptions & {
  /** What the engine has as `CLOT_TOKEN`. */
  token?: string;
  /** How many workflows to run at once, each over its own connection. More than one helps if they wait
   * inside `run` steps. But if one crashes this process, the engine can't tell which one it was. */
  atOnce?: number;
  /** How many workflows each connection can have at once, including those whose slow steps go on here. The next ones go to whoever
   * has room first. Usually that's 1000, of which 256 can be waiting. */
  ahead?: number;
};

/** Runs workflows for an engine somewhere else, until this program is told to stop.
 *
 * For a cluster, give the addresses of all its machines. It connects again whenever the connection breaks. It only throws if the engine says no. On SIGTERM and
 * SIGINT it finishes the steps it's on, and then exits.
 *
 * Workers with a new `version` only get new workflows after `Client.promote`. The old ones have to stay until
 * `Client.versions` says that nothing of theirs is unfinished. */
export async function connect(workflows: Record<string, Workflow>, url: string | string[] = "http://127.0.0.1:7878", options: ConnectOptions = {}): Promise<never> {
  new Where(url);
  const life: Life = { leaving: false, watched: false, wake: new Set(), hello: helloOf(options.version, Object.keys(workflows)), ahead: options.ahead, engines: 0 };
  const leave = () => {
    life.leaving = true;
    for (const w of life.wake) w();
  };
  process.once("SIGTERM", leave).once("SIGINT", leave);
  const token = options.token ?? process.env.CLOT_TOKEN ?? "";
  try {
    await new Promise<void>((done, broken) => {
      let open = 0;
      const more = (engine: number) => {
        open++;
        stay(new Where(url, token), token, workflows, life, engine).then(() => --open || done(), broken);
      };
      // Each engine only has some of the workflows, so it needs connections to all of them.
      life.spread = engines => {
        for (; life.engines < engines; life.engines++) for (let i = 0; i < (options.atOnce ?? 1); i++) more(life.engines);
      };
      life.spread(1);
    });
  } catch (e) {
    leave();
    throw e;
  }
  process.exit(0);
}

type Life = { leaving: boolean; watched: boolean; wake: Set<() => void>; hello: Uint8Array; ahead?: number; tally?: Tally; engines: number; spread?: (engines: number) => void };

/** What the connections of a function do. `last` is when one of them last did something. */
type Tally = { busy: number; jobs: number; last: number; met: boolean };

/** Keeps one connection. */
async function stay(where: Where, token: string, workflows: Record<string, Workflow>, life: Life, engine = 0) {
  // Leaders of a cluster come and go within half a second, and whatever they have waits for workers.
  const [first, grows, longest] = where.all.length > 1 ? [50, 1.5, 500] : [100, 2, 5000];
  let pause = first;
  while (!life.leaving) {
    let met = 0;
    const url = where.at(engine);
    const at = new URL(url);
    try {
      const to = await visit(where, token, workflows, life, engine, () => (met = Date.now()));
      // Unless it's sent back and forth, it can go there at once.
      if (to && where.follow(url, to, "/worker", engine) && pause < 400) {
        pause *= 2;
        continue;
      }
    } catch (e) {
      if (e instanceof Refused) throw e;
      if (life.leaving) return;
      console.error(`clot: ${at.host}: ${(e as Error).message}. Connecting again`);
      where.next(url, engine);
    }
    // They shouldn't all come back at the same moment.
    // One that worked for a while says nothing about the next.
    pause = met && Date.now() - met > 1000 ? first : Math.min(pause * grows, longest);
    await new Promise<void>(done => {
      const over = () => (clearTimeout(timer), life.wake.delete(over), done());
      const timer = setTimeout(over, pause * (0.5 + Math.random() / 2));
      life.wake.add(over);
    });
  }
}

/** One connection, from beginning to end. Gives where to go instead, if it's told to. */
function visit(where: Where, token: string, workflows: Record<string, Workflow>, life: Life, engine = 0, met?: () => void): Promise<string | undefined> {
  const from = where.at(engine);
  const at = new URL(from);
  return new Promise((done, broken) => {
    const secure = at.protocol === "https:";
    const host = at.hostname.replace(/^\[|\]$/g, "");
    const port = Number(at.port) || (secure ? 443 : 80);
    const socket = secure ? tls.connect({ host, port, servername: net.isIP(host) ? undefined : host }) : net.connect({ host, port });
    socket.setNoDelay(true);
    const line = new Line();
    let have: Buffer = Buffer.alloc(0);
    let [open, busy, left, heard] = [false, false, false, Date.now()];
    const end = (why?: Error, to?: string) => {
      clearInterval(beat);
      life.wake.delete(leave);
      if (life.tally) life.tally.busy -= line.away;
      [line.say, line.changed] = [() => {}, () => {}];
      socket.destroy();
      // Whatever it's still doing can't tell anyone any more.
      for (const d of [line.now, ...line.desks.values()]) if (d) d.run++;
      if (why) broken(why);
      else done(to);
    };
    const leave = () => {
      if (busy || left) return;
      if (!open) return end();
      // The engine gives the rest to others, but it still wants to hear how the steps end that go on here.
      left = true;
      socket.write(GOODBYE);
      if (!line.away) close();
    };
    const close = () => {
      // The engine hangs up. If we did, it might not get the last answers.
      socket.end();
      setTimeout(end, 2000);
    };
    line.say = data => void socket.write(data);
    line.changed = by => {
      if (life.tally) [life.tally.busy, life.tally.last] = [life.tally.busy + by, performance.now()];
      if (left && !line.away) close();
    };
    life.wake.add(leave);
    // In a cluster another machine takes over in less than a second, so then it looks more often.
    const often = where.all.length > 1 ? 1000 : 5000;
    const beat = setInterval(async () => {
      const silent = Date.now() - heard;
      if (silent > 20000 && !busy) return end(new Error("it's gone silent"));
      if (open && (!left || line.away)) socket.write(HERE);
      if (silent > 1.2 * often && !busy && (await where.gone(from, engine)) && Date.now() - heard > silent && !busy) end(new Error("it's gone"));
    }, often);
    const work = async () => {
      if (busy) return;
      busy = true;
      let at = 0;
      while (have.length - at >= 4) {
        const size = have.readUInt32LE(at);
        const to = at + 4 + size;
        if (have.length < to) break;
        if (size > 0) {
          if (life.leaving) break;
          if (life.tally) life.tally.busy++;
          const out = await runJob(new Reader(have, at + 4, to), line, workflows);
          if (life.tally) [life.tally.busy, life.tally.jobs, life.tally.last] = [life.tally.busy - 1, life.tally.jobs + 1, performance.now()];
          if (socket.destroyed) return;
          // It keeps what it's given, and the next job writes over this one's.
          socket.write(Buffer.from(out));
          line.told();
        }
        at = to;
      }
      have = have.subarray(at);
      [busy, heard] = [false, Date.now()];
      if (life.leaving) leave();
    };
    const greet = () => {
      const stop = have.indexOf("\r\n\r\n");
      if (stop < 0) return have.length > 65536 ? end(new Error("that's not an engine")) : undefined;
      const [first, ...headers] = have.toString("latin1", 0, stop).split("\r\n");
      const status = Number(first.split(" ")[1]);
      if (status !== 101) {
        const why = have.toString("utf8", stop + 4);
        if (status === 307) return end(undefined, headers.find(h => /^location:/i.test(h))?.slice(9).trim());
        // A proxy says these while the engine is away.
        return end(status >= 500 ? new Error(first) : new Refused(status, why || first));
      }
      const limit = headers.find(h => /^clot-limit-ms:/i.test(h));
      if (limit) watch(life, Number(limit.split(":")[1]));
      have = have.subarray(stop + 4);
      open = true;
      met?.();
      const engines = headers.find(h => /^clot-engines:/i.test(h));
      if (engines) life.spread?.(Number(engines.split(":")[1]));
      if (life.tally) [life.tally.met, life.tally.last] = [true, performance.now()];
      socket.write(life.hello);
    };
    socket.on(secure ? "secureConnect" : "connect", () => {
      const auth = token ? `Authorization: Bearer ${token}\r\n` : "";
      const ahead = life.ahead ? `Clot-Ahead: ${life.ahead}\r\n` : "";
      socket.write(`GET ${at.pathname.replace(/\/$/, "")}/worker${engine ? `?engine=${engine}` : ""} HTTP/1.1\r\nHost: ${at.host}\r\nConnection: Upgrade\r\nUpgrade: ${PROTOCOL}\r\n${auth}${ahead}\r\n`);
    });
    socket.on("data", (chunk: Buffer) => {
      heard = Date.now();
      if (left) return;
      // `work` may be reading from the old one, so it has to stay as it is.
      have = have.length ? Buffer.concat([have, chunk]) : chunk;
      if (!open) greet();
      if (open) void work();
    });
    socket.on("error", end);
    socket.on("close", () => end(left ? undefined : new Error("the connection closed")));
  });
}

/** Ends this process if a workflow keeps it busy without a pause for longer than the engine allows. A timer
 * couldn't, because it would have to wait for that too. */
function watch(life: Life, limit: number) {
  // Someone is stepping through it.
  if (life.watched || inspector.url()) return;
  life.watched = true;
  const ticks = new Int32Array(new SharedArrayBuffer(4));
  setInterval(() => Atomics.add(ticks, 0, 1), 200).unref();
  const code = `const { workerData: { ticks, limit } } = require("node:worker_threads");
    for (let last = -1, since = 0; ; ) {
      const now = Atomics.load(ticks, 0);
      since = now === last ? since + 1 : 0;
      last = now;
      if (since * 200 > limit) {
        require("node:fs").writeSync(2, "clot: a workflow ran for more than " + limit + " ms without waiting, so this process ends\\n");
        process.kill(process.pid, "SIGKILL");
      }
      Atomics.wait(ticks, 0, now, 200);
      Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, 200);
    }`;
  new Thread(code, { eval: true, workerData: { ticks, limit } }).unref();
}

/** The workflow was set aside: its code has a mistake, or kept crashing. Fix it, then `retry`. */
export class Stuck extends Error {
  name = "Stuck";
}

/** The server said no. */
export class Refused extends Error {
  name = "Refused";
  status: number;
  constructor(status: number, why: string) {
    super(`${why} (${status})`);
    this.status = status;
  }
}

/** The connection broke, and nobody knows whether the signal arrived. */
export class Unsure extends Error {
  name = "Unsure";
}

/** `result` didn't come in time. */
export class TimedOut extends Error {
  name = "TimedOut";
}

export type Status =
  | { id: string; status: "running"; later_ms?: number }
  | { id: string; status: "done"; result: string }
  | { id: string; status: "failed" | "stuck"; reason: string; data?: string };

/** `unfinished` counts the workflows that began on it, and `ready` those that wait for a worker. They're not there
 * for workers without a version. If other workers run its workflows, `runs_on` says which. */
export type Version = { version: string; current: boolean; workers: number; unfinished?: number; ready?: number; runs_on?: string };

/** How many of a pool may run at once, how many do, and how many could go on but for this. */
export type Limit = { pool: string; most: number; running: number; waiting: number };

export interface ClientOptions {
  token?: string;
  /** If the server can't be reached, how long to keep trying, in milliseconds. */
  patience?: number;
}

/** Starts workflows and talks to them, from any program.
 *
 *     const clot = new Client();
 *     await clot.start("order-1", "order", "a book");
 *     await clot.signal("order-1", "approval", "yes");
 *     console.log(await clot.result("order-1"));
 *
 * For a cluster, give the addresses of all its machines.
 *
 * A workflow with a key belongs to it, and another key can have one with the same id. So everything about it needs the key too:
 *
 *     await clot.start("order-1", "order", "a book", { key: "alice" });
 *     console.log(await clot.result("order-1", { key: "alice" }));
 *
 * Or use the id that's in `status` and `list`, which has the key in it: `@alice/order-1`.
 */
/** Which workflows to list. `prefix` is what their id begins with. */
export type Which = { status?: Status["status"] | "paused" | "unfinished"; doing?: Listed["doing"]; kind?: string; key?: string; version?: string; prefix?: string };

/** Times are in milliseconds since 1970. `wakes` is when it goes on by itself. */
export type Listed = Status & { id: string; kind?: string; key?: string; version?: string; began?: number; ended?: number; wakes?: number; paused?: true   /** What it's doing now, unless it has ended. */
  doing?: "running" | "retrying" | "waiting" | "no worker" | "paused" | "stuck";
  /** Why it isn't further, in words. */
  why?: string;
  /** Since when, in milliseconds. */
  since?: number;
  /** The step that this is about, how often that was tried, and what went wrong the last time. */
  step?: string;
  tries?: number;
  error?: string;
  /** The lock it waits for, or the step that has no room for it. */
  lock?: string;
  room?: string;
  /** Who has what it waits for: a workflow, or the pool that has no room for it. */
  behind?: string;
  /** How many other branches are doing or waiting for something. */
  more?: number;
};

/** One step. `until` is how long it waits. Answers are as the engine keeps them: that of a `wait` begins with `+`, or
 * `!` if it was rejected, or is `-` if the time was up. */
export type Step = {
  step: number;
  branch?: number;
  what: string;
  state: "begun" | "done" | "waiting" | "calling" | "retrying" | "failed" | "unsure" | "cancelled" | "patched";
  answer?: string;
  /** What a failure came with. */
  data?: string;
  /** What went into it, if the workflow says so. */
  input?: string;
  /** What went wrong the last time, if it's tried again. */
  error?: string;
  tries?: number;
  at?: number;
  until?: number;
};

export type History = Listed & {
  pool?: string;
  waits_for?: string[];
  cancelled?: boolean;
  /** How far it says it is. */
  progress?: string;
  /** About how much memory it takes, with the values of its key. */
  bytes?: number;
  input?: string;
  steps?: Step[];
  /** Those it hasn't read. */
  signals?: { name: string; payload: string; rejected?: boolean }[];
};

function of(key: string | undefined): Record<string, string> {
  return key ? { key } : {};
}

export class Client {
  #where: Where;
  /** How many there are, as far as it knows. */
  #engines = 1;
  #headers: Record<string, string>;
  #patience: number;

  constructor(url: string | string[] = "http://127.0.0.1:7878", { token, patience = 30_000 }: ClientOptions = {}) {
    this.#where = new Where(url, token);
    this.#headers = { "content-type": "text/plain; charset=utf-8", ...(token ? { authorization: `Bearer ${token}` } : {}) };
    this.#patience = patience;
  }

  /** Starts a workflow. `false` if it was there already, so it's safe to repeat. If there's a different one
   * with this id and key, that's `Refused`. One with a `key` waits until those before it with that key ended.
   * With `after`, it only begins after that many milliseconds, rounded up to a second. With `keep`, its result
   * is remembered for that many milliseconds once it has ended, instead of a day or whatever the server was
   * told. After that, starting it again runs it again. With `pool`, limits for that pool count for it, and not
   * those for its kind. With `traceparent`, it's part of that OpenTelemetry trace. */
  async start(id: string, kind: string, input: unknown = "", { key = "", after = 0, keep = undefined as number | undefined, pool = "", traceparent = undefined as string | undefined } = {}): Promise<boolean> {
    const query = {
      kind, ...(key && { key }), ...(pool && { pool }), ...(after > 0 && { after: `${Math.ceil(after / 1000)}` }),
      ...(keep !== undefined && { keep: `${Math.ceil(Math.max(keep, 0) / 1000)}` }),
    };
    return (await this.#send("PUT", ["workflows", id], query, asText(input), [], (traceparent ??= runningTrace()) ? { ...this.#headers, traceparent } : this.#headers)).status === 201;
  }

  /** How it's doing, or `undefined` if there's no such workflow. */
  async status(id: string, { key }: Key = {}): Promise<Status | undefined> {
    const got = await this.#call("GET", ["workflows", id], of(key), undefined, 404);
    return got.status === 404 ? undefined : JSON.parse(got.text);
  }

  /** Waits until it ends, and gives its result. Throws `Failure`, `Stuck`, or `TimedOut` after `timeout` ms. Instead of
   * `{ timeout }`, a number will do. */
  async result(id: string, options: number | (Key & { timeout?: number }) = {}): Promise<string> {
    const { timeout = Infinity, key = "" } = typeof options === "number" ? { timeout: options } : options;
    const began = performance.now();
    const end = began + timeout;
    for (;;) {
      const left = Math.max(0, Math.min(30_000, end - performance.now()));
      const s: Status = JSON.parse((await this.#call("GET", ["workflows", id], { ...of(key), wait: `${Math.ceil(left / 1000)}` })).text);
      if (s.status === "done") return s.result;
      if (s.status === "failed") throw new Failure(s.reason, s.data);
      if (s.status === "stuck") throw new Stuck(s.reason);
      if (performance.now() >= end) throw new TimedOut(`${id} is still running`);
      // The server has too few connections to let everyone wait. If it's wrong about when, the result is at most about a quarter late.
      const later = s.status === "running" ? (s.later_ms ?? 0) : 0;
      if (later) await new Promise(done => setTimeout(done, Math.min(Math.max(later, (performance.now() - began) / 4) * (0.75 + Math.random() / 2), 12_000, end - performance.now())));
    }
  }

  /** Sends a signal. `false` if that workflow isn't running. It's never sent twice, so if the connection
   * breaks, it throws `Unsure`. */
  async signal(id: string, name: string, payload: unknown = "", { key }: Key = {}): Promise<boolean> {
    return (await this.#call("POST", ["workflows", id, "signals", name], of(key), asText(payload), 404, 409)).status === 202;
  }

  /** Tells a workflow that a signal won't come. Its `wait` throws `Failure`. */
  async reject(id: string, name: string, reason = "", { key }: Key = {}): Promise<boolean> {
    return (await this.#call("POST", ["workflows", id, "rejections", name], of(key), reason, 404, 409)).status === 202;
  }

  /** Asks a workflow to stop. The next time it would have to wait, that throws `Cancelled` instead, so it can undo
   * what it did. It's told once, so it can still wait while it cleans up. One that hasn't begun never does. */
  async cancel(id: string, { key }: Key = {}): Promise<void> {
    await this.#call("POST", ["workflows", id, "cancel"], of(key));
  }

  /** Ends a workflow at once, stuck or not, without telling it. Nothing gets undone. */
  async kill(id: string, { key }: Key = {}): Promise<void> {
    await this.#call("POST", ["workflows", id, "kill"], of(key));
  }

  /** Runs a stuck workflow again. */
  async retry(id: string, { key }: Key = {}): Promise<void> {
    await this.#call("POST", ["workflows", id, "retry"], of(key));
  }

  /** Has a workflow do nothing until `resume`. Whatever it's in the middle of gets finished first. Signals and results
   * still reach it, but it only looks at them later. If it has a key, those behind it wait too. */
  async pause(id: string, { key }: Key = {}): Promise<void> {
    await this.#call("POST", ["workflows", id, "pause"], of(key));
  }

  async resume(id: string, { key }: Key = {}): Promise<void> {
    await this.#call("POST", ["workflows", id, "resume"], of(key));
  }

  /** Every workflow that fits, one after the other. They come in no useful order, and one that ends meanwhile can
   * come twice. */
  async *list(which: Which = {}): AsyncGenerator<Listed> {
    const query = Object.fromEntries(Object.entries(which).filter(([, v]) => v));
    for (;;) {
      const page: { workflows: Listed[]; next?: string } = JSON.parse((await this.#call("GET", ["workflows"], query)).text);
      yield* page.workflows;
      if (page.next === undefined) return;
      query.from = page.next;
    }
  }

  /** What a workflow did and what it waits for, or `undefined` if there's no such workflow. Once it has ended, it
   * only has `steps` if it failed, or if the server was told to keep them. */
  async history(id: string, { key }: Key = {}): Promise<History | undefined> {
    const got = await this.#call("GET", ["workflows", id, "history"], of(key), undefined, 404);
    return got.status === 404 ? undefined : JSON.parse(got.text);
  }

  /** Starts a workflow that has ended once more, as another one called `as` that has the same key. It doesn't do the
   * first `steps` steps again, but takes them from the old one. It's safe to repeat. */
  async restart(id: string, as: string, { steps = 0, key = "" } = {}): Promise<void> {
    await this.#call("POST", ["workflows", id, "restart"], { ...of(key), as, ...(steps > 0 && { steps: `${steps}` }) });
  }

  /** Every version that has workers or unfinished workflows. Once nothing is unfinished and it isn't current, its
   * workers can go. */
  async versions(): Promise<Version[]> {
    return JSON.parse((await this.#call("GET", ["versions"], {})).text).versions;
  }

  /** New workflows get this version. Those that began stay with theirs. */
  async promote(version: string): Promise<void> {
    await this.#call("POST", ["versions", version, "promote"], {});
  }

  /** Has the workers with version `to` run what began on `version`. Workflows that did something that `to`
   * wouldn't have done get stuck. To undo it, move `version` to itself, and `retry` those. */
  async moveVersion(version: string, to: string): Promise<void> {
    await this.#call("POST", ["versions", version, "move"], { to });
  }

  /** The same for one workflow. If it was stuck, `retry` it afterwards. */
  async move(id: string, to: string, { key }: Key = {}): Promise<void> {
    await this.#call("POST", ["workflows", id, "move"], { ...of(key), to });
  }

  /** From now on, at most `most` workflows of this pool run at once. A workflow is in the pool it was started with,
   * or else in the one named after its kind. One in `payment/acme` counts for `payment` too, and a limit for
   * `payment/*` is for each of the pools right below. Only those that a worker has or whose `fetch` is under way
   * count: one that waits makes room. `undefined` takes the limit away, and 0 holds them all back. */
  async limit(pool: string, most: number | undefined): Promise<void> {
    await this.#call(most === undefined ? "DELETE" : "PUT", ["limits"], { pool, ...(most !== undefined && { most: `${most}` }) });
  }

  async limits(): Promise<Limit[]> {
    return JSON.parse((await this.#call("GET", ["limits"], {})).text).limits;
  }

  /** A value that the workflows with this key keep. */
  async value(key: string, name: string): Promise<string | undefined> {
    const got = await this.#call("GET", ["keys", key, name], {}, undefined, 404);
    return got.status === 404 ? undefined : got.text;
  }

  async values(key: string): Promise<Record<string, string>> {
    return JSON.parse((await this.#call("GET", ["keys", key], {})).text).values;
  }

  /** Changes a value of a key from outside. If a workflow has the key, that waits until it has ended, because it
   * relies on nobody else changing them. Then this gives its id. */
  async setValue(key: string, name: string, value: unknown): Promise<string | undefined> {
    return JSON.parse((await this.#call("PUT", ["keys", key, name], {}, asText(value))).text).after;
  }

  /** The same, to remove one. Without `name`, that's all of them. */
  async removeValue(key: string, name?: string): Promise<string | undefined> {
    return JSON.parse((await this.#call("DELETE", ["keys", key, ...(name === undefined ? [] : [name])], {})).text).after;
  }

  #call(method: string, path: string[], query: Record<string, string>, body?: string, ...fine: number[]): Promise<{ status: number; text: string }> {
    return this.#send(method, path, query, body, fine, this.#headers);
  }

  async #send(method: string, path: string[], query: Record<string, string>, body: string | undefined, fine: number[], headers: Record<string, string>): Promise<{ status: number; text: string }> {
    const asked = new URLSearchParams(query).toString();
    const target = `/${path.map(encodeURIComponent).join("/")}${asked && `?${asked}`}`;
    const where = this.#where;
    // A signal can't be repeated, so it doesn't risk a connection that the server may have closed.
    const once = method === "POST" && path.length === 4;
    // What it asked the server to wait for doesn't count, or one lost answer would use up all the patience.
    const end = performance.now() + this.#patience + 1000 * Number(query.wait ?? 0);
    let sentOn = 0;
    // The others go to all engines, so there's no place to remember.
    const about = path.length > 1 && (path[0] === "workflows" || path[0] === "keys");
    let engine = this.#engines === 1 ? 0 : about ? homeOf(path, query.key, this.#engines) : undefined;
    let [at, asks] = [where.at(engine), target];
    for (let pause = 50; ; pause = Math.min(pause * 2, 1000)) {
      let status: number, text: string;
      try {
        const stop = new AbortController();
        const patience = setTimeout(() => stop.abort(new Error(`${at} doesn't answer`)), 15_000 + 1000 * Number(query.wait ?? 0));
        const look = where.all.length > 1 ? setInterval(async () => (await where.gone(at, engine)) && stop.abort(new Error(`${at} is gone`)), 1000) : undefined;
        let r: Awaited<ReturnType<typeof fetch>>;
        try {
          r = await fetch(at + asks, { method, body, headers, keepalive: false, redirect: "manual", signal: stop.signal });
          [status, text] = [r.status, await r.text()];
        } finally {
          clearTimeout(patience);
          clearInterval(look);
        }
        if (status === 307 && performance.now() < end) {
          const [its, of] = (r.headers.get("clot-engine") ?? "0/1").split("/").map(Number);
          if (of > 1) [this.#engines, engine] = [of, about ? its : undefined];
          const to = where.follow(at, r.headers.get("location"), target, engine);
          if (!to) throw new Refused(status, "it points to nowhere");
          [at, asks] = to;
          if (sentOn++ % 3 === 2) await new Promise(done => setTimeout(done, pause));
          continue;
        }
        const no = status === 503 && JSON.parse(text);
        if (no?.again && performance.now() < end) {
          // If it's only busy, no other machine can do it instead.
          [at, asks] = [no.busy ? at : where.next(at, engine), target];
          // Those who were told so at the same moment shouldn't all come back at the same moment.
          await new Promise(done => setTimeout(done, no.busy ? pause * (0.5 + Math.random()) : pause));
          continue;
        }
      } catch (e) {
        if (e instanceof Refused) throw e;
        [at, asks] = [where.next(at, engine), target];
        const code = `${(e as { code?: string }).code} ${((e as Error).cause as { code?: string } | undefined)?.code}`;
        const sent = !/ECONNREFUSED|ConnectionRefused|ENOTFOUND/.test(code);
        if (once && sent) throw new Unsure(String((e as Error).cause ?? e));
        if (performance.now() >= end) throw e;
        await new Promise(done => setTimeout(done, pause));
        continue;
      }
      if (status < 300 || fine.includes(status)) return { status, text };
      let why = text.slice(0, 200);
      try {
        why = JSON.parse(text).error ?? why;
      } catch {}
      throw new Refused(status, why);
    }
  }
}

export type OpenOptions = ServeOptions & {
  /** The engine's program. Otherwise it's `CLOT_ENGINE`, or `clot-server` from the `PATH`. */
  engine?: string;
  /** How many workflows can be in the middle of a step at once. */
  atOnce?: number;
  /** More of the engine's own options, like `["--keep", "7d"]`. */
  args?: string[];
  /** How many threads share the workflows, each with a file of its own next to this one, and each with `atOnce` workflows here. It can't
   * change later. */
  engines?: number;
  /** Makes this program one of the machines of a cluster. */
  cluster?: ClusterOptions;
  /** The machines of a cluster need the same one, here or in `CLOT_TOKEN`. */
  token?: string;
  /** Where the engine listens, like `10.0.0.1:7878`. In a cluster that's where its `url` says, unless you say so. */
  listen?: string;
};

/** The machines that keep a file together, each with a copy. It works as long as more than half of them do. Workflows run on
 * all of them, so they all need the same workflows. */
export type ClusterOptions = {
  /** All of them, the same everywhere: where the others reach each one, like `10.0.0.1:7979`, and where clients and workers do, like
   * `http://10.0.0.1:7878`. */
  members: { peer: string; url: string }[];
  /** Which one this is, from 1. */
  me: number;
  /** At least 16 random characters, the same on all of them. Otherwise it's `CLOT_SECRET`. */
  secret?: string;
  /** Lets it start without a file. Only for the first machines of a new cluster. */
  firstTime?: boolean;
  /** The same, for one that comes for a machine that's gone for good, or that has lost its file. */
  replace?: boolean;
};

/** What `open` gives: a client for an engine that belongs to this program. */
export class Clot extends Client {
  #close: () => Promise<void>;
  constructor(url: string | string[], token: string, close: () => Promise<void>) {
    super(url, { token });
    this.#close = close;
  }
  /** Finishes the steps that are under way, and stops the engine. Everything else goes on after the next `open`. */
  close(): Promise<void> {
    return this.#close();
  }
  [Symbol.asyncDispose]() {
    return this.#close();
  }
}

/** Runs workflows in this very program, and keeps them in a file. There's no server to set up.
 *
 *     const clot = await open("app.log", { order });
 *     await clot.start("order-1", "order", "a book");
 *
 * Whatever was going on when the program last ended, however it did, goes on now. Only one program can have the file open. If another one
 * has it, this throws. The program doesn't end by itself before `close`. */
export async function open(path: string, workflows: Record<string, Workflow>, options: OpenOptions = {}): Promise<Clot> {
  const { cluster } = options;
  const token = options.token ?? ((cluster && process.env.CLOT_TOKEN) || randomBytes(24).toString("hex"));
  const engine = options.engine ?? (process.env.CLOT_ENGINE || "clot-server");
  const life: Life = { leaving: false, watched: true, wake: new Set(), hello: helloOf(options.version, Object.keys(workflows)), ahead: 4, engines: 0 };
  const own = cluster?.members[cluster.me - 1];
  if (cluster && !own) throw new TypeError(`me has to say which of the ${cluster.members.length} members this is, from 1`);
  // The others send clients and workers here, and this sends its own to them.
  if (cluster && !options.token && !process.env.CLOT_TOKEN) throw new TypeError("the machines of a cluster need the same token, in CLOT_TOKEN or in the options");
  const args = ["--engines", `${options.engines ?? 1}`, ...(cluster ? ["--member", `${cluster.me}`, "--members", cluster.members.map(m => `${m.peer}=${m.url}`).join(",")] : [])];
  // Only this once. If it has to start again, it has a file.
  let first = [...(cluster?.firstTime ? ["--first-time"] : []), ...(cluster?.replace ? ["--replace"] : [])];
  let child: ChildProcess;
  let gone: Promise<void>;
  // The workflows run in here, so a time limit would only end this program. An hour is for connections that hang.
  const launch = (address: string) => new Promise<string>((ready, failed) => {
    const its = spawn(engine, ["--embedded", "--log", path, "--listen", address, "--limit", "3600", ...args, ...first, ...(options.args ?? [])], {
      stdio: ["pipe", "pipe", "pipe"], env: { ...process.env, CLOT_TOKEN: token, ...(cluster?.secret && { CLOT_SECRET: cluster.secret }) },
    });
    child = its;
    let [said, complained, there] = ["", "", false];
    its.stdin!.on("error", () => {});
    its.stderr!.on("data", d => {
      if (there) process.stderr.write(d);
      else complained += d;
    });
    its.stdout!.on("data", d => {
      said += d;
      if (there || !said.includes("\n")) return;
      there = true;
      ready(said.split("\n")[0]);
    });
    gone = new Promise(over => {
      const end = (why: string) => (over(), failed(new Error(why)));
      its.on("error", e => end(`can't start ${engine}: ${e.message}`));
      its.on("close", (code, signal) => {
        end(complained.trim() || `${engine} ended with ${signal ?? code}`);
        if (there && !life.leaving) void again(1);
      });
    });
  });
  const at = await launch(options.listen ?? (own ? new URL(own.url).host.replace(/^localhost(?=:|$)/, "127.0.0.1") : "127.0.0.1:0"));
  first = [];
  /** It's killed or it broke. Nothing is lost, so start it once more, where the others look for it. */
  const again = async (tries: number) => {
    console.error("clot: the engine ended. Starting it again");
    try {
      await launch(at);
    } catch (e) {
      console.error((e as Error).message);
      await new Promise(done => setTimeout(done, Math.min(tries * 200, 5000)));
      if (!life.leaving) void again(tries + 1);
      return;
    }
    if (life.leaving) child.stdin!.end();
  };
  // Any of them can be the leader.
  const url = own ? [own, ...cluster!.members.filter(m => m !== own)].map(m => m.url) : `http://${at}`;
  const lines: Promise<void>[] = [];
  life.spread = engines => {
    for (; life.engines < engines; life.engines++)
      for (let i = 0; i < (options.atOnce ?? 16); i++) lines.push(stay(new Where(url, token), token, workflows, life, life.engines).catch(e => console.error(e)));
  };
  life.spread(1);
  let closing: Promise<void> | undefined;
  return new Clot(url, token, () => (closing ??= (async () => {
    life.leaving = true;
    for (const w of life.wake) w();
    for (const l of lines) await l;
    child.stdin!.end();
    const timer = setTimeout(() => child.kill("SIGKILL"), 10000);
    await gone;
    clearTimeout(timer);
  })()));
}

export type LendOptions = {
  /** Where the engine is: `CLOT_URL`, unless you say so. For a cluster, all its machines, in `CLOT_URL` with commas between them. */
  url?: string | string[];
  token?: string;
  version?: string;
  /** How many workflows can be in the middle of a step at once. */
  atOnce?: number;
  /** After how many milliseconds without work it ends. You pay for those, but starting anew takes time too. */
  idle?: number;
  /** After how many milliseconds it starts on nothing new, even if there's more to do. Leave enough of what the platform
   * allows for the longest step. */
  most?: number;
  /** Which engine to work for, if there are several. A call says which one made it. The others get one connection each. */
  engine?: number;
};

/** Is a worker for as long as there's something to do, and then returns how much it did. For functions that run somewhere
 * they're paid for by the second. `onRequest` and `onLambda` do this when the engine calls them. */
export async function lend(workflows: Record<string, Workflow>, options: LendOptions = {}): Promise<number> {
  const url = options.url ?? process.env.CLOT_URL?.split(",").map(u => u.trim());
  if (!url) throw new Error("set CLOT_URL to where the engine is");
  const token = options.token ?? process.env.CLOT_TOKEN ?? "";
  const { idle = 300, most = 50_000 } = options;
  const [began, tally] = [performance.now(), { busy: 0, jobs: 0, last: 0, met: false }];
  // The platform stops a function that never ends.
  const life: Life = { leaving: false, watched: true, wake: new Set(), hello: helloOf(options.version, Object.keys(workflows)), ahead: 4, tally, engines: 0 };
  const leave = () => {
    life.leaving = true;
    for (const w of life.wake) w();
  };
  const timer = setInterval(() => {
    const now = performance.now();
    if (now - began > most || (tally.met ? !tally.busy && now - tally.last > idle : now - began > 10_000)) leave();
  }, 20);
  let why: unknown;
  const line = async (engine: number) => {
    const where = new Where(url, token);
    for (let tries = 0; tries < 2 * where.all.length + 1 && !life.leaving; tries++) {
      try {
        const at = where.at(engine);
        const to = await visit(where, token, workflows, life, engine);
        if (!to) return;
        if (!where.follow(at, to, "/worker", engine)) where.next(at, engine);
      } catch (e) {
        why = e;
        // The engine calls again if it needs to.
        if (e instanceof Refused || tally.met) return;
        where.next(where.at(engine), engine);
      }
    }
  };
  const first = options.engine ?? 0;
  const lines = Array.from({ length: options.atOnce ?? 8 }, () => line(first));
  // What it does for the first one may give the others something to do, and then they needn't call as well.
  life.spread = engines => {
    for (; life.engines < engines; life.engines++) if (life.engines !== first) lines.push(line(life.engines));
  };
  try {
    // There may be more of them by the time that it gets there.
    for (const l of lines) await l;
  } finally {
    clearInterval(timer);
  }
  if (!tally.met) throw why ?? new Error("the engine can't be reached");
  return tally.jobs;
}

/** What a call from the engine gets. Whoever doesn't know the token can't make this run. */
async function answerCall(method: string, auth: string | null | undefined, caller: string | null | undefined, workflows: Record<string, Workflow>, options: LendOptions): Promise<[number, string]> {
  const token = options.token ?? process.env.CLOT_TOKEN ?? "";
  if (!token) return [500, "set CLOT_TOKEN to what the engine has"];
  const hash = (text: string) => createHash("sha256").update(text).digest();
  if (!timingSafeEqual(hash(auth ?? ""), hash(`Bearer ${token}`))) return [401, "that isn't the token"];
  if (method !== "POST") return [405, "only POST"];
  try {
    return [200, `did ${await lend(workflows, { engine: Number.parseInt(caller ?? "") || 0, ...options })}`];
  } catch (e) {
    console.error(e);
    return [502, `${options.url ?? process.env.CLOT_URL ?? "no CLOT_URL"}: ${(e as Error).message}`];
  }
}

/** A function for platforms that take a `Request` and give a `Response`, on Node or Bun:
 *
 *     export const POST = onRequest({ order });
 *
 * Give its URL to the engine with `--function`. */
export function onRequest(workflows: Record<string, Workflow>, options: LendOptions = {}): (request: Request) => Promise<globalThis.Response> {
  return async request => {
    const [status, text] = await answerCall(request.method, request.headers.get("authorization"), request.headers.get("clot-engine"), workflows, options);
    return new Response(text, { status });
  };
}

/** A function for AWS Lambda with a function URL. Set its auth type to NONE, because this checks the token itself.
 *
 *     export const handler = onLambda({ order });
 */
export function onLambda(workflows: Record<string, Workflow>, options: LendOptions = {}) {
  return async (event: { headers?: Record<string, string | undefined>; requestContext?: { http?: { method?: string } } }, context?: { getRemainingTimeInMillis?: () => number }) => {
    const said = (header: string) => Object.entries(event.headers ?? {}).find(([name]) => name.toLowerCase() === header)?.[1];
    // Half of its time, or all but 10 s of it, so that a step that's under way can end.
    const left = context?.getRemainingTimeInMillis?.();
    const most = options.most ?? (left === undefined ? undefined : Math.max(left / 2, left - 10_000));
    const [statusCode, body] = await answerCall(event.requestContext?.http?.method ?? "POST", said("authorization"), said("clot-engine"), workflows, { ...options, most });
    return { statusCode, body };
  };
}
