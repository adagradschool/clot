/** Workflows that go on where they were after a crash, written as ordinary functions. No packages and no build step: Node 22.18 or
 * later, and Bun, run this as it is.
 *
 *     import { key, serve, step, workflow } from "useclot";
 *
 *     const charge = step("charge", (item: Item) => pay(item, key()));
 *     const ship = step("ship", (item: Item) => post(item));
 *
 *     const order = workflow("order", async (item: Item) => {
 *       const receipt = await charge(item);
 *       await ship(item);
 *       return receipt;
 *     });
 *
 *     serve([order]);
 *
 * And from any program:
 *
 *     const h = await start(order, "order-1", item);
 *     console.log(await h.result());
 *
 * A workflow runs again from the top whenever there's something to do, and every step it already did is answered from its history. So all
 * it does to the outside, and all it learns from there, has to go through steps.
 *
 * When a run has to wait, the step it's at never settles, and the run is dropped there. So nothing can catch that by mistake, and
 * `finally` doesn't run either. The engine and this talk to each other as PROTOCOL.md says.
 */
import { AsyncLocalStorage } from "node:async_hooks";
import { spawn, type ChildProcess } from "node:child_process";
import nodeCrypto, { createHash, timingSafeEqual } from "node:crypto";
import { existsSync, writeSync } from "node:fs";
import inspector from "node:inspector";
import { syncBuiltinESMExports } from "node:module";
import net from "node:net";
import tls from "node:tls";
import { fileURLToPath } from "node:url";
import { Worker as Thread } from "node:worker_threads";

// ---- What a workflow is made of

/** `"90s"`, `"1h"`, `"3d"`. */
export type Time = `${number}${"ms" | "s" | "m" | "h" | "d"}`;

/** What's left of a value once it's been JSON. A `Date` is a text then. */
export type Stored<T> = 0 extends 1 & T
  ? T
  : unknown extends T
    ? T
    : T extends string | number | boolean | null | undefined | void
      ? T
      : T extends { toJSON(...a: never[]): infer J }
        ? Stored<J>
        : T extends bigint | symbol | ((...a: never[]) => unknown) | Map<unknown, unknown> | Set<unknown>
          ? never
          : { [K in keyof T]: Stored<T[K]> };

/** It can't be done, and trying again won't help. In a step, that ends the step, and reaches the workflow. A workflow that throws it ends as
 * failed. `data` is for whoever looks into it with code. */
export class Failure extends Error {
  name = "Failure";
  data: unknown;
  constructor(reason = "", data?: unknown) {
    super(reason);
    this.data = data;
  }
}

/** The workflow was asked to stop. It's a `Failure`, so whatever undoes things after one works for this too. */
export class Cancelled extends Failure {}

/** A step that says `once` was cut off, and nobody knows whether it happened. */
export class Interrupted extends Error {
  name = "Interrupted";
}

/** Throw this in a step that says `once` if it surely didn't happen. Then it can be tried again. */
export class NotDone extends Error {
  name = "NotDone";
}

export interface StepOptions {
  /** It's never done twice. If something cuts it off, the workflow gets `Interrupted`. Without this, it runs again after a crash. */
  once?: boolean;
  /** How long it may take. Without this, a minute. Then it's tried again like after any error, or it's `Interrupted` with `once`. A
   * program can't always stop what it has begun, so the old try may still end. */
  timeout?: Time;
  /** How often it's tried before that's a `Failure`. Without this, as often as it takes. */
  tries?: number;
  /** At most so many of this step run at once, in all workflows. The rest wait their turn. */
  limit?: number;
}

type Kind = { name: string; once: boolean; timeout: Time; limit: bigint; backoff: Nanos; most?: bigint };

/** Something that a workflow does to the outside, or learns from there. It's done once and remembered. If it throws, it's tried again after a
 * while, unless that's a `Failure`.
 *
 * What goes in and what comes out is kept as JSON. Outside a workflow it just runs. */
export function step<A extends unknown[], R>(name: string, act: (...input: A) => R | Promise<R>, options: StepOptions = {}): (...input: A) => Promise<Stored<R>> {
  const kind = kindOf(name, options);
  const its = (...input: A): Promise<Stored<R>> => {
    const at = place.getStore();
    // Without another promise around it: replaying goes through here for every step that was.
    return at instanceof Branch ? (at.step(kind, input, act) as Promise<Stored<R>>) : outside(at, input);
  };
  const outside = async (at: Doing | undefined, input: A): Promise<Stored<R>> => {
    if (at) throw at.misuse(`"${name}" is a step inside the step "${at.name}"`);
    // So that it can be tested like any function.
    const alone = new Doing(name, nodeCrypto.randomUUID());
    const out = await place.run(alone, () => ((staged.getStore()?.instead.get(kind) ?? act) as typeof act)(...input));
    if (alone.wrong) throw alone.wrong;
    return fromJson(toJson(out, `what "${name}" returned`)) as Stored<R>;
  };
  kinds.set(its, kind);
  return its;
}

/** What `step` made, for `replace`. */
const kinds = new WeakMap<object, Kind>();

function kindOf(name: string, { once = false, timeout = "1m", tries, limit }: StepOptions): Kind {
  // The engine has steps of its own, and their names have spaces.
  if (!/^[^\s\p{C}]+$/u.test(name) || name === "now" || name === LOOP) throw new Error(`${JSON.stringify(name)} can't be a step's name: no spaces, and not "now" or "loop"`);
  const count = (n: number, what: string) => {
    if (!Number.isSafeInteger(n) || n < 1) throw new Error(`the ${what} of "${name}" has to be a whole number from 1`);
    return BigInt(n);
  };
  const nanos = toNanos(millis(timeout));
  if (nanos <= 0n) throw new Error(`the timeout of "${name}" has to be more than 0`);
  return { name, once, timeout, limit: nanos, backoff: tries === undefined ? USUAL : { ...USUAL, attempts: count(tries, "tries") }, most: limit === undefined ? undefined : count(limit, "limit") };
}

/** What `workflow` gives. It's for `start`, `get` and `serve`. */
export class Workflow<I, O> {
  readonly name: string;
  /** @internal */
  readonly act: (input: I) => O | Promise<O>;
  constructor(name: string, act: (input: I) => O | Promise<O>) {
    if (typeof name !== "string" || name === "") throw new Error("a workflow needs a name");
    [this.name, this.act] = [name, act];
  }
}

/** A function whose steps are remembered. It gets one input, which has to be JSON. */
export function workflow<I = void, O = void>(name: string, act: (input: I) => O | Promise<O>): Workflow<I, O> {
  guard();
  return new Workflow(name, act);
}

/** All that this program has, because whoever sends one that nobody has should hear that. */
const signals = new Set<string>();

/** A message for a workflow that's running, and the workflow gets it where it waits for it. One that comes early is kept, and each is read once,
 * in order. */
export class Signal<T> {
  readonly name: string;
  /** Only for the types. */
  declare readonly carries: T;
  constructor(name: string) {
    if (typeof name !== "string" || name === "") throw new Error("a signal needs a name");
    this.name = name;
    signals.add(name);
  }
  /** The next one. */
  wait(): Promise<T>;
  /** The same, or `undefined` if none came in that time. */
  wait(timeout: Time): Promise<T | undefined>;
  async wait(timeout?: Time): Promise<T | undefined> {
    return (await inWorkflow("wait()").wait(this.name, timeout)) as T | undefined;
  }
}

/** Declares a signal: `const approval = signal<boolean>("approval")`. */
export function signal<T = void>(name: string): Signal<T> {
  return new Signal<T>(name);
}

type One<T> = [void] extends [T] ? [value?: T] : [undefined] extends [T] ? [value?: T] : [value: T];

/** Everything to do with one workflow, from a program or from another workflow. */
export class Handle<O> {
  readonly id: string;
  #engine?: Engine;
  /** @internal */
  constructor(id: string, engine?: Engine) {
    if (typeof id !== "string" || id === "") throw new Error("a workflow needs an id");
    [this.id, this.#engine] = [id.toWellFormed(), engine];
  }

  /** `false` if there's no such workflow, or it has ended. One that's stuck reads it once it goes on. From outside, it's never sent twice, so if the connection breaks, this throws `Unsure`. */
  async send<T>(signal: Signal<T>, ...value: One<T>): Promise<boolean> {
    const text = given(value[0], `what's sent as "${signal.name}"`);
    const at = this.#within();
    return at ? at.send(this.id, signal.name, text) : this.#outside().signal(this.id, signal.name, text);
  }

  /** Waits until it ends, and gives what it returned. Throws `Failure` if it failed. From outside, it also throws `Stuck`, or
   * `TimedOut` after `timeout`. In a workflow, use `race` for that. */
  async result(timeout?: Time): Promise<Stored<O>> {
    const at = this.#within();
    if (at && timeout !== undefined) throw at.refuse("result() has no timeout in a workflow. Use race([() => h.result(), () => sleep(…)])");
    return fromJson(await (at ? at.result(this.id) : this.#outside().result(this.id, timeout))) as Stored<O>;
  }

  /** What it said last with `progress`, or `undefined`. */
  async progress(): Promise<unknown> {
    const at = this.#within();
    if (at) throw at.refuse("how far another workflow is changes all the time: ask in a step");
    return this.#outside().progress(this.id);
  }

  /** Asks it to stop. The next time it would have to wait, that throws `Cancelled` instead, so it can undo what it did. It's told once, so it can
   * still wait while it cleans up. One that hasn't begun never does. */
  async cancel(): Promise<void> {
    const at = this.#within();
    if (at) await at.cancel(this.id);
    else await this.#outside().cancel(this.id);
  }

  #within(): Branch | undefined {
    const at = place.getStore();
    if (!(at instanceof Branch)) return undefined;
    if (this.#engine) throw at.refuse("in a workflow, get handles with get() or start(), without a client");
    return at;
  }

  #outside(): Engine {
    return this.#engine ?? here();
  }
}

/** Starts a workflow. The id says what the work is, so whoever starts it twice gets the same one. In a workflow, that starts another one, with a
 * life of its own.
 *
 * It goes to the engine at `CLOT_URL`, or on this machine. Use a `Client` for any other. */
export async function start<I, O>(flow: Workflow<I, O>, id: string, ...input: One<I>): Promise<Handle<O>> {
  const at = place.getStore();
  if (!(at instanceof Branch)) return here().begin(flow, id, input[0]);
  const h = new Handle<O>(id);
  await at.start(h.id, flow.name, given(input[0], `the input of ${id}`));
  return h;
}

/** A workflow that was started before. */
export function get<O>(_flow: Workflow<never, O>, id: string): Handle<O> {
  return new Handle<O>(id);
}

export async function sleep(time: Time): Promise<void> {
  await inWorkflow("sleep()").sleep(time);
}

/** The time, and the same on every run. */
export function now(): Date {
  const at = place.getStore();
  return new Date(at ? at.now() : (staged.getStore()?.now() ?? Date.now()));
}

/** The workflow's own id. */
export function id(): string {
  const at = place.getStore();
  if (at?.id === undefined) throw new Error("id() only works in a workflow");
  return at.id;
}

/** Give this to the other side, so that it can spot a repeat. It's the same every time that this step runs. */
export function key(): string {
  const at = place.getStore();
  if (at instanceof Branch) throw at.refuse("key() only works in a step");
  if (!at) throw new Error("key() only works in a step");
  return at.key;
}

/** Prints it, but only the first time that the workflow gets here. */
export function log(...what: unknown[]): void {
  const at = place.getStore();
  if (!(at instanceof Branch) || at.isNew()) console.log(...(at?.id === undefined ? [] : [`[${at.id}]`]), ...what);
}

/** Says how far the workflow is, with anything that's JSON. Whoever asks gets the last one. */
export function progress(value: unknown): void {
  inWorkflow("progress()").progress(value);
}

/** Changes the code of workflows while they run. `true` for those that hadn't come past here, and it stays that way:
 *
 *     if (patched("check first")) await check(item);
 *     await charge(item);
 *
 * Once nobody with a `false` is left, take it out. Don't use the same name twice. */
export function patched(name: string): boolean {
  return inWorkflow("patched()").patched(name);
}

/** Only one workflow at a time gets past this with the same `name`, also through crashes and while it waits inside. First come, first served. There's no
 * lock inside a lock. */
export async function lock<T>(name: string, act: () => T | Promise<T>): Promise<T> {
  return inWorkflow("lock()").lock(name, act);
}

/** Does `round` again and again, until it gives back `done(…)`. The first one gets `first`, and each of the others what the one before returned:
 *
 *     const last = await loop({ heard: 0 }, async state => {
 *       const text = await message.wait();
 *       return text === "bye" ? done(state) : { heard: state.heard + 1 };
 *     });
 *
 * It can go on for years without getting slow: once in a while clot writes down the state, and from then on nothing before that runs again. So whatever a
 * round needs from those before it has to be in there, and it has to be JSON. */
export async function loop<S, R = never>(first: S, round: (state: S) => S | Done<R> | Promise<S | Done<R>>): Promise<R> {
  return (await inWorkflow("loop()").loop(first, round as (state: unknown) => unknown)) as R;
}

/** Ends a `loop`, which then returns `result`. */
export function done<R>(result: R): Done<R> {
  return new Done(result);
}

/** What `done` gives. */
export class Done<R> {
  readonly result: R;
  constructor(result: R) {
    this.result = result;
  }
}

type Results<T extends readonly (() => unknown)[]> = { -readonly [K in keyof T]: Awaited<ReturnType<T[K]>> };

/** Does things side by side: `all([() => a(), () => b()])`. Waits until all of them ended, and then gives what they returned, or throws what the
 * first of them threw. */
export async function all<const T extends readonly (() => unknown)[]>(branches: T): Promise<Results<T>> {
  return (await inWorkflow("all()").all(branches)) as Results<T>;
}

/** Does things side by side until the first one ends, and gives what it returned or throws what it threw. The others stop where they are, and
 * nothing cleans up after them. A workflow that one of them started goes on. */
export async function race<const T extends readonly (() => unknown)[]>(branches: T): Promise<Results<T>[number]> {
  return (await inWorkflow("race()").race(branches)) as Results<T>[number];
}

// ---- Where the code is right now

/** In a step. */
class Doing {
  name: string;
  key: string;
  id?: string;
  client?: Engine;
  /** What time it is, in milliseconds. */
  now: () => number;
  /** It did something that a step can't, and maybe caught the error. */
  wrong?: Misuse;
  constructor(name: string, key: string, id?: string, client?: Engine, now = Date.now) {
    [this.name, this.key, this.id, this.client, this.now] = [name, key, id, client, now];
  }
  misuse(why: string): Misuse {
    return (this.wrong ??= new Misuse(why));
  }
}

const place = new AsyncLocalStorage<Branch | Doing>();

function inWorkflow(what: string): Branch {
  const at = place.getStore();
  if (at instanceof Branch) return at;
  if (at) throw at.misuse(`${what} only works in a workflow, and "${at.name}" is a step`);
  throw new Error(`${what} only works in a workflow`);
}

/** The engines that `open` started here. */
const opened = new Set<Engine>();
let usual: Engine | undefined;

/** The engine that this program is about, when it doesn't say. */
function here(): Engine {
  const at = place.getStore();
  if (at instanceof Doing && at.client) return at.client;
  const stage = staged.getStore();
  if (stage) return stage.engine;
  if (opened.size > 1) throw new Error("there's more than one engine open here, so use the client that open() gave");
  const [own] = opened;
  return own ?? (usual ??= new Engine(urlsOf(undefined), { token: process.env.CLOT_TOKEN }));
}

let guarded = false;

/** These are different on every run, so they're for steps. The clock isn't among them, because loggers read it all the time. */
function guard() {
  if (guarded) return;
  guarded = true;
  const refuse = (on: object, name: string, called: string) => {
    const real = Reflect.get(on, name) as ((...a: unknown[]) => unknown) | undefined;
    if (typeof real !== "function") return;
    const now = function (this: unknown, ...a: unknown[]) {
      const at = place.getStore();
      if (at instanceof Branch && at.alive) throw at.refuse(`${called} in a workflow: call it in a step`);
      return Reflect.apply(real, this, a);
    };
    Object.defineProperties(now, Object.getOwnPropertyDescriptors(real));
    try {
      Object.defineProperty(on, name, { value: now, configurable: true, writable: true, enumerable: true });
    } catch {}
  };
  refuse(Math, "random", "Math.random()");
  refuse(globalThis, "fetch", "fetch()");
  refuse(globalThis.crypto, "randomUUID", "crypto.randomUUID()");
  refuse(globalThis.crypto, "getRandomValues", "crypto.getRandomValues()");
  for (const name of ["randomUUID", "randomBytes", "randomInt", "randomFillSync"]) refuse(nodeCrypto, name, `crypto.${name}()`);
  // So that it's also noticed if someone imported them by name.
  syncBuiltinESMExports?.();
}

// ---- A run

const CANCELLED = "cancelled";
const FOREVER = 2n ** 63n - 1n;
const NOWHERE = 0xffffffff;
const HAS_DATA = "\u0001";
const State = { Begun: 0, Done: 1, Lost: 2, Asked: 3, Waiting: 4, Failed: 5, Cancelled: 6, Patched: 7, Posted: 8, Away: 9, Held: 10, Freed: 11, Loop: 12 } as const;
const How = { Suspended: 0, Saving: 1, Ended: 3 } as const;

/** With a `why`, the code has to be fixed. */
type Stop = { how: number; detail: bigint; why?: string };
type Entry = { what: string; answer: string; state: number; fresh: boolean; tries: bigint; input?: string; branches?: number; rounds?: Rounds };
/** What a loop is at: `lane` is where its rounds are, since its last checkpoint. That was after this many rounds, with this state. The next one
 * comes after `every` steps. */
type Rounds = { lane: number; count: bigint; every: bigint; state: string | undefined };
/** One that's `lost` was in a race that someone else won. */
type Lane = { history: Entry[]; last: number; lost?: boolean };
type Letter = { name: string; payload: string; bad: boolean };
type Change =
  | { tag: 3; what: string; answer: string; state: number }
  | { tag: 4; what: string; name: string }
  | { tag: 8; what: string; count: number }
  | { tag: 13; what: string; answer: string; tries: bigint }
  | { tag: 68; what: string; count: bigint; every: bigint; state: string | undefined };
type Settled = { ok: true; value: unknown } | { ok: false; error: unknown };

/** What a loop is called in the history, and the beginning of each round when it's about what came before. */
const LOOP = "loop";
const NEW_ROUND = "next round";
/** A checkpoint comes after this many steps, unless the engine says otherwise. */
const CHECKPOINT = 500n;
/** Or once they have this many bytes, and more than the state. */
const CHECKPOINT_BYTES = 1 << 20;

/** Never settles. A new one each time: whatever waits for a promise lives as long as that promise. */
const never = () => new Promise<never>(() => {});

/** The run is over here. Steps never let it out, but what can't wait has to throw something. */
class Halted extends Error {
  name = "Halted";
  message = "this run is over, and the workflow goes on in another one. Let this through";
}
/** Always the same one, because finding out where it was made takes longer than all the rest of a run. */
const halted = new Halted();
halted.stack = `${halted}`;

/** A mistake that trying again won't fix. */
class Misuse extends Error {}

/** One workflow: what the engine said about it, and what happened since. */
class Desk {
  id = "";
  kind = "";
  input = "";
  /** By number, and in that order. Nobody gets a number again that someone had. */
  lanes = new Map<number, Lane>([[0, { history: [], last: 0 }]]);
  nextLane = 1;
  every = CHECKPOINT;
  inbox: Letter[] = [];
  /** Steps that have room, or wait for it: see *Limits* in PROTOCOL.md. */
  rooms = new Map<string, { name: string; inside: boolean }>();
  progress = "";
  /** How many times each lane printed something. */
  logs: number[] = [];
  cancelled = false;
  count = 0;
  saved = 0;
  asked = 0;
  stop: Stop | undefined;
  /** What it's part of, if it's traced: see `Branch.traceparent`. */
  trace = "";
  line: Line;
  /** Ends the run, whatever the workflow does with the error. */
  broke: (why: Misuse) => void = () => {};
  constructor(line: Line) {
    this.line = line;
  }
  /** Counts runs, so that one that was dropped can't change anything later. */
  run = 0;

  /** Applies a record, the way the engine will, and sends it along. */
  change(lane: number, step: number, c: Change) {
    if (c.tag === 68) {
      const w = this.line.pending.u8(68).u64(0n).u32(lane).u32(step).u64(c.count).u64(c.every).u64(0n);
      if (c.state === undefined) w.u8(0);
      else w.u8(1).text(c.state);
      return this.apply(lane, step, c);
    }
    const w = this.line.pending.entry(c.tag, lane, step, c.what);
    if (c.tag === 3) w.text(c.answer).u8(c.state);
    else if (c.tag === 4) w.text(c.name);
    else if (c.tag === 8) w.u32(c.count);
    else w.text(c.answer).u64(c.tries);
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
    if (c.tag === 3) {
      this.write(lane, step, c.what, c.answer, c.state);
      if (c.what.startsWith("first ")) this.dropLosers(lane, step, Number(c.answer));
    } else if (c.tag === 4) {
      const [m] = this.inbox.splice(this.inbox.findIndex(m => m.name === c.name), 1);
      this.write(lane, step, c.what, (m.bad ? "!" : "+") + m.payload, State.Done);
    } else if (c.tag === 8) {
      const { last, lost } = this.lane(lane);
      this.write(lane, step, c.what, String(this.nextLane), State.Done).branches = c.count;
      for (let i = 0; i < c.count; i++) this.lanes.set(this.nextLane++, { history: [], last, lost });
    } else if (c.tag === 68) {
      let { history: { [step - 1]: before }, last, lost } = this.lane(lane);
      if (before) {
        // What was before a checkpoint isn't needed any more.
        for (const old of this.under(before.rounds!.lane)) {
          this.lanes.delete(old);
          for (const at of this.rooms.keys()) if (at.startsWith(`${old}.`)) this.rooms.delete(at);
        }
        last = this.count;
      }
      const { count, every, state } = c;
      this.write(lane, step, c.what, "", State.Loop).rounds = { lane: this.nextLane, count, every, state };
      this.lanes.set(this.nextLane++, { history: [], last, lost });
    } else this.write(lane, step, c.what, c.answer, State.Waiting).tries = c.tries;
  }

  /** Whoever didn't win a race never goes on. */
  dropLosers(lane: number, step: number, winner: number) {
    const { branches = 0, answer } = this.lane(lane).history[step - 2] ?? {};
    for (let i = 0; i < branches; i++) {
      if (i === winner) continue;
      for (const no of this.under(Number(answer) + i)) {
        const l = this.lanes.get(no);
        if (l) l.lost = true;
      }
    }
  }

  lane(no: number): Lane {
    return this.lanes.get(no)!;
  }

  /** This lane and all that came from it. */
  under(lane: number): number[] {
    const out = [lane];
    for (const no of out) {
      for (const { rounds, branches = 0, answer } of this.lanes.get(no)?.history ?? []) {
        if (rounds) out.push(rounds.lane);
        for (let i = 0; i < branches; i++) out.push(Number(answer) + i);
      }
    }
    return out;
  }

  /** Whether something in these lanes must not be forgotten. If the workflow was told there that it's cancelled, it would be told again. And whoever
   * has a lock has to give it back first.
   *
   * The engine and every run have to come to the same answer here and in `isLong`, because where a checkpoint was is a part of the keys of steps. */
  mustStay(lanes: number[]): boolean {
    return lanes.some(no => {
      const { history = [], lost } = this.lanes.get(no) ?? {};
      return history.some(({ what, state }, i) => {
        if (state === State.Cancelled) return true;
        if (lost || (state !== State.Held && state !== State.Posted) || !what.startsWith("lock ")) return false;
        return !history.some((e, k) => k > i && e.state === State.Freed && e.what === `un${what}`);
      });
    });
  }

  /** Whether these lanes have enough in them for a checkpoint. `size` is how big the state was at the last one. */
  isLong(lanes: number[], every: bigint, size: number): boolean {
    let steps = 0;
    let letters = 0;
    const all: string[] = [];
    for (const no of lanes) {
      const l = this.lanes.get(no);
      if (!l || l.lost) continue;
      for (const { what, answer, state, input = "" } of l.history) {
        steps++;
        for (const text of [what, state === State.Done || state === State.Failed ? answer : "", input]) letters += text.length, all.push(text);
      }
    }
    const most = Math.max(CHECKPOINT_BYTES, size);
    // A letter has at most three bytes here, so most of the time there's no need to look at them.
    return steps >= every || (letters * 3 >= most && all.reduce((n, text) => n + Buffer.byteLength(text), 0) >= most);
  }

  write(lane: number, step: number, what: string, answer: string, state: number): Entry {
    const l = this.lane(lane);
    const was = l.history[step - 1];
    l.last = this.count;
    return (l.history[step - 1] = { what, answer, state, fresh: false, tries: was?.tries ?? 0n, input: was?.what === what ? was.input : undefined });
  }

  /** With its length in front. */
  reply(status: number, text: string): Uint8Array {
    const stop = this.stop ?? { how: How.Ended, detail: 0n };
    if (stop.why !== undefined) [status, text] = [2, stop.why];
    const { pending, asks, reply } = this.line;
    const w = reply.clear().u32(0).u8(stop.how).u64(stop.detail).u8(6).u64(0n).u8(status).text(text);
    const count = w.u32(0).at;
    let fresh = 0;
    for (const [lane, l] of this.lanes) {
      for (let i = 0; i < l.history.length; i++) {
        if (!l.history[i].fresh || l.history[i].state !== State.Begun) continue;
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

/** The workflow itself, or one of the branches of `all` and `race`. */
class Branch {
  readonly id: string;
  /** It has been told that it's cancelled. That follows from its history. */
  #knows = false;
  /** Whoever started this branch has gone on after it ended. */
  #past = false;
  /** It has a lock, or had one where it split. */
  #locked = false;
  /** A lock whose part threw something that's no `Failure`. If that ends the run, someone fixes the code, and then the part goes on. */
  #owed = "";
  #desk: Desk;
  #lane: number;
  #step = 0;
  /** What goes into the step it's at. */
  #gave: string | undefined;
  #parent: Branch | undefined;
  /** If these are the rounds of a loop: how many there were before this one. */
  #rounds: bigint | undefined;
  #busy = false;
  #logs = 0;
  /** It ended or had to stop, so whatever still uses it gets nowhere. */
  #over = false;
  #run: number;
  #stopped: () => void = () => {};

  constructor(desk: Desk, lane = 0, parent?: Branch) {
    this.id = desk.id;
    this.#desk = desk;
    this.#lane = lane;
    this.#run = desk.run;
    this.#parent = parent;
    if (!parent) return;
    this.#knows = parent.#knows;
    this.#locked = parent.#locked;
    this.#past = parent.#past || desk.lane(parent.#lane).history.length > parent.#step;
  }

  get alive(): boolean {
    return !this.#over && this.#run === this.#desk.run;
  }

  /** The code did something that can't work. That ends the run here, even if the workflow catches the error. */
  refuse(why: string): Misuse {
    const e = new Misuse(why);
    if (this.alive) {
      this.#desk.run++;
      this.#desk.broke(e);
    }
    return e;
  }

  // ---- Steps

  step(kind: Kind, input: unknown[], act: (...input: never[]) => unknown): Promise<unknown> {
    return this.#enter(() => {
      const given = input.length > 1 ? toJson(input, `what goes into "${kind.name}"`) : toJson(input[0], `what goes into "${kind.name}"`);
      const gave = input.length === 0 || given === "" ? undefined : given;
      if (kind.most !== undefined) this.#room(kind, kind.most, gave);
      const known = this.#begin(kind, gave);
      if (known !== undefined) return fromJson(known);
      const { line } = this.#desk;
      const { stage } = line.client;
      return this.#act(kind, () => (stage ? stage.play(kind, act, input, line, this.id) : (act as (...input: unknown[]) => unknown)(...input)));
    });
  }

  async #act(kind: Kind, act: () => unknown): Promise<unknown> {
    const d = this.#desk;
    const { name, once } = kind;
    const from = performance.now();
    const doing = new Doing(name, this.#key(), this.id, d.line.client, () => Number(d.now / 1000000n));
    const finish = (value: unknown) => {
      if (doing.wrong) throw doing.wrong;
      return toJson(value, `what "${name}" returned`);
    };
    let answer: string;
    try {
      const value = place.run(doing, () => within(this.#traceparent, act));
      if (isThenable(value)) {
        const work = Promise.resolve(value).then(finish);
        if (!(await isSoon(work, this.#lane === 0))) this.#handOver(kind, doing, work, from);
        answer = await work;
      } else answer = finish(value);
    } catch (e) {
      if (e === halted) throw e;
      this.#alive();
      const why = doing.wrong ?? e;
      if (why instanceof Misuse) throw why;
      const reason = reasonOf(why);
      if (why instanceof Failure) {
        const text = fromFailure(why, reason);
        if (d.sampled) d.took(this.#lane, this.#step, from);
        return this.#giveUp(name, text);
      }
      if (once && !(why instanceof NotDone)) {
        if (d.sampled) d.took(this.#lane, this.#step, from);
        this.#set(name, "", State.Lost);
        complain(this.#desk.line.client.stage, this.#key(), name, why, `: ${nameOf(why)}: ${reason}`);
        throw new Interrupted(`interrupted at step ${this.#step}`, { cause: why });
      }
      return this.#again(name, reason, kind.backoff, why);
    }
    this.#alive();
    if (d.sampled) d.took(this.#lane, this.#step, from);
    this.#set(name, answer, State.Done);
    // What a later run gets too.
    return fromJson(answer);
  }

  /** It takes longer than a moment. So the run ends here, and the step goes on without it. The engine hears when it ends, and then the
   * workflow runs again. So this process can do other things meanwhile, and branches go on side by side. */
  #handOver({ name, once, limit, backoff: b }: Kind, doing: Doing, work: Promise<string>, from: number): never {
    this.#alive();
    const { line } = this.#desk;
    if (this.#entry()?.state !== State.Begun) this.#set(name, "", State.Begun);
    const { key } = doing;
    const ticket = line.leave();
    const end = (how: number, text: string) => {
      clearTimeout(timer);
      line.ended(ticket, how, text, from);
    };
    const again = (why: string, error?: unknown) => {
      complain(line.client.stage, key, name, error, `: ${error === undefined ? "timeout" : nameOf(error)}: ${why}`);
      end(1, why);
    };
    const ms = Number(limit / 1000000n);
    const timer = setTimeout(() => (once ? end(3, "") : again(`it took longer than ${ms / 1000} s`)), Math.min(Math.max(ms - (performance.now() - from), 0), 2 ** 31 - 1));
    // It doesn't keep a program from ending: whoever waits for the step does.
    timer.unref();
    work.then(
      answer => end(0, answer),
      e => {
        const why = doing.wrong ?? e;
        const reason = reasonOf(why);
        if (why instanceof Misuse) return end(4, reason);
        if (why instanceof Failure) {
          try {
            return end(2, fromFailure(why, reason));
          } catch (bad) {
            return end(4, reasonOf(bad));
          }
        }
        if (!once || why instanceof NotDone) return again(reason, why);
        complain(line.client.stage, key, name, why, `: ${nameOf(why)}: ${reason}`);
        end(3, "");
      },
    );
    this.#desk.asked++;
    line.asks.entry(9, this.#lane, this.#step, name).u64(BigInt(ticket)).u64(limit).u8(once ? 0 : 1).u64(b.first).u64(b.factor).u64(b.longest).u64(b.attempts);
    this.#halt(How.Suspended, FOREVER);
  }

  /** Goes on once fewer than `most` workflows are at this step. */
  #room({ name, once }: Kind, most: bigint, gave: string | undefined) {
    const d = this.#desk;
    const step = this.#next() + 1;
    const e = d.lane(this.#lane).history[step - 1];
    // Then it can't be cancelled any more, because it may have happened.
    let began = false;
    if (e) {
      if (e.what !== name) return;
      if (e.state === State.Waiting) {
        if (d.now < dueOf(e)) return;
      } else if (e.state === State.Begun) {
        if (once && !e.fresh) return;
        began = true;
      } else return;
    }
    const mine = d.rooms.get(`${this.#lane}.${step}`);
    const known = mine?.name === `room ${name}`;
    if (known && mine.inside) return;
    this.#step = step;
    this.#gave = gave;
    if (this.#cancelled() && !began) this.#giveIn(name);
    if (!known) this.#ask(11, name, w => w.u64(most));
    this.#halt(How.Suspended, FOREVER);
  }

  sleep(time: Time): Promise<void> {
    return this.#enter(() => {
      const ns = toNanos(millis(time));
      const due = BigInt(this.#record(`sleep ${ns}`, () => String(this.#desk.now + ns)));
      if (this.#desk.now < due) this.#rest(due);
    });
  }

  wait(name: string, timeout?: Time): Promise<unknown> {
    name = name.toWellFormed();
    return this.#enter(() => {
      const d = this.#desk;
      const ns = timeout === undefined ? FOREVER : toNanos(millis(timeout));
      const what = `wait ${name} ${ns}`;
      if (!this.#advance(what)) this.#set(what, String(ns >= FOREVER - d.now ? FOREVER : d.now + ns), State.Begun);
      if (this.#entry().state !== State.Done) {
        const due = BigInt(this.#entry().answer);
        if (d.inbox.some(m => m.name === name)) d.change(this.#lane, this.#step, { tag: 4, what, name });
        else if (d.now < due) this.#rest(due);
        else this.#set(what, "-", State.Done);
      }
      const got = this.#entry().answer;
      if (got[0] === "!") throw new Failure(got.slice(1));
      return got[0] === "+" ? fromJson(got.slice(1)) : undefined;
    });
  }

  send(to: string, name: string, text: string): Promise<boolean> {
    return this.#enter(() => {
      if (!this.#advance(`send ${to} ${name} ${text}`.toWellFormed())) this.#ask(1, to, w => w.text(name.toWellFormed()).text(text));
      this.#hearFirst();
      return this.#entry().answer === "sent";
    });
  }

  start(id: string, kind: string, input: string): Promise<void> {
    return this.#enter(() => {
      if (!this.#advance(`call ${id} ${kind}`.toWellFormed())) this.#ask(2, id, w => w.text("").text(kind).text(input));
    });
  }

  cancel(id: string): Promise<void> {
    return this.#enter(() => {
      if (!this.#advance(`cancel ${id}`)) this.#ask(6, id, () => {});
      this.#hearFirst();
    });
  }

  /** What it returned, as JSON. */
  result(id: string): Promise<string> {
    return this.#enter(() => {
      if (!this.#advance(`result ${id}`)) this.#ask(this.#cancelled() ? 7 : 3, id, () => {});
      if (this.#entry().state === State.Posted) this.#rest(FOREVER);
      const got = this.#entry().answer;
      if (got[0] === "+") return got.slice(1);
      throw got[0] === "-" ? toFailure(got.slice(1)) : new Failure(`there's no workflow ${id}`);
    });
  }

  async lock<T>(name: string, act: () => T | Promise<T>): Promise<T> {
    const what = `lock ${name}`.toWellFormed();
    await this.#enter(() => {
      if (name === "") throw new Misuse("a lock needs a name");
      if (this.#locked) throw new Misuse(`${what.replace(" ", ' "')}" is inside another lock, and then two workflows could wait for each other`);
      if (!this.#advance(what)) this.#ask(10, name.toWellFormed(), () => {});
      const { state } = this.#entry();
      if (state === State.Posted) this.#rest(FOREVER);
      // It's one of the workflow's own steps, and happens to have this name.
      if (state !== State.Held && state !== State.Freed) this.#halt(How.Ended, 0n, `the code changed at step ${this.#step}`);
      this.#locked = true;
    });
    let out: T;
    try {
      out = await act();
    } catch (e) {
      if (e instanceof Failure || e instanceof Interrupted) await this.#enter(() => this.#unlock(name));
      else if (this.alive) this.#owed = name;
      throw e;
    }
    await this.#enter(() => this.#unlock(name));
    return out;
  }

  #unlock(name: string) {
    const what = `unlock ${name}`.toWellFormed();
    if (!this.#advance(what)) this.#set(what, "", State.Freed);
    else if (this.#entry().state !== State.Freed) this.#halt(How.Ended, 0n, `the code changed at step ${this.#step}`);
    this.#locked = false;
  }

  // ---- What doesn't have to wait

  /** Milliseconds since 1970. */
  now(): number {
    return this.#quick("now()", () => Number(this.#record("now", () => String(this.#desk.now / 1000000n))));
  }

  patched(name: string): boolean {
    return this.#quick("patched()", () => {
      const what = `patched ${name}`.toWellFormed();
      const history = this.#desk.lane(this.#lane).history;
      let at = this.#step;
      while (history[at]?.state === State.Patched) {
        if (history[at++].what === what) {
          this.#step = at;
          return true;
        }
      }
      // It did something else here, or this branch had ended and what came after it depends on what it said.
      if (at < history.length || this.#past) return false;
      this.#step = at + 1;
      // That was for the step before.
      this.#gave = undefined;
      this.#set(what, "", State.Patched);
      return true;
    });
  }

  progress(value: unknown): void {
    this.#quick("progress()", () => {
      const text = toJson(value, "how far it is");
      const d = this.#desk;
      if (this.#wasHere() || d.progress === text) return;
      d.progress = text;
      d.line.pending.u8(63).u64(0n).text(text);
    });
  }

  /** Whether the workflow hasn't printed this yet. */
  isNew(): boolean {
    if (!this.alive) return false;
    const { logs } = this.#desk;
    const seen = ++this.#logs <= (logs[this.#lane] ?? 0);
    if (!seen) logs[this.#lane] = this.#logs;
    return !seen && !this.#wasHere();
  }

  /** Whether an earlier run already got to what comes next. */
  #wasHere(): boolean {
    const at = this.#next();
    return this.#past || at < this.#desk.lane(this.#lane).history.length || this.#desk.rooms.has(`${this.#lane}.${at + 1}`);
  }

  // ---- Side by side

  all(branches: readonly (() => unknown)[]): Promise<unknown[]> {
    return this.#enter(async () => {
      const first = this.#split(branches);
      const out: Settled[] = [];
      let worst: Stop | undefined;
      let anyKnows = this.#knows;
      for (const [i, branch] of branches.entries()) {
        const [ended, stop, knows] = await this.#branch(first + i, branch);
        if (ended) out.push(ended);
        worst = worse(worst, stop);
        anyKnows ||= knows;
      }
      this.#join(worst, anyKnows, first, branches.length);
      return out.map(o => {
        if (!o.ok) throw o.error;
        return o.value;
      });
    });
  }

  race(branches: readonly (() => unknown)[]): Promise<unknown> {
    return this.#enter(async () => {
      if (branches.length === 0) throw new Misuse("a race needs someone in it");
      const what = `first of ${branches.length}`;
      const first = this.#split(branches);
      // Once it's decided, only the winner runs again, to get at its answer.
      const known = this.#desk.lane(this.#lane).history[this.#step];
      const winner = known?.what === what ? Number(known.answer) : undefined;
      let worst: Stop | undefined;
      let anyKnows = this.#knows;
      for (const [i, branch] of branches.entries()) {
        if (winner !== undefined && winner !== i) continue;
        const [ended, stop, knows] = await this.#branch(first + i, branch);
        worst = worse(worst, stop);
        anyKnows ||= knows;
        if (!ended) continue;
        this.#record(what, () => String(i));
        this.#join(undefined, knows, first + i, 1);
        if (!ended.ok) throw ended.error;
        return ended.value;
      }
      this.#join(worst, anyKnows, first, branches.length);
    });
  }

  loop(first: unknown, round: (state: unknown) => unknown): Promise<unknown> {
    return this.#enter(async () => {
      if (typeof round !== "function") throw new Misuse("loop() takes a state and a function: loop({ heard: 0 }, async state => …)");
      const d = this.#desk;
      if (!this.#advance(LOOP)) d.change(this.#lane, this.#step, { tag: 68, what: LOOP, count: 0n, every: d.every, state: undefined });
      const { rounds } = this.#entry();
      // It's one of the workflow's own steps, and happens to have this name.
      if (!rounds) this.#halt(How.Ended, 0n, `the code changed at step ${this.#step}`);
      const own = new Branch(d, rounds.lane, this);
      own.#rounds = rounds.count;
      const ended = await own.attempt(async () => {
        let state = rounds.state === undefined ? first : fromJson(rounds.state);
        while (true) {
          const next = await round(state);
          if (next instanceof Done) return next.result;
          if (next === undefined) throw own.refuse("a round of loop() returned nothing: it has to return the state for the next one, or done(…)");
          state = own.#quick("another round", () => own.#roundOver(next));
        }
      });
      this.#alive();
      const { stop } = d;
      d.stop = undefined;
      this.#join(stop, own.#knows, own.#lane, 1);
      if (!ended!.ok) throw ended!.error;
      return ended!.value;
    });
  }

  /** Gives the state for the next round, which begins in a new lane if there's a checkpoint. */
  #roundOver(state: unknown): unknown {
    const d = this.#desk;
    const { [this.#parent!.#step - 1]: loop } = d.lane(this.#parent!.#lane).history;
    this.#rounds!++;
    if (this.#wasHere()) return state;
    // Every time, so that nobody has to wait for a checkpoint to hear that it can't be kept.
    const text = toJson(state, "the state of a loop");
    const under = d.under(this.#lane);
    if (!d.isLong(under, loop.rounds!.every, Buffer.byteLength(loop.rounds!.state ?? "")) || d.mustStay(under)) return state;
    d.change(this.#parent!.#lane, this.#parent!.#step, { tag: 68, what: LOOP, count: this.#rounds!, every: d.every, state: text });
    [this.#lane, this.#step, this.#logs, this.#gave] = [d.nextLane - 1, 0, 0, undefined];
    // As it will be for later runs, in case something gets lost on the way.
    return fromJson(text);
  }

  /** Gives the number of the first branch's lane. */
  #split(branches: readonly unknown[]): number {
    if (branches.some(b => typeof b !== "function")) throw new Misuse("all() and race() take functions: all([() => a(), () => b()])");
    const what = `split ${branches.length}`;
    if (!this.#advance(what)) this.#desk.change(this.#lane, this.#step, { tag: 8, what, count: branches.length });
    return Number(this.#entry().answer);
  }

  async #branch(lane: number, branch: () => unknown): Promise<[Settled | undefined, Stop | undefined, boolean]> {
    const d = this.#desk;
    const own = new Branch(d, lane, this);
    const ended = await own.attempt(branch);
    this.#alive();
    const stop = d.stop;
    d.stop = undefined;
    return [ended, stop, own.#knows];
  }

  /** What comes next depends on everything that these lanes did. */
  #join(stop: Stop | undefined, knows: boolean, first: number, count: number) {
    if (stop) this.#halt(stop.how, stop.detail, stop.why);
    this.#knows = knows;
    const { lanes } = this.#desk;
    const own = lanes.get(this.#lane)!;
    for (let i = first; i < first + count; i++) own.last = Math.max(own.last, lanes.get(i)!.last);
  }

  /** Runs `act` until it ends, or has to stop. */
  attempt(act: () => unknown): Promise<Settled | undefined> {
    return new Promise((done, broken) => {
      this.#stopped = () => done(undefined);
      const ended = (out: Settled) => {
        if (!this.alive) return;
        if (this.#busy) return void this.refuse("it ended while a step was still going: put `await` before every step");
        try {
          if (this.#owed) this.#unlock(this.#owed);
        } catch {
          // It's a `Halted`, and says why itself.
          this.#over = true;
          return done(undefined);
        }
        this.#over = true;
        done(out);
      };
      const threw = (error: unknown) => {
        if (error instanceof Failure || error instanceof Interrupted) return ended({ ok: false, error });
        if (!this.alive) return;
        this.#over = true;
        broken(error);
      };
      try {
        Promise.resolve(place.run(this, act)).then(value => ended({ ok: true, value }), threw);
      } catch (e) {
        threw(e);
      }
    });
  }

  // ---- Inside

  /** Every step goes through here. If it has to stop, it never settles. Most of the time the answer is known already, so that has to be quick. */
  #enter<T>(step: () => T | Promise<T>): Promise<Awaited<T>> {
    if (!this.alive) return never();
    if (this.#busy) return Promise.reject(this.refuse("two steps at once: put `await` before each one, or use all([() => a(), () => b()])"));
    this.#busy = true;
    let out: T | Promise<T>;
    try {
      if (this.#owed) this.#unlock(this.#owed), (this.#owed = "");
      out = step();
    } catch (e) {
      return this.#leave(e);
    }
    if (out instanceof Promise) {
      return out.then(
        value => ((this.#busy = false), value),
        e => this.#leave(e),
      ) as Promise<Awaited<T>>;
    }
    this.#busy = false;
    return Promise.resolve(out);
  }

  /** A step threw this. */
  #leave(e: unknown): Promise<never> {
    this.#busy = false;
    if (e instanceof Misuse) return Promise.reject(this.refuse(e.message));
    if (e !== halted) return Promise.reject(e);
    if (this.alive) {
      this.#over = true;
      this.#stopped();
    }
    return never();
  }

  /** The same for what gives its answer at once. If it has to stop, it throws something, and nothing that the workflow does then counts. */
  #quick<T>(what: string, act: () => T): T {
    if (!this.alive) throw halted;
    if (this.#busy) throw this.refuse(`${what} while a step was still going: put \`await\` before every step`);
    try {
      if (this.#owed) this.#unlock(this.#owed), (this.#owed = "");
      return act();
    } catch (e) {
      if (e instanceof Misuse) throw this.refuse(e.message);
      if (e === halted && this.alive) {
        this.#over = true;
        this.#stopped();
      }
      throw e;
    }
  }

  /** After waiting for someone else's code: the run may be over. */
  #alive() {
    if (!this.alive) throw halted;
  }

  #halt(how: number, detail = 0n, why?: string): never {
    this.#desk.stop = { how, detail, why };
    throw halted;
  }

  #cancelled(): boolean {
    return this.#desk.cancelled && !this.#knows;
  }

  /** Tells the workflow that it's cancelled, instead of waiting. Only once, so it can wait while it cleans up. */
  #giveIn(what: string): never {
    this.#set(what, CANCELLED, State.Cancelled);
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
    if (this.#entry().state === State.Posted) this.#halt(How.Suspended, FOREVER);
  }

  #entry(): Entry {
    return this.#desk.lane(this.#lane).history[this.#step - 1];
  }

  #key(): string {
    return this.#lane === 0 ? `${this.id}#${this.#step}` : `${this.id}#${this.#lane}.${this.#step}`;
  }

  /** What this step is part of, as a W3C `traceparent`. `undefined` if it isn't traced. */
  get #traceparent(): string | undefined {
    const t = this.#desk.trace;
    if (t === "") return undefined;
    const trace = t.slice(3, 35);
    return `00-${trace}-${(hash(Buffer.from(`${trace} ${this.id} ${this.#lane} ${this.#step}`), 0n) || 1n).toString(16).padStart(16, "0")}-${t.slice(53)}`;
  }

  /** How many steps come before the next one. The code doesn't ask for patches in between any more. */
  #next(): number {
    const { history } = this.#desk.lane(this.#lane);
    let at = this.#step;
    while (history[at]?.state === State.Patched) at++;
    return at;
  }

  /** Moves to the next step. `true` if it has been here before. */
  #advance(what: string, gave?: string): boolean {
    this.#step = this.#next() + 1;
    this.#gave = gave;
    const e = this.#desk.lane(this.#lane).history[this.#step - 1];
    if (!e) return false;
    if (e.what !== what) this.#halt(How.Ended, 0n, otherStep(this.#before(), e.what, what));
    if (e.input !== undefined && gave !== undefined && !sameJson(e.input, gave)) this.#halt(How.Ended, 0n, otherInput(what, e.input, gave));
    if (e.state === State.Cancelled) {
      this.#knows = true;
      throw new Cancelled(CANCELLED);
    }
    return true;
  }

  /** The step before this one, or before the split if this is the first in a branch. */
  #before(): string | undefined {
    let at: Branch | undefined = this;
    let i = this.#step - 1;
    while (at) {
      const { history } = this.#desk.lane(at.#lane);
      while (i > 0) if (history[--i].state !== State.Patched) return history[i].what;
      if (at.#rounds !== undefined) return NEW_ROUND;
      at = at.#parent;
      if (at) i = at.#step;
    }
  }

  /** What went into it is written down after the first record about it. */
  #note() {
    const e = this.#entry();
    if (this.#gave === undefined || e.input !== undefined) return;
    e.input = this.#gave;
    this.#desk.line.pending.u8(62).u64(0n).u32(this.#lane).u32(this.#step).text(this.#gave);
  }

  #set(what: string, answer: string, state: number) {
    this.#desk.change(this.#lane, this.#step, { tag: 3, what, answer, state });
    this.#note();
  }

  #record(what: string, first: () => string): string {
    if (!this.#advance(what)) this.#set(what, first(), State.Done);
    return this.#entry().answer;
  }

  #ask(tag: number, what: string, rest: (w: Writer) => void): never {
    this.#desk.asked++;
    rest(this.#desk.line.asks.entry(tag, this.#lane, this.#step, what));
    this.#halt(How.Suspended, FOREVER);
  }

  /** Nothing may reach the outside before everything that led to it is on disk. */
  #settle() {
    if (this.#desk.lane(this.#lane).last > this.#desk.saved) this.#halt(How.Saving);
  }

  /** The recorded answer, or `undefined` to do it now. */
  #begin({ name, once }: Kind, input: string | undefined): string | undefined {
    if (this.#advance(name, input)) {
      const e = this.#entry();
      if (e.state === State.Done) return e.answer;
      if (e.state === State.Lost) throw new Interrupted(`interrupted at step ${this.#step}`);
      if (e.state === State.Failed) throw toFailure(e.answer);
      if (e.state === State.Away) this.#halt(How.Suspended, FOREVER);
      if (e.state !== State.Begun && e.state !== State.Waiting) this.#halt(How.Ended, 0n, `the code changed at step ${this.#step}`);
      if (e.state === State.Begun) {
        this.#settle();
        if (!once || e.fresh) {
          e.fresh = false;
          return undefined;
        }
        this.#set(name, "", State.Lost);
        throw new Interrupted(`interrupted at step ${this.#step}`);
      }
      if (this.#desk.now < dueOf(e)) this.#rest(dueOf(e));
    }
    if (once) {
      this.#set(name, "", State.Begun);
      this.#entry().fresh = true;
    }
    this.#settle();
    return undefined;
  }

  #again(what: string, why: string, b: Nanos, error: unknown): never {
    const d = this.#desk;
    const tries = 1n + (this.#entry()?.tries ?? 0n);
    if (tries >= b.attempts) this.#giveUp(what, why);
    if (this.#cancelled()) this.#giveIn(what);
    const wait = waitAfter(b, tries, `${this.id}#${this.#lane}.${this.#step}`);
    const due = wait > FOREVER - d.now ? FOREVER : d.now + wait;
    // Or a mistake in the code would be tried for ever, and nobody would know.
    complain(this.#desk.line.client.stage, this.#key(), what, error, `, attempt ${tries}: ${nameOf(error)}: ${why}. Again in ${(Number(wait) / 1e9).toFixed(1)} s`);
    d.change(this.#lane, this.#step, { tag: 13, what, answer: `${due} -${why}`, tries });
    this.#note();
    this.#halt(How.Suspended, due);
  }

  #giveUp(what: string, why: string): never {
    this.#set(what, why, State.Failed);
    throw toFailure(why);
  }
}

// ---- Why a workflow no longer fits what it did. Blood says the same, in known.blood.

function otherStep(before: string | undefined, was: string, now: string): string {
  const how = before === undefined ? `the code now begins with ${inWords(now)}, but this workflow began with ${inWords(was)}` : `after ${inWords(before)}, the code now does ${inWords(now)}, but this workflow did ${inWords(was)}`;
  return `${how}. If you added ${inWords(now)}, put it in: if (patched("…"))`;
}

function otherInput(what: string, was: string, now: string): string {
  let at = 0;
  while (at < was.length && at < now.length && was[at] === now[at]) at++;
  const around = (s: string) => {
    if (s.length <= 200) return s;
    const from = Math.max(at - 60, 0);
    return `${from > 0 ? "…" : ""}${s.slice(from, from + 200).toWellFormed()}${from + 200 < s.length ? "…" : ""}`;
  };
  return `${beginning(what)}: input was ${around(was)}, now ${around(now)}`;
}

function inWords(what: string): string {
  const [first, ...rest] = what.split(" ");
  if (first === "wait") return `signal "${rest.slice(0, -1).join(" ")}"`;
  if (first === "sleep") return "a sleep";
  if ((first === "lock" || first === "unlock") && rest.length) return `${first} "${rest.join(" ")}"`;
  if (first === "call" && rest.length === 2) return `the start of ${rest[1]} ${rest[0]}`;
  if (first === "result" && rest.length) return `the result of ${rest.join(" ")}`;
  if (what === LOOP) return "a loop";
  if (what === NEW_ROUND) return "the beginning of a round";
  if (first === "split" && rest.length) return `${rest[0]} things side by side`;
  return `"${beginning(what)}"`;
}

function beginning(s: string): string {
  return s.length <= 100 ? s : `${s.slice(0, 100).toWellFormed()}…`;
}

/** The order of what's in an object doesn't matter. */
function sameJson(a: string, b: string): boolean {
  if (a === b) return true;
  const sorted = (_: string, v: unknown) => (v && typeof v === "object" && !Array.isArray(v) ? Object.fromEntries(Object.entries(v).sort(([x], [y]) => (x < y ? -1 : 1))) : v);
  try {
    return JSON.stringify(JSON.parse(a), sorted) === JSON.stringify(JSON.parse(b), sorted);
  } catch {
    return false;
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

function isThenable(value: unknown): value is PromiseLike<unknown> {
  return typeof (value as { then?: unknown } | null | undefined)?.then === "function";
}

const UNITS = { ms: 1, s: 1000, m: 60_000, h: 3_600_000, d: 86_400_000 };

/** How many milliseconds that is. */
function millis(time: Time): number {
  const [, n, unit] = /^(\d+(?:\.\d+)?)(ms|s|m|h|d)$/.exec(String(time)) ?? [];
  if (unit === undefined) throw new Misuse(`${JSON.stringify(time)} isn't a time: write "90s", "5m", "1h" or "3d"`);
  const ms = Number(n) * UNITS[unit as keyof typeof UNITS];
  if (ms > 9e12) throw new Misuse(`"${time}" is too long: at most 100,000 days`);
  return ms;
}

function toNanos(ms: number): bigint {
  return BigInt(Math.round(ms * 1000)) * 1000n;
}

const nameOf = (error: unknown) => (error instanceof Error ? error.name : "threw");

/** Which steps `clot dev` has shown an error of. */
const shown = new Set<string>();

/** This file, as it's called in the stack of an error. */
const THIS_FILE = /([^\s(]+):\d+:\d+\)?$/.exec(new Error().stack?.split("\n")[1] ?? "")?.[1];

/** With where in the program it was, and without what clot itself was doing. */
function showError(e: unknown): void {
  const was = e instanceof Error ? e.stack : undefined;
  if (!was || !THIS_FILE || Object.isFrozen(e)) return console.error(e);
  const lines = was.split("\n");
  const its = lines.filter(l => !/^\s+at /.test(l) || (!l.includes(THIS_FILE) && !l.includes("node:internal")));
  (e as Error).stack = its.some(l => /^\s+at /.test(l)) ? its.join("\n") : was;
  console.error(e);
  (e as Error).stack = was;
}

/** Says that a step failed. `clot dev` says so itself, so there it's only where, and only the first time. A test hears of it once, too. */
function complain(stage: Stage | undefined, who: string, what: string, error: unknown, how: string) {
  const which = `${who} ${what}`;
  if (stage?.shown.has(which)) return;
  stage?.shown.add(which);
  if (stage || !process.env.CLOT_DEV) return console.error(`clot: ${which}${how}`);
  if (error === undefined || shown.has(which)) return;
  if (shown.size === 1000) shown.clear();
  shown.add(which);
  showError(error);
}

/** How long to wait before a step is tried again. */
const USUAL: Nanos = { first: 100_000_000n, factor: 2n, longest: 60_000_000_000n, attempts: 2n ** 64n - 1n };

/** When a step that failed is due again. */
function dueOf(e: Entry): bigint {
  return BigInt(e.answer.split(" ")[0]);
}

function least(a: bigint, b: bigint): bigint {
  return a < b ? a : b;
}

function waitAfter(b: Nanos, n: bigint, key: string): bigint {
  let ns = least(b.first, b.longest);
  for (let i = 1n; i < n; i++) {
    if (ns >= b.longest) break;
    ns = ns > b.longest / b.factor ? b.longest : ns * b.factor;
  }
  return ns - (BigInt(crc32c(utf8.encode(`${key} ${n}`))) % (ns / 2n + 1n));
}

/** Which of two stops the whole run ends with. */
function worse(a: Stop | undefined, b: Stop | undefined): Stop | undefined {
  if (!a || !b) return a ?? b;
  for (const how of [How.Ended, How.Saving]) {
    if (a.how === how) return a;
    if (b.how === how) return b;
  }
  return b.detail < a.detail ? b : a;
}

function reasonOf(why: unknown): string {
  return (why instanceof Error ? why.message || why.name : String(why)).toWellFormed();
}

/** A failure as one text. Most have no data, and then it's just the reason. */
function fromFailure(e: Failure, reason: string): string {
  const data = toJson(e.data, "the data of a Failure");
  return data || reason.startsWith(HAS_DATA) ? `${HAS_DATA}${utf8.encode(reason).length}:${reason}${data}` : reason;
}

function toFailure(text: string): Failure {
  const colon = text.indexOf(":");
  const bytes = utf8.encode(text.slice(colon + 1));
  const size = /^\d+$/.test(text.slice(1, colon)) ? Number(text.slice(1, colon)) : Infinity;
  if (!text.startsWith(HAS_DATA) || size > bytes.length || (bytes[size] & 0xc0) === 0x80) return new Failure(text);
  return new Failure(text8.decode(bytes.subarray(0, size)), fromJson(text8.decode(bytes.subarray(size))));
}

/** Nothing at all is an empty text. */
function toJson(value: unknown, what: string): string {
  if (value === undefined) return "";
  if (typeof value === "string" || typeof value === "number" || typeof value === "boolean" || value === null) return JSON.stringify(value);
  const why = isThenable(value) ? "is a promise: put `await` before it" : value instanceof Map || value instanceof Set ? `is a ${value.constructor.name}, and that isn't JSON` : "isn't JSON";
  let text: string | undefined;
  try {
    if (why === "isn't JSON") text = JSON.stringify(value);
  } catch (e) {
    throw new Misuse(`${what} ${why}: ${reasonOf(e)}`);
  }
  if (text === undefined) throw new Misuse(`${what} ${why}`);
  return text;
}

/** The same, but in a workflow it's a mistake in its code. */
function given(value: unknown, what: string): string {
  try {
    return toJson(value, what);
  } catch (e) {
    const at = place.getStore();
    throw at instanceof Branch ? at.refuse((e as Error).message) : e;
  }
}

/** Something that others sent may be just a text. */
function fromJson(text: string): unknown {
  if (text === "") return undefined;
  try {
    return JSON.parse(text);
  } catch {
    return text;
  }
}

// ---- Bytes

const utf8 = new TextEncoder();
const text8 = new TextDecoder("utf-8", { ignoreBOM: true });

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
  /** For steps that start other workflows. */
  client: Engine;
  /** The workflow it's running. */
  now: Desk | undefined;
  /** Workflows that the engine asked to keep. */
  desks = new Map<number, Desk>();
  #ahead: bigint | undefined;
  constructor(client: Engine) {
    this.client = client;
  }
  #sent = 0n;
  #read = 0;
  #tickets = 0;
  #away = new Map<number, { told: boolean; end?: Uint8Array }>();
  #untold: number[] = [];
  /** Sends something that isn't an answer to a job. */
  say: (data: Uint8Array) => void = () => {};
  /** Ends the connection, as if this program had. */
  drop: () => void = () => {};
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
    // In `simulate`, it stands still while anyone does something.
    return this.client.stage ? this.#sent : toNanos(ms) + (this.#ahead ?? 0n);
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
  let first = r.u8();
  if (first === 70) [d.every, first] = [r.u64(), r.u8()];
  if (first !== 1) throw new Error("a job starts with its workflow");
  [d.id, , d.kind, d.input] = [r.text(), r.text(), r.text(), r.text()];
  while (r.left > 0) {
    const tag = r.u8();
    if (tag === 2 || tag === 12) {
      r.u64();
      d.inbox.push({ name: r.text(), payload: r.text(), bad: tag === 12 });
    } else if (tag === 11) {
      // Something that its key keeps. Only workflows from Blood use those.
      for (let i = 0; i < 3; i++) r.text();
    } else if (tag === 16) {
      r.u64();
      d.cancelled = true;
    } else if (tag === 57) {
      r.u64();
      d.trace = r.text();
    } else if (tag === 62) {
      r.u64();
      d.lane(r.u32()).history[r.u32() - 1].input = r.text();
    } else if (tag === 68) {
      r.u64();
      const [lane, step, count, every] = [r.u32(), r.u32(), r.u64(), r.u64()];
      r.u64();
      d.apply(lane, step, { tag, what: LOOP, count, every, state: r.u8() === 1 ? r.text() : undefined });
    } else if (tag === 69) {
      r.u64();
      [d.nextLane] = [r.u32(), r.u64()];
    } else {
      r.u64();
      const [lane, step, what] = [r.u32(), r.u32(), r.text()];
      if (tag === 3) d.apply(lane, step, { tag, what, answer: r.text(), state: r.u8() });
      else if (tag === 8) d.apply(lane, step, { tag, what, count: r.u32() });
      else if (tag === 13) d.apply(lane, step, { tag, what, answer: r.text(), tries: r.u64() });
      else if (tag === 61) r.u64(), d.rooms.set(`${lane}.${step}`, { name: what, inside: r.u8() === 1 });
      else throw new Error(`record ${tag} is new to this version`);
    }
  }
  for (const l of d.lanes.values()) l.last = 0;
  for (const [lane] of unsaved) d.lane(lane).last = d.count + 1;
  for (const [lane, step] of fresh) d.lane(lane).history[step - 1].fresh = true;
  return d;
}

type Table = Map<string, Workflow<never, unknown>>;

/** What this program has, by name. */
function tableOf(workflows: readonly Workflow<never, unknown>[]): Table {
  if (!Array.isArray(workflows)) throw new TypeError("give the workflows in a list: serve([order])");
  const table: Table = new Map();
  for (const w of workflows) {
    if (!(w instanceof Workflow)) throw new TypeError(`${typeof w === "function" ? w.name || "that" : JSON.stringify(w)} isn't a workflow: make it one with workflow("name", …)`);
    if (table.has(w.name)) throw new Error(`there are two workflows called "${w.name}"`);
    table.set(w.name, w);
  }
  return table;
}

async function runJob(r: Reader, line: Line, workflows: Table): Promise<Uint8Array> {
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
    for (const l of d.lanes.values()) l.last = 0;
  } else {
    d = unpack(r, line);
    if (place !== NOWHERE) line.desks.set(place, d);
  }
  line.now = d;
  d.saved = d.count;
  d.run++;
  let [status, text] = [3, ""];
  try {
    const its = workflows.get(d.kind);
    if (!its) throw new Misuse(`this worker has no workflow called ${JSON.stringify(d.kind)}`);
    const ended = await new Promise<Settled | undefined>((done, broken) => {
      d.broke = broken;
      new Branch(d).attempt(() => its.act(fromJson(d.input) as never)).then(done, broken);
    });
    if (ended?.ok) [status, text] = [0, toJson(ended.value, `what "${d.kind}" returned`)];
    else if (ended) [status, text] = [1, ended.error instanceof Failure ? fromFailure(ended.error, ended.error.message.toWellFormed()) : reasonOf(ended.error)];
  } catch (e) {
    // A mistake in the code. Set aside, so that it can be fixed and tried again.
    showError(e);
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
  /** Where the engine is: `CLOT_URL`, or this machine. For a cluster, all its machines, in `CLOT_URL` with commas between them. If the
   * engine started this program, it already knows. */
  url?: string | string[];
  /** What the engine has as `CLOT_TOKEN`. */
  token?: string;
  /** Which version of the code this is, for example its commit. If it isn't given, it's `CLOT_VERSION`. A workflow stays with the version that
   * it began on. Without one, there's nothing to keep apart, and `patched` is for changes. */
  version?: string;
  /** How many workflows to run at once, each over its own connection. More than one only helps if steps keep this program busy without
   * waiting. But if one crashes it, the engine can't tell which one it was. */
  atOnce?: number;
  /** How many workflows each connection can have at once, including those whose slow steps go on here. The next ones go to whoever has room
   * first. Usually that's 1000, of which 256 can be waiting. */
  ahead?: number;
};

/** How a worker says that it's here, which version of the workflows it has, which workflows, and which signals those wait for. */
function helloOf(version: string | undefined, workflows: Table): Uint8Array {
  version ??= process.env.CLOT_VERSION ?? "";
  const name = utf8.encode(version);
  if (name.length > 200 || name.some(b => b < 33 || b === 127)) throw new Error(`"${version}" can't be a version: at most 200 bytes, without spaces`);
  if (!workflows.size || workflows.size > 10000 || signals.size > 10000) throw new Error("a worker needs at least one workflow, and at most 10000 of them and of signals");
  const parts = [Buffer.from("ELLO"), u32(name.length), Buffer.from(name)];
  for (const all of [[...workflows.keys()], [...signals]]) {
    parts.push(u32(all.length));
    for (const one of all) parts.push(u32(Buffer.byteLength(one)), Buffer.from(one));
  }
  const all = Buffer.concat(parts);
  if (all.length > 1 << 20) throw new Error("the names of these workflows and signals are too long");
  return all;
}

function u32(n: number): Buffer {
  const b = Buffer.alloc(4);
  b.writeUInt32LE(n);
  return b;
}

function urlsOf(url: string | string[] | undefined): string | string[] {
  return url ?? process.env.CLOT_URL?.split(",").map(u => u.trim()) ?? "http://127.0.0.1:7878";
}

/** Runs these workflows, until this program is told to stop.
 *
 * It connects to the engine, and again whenever the connection breaks. It only throws if the engine says no. On SIGTERM and SIGINT it finishes the
 * steps it's on, and then exits. */
export async function serve(workflows: readonly Workflow<never, unknown>[], options: ServeOptions = {}): Promise<never> {
  const table = tableOf(workflows);
  const hello = helloOf(options.version, table);
  const token = options.token ?? process.env.CLOT_TOKEN ?? "";
  // The engine that started this program talks to it here.
  const isIts = process.env.CLOT_STDIO === "1";
  delete process.env.CLOT_STDIO;
  return isIts ? obey(table, hello, new Engine(urlsOf(undefined), { token })) : connect(table, hello, urlsOf(options.url), token, options);
}

async function obey(workflows: Table, hello: Uint8Array, client: Engine): Promise<never> {
  // Anything else that prints would garble what the engine hears, so that goes to stderr.
  process.stdout.write = process.stderr.write.bind(process.stderr) as typeof process.stdout.write;
  // Bun's console doesn't go through there.
  console.log = console.info = console.debug = console.error;
  say(hello);
  const line = new Line(client);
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

/** @internal Which engine has it, if there are several. This only saves a detour: whichever machine is asked knows where to go. */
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

async function connect(workflows: Table, hello: Uint8Array, url: string | string[], token: string, options: ServeOptions): Promise<never> {
  new Where(url);
  const life: Life = { leaving: false, watched: false, wake: new Set(), hello, client: new Engine(url, { token }), ahead: options.ahead, engines: 0 };
  const leave = () => {
    life.leaving = true;
    for (const w of life.wake) w();
  };
  process.once("SIGTERM", leave).once("SIGINT", leave);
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

type Life = { leaving: boolean; watched: boolean; wake: Set<() => void>; hello: Uint8Array; client: Engine; ahead?: number; tally?: Tally; engines: number; spread?: (engines: number) => void };

/** What the connections of a function do. `last` is when one of them last did something. */
type Tally = { busy: number; jobs: number; last: number; met: boolean };

/** Keeps one connection. */
async function stay(where: Where, token: string, workflows: Table, life: Life, engine = 0) {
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
      if (!life.client.stage) console.error(`clot: ${at.host}: ${(e as Error).message}. Connecting again`);
      where.next(url, engine);
    }
    // They shouldn't all come back at the same moment.
    // One that worked for a while says nothing about the next.
    pause = met && Date.now() - met > 1000 ? first : Math.min(pause * grows, longest);
    // In a test, nobody waits for that.
    if (life.client.stage) pause = 1;
    await new Promise<void>(done => {
      const over = () => (clearTimeout(timer), life.wake.delete(over), done());
      const timer = setTimeout(over, pause * (0.5 + Math.random() / 2));
      life.wake.add(over);
    });
  }
}

/** One connection, from beginning to end. Gives where to go instead, if it's told to. */
function visit(where: Where, token: string, workflows: Table, life: Life, engine = 0, met?: () => void): Promise<string | undefined> {
  const from = where.at(engine);
  const at = new URL(from);
  return new Promise((done, broken) => {
    const secure = at.protocol === "https:";
    const host = at.hostname.replace(/^\[|\]$/g, "");
    const port = Number(at.port) || (secure ? 443 : 80);
    const socket = secure ? tls.connect({ host, port, servername: net.isIP(host) ? undefined : host }) : net.connect({ host, port });
    socket.setNoDelay(true);
    const line = new Line(life.client);
    let have: Buffer = Buffer.alloc(0);
    let [open, busy, left, heard] = [false, false, false, Date.now()];
    const end = (why?: Error, to?: string) => {
      clearInterval(beat);
      life.wake.delete(leave);
      life.client.stage?.lines.delete(end);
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
      setTimeout(end, 2000).unref();
    };
    line.say = data => void socket.write(data);
    line.drop = end;
    life.client.stage?.lines.add(end);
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

/** The connection broke, and nobody knows whether the engine got it. */
export class Unsure extends Error {
  name = "Unsure";
}

/** `result` didn't come in time. */
export class TimedOut extends Error {
  name = "TimedOut";
}

export type Status =
  | { id: string; status: "running"; later_ms?: number }
  | { id: string; status: "done"; result: unknown }
  | { id: string; status: "failed" | "stuck"; reason: string; data?: unknown };

/** `unfinished` counts the workflows that began on it, and `ready` those that wait for a worker. They're not there
 * for workers without a version. If other workers run its workflows, `runs_on` says which. */
export type Version = { version: string; current: boolean; workers: number; unfinished?: number; ready?: number; runs_on?: string };

export interface ClientOptions {
  token?: string;
  /** If the engine can't be reached, how long to keep trying. Without this, 30 s. */
  patience?: Time;
}

/** Which workflows to list. `prefix` is what their id begins with. */
export type Which = { status?: Status["status"] | "paused" | "unfinished"; doing?: Listed["doing"]; kind?: string; version?: string; prefix?: string };

/** Times are in milliseconds since 1970. `wakes` is when it goes on by itself. */
export type Listed = Status & {
  id: string;
  kind?: string;
  version?: string;
  began?: number;
  ended?: number;
  wakes?: number;
  paused?: true;
  /** What it's doing now, unless it has ended. */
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
  /** How many steps it goes through whenever something happens, if that's so many that it's slow. A `loop` keeps them few. */
  long?: number;
};

/** One step. `until` is how long it waits. Answers and inputs are as the engine keeps them, so they're JSON. That of a `wait` has a `+` before it, or
 * is `-` if the time was up. */
export type Did = {
  step: number;
  branch?: number;
  what: string;
  state: "begun" | "done" | "waiting" | "calling" | "retrying" | "failed" | "unsure" | "cancelled" | "patched" | "looping";
  /** For a `loop` that had a checkpoint, the state that was written down there. */
  answer?: string;
  /** How many rounds that was after. */
  rounds?: number;
  /** What a failure came with. */
  data?: unknown;
  /** What went into it, if the workflow says so. */
  input?: string;
  /** What went wrong the last time, if it's tried again. */
  error?: string;
  tries?: number;
  at?: number;
  until?: number;
};

/** What a workflow did between two checkpoints. It began and ended there. */
export type Before = { id: string; checkpoint: number; kind?: string; version?: string; began?: number; ended?: number; steps: Did[] };

export type History = Listed & {
  /** How many checkpoints its loops had. What was before one is in `history(id, { checkpoint })`. */
  checkpoints?: number;
  waits_for?: string[];
  cancelled?: boolean;
  /** How far it says it is. */
  progress?: unknown;
  /** About how much memory it takes, in bytes. */
  bytes?: number;
  input?: string;
  steps?: Did[];
  /** Those it hasn't read. */
  signals?: { name: string; payload: string }[];
};

/** Starts workflows and talks to them, from any program, with an engine that you say.
 *
 *     const clot = new Client("https://clot.example.com", { token });
 *     const h = await clot.start(order, "order-1", item);
 *     console.log(await h.result());
 *
 * For a cluster, give the addresses of all its machines. */
export class Client {
  #engine: Engine;
  constructor(url?: string | string[], options: ClientOptions = {}) {
    this.#engine = (url as unknown) instanceof Engine ? (url as unknown as Engine) : new Engine(urlsOf(url), { token: options.token ?? process.env.CLOT_TOKEN, patience: options.patience });
  }

  /** The same as `start` and `get` for this engine. */
  start<I, O>(flow: Workflow<I, O>, id: string, ...input: One<I>): Promise<Handle<O>> {
    return this.#engine.begin(flow, id, input[0]);
  }
  get<O>(_flow: Workflow<never, O>, id: string): Handle<O> {
    return new Handle<O>(id, this.#engine);
  }

  /** How it's doing, or `undefined` if there's no such workflow. */
  async status(id: string): Promise<Status | undefined> {
    const got = await this.#engine.call("GET", ["workflows", id], {}, undefined, 404);
    return got.status === 404 ? undefined : readable(JSON.parse(got.text));
  }

  /** Every workflow that fits, one after the other. They come in no useful order, and one that ends meanwhile can come twice. */
  async *list(which: Which = {}): AsyncGenerator<Listed> {
    const query = Object.fromEntries(Object.entries(which).filter(([, v]) => v)) as Record<string, string>;
    for (;;) {
      const page: { workflows: Listed[]; next?: string } = JSON.parse((await this.#engine.call("GET", ["workflows"], query)).text);
      yield* page.workflows.map(readable);
      if (page.next === undefined) return;
      query.from = page.next;
    }
  }

  /** What a workflow did and what it waits for, or `undefined` if there's no such workflow. Once it has ended, it only has `steps` if it failed, or
   * if the engine was told to keep them. */
  async history(id: string): Promise<History | undefined>;
  /** What it did before a checkpoint of a `loop`, since the one before that. They're counted from 1. `undefined` if there was none, or if that isn't
   * kept any more. */
  async history(id: string, which: { checkpoint: number }): Promise<Before | undefined>;
  async history(id: string, { checkpoint }: { checkpoint?: number } = {}): Promise<History | Before | undefined> {
    const got = await this.#engine.call("GET", ["workflows", id, "history", ...(checkpoint === undefined ? [] : [String(checkpoint)])], {}, undefined, 404);
    return got.status === 404 ? undefined : readable(JSON.parse(got.text));
  }

  /** Runs a stuck workflow again, once its code is fixed. */
  async retry(id: string): Promise<void> {
    await this.#engine.call("POST", ["workflows", id, "retry"], {});
  }

  /** Ends a workflow at once, stuck or not, without telling it. Nothing gets undone. */
  async kill(id: string): Promise<void> {
    await this.#engine.call("POST", ["workflows", id, "kill"], {});
  }

  /** Has a workflow do nothing until `resume`. Whatever it's in the middle of gets finished first. Signals and results still reach it, but it only
   * looks at them later. */
  async pause(id: string): Promise<void> {
    await this.#engine.call("POST", ["workflows", id, "pause"], {});
  }

  async resume(id: string): Promise<void> {
    await this.#engine.call("POST", ["workflows", id, "resume"], {});
  }

  /** Every version that has workers or unfinished workflows. Once nothing is unfinished and it isn't current, its workers can go. */
  async versions(): Promise<Version[]> {
    return JSON.parse((await this.#engine.call("GET", ["versions"], {})).text).versions;
  }

  /** New workflows get this version. Those that began stay with theirs. */
  async promote(version: string): Promise<void> {
    await this.#engine.call("POST", ["versions", version, "promote"], {});
  }

  /** Has the workers with version `to` run what began on `version`. Workflows that did something that `to` wouldn't have done get stuck. To undo
   * it, move `version` to itself, and `retry` those. */
  async moveVersion(version: string, to: string): Promise<void> {
    await this.#engine.call("POST", ["versions", version, "move"], { to });
  }

  /** The same for one workflow. If it was stuck, `retry` it afterwards. */
  async move(id: string, to: string): Promise<void> {
    await this.#engine.call("POST", ["workflows", id, "move"], { to });
  }
}

/** Results and data are JSON, or a text from workflows that don't say. */
function readable<T extends object>(s: T): T {
  const its = s as Record<string, unknown>;
  for (const k of ["result", "data", "progress"]) if (typeof its[k] === "string") its[k] = fromJson(its[k]);
  return s;
}

/** Talks to an engine over HTTP. */
class Engine {
  /** Only in `simulate`. */
  stage?: Stage;
  #where: Where;
  /** How many there are, as far as it knows. */
  #engines = 1;
  #headers: Record<string, string>;
  #patience: number;

  constructor(url: string | string[], { token, patience = "30s" }: ClientOptions = {}) {
    this.#where = new Where(url, token);
    this.#headers = { "content-type": "application/json", ...(token ? { authorization: `Bearer ${token}` } : {}) };
    this.#patience = millis(patience);
  }

  /** It's safe to repeat. If there's a different one with this id, that's `Refused`. */
  async begin<O>(flow: Workflow<never, O>, id: string, input: unknown): Promise<Handle<O>> {
    const h = new Handle<O>(id, this);
    const traceparent = runningTrace();
    await this.#send("PUT", ["workflows", h.id], { kind: flow.name }, given(input, `the input of ${id}`), [], traceparent ? { ...this.#headers, traceparent } : this.#headers);
    return h;
  }

  /** What it returned, as JSON. */
  async result(id: string, timeout?: Time): Promise<string> {
    // A step that waits is something that goes on, so there the clock can't move.
    if (this.stage && !place.getStore()) return this.stage.result(id, timeout);
    const began = performance.now();
    const end = began + (timeout === undefined ? Infinity : millis(timeout));
    for (;;) {
      const left = Math.max(0, Math.min(30_000, end - performance.now()));
      const s = await this.look(id, Math.ceil(left / 1000));
      if (s.status === "done") return s.result;
      if (performance.now() >= end) throw new TimedOut(`${id} is still running`);
      // The server has too few connections to let everyone wait. If it's wrong about when, the result is at most about a quarter late.
      const later = s.later_ms ?? 0;
      if (later) await new Promise(done => setTimeout(done, Math.min(Math.max(later, (performance.now() - began) / 4) * (0.75 + Math.random() / 2), 12_000, end - performance.now())));
    }
  }

  /** Throws if it can't have a result. */
  async look(id: string, wait: number): Promise<{ status: string; result: string; later_ms?: number }> {
    const s: { status: string; result: string; reason: string; data?: string; later_ms?: number } = JSON.parse((await this.call("GET", ["workflows", id], { wait: `${wait}` })).text);
    if (s.status === "failed") throw new Failure(s.reason, fromJson(s.data ?? ""));
    if (s.status === "stuck") throw new Stuck(s.reason);
    return s;
  }

  /** It's never sent twice, so if the connection breaks, this throws `Unsure`. */
  async signal(id: string, name: string, text: string): Promise<boolean> {
    return (await this.call("POST", ["workflows", id, "signals", name], {}, text, 404, 409)).status === 202;
  }

  async progress(id: string): Promise<unknown> {
    const { progress } = JSON.parse((await this.call("GET", ["workflows", id, "history"], {})).text);
    return progress === undefined ? undefined : fromJson(progress);
  }

  async cancel(id: string): Promise<void> {
    await this.call("POST", ["workflows", id, "cancel"], {});
  }

  call(method: string, path: string[], query: Record<string, string>, body?: string, ...fine: number[]): Promise<{ status: number; text: string }> {
    return this.#send(method, path, query, body, fine, this.#headers);
  }

  async #send(method: string, path: string[], query: Record<string, string>, body: string | undefined, fine: number[], headers: Record<string, string>): Promise<{ status: number; text: string }> {
    const within_ = place.getStore();
    if (within_ instanceof Branch) throw within_.refuse("a workflow can't use a client. For other workflows there's start() and get(), and for all else a step");
    const asked = new URLSearchParams(query).toString();
    const target = `/${path.map(encodeURIComponent).join("/")}${asked && `?${asked}`}`;
    const where = this.#where;
    // A signal can't be repeated, so it doesn't risk a connection that the server may have closed.
    const once = method === "POST" && path.length === 4;
    // What it asked the server to wait for doesn't count, or one lost answer would use up all the patience.
    const end = performance.now() + this.#patience + 1000 * Number(query.wait ?? 0);
    let sentOn = 0;
    // The others go to all engines, so there's no place to remember.
    const about = path.length > 1 && path[0] === "workflows";
    let engine = this.#engines === 1 ? 0 : about ? homeOf(path, undefined, this.#engines) : undefined;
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

export type OpenOptions = {
  /** See `serve`. */
  version?: string;
  /** The engine's program. Otherwise it's `CLOT_ENGINE`, the one that came with the package, or `clot` from the `PATH`. */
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
  /** @internal */
  constructor(engine: unknown, close: () => Promise<void>) {
    super(engine as string);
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
 *     await using clot = await open("app.log", [order]);
 *     await start(order, "order-1", item);
 *
 * Whatever was going on when the program last ended, however it did, goes on now. Only one program can have the file open. If another one
 * has it, this throws. The program doesn't end by itself before `close`. */
export function open(path: string, workflows: readonly Workflow<never, unknown>[], options: OpenOptions = {}): Promise<Clot> {
  return launch(path, workflows, options);
}

/** Where this file is, in the package from npm. `packages/make.py` fills it in: a program that has this file by its path may be CommonJS. */
const PACKED_AT: string = "";

/** The engine that came with the package from npm, if this is it and it has one for this system. */
function packaged(): string | undefined {
  if (!PACKED_AT) return undefined;
  const path = fileURLToPath(new URL(`./engine/${process.platform}-${process.arch}/clot`, PACKED_AT));
  return existsSync(path) ? path : undefined;
}

async function launch(path: string, workflows: readonly Workflow<never, unknown>[], options: OpenOptions, stage?: Stage): Promise<Clot> {
  const { cluster } = options;
  const table = tableOf(workflows);
  const token = options.token ?? ((cluster && process.env.CLOT_TOKEN) || nodeCrypto.randomBytes(24).toString("hex"));
  const engine = options.engine ?? (process.env.CLOT_ENGINE || packaged() || "clot");
  const life: Life = { leaving: false, watched: true, wake: new Set(), hello: helloOf(options.version, table), client: undefined as never, ahead: 4, engines: 0 };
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
  const begin = (address: string) => new Promise<string>((ready, failed) => {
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
      its.on("error", e => end(`can't start ${engine}: ${e.message}${engine === "clot" ? ". The package has no engine for this system. If you have one, say where it is in CLOT_ENGINE" : ""}`));
      its.on("close", (code, signal) => {
        end(complained.trim() || `${engine} ended with ${signal ?? code}`);
        if (there && !life.leaving) void again(1);
      });
    });
  });
  const at = await begin(options.listen ?? (own ? new URL(own.url).host.replace(/^localhost(?=:|$)/, "127.0.0.1") : "127.0.0.1:0"));
  first = [];
  /** It's killed or it broke. Nothing is lost, so start it once more, where the others look for it. */
  const again = async (tries: number) => {
    console.error("clot: the engine ended. Starting it again");
    try {
      await begin(at);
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
  life.client = new Engine(url, { token });
  if (stage) [life.client.stage, stage.engine] = [stage, life.client];
  opened.add(life.client);
  const lines: Promise<void>[] = [];
  life.spread = engines => {
    for (; life.engines < engines; life.engines++)
      for (let i = 0; i < (options.atOnce ?? 16); i++) lines.push(stay(new Where(url, token), token, table, life, life.engines).catch(e => console.error(e)));
  };
  life.spread(1);
  let closing: Promise<void> | undefined;
  return new Clot(life.client, () => (closing ??= (async () => {
    opened.delete(life.client);
    life.leaving = true;
    for (const w of life.wake) w();
    // After a test, nothing matters any more.
    if (stage) {
      for (const end of stage.lines) end();
      child.kill("SIGKILL");
      return gone;
    }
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
  /** How long it stays without work. You pay for that, but starting anew takes time too. */
  idle?: Time;
  /** After how long it starts on nothing new, even if there's more to do. Leave enough of what the platform allows for the longest step. */
  most?: Time;
  /** Which engine to work for, if there are several. A call says which one made it. The others get one connection each. */
  engine?: number;
};

/** Is a worker for as long as there's something to do, and then returns how much it did. For functions that run somewhere
 * they're paid for by the second. `onRequest` and `onLambda` do this when the engine calls them. */
export async function lend(workflows: readonly Workflow<never, unknown>[], options: LendOptions = {}): Promise<number> {
  if (!options.url && !process.env.CLOT_URL) throw new Error("set CLOT_URL to where the engine is");
  const url = urlsOf(options.url);
  const table = tableOf(workflows);
  const token = options.token ?? process.env.CLOT_TOKEN ?? "";
  const [idle, most] = [millis(options.idle ?? "300ms"), millis(options.most ?? "50s")];
  const [began, tally] = [performance.now(), { busy: 0, jobs: 0, last: 0, met: false }];
  // The platform stops a function that never ends.
  const life: Life = { leaving: false, watched: true, wake: new Set(), hello: helloOf(options.version, table), client: new Engine(url, { token }), ahead: 4, tally, engines: 0 };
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
        const to = await visit(where, token, table, life, engine);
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
async function answerCall(method: string, auth: string | null | undefined, caller: string | null | undefined, workflows: readonly Workflow<never, unknown>[], options: LendOptions): Promise<[number, string]> {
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
 *     export const POST = onRequest([order]);
 *
 * Give its URL to the engine with `--function`. */
export function onRequest(workflows: readonly Workflow<never, unknown>[], options: LendOptions = {}): (request: Request) => Promise<globalThis.Response> {
  return async request => {
    const [status, text] = await answerCall(request.method, request.headers.get("authorization"), request.headers.get("clot-engine"), workflows, options);
    return new Response(text, { status });
  };
}

/** A function for AWS Lambda with a function URL. Set its auth type to NONE, because this checks the token itself.
 *
 *     export const handler = onLambda([order]);
 */
export function onLambda(workflows: readonly Workflow<never, unknown>[], options: LendOptions = {}) {
  return async (event: { headers?: Record<string, string | undefined>; requestContext?: { http?: { method?: string } } }, context?: { getRemainingTimeInMillis?: () => number }) => {
    const said = (header: string) => Object.entries(event.headers ?? {}).find(([name]) => name.toLowerCase() === header)?.[1];
    // Half of its time, or all but 10 s of it, so that a step that's under way can end.
    const left = context?.getRemainingTimeInMillis?.();
    const most = options.most ?? (left === undefined ? undefined : (`${Math.max(left / 2, left - 10_000, 0)}ms` as const));
    const [statusCode, body] = await answerCall(event.requestContext?.http?.method ?? "POST", said("authorization"), said("clot-engine"), workflows, { ...options, most });
    return { statusCode, body };
  };
}

// ---- Tests

export type SimulateOptions = {
  /** Runs the test again for each place where the program could crash: before and after each step that a workflow does. That finds steps that
   * do something twice. */
  crashes?: boolean;
  /** What time it is at first. Without this, it's the real time. */
  now?: Date;
  /** The engine's program, like in `open`. */
  engine?: string;
};

/** For a test, with whatever runs your tests. The body gets an engine of its own, and `start`, `get` and `now` belong to it:
 *
 *     test("no answer is a no", simulate([order], async t => {
 *       t.replace(charge, item => ({ id: `txn for ${item.id}` }));
 *       const h = await start(order, "order-1", { id: "dune" });
 *       await t.sleep("4d");
 *       assert.equal(await h.result(), "cancelled");
 *     }, { crashes: true }));
 *
 * Days pass in no time: the clock only moves while the test waits in `result` or `t.sleep` and no workflow has anything to do. If nothing can happen
 * any more, `result` throws and says why.
 *
 * With `crashes`, the body runs many times, so what it counts has to begin inside of it. */
export function simulate(workflows: readonly Workflow<never, unknown>[], body: (t: Simulation) => unknown, options: SimulateOptions = {}): () => Promise<void> {
  return async () => {
    const places = await perform(workflows, body, options, 0);
    if (options.crashes) for (let at = 1; at <= places; at++) await perform(workflows, body, options, at);
  };
}

/** Once from beginning to end, with a crash at place `crash`. Gives how many places there were. */
async function perform(workflows: readonly Workflow<never, unknown>[], body: (t: Simulation) => unknown, options: SimulateOptions, crash: number): Promise<number> {
  const stage = new Stage(crash);
  const clot = await launch("test", workflows, { engine: options.engine, args: ["--test"], atOnce: 4 }, stage);
  try {
    await stage.turn(BigInt((options.now ?? new Date()).getTime()) * 1_000_000n);
    await staged.run(stage, async () => body(new Simulation(stage, clot)));
  } catch (e) {
    if (stage.crashed && e instanceof Error) {
      const where = `if it crashes ${stage.crashed}:`;
      const { stack } = e;
      try {
        e.message = `${where} ${e.message}`;
        if (stack) e.stack = `${where} ${stack}`;
      } catch {}
    }
    throw e;
  } finally {
    await clot.close();
  }
  return stage.places;
}

/** What a test in `simulate` gets. */
export class Simulation {
  #stage: Stage;
  /** The engine that the test has, for `history`, `list`, `retry` and the rest. */
  readonly client: Client;
  /** @internal */
  constructor(stage: unknown, client: Client) {
    [this.#stage, this.client] = [stage as Stage, client];
  }

  /** From now on in this test, `step` does this instead. It's still remembered, tried again and so on. */
  replace<A extends unknown[], R>(step: (...input: A) => Promise<R>, act: (...input: A) => R | Promise<R>): void {
    const kind = kinds.get(step);
    if (!kind) throw new Error(`${step.name || "that"} isn't a step`);
    this.#stage.instead.set(kind, act as Act);
  }

  /** Lets this much time pass, with all that happens until then. */
  sleep(time: Time): Promise<void> {
    return this.#stage.sleep(millis(time));
  }

  /** Waits until no workflow has anything to do. The clock stays where it is. */
  async settle(): Promise<void> {
    await this.#stage.turn(0n);
  }
}

type Act = (...input: never[]) => unknown;

/** Everything about one run of a test. */
class Stage {
  engine: Engine = undefined as never;
  instead = new Map<Kind, Act>();
  lines = new Set<() => void>();
  /** The steps that the test has heard an error of. */
  shown = new Set<string>();
  places = 0;
  crash: number;
  /** Where it did. */
  crashed?: string;
  #now = 0n;

  constructor(crash: number) {
    this.crash = crash;
  }

  now(): number {
    return Number(this.#now / 1_000_000n);
  }

  /** Waits until nothing is going on. Then the clock jumps to whatever comes next, but not past `most`. `false` if nothing does. */
  async turn(most: bigint): Promise<boolean> {
    const { text } = await this.engine.call("POST", ["clock"], { to: `${most}`, wait: "3600" });
    const [, now, more] = /"now":(\d+),"more":(\w+)/.exec(text)!;
    this.#now = BigInt(now!);
    return more === "true";
  }

  async sleep(ms: number): Promise<void> {
    await this.turn(0n);
    const end = this.#now + toNanos(ms);
    while (this.#now < end) await this.turn(end);
    await this.turn(0n);
  }

  async result(id: string, timeout?: Time): Promise<string> {
    let more = await this.turn(0n);
    const end = timeout === undefined ? undefined : this.#now + toNanos(millis(timeout));
    for (let turns = 1; ; turns++) {
      const s = await this.engine.look(id, 0);
      if (s.status === "done") return s.result;
      if (end !== undefined && this.#now >= end) throw new TimedOut(`${id} is still running`);
      if (!more && end === undefined) throw new Error(`nothing can happen any more, and ${id} hasn't ended:${await this.#rest()}`);
      if (turns % 50 === 0) await this.#hopeless();
      await this.turn(end ?? FOREVER);
      more = await this.turn(0n);
    }
  }

  /** Who hasn't ended, and why. */
  async #rest(): Promise<string> {
    let all = "";
    for await (const w of new Client(this.engine as never).list({ status: "unfinished" })) all += `\n  ${w.id}  ${w.doing}  ${w.why ?? ""}`;
    return all;
  }

  /** Something that never works would go on for ever, with a clock like this. */
  async #hopeless(): Promise<void> {
    for await (const w of new Client(this.engine as never).list({ status: "unfinished" })) if ((w.tries ?? 0) >= 100) throw new Error(`${w.id} fails again and again: ${w.why}`);
  }

  /** Does a step, and maybe crashes before or after it. */
  play(kind: Kind, act: Act, input: unknown[], line: Line, id: string): unknown {
    const does = (this.instead.get(kind) ?? act) as (...input: unknown[]) => unknown;
    const [before, after] = [++this.places, ++this.places];
    if (this.crash !== before && this.crash !== after) return does(...input);
    const fall = (where: string) => {
      this.crashed = `right ${where} "${kind.name}" in ${id}`;
      line.drop();
      return never();
    };
    if (this.crash === before) return fall("before");
    return (async () => {
      try {
        await does(...input);
      } catch {}
      return fall("after");
    })();
  }
}

const staged = new AsyncLocalStorage<Stage>();
