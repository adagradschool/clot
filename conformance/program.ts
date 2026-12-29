/** The programs of `main.blood`, in TypeScript. With EFFECTS set, `never` and `once` steps leave a line in that file. */
import { appendFileSync } from "node:fs";
import { type Backoff, type Context, Failure, Interrupted, NotDone, type Retry, serve } from "../sdk/typescript/clot.ts";

// No time passes, so that everyone says the same.
if (process.env.FROZEN) performance.now = () => 0;

const { SLOW_SERVER = "", EFFECTS } = process.env;

async function leave(line: string, answer: string): Promise<number> {
  if (EFFECTS) {
    appendFileSync(EFFECTS, `${line}\n`);
    // So that a kill can get in between.
    await new Promise(done => setTimeout(done, 10));
  }
  return Number(answer);
}

/** What the child `w[1]` with the key `w[2]` is called. */
function kid(ctx: { id: string }, w: string[]): string {
  return w[2] ? `@${w[2]}//${ctx.id}/${w[1]}` : `${ctx.id}/${w[1]}`;
}

function quick(attempts: string): Backoff {
  return { first: 1, factor: 3, longest: 20, attempts: Number(attempts) };
}

function refuse(e: Error): never {
  throw e;
}

async function caught(step: Promise<unknown>, how = "failed"): Promise<string> {
  try {
    return String(await step);
  } catch (e) {
    if (e instanceof Failure) return `${how} ${e.message}${e.data && ` (${e.data})`}`;
    throw e;
  }
}

async function steps(ctx: Context, program: string, by: string): Promise<string> {
  const out: string[] = [];
  for (const op of program.split(by)) out.push(await step(ctx, op));
  return out.join(by);
}

/** Its last step may be `fail`, or it was cancelled. */
const mayFail = (program: string) => async (ctx: Context) => {
  const out = await steps(ctx, program, ",");
  if (out.includes("cancelled")) throw new Failure(out);
  return out;
};

async function or(bad: string, result: Promise<string>): Promise<string> {
  try {
    return await result;
  } catch (e) {
    if (e instanceof Failure || e instanceof Interrupted) return bad;
    throw e;
  }
}

async function step(ctx: Context, op: string): Promise<string> {
  const w = op.split(" ");
  const after = (n: number) => w.slice(n).join(" ");
  switch (w[0]) {
    case "run":
      return String(await ctx.run(op, { retry: "safe" }, key => leave(`run ${key}`, w[1])));
    case "never":
      return String(await ctx.run(op, { retry: "never" }, key => leave(`never ${key}`, w[1])));
    case "once":
      try {
        return String(await ctx.run(op, { retry: "never" }, key => leave(`never ${key}`, w[1])));
      } catch (e) {
        if (e instanceof Interrupted) return "unsure";
        throw e;
      }
    case "patch":
      // The code before the change, with it, and after the old way is gone.
      return process.env.EDITION === "0" || ((process.env.EDITION ?? "1") === "1" && !(await ctx.patched(w[1]))) ? "old" : "new";
    case "fails":
      return caught(ctx.run(op, { retry: "safe", backoff: quick(w[1]) }, () => refuse(new Error("no ☃"))));
    case "again":
      return caught(ctx.run(op, { retry: "never", backoff: quick(w[1]) }, async () => refuse(new NotDone("no ☃"))));
    case "giveup":
      return caught(ctx.run(op, { retry: "safe" }, () => refuse(new Failure("never"))));
    case "sleep":
      return caught(ctx.sleep(Number(w[1])).then(() => "slept"));
    case "wait":
      return caught(ctx.wait(w[1], Number(w[2])).then(got => (got === undefined ? "nothing" : `got ${got}`)), "rejected");
    case "send":
      return (await ctx.send(w[1], w[2], after(3))) ? "sent" : "gone";
    case "put":
      await ctx.set(w[1], after(2));
      return "put";
    case "get":
      return (await ctx.get(w[1])) ?? "none";
    case "remove":
      await ctx.remove(w[1]);
      return "removed";
    case "clear":
      await ctx.clear();
      return "cleared";
    case "values":
      return Object.entries(await ctx.values()).map(([name, value]) => `${name}=${value}`).join("&");
    case "sorry":
      return caught(ctx.run(op, { retry: "safe" }, () => refuse(new Failure("é:x", w[1]))));
    case "child":
      return ctx.start(w[1], "program", after(3).replaceAll("_", " ").replaceAll("~", ";"), { key: w[2] });
    case "later":
      return ctx.start(w[2], "program", after(4).replaceAll("_", " ").replaceAll("~", ";"), { key: w[3], after: Number(w[1]) });
    case "cancel":
      return (await ctx.cancel(kid(ctx, w))) ? "cancelled" : "gone";
    case "answer":
      return caught(ctx.answer(kid(ctx, w)));
    case "fetch": {
      const r = await ctx.fetch(`${SLOW_SERVER}/${w[1]}/x`, { method: "POST", body: "hé", retry: w[2] as Retry, backoff: quick(w[3]) });
      return r.kind === "got" ? `${r.status} ${r.body}` : r.kind === "other" ? `other ${r.status}` : r.kind;
    }
    case "all": {
      const out = await ctx.allSettled(after(1).split("|").map(b => (own: Context) => steps(own, b, ",")));
      return `[${out.map(o => (o.ok ? o.value : "broke")).join("|")}]`;
    }
    case "race":
      return or("broke", ctx.race(after(1).split("|").map(mayFail)));
    case "any":
      return or("none", ctx.any(after(1).split("|").map(mayFail)));
    case "good":
      return or("bad", ctx.allGood(after(1).split("|").map(mayFail)).then(all => all.join("|")));
    case "failwith":
      throw new Failure(after(2), w[1]);
    case "fail":
      throw new Failure(after(1));
  }
  return "what?";
}

serve({
  program(ctx, program) {
    // Printing is allowed, and mustn't reach the engine.
    console.log("hello");
    return steps(ctx, program, ";");
  },
});
