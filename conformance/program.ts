/** The programs of `main.blood`, in TypeScript. With EFFECTS set, `never` and `once` steps leave a line in that file. */
import { appendFileSync } from "node:fs";
import { all, done, Failure, get, id, Interrupted, key, lock, loop, NotDone, now, patched, progress, race, serve, signal, sleep, start, step, workflow, type Time } from "../sdk/typescript/clot.ts";

// No time passes, so that everyone says the same.
if (process.env.FROZEN) performance.now = () => 0;

const { EFFECTS, EDITION = "1" } = process.env;

const leave = (kind: string) => async (n: number) => {
  if (EFFECTS) {
    appendFileSync(EFFECTS, `${kind} ${key()}\n`);
    // So that a kill can get in between.
    await new Promise(done => setTimeout(done, 10));
  }
  return n;
};

const run = step("run", leave("run"));
const never = step("never", leave("never"), { once: true });
const few = step("few", leave("run"), { limit: 2 });
const giveUp = step("giveup", () => { throw new Failure("never"); });
const sorry = step("sorry", (word: string) => { throw new Failure("é:x", word); });
const [fails, again] = [
  [1, 2, 3, 4].map(tries => step(`fails${tries}`, () => { throw new Error("no ☃"); }, { tries })),
  [1, 2, 3, 4].map(tries => step(`again${tries}`, async () => { throw new NotDone("no ☃"); }, { tries, once: true })),
];
const signals = { m: signal<string>("m"), n: signal<string>("n") };

async function caught(act: Promise<unknown>, how = "failed"): Promise<string> {
  try {
    return String(await act);
  } catch (e) {
    if (e instanceof Failure) return `${how} ${e.message}${e.data === undefined ? "" : ` (${e.data})`}`;
    throw e;
  }
}

async function steps(program: string, by: string): Promise<string> {
  const out: string[] = [];
  for (const op of program.split(by)) out.push(await one(op));
  return out.join(by);
}

/** Its last step may be `fail`, or it was cancelled. */
const mayFail = (program: string) => async () => {
  const out = await steps(program, ",");
  if (out.includes("cancelled")) throw new Failure(out);
  return out;
};

async function orBroke(result: Promise<string>): Promise<string> {
  try {
    return await result;
  } catch (e) {
    if (e instanceof Failure || e instanceof Interrupted) return "broke";
    throw e;
  }
}

async function one(op: string): Promise<string> {
  const w = op.split(" ");
  const after = (n: number) => w.slice(n).join(" ");
  const kid = () => `${id()}/${w[1]}`;
  const time = (n: string) => `${Number(n)}ms` as Time;
  const name = w[1] as "m" | "n";
  switch (w[0]) {
    case "run":
      return String(await run(Number(w[1])));
    case "never":
      return String(await never(Number(w[1])));
    case "few":
      return String(await few(Number(w[1])));
    case "once":
      try {
        return String(await never(Number(w[1])));
      } catch (e) {
        if (e instanceof Interrupted) return "unsure";
        throw e;
      }
    case "patch":
      // The code before the change, with it, and after the old way is gone.
      return EDITION === "0" || (EDITION === "1" && !patched(w[1])) ? "old" : "new";
    case "fails":
      return caught(fails[Number(w[1]) - 1]());
    case "again":
      return caught(again[Number(w[1]) - 1]());
    case "giveup":
      return caught(giveUp());
    case "sorry":
      return caught(sorry(w[1]));
    case "sleep":
      return caught(sleep(time(w[1])).then(() => "slept"));
    case "now":
      return now() instanceof Date ? "now" : "what?";
    case "progress":
      progress(w[1]);
      return "said";
    case "wait":
      return caught(signals[name].wait(time(w[2])).then(got => (got === undefined ? "nothing" : `got ${got}`)), "rejected");
    case "send":
      return (await get(program, w[1]).send(signals[w[2] as "m" | "n"], after(3))) ? "sent" : "gone";
    case "child":
      return (await start(program, kid(), after(2).replaceAll("_", " ").replaceAll("~", ";"))).id;
    case "cancel":
      await get(program, kid()).cancel();
      return "cancelled";
    case "answer":
      return caught(get(program, w[1] === "nobody" ? "nobody" : kid()).result());
    case "lock":
      return caught(lock(w[1], () => steps(after(2).replaceAll("_", " ").replaceAll("~", ","), ",")));
    case "loop": {
      const its = after(2).replaceAll("+", " ").replaceAll("*", ",");
      return caught(loop({ at: 0, out: "" }, async ({ at, out }) => (at === Number(w[1]) ? done(out) : { at: at + 1, out: `${out}<${await steps(its, ",")}>` })));
    }
    case "all":
      return orBroke(all(after(1).split("|").map(mayFail)).then(out => `[${out.join("|")}]`));
    case "pair":
      return orBroke(all([`run ${w[1]}`, "sleep 5"].map(mayFail)).then(out => `[${out.join("|")}]`));
    case "race":
      return orBroke(race(after(1).split("|").map(mayFail)));
    case "failwith":
      throw new Failure(after(2), JSON.parse(w[1]));
    case "fail":
      throw new Failure(after(1));
  }
  return "what?";
}

const program = workflow("program", async (its: string): Promise<string> => {
  // Printing is allowed, and mustn't reach the engine.
  console.log("hello");
  return steps(its, ";");
});

await serve([program]);
