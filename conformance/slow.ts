/** The workflows of `slow_check.py`. */
import { appendFileSync } from "node:fs";
import { all, Failure, Interrupted, key, serve, step, workflow } from "../sdk/typescript/clot.ts";

const [folder, url] = process.argv.slice(2);
type Part = { id: string; ms: number; once: boolean; how: "ok" | "fails" | "late" };

/** Says when it begins and when it ends. */
async function act(p: Part): Promise<string> {
  appendFileSync(`${folder}/did`, `B ${key()}\n`);
  if (p.ms) await new Promise(done => setTimeout(done, p.ms));
  appendFileSync(`${folder}/did`, `E ${key()}\n`);
  if (p.how === "fails") throw new Failure("no");
  return p.id;
}
const late = { timeout: "100ms", tries: 2 } as const;
const steps = { safe: step("safe", act), once: step("once", act, { once: true }), safe_late: step("safe_late", act, late), once_late: step("once_late", act, { once: true, ...late }) };

async function one(p: Part): Promise<string> {
  try {
    return await steps[`${p.once ? "once" : "safe"}${p.how === "late" ? "_late" : ""}`](p);
  } catch (e) {
    if (e instanceof Interrupted) return "?";
    if (e instanceof Failure) return "!";
    throw e;
  }
}

const mix = workflow("mix", async ([before, beside, after]: Part[][]) => {
  const said: string[] = [];
  for (const p of before) said.push(await one(p));
  said.push(...(await all(beside.map(p => () => one(p)))));
  for (const p of after) said.push(await one(p));
  return said;
});
await serve([mix], url ? { url: url.split(","), atOnce: 2 } : {});
