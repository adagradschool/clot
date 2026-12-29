/** The workloads again, in TypeScript, so that clot and Restate run the same language on the same Node.js. The
 * steps are the benchmark's own function. See restate/src/app.ts in .work/upstream for the other side. */
import { step as work } from "./.work/upstream/restate/dist/bench.js";
import { all, id, serve, start, step, workflow } from "../sdk/typescript/clot.ts";

const eight = [0, 1, 2, 3, 4, 5, 6, 7];
const s = step("s", work);

async function threeSteps(i: number): Promise<string> {
  await s(i);
  await s(i);
  return s(i);
}

const one = workflow("one", (i: number) => work(i));
const branch = workflow("branch", threeSteps);

const workflows = [
  // W1a, W1b
  workflow("seq", async (n: number) => {
    let r = "";
    for (let i = 0; i < n; i++) r = await s(i);
    return r;
  }),
  // W3a
  workflow("fanout", () => all(eight.map(i => () => s(i)))),
  // W3b
  workflow("fanoutLocal", () => all(eight.map(i => () => threeSteps(i)))),
  // W4
  workflow("fanoutRemote", async () => {
    const kids = [];
    for (const i of eight) kids.push(await start(branch, `${id()}/${i}`, i));
    const out: string[] = [];
    for (const kid of kids) out.push(await kid.result());
    return out;
  }),
  branch,
  // W2a, W2b: each step is a workflow of its own, so that a worker somewhere else could have it
  workflow("seqRemote", async (n: number) => {
    let r = "";
    for (let i = 0; i < n; i++) r = await (await start(one, `${id()}/s${i}`, i)).result();
    return r;
  }),
  one,
];
// Started by clot, or on its own like Restate's.
await serve(workflows, process.env.ENGINE ? { url: process.env.ENGINE.split(",") } : {});
