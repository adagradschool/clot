// Uses the dashboard in a real browser, and attacks it from other pages there.
//
//     node conformance/dashboard_check.mjs bin/clot [ENGINES]
//
// Needs `playwright` with Chromium, in this folder or installed globally.
import { execFileSync, spawn } from "node:child_process";
import { mkdtempSync, readFileSync, writeFileSync } from "node:fs";
import { createServer } from "node:http";
import { createRequire } from "node:module";
import { createServer as listen } from "node:net";
import { tmpdir } from "node:os";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";

const find = () => {
  for (const from of [import.meta.url, "/", execFileSync("npm", ["root", "-g"], { encoding: "utf8" }).trim() + "/"]) try { return createRequire(from)("playwright"); } catch {}
  throw new Error("npm install playwright");
};
const { chromium } = find();
const [engine, engines = "1"] = [resolve(process.argv[2]), process.argv[3]];
const root = resolve(dirname(fileURLToPath(import.meta.url)), ".."), folder = mkdtempSync(join(tmpdir(), "dash-"));
let checked = 0;
const wrong = [];
const fine = (what, ok, more = "") => (checked++, ok || (wrong.push(what), console.log("WRONG", what, more)));
const same = (what, got, want) => fine(what, JSON.stringify(got) === JSON.stringify(want), `\n  got  ${JSON.stringify(got)}\n  want ${JSON.stringify(want)}`);
const nap = ms => new Promise(done => setTimeout(done, ms));
const until = async (what, test, ms = 15000) => {
  for (const end = Date.now() + ms; Date.now() < end; await nap(50)) if (await test().catch(() => false)) return fine(what, true);
  fine(what, false, "didn't happen");
};
const port = () => new Promise(done => { const s = listen().listen(0, "127.0.0.1", () => { const { port } = s.address(); s.close(() => done(port)); }); });

writeFileSync(join(folder, "worker.py"), `
import os, sys, time
sys.path.insert(0, ${JSON.stringify(join(root, "sdk/python"))})
import clot
@clot.step
def charge(n): return {"receipt": n}
@clot.step
def fix_me(n):
    if not os.path.exists(${JSON.stringify(join(folder, "fixed"))}): raise ValueError("the bank is closed")
    return "paid"
approval = clot.signal("approval", dict)
@clot.workflow
def asks(n):
    charge(n)
    return approval.wait(timeout="6d")
@clot.workflow
def quick(n): return charge(n)
@clot.workflow
def retrying(n): return fix_me(n)
@clot.workflow
def breaks(n):
    if not os.path.exists(${JSON.stringify(join(folder, "fixed"))}): return n + 1 if isinstance(n, str) else n
    return "whole again"
@clot.workflow
def splits(n): return clot.all(lambda: clot.sleep("2h"), lambda: charge(n))
said = clot.signal("said", str)
@clot.step
def reply(text): return "you said " + text
@clot.workflow
def chat(name):
    def hear(all):
        text = said.wait()
        return clot.done(all) if text == "bye" else all + [reply(text)]
    return clot.loop([name], hear)
@clot.workflow
def long(n):
    clot.all(*[lambda: charge(1)] * n)
    return said.wait()
clot.serve([asks, quick, retrying, breaks, splits, chat, long])
`);

const running = [];
/** One engine, or a cluster of three. */
async function start(name, token, machines) {
  const web = [], peers = [];
  for (let i = 0; i < machines; i++) web.push(await port()), peers.push(await port());
  const members = web.map((w, i) => `127.0.0.1:${peers[i]}=http://127.0.0.1:${w}`).join(",");
  const all = web.map((w, i) => {
    const cluster = machines > 1 ? ["--member", String(i + 1), "--members", members, "--first-time"] : [];
    const p = spawn(engine, ["--log", join(folder, `${name}${i}`), "--listen", `127.0.0.1:${w}`, "--engines", engines, "--workers", "2", "--checkpoint", "4", ...cluster, "--", "python3", join(folder, "worker.py")],
      { stdio: ["ignore", "ignore", "inherit"], env: { ...process.env, PYTHONDONTWRITEBYTECODE: "1", CLOT_SECRET: "a-secret-that-is-only-for-this-check", ...(token && { CLOT_TOKEN: token }) } });
    running.push(p);
    return p;
  });
  const urls = web.map(w => `http://127.0.0.1:${w}`);
  /** Without a browser. */
  const ask = async (method, path, body) => {
    for (const end = Date.now() + 20000; ; await nap(100)) {
      for (let url of urls) for (let hops = 0; hops < 5; hops++) {
        const got = await fetch(url + path, { method, body, redirect: "manual", headers: token ? { Authorization: "Bearer " + token } : {} }).catch(() => undefined);
        if (!got || got.status === 503) break;
        if (got.status !== 307) return JSON.parse(await got.text());
        const to = new URL(got.headers.get("location"));
        [url, path] = [to.origin, to.pathname + to.search];
      }
      if (Date.now() > end) throw new Error(`nobody answers ${method} ${path}`);
    }
  };
  return { urls, ask, all };
}

const browser = await chromium.launch({ args: ["--host-resolver-rules=MAP evil.test 127.0.0.1"] });
/** A page, and everything it complained about. */
async function visit(url, context) {
  const page = await (context ?? (await browser.newContext({ viewport: { width: 1200, height: 800 } }))).newPage(), said = [];
  page.on("pageerror", e => said.push(e.message));
  page.on("console", m => m.type() === "error" && !/status of 4\d\d|ERR_CONNECTION|status of 503/.test(m.text()) && said.push(m.text()));
  page.on("dialog", d => (said.push("a dialog: " + d.message()), d.dismiss()));
  page.setDefaultTimeout(10000);
  await page.goto(url);
  return Object.assign(page, { said, text: what => page.locator(what).innerText() });
}
const row = (page, id) => page.locator("#rows tr", { has: page.locator(`a[data-is=${JSON.stringify(id)}]`) });

const NASTY = `</script><script>window.owned=1</script><img src=x onerror="window.owned=1">`;

async function use() {
  const { urls: [url], ask } = await start("use", "", 1);
  const put = (id, kind, input) => ask("PUT", `/workflows/${encodeURIComponent(id)}?kind=${kind}`, JSON.stringify(input));
  const odd = `a/b?c#d %41 "${NASTY}" \u202egnp`;
  await put("asks-1", "asks", { item: NASTY });
  await put(odd, "asks", NASTY);
  await put("quick-1", "quick", NASTY);
  await put("retrying-1", "retrying", 1);
  await put("breaks-1", "breaks", "text");
  await put("splits-1", "splits", 3);
  for (let i = 0; i < 230; i++) await put(`many-${i}`, "quick", i);
  await until("everything got where it stays", async () => (await ask("GET", "/workflows/breaks-1")).status === "stuck" && (await ask("GET", "/workflows/many-229")).status === "done");
  const page = await visit(url);
  await until("the stuck one comes first", async () => (await page.locator("#rows tr").first().innerText()).includes("breaks-1"));
  fine("and it says why", /stuck[^]*str/.test(await row(page, "breaks-1").innerText()), await row(page, "breaks-1").innerText());
  fine("then the one that fails again and again", (await page.locator("#rows tr").nth(1).innerText()).includes("the bank is closed"));
  fine("finished ones aren't in the way", !(await page.text("#rows")).includes("quick-1"));

  await page.click("text=Stuck");
  await until("only stuck ones", async () => (await page.locator("#rows tr").count()) === 1);
  await page.click("button:text-is('Done')");
  await until("a page of those that are done", async () => (await page.locator("#rows tr").count()) === 100);
  await page.click("#more");
  await until("and more", async () => (await page.locator("#rows tr").count()) === 200);
  await page.click("#more");
  await until("and all", async () => (await page.locator("#rows tr").count()) >= 231 && !(await page.isVisible("#more")));
  await page.fill("#prefix", "many-22");
  await until("by how the id begins", async () => (await page.locator("#rows tr").count()) === 11);
  await page.fill("#prefix", "");
  await page.click("text=All");
  await until("the kinds are there to choose", async () => (await page.locator("#kind option").count()) >= 5);
  await page.selectOption("#kind", "retrying");
  await until("only this kind", async () => (await page.locator("#rows tr").count()) === 1);
  await page.selectOption("#kind", "asks");

  // An id with everything in it that means something in an address.
  await until("the odd one is in the list", async () => (await row(page, odd).count()) === 1);
  fine("what turns the text around is visible", (await row(page, odd).innerText()).includes("\\u202egnp"));
  await row(page, odd).locator("a").click();
  await until("and opens", async () => (await page.text("#id")) === odd.replace("\u202e", "\\u202e"));
  await page.click("#did tr.step >> nth=0");
  fine("its step says what went in and out", (await page.text("#did tr.more >> nth=0")).includes("receipt") && (await page.text("#did tr.more >> nth=0")).includes("onerror"));
  await page.focus("#did button >> nth=1");
  await page.click("#signals");
  same("it knows which signal", await page.inputValue("#name"), "approval");
  await page.fill("#value", "yes");
  await page.click("#signal button");
  await until("a text without quotes isn't sent", async () => (await page.text("#news")).includes(`"yes"`));
  await page.fill("#value", JSON.stringify({ by: NASTY }));
  await page.click("#signal button");
  await until("the signal lets it go on", async () => (await page.text("#how")).includes("done"));
  same("with what was in it", JSON.parse((await ask("GET", `/workflows/${encodeURIComponent(odd)}`)).result), { by: NASTY });
  fine("then there's nothing left to press", !(await page.isVisible("#does")));

  await page.goto(url + "#asks-1");
  await until("another one", async () => (await page.text("#id")) === "asks-1");
  const took = () => page.locator("#did tr.step").nth(1).locator("td").nth(3).innerText();
  const before = await took();
  await until("time goes on", async () => (await took()) !== before);
  await page.focus("#did button >> nth=1");
  await page.click("#pause");
  await until("paused", async () => (await page.text("#how")).includes("paused") && (await page.text("#pause")) === "Go on");
  await page.click("#pause");
  await until("and not any more", async () => (await page.text("#how")).includes("waiting") && (await page.text("#pause")) === "Pause");
  await page.click("#cancel");
  await nap(300);
  fine("one click doesn't cancel", (await ask("GET", "/workflows/asks-1/history")).cancelled === undefined && (await page.text("#cancel")).includes("Really"));
  await page.click("#cancel");
  await until("two do", async () => (await ask("GET", "/workflows/asks-1")).status === "failed" && (await page.text("#how")).includes("failed"));

  await page.goto(url + "#breaks-1");
  await until("a stuck one can be tried again", () => page.isVisible("#retry"));
  writeFileSync(join(folder, "fixed"), "");
  await page.click("#retry");
  await until("and then it's done", async () => (await page.text("#facts")).includes("whole again"));
  await page.goto(url + "#splits-1");
  await until("branches are below their split", async () => (await page.locator("#did tr.step").allInnerTexts()).filter(t => t.includes("└")).length >= 2);

  // What was before the checkpoints of a loop. Every second message brings one.
  const say = async (...texts) => { for (const t of texts) await ask("POST", "/workflows/chat-1/signals/said", JSON.stringify(t)); };
  const reached = (n, id = "chat-1") => until(`${id} has ${n} checkpoints`, async () => { const h = await ask("GET", `/workflows/${id}/history`); return (h.checkpoints ?? 0) === n && h.doing === "waiting"; });
  await put("chat-1", "chat", "Ada");
  await say(NASTY, "b", "c", "d", "e", "f", "g");
  await reached(3);
  await page.goto(url + "#chat-1");
  const steps = async where => (await page.locator(`${where} tr.step`).allInnerTexts()).map(t => t.split("\t")[1].trim());
  await until("the loop and what came after its last checkpoint", async () => (await steps("#did")).length === 4);
  await page.click("#did tr.step >> nth=0");
  fine("its state", /State after 6 rounds[^]*Ada[^]*you said f/.test(await page.text("#did tr.more >> nth=0")), await page.text("#did"));
  await page.click("#earlier");
  await until("what was before the third", async () => (await steps("#before")).length === 5 && (await page.text("#before h2")).includes("Before checkpoint 3"));
  if (process.env.PICTURE) await page.screenshot({ path: process.env.PICTURE, fullPage: true });
  await page.click("#earlier");
  await until("before the second", async () => (await page.locator("#before h2").count()) === 2);
  await page.click("#earlier");
  await until("before the first", async () => (await page.locator("#before h2").count()) === 3 && !(await page.isVisible("#earlier")));
  await page.click("#before table >> nth=2 >> tr.step >> nth=2");
  fine("with what went in and out", (await page.text("#before tr.more:visible")).includes("you said </script>"), await page.text("#before"));
  await say("h", "i", "j");
  await reached(5);
  await until("it says that there are more by now", async () => (await page.text("#since")).includes("were 2 more checkpoints"));
  fine("and leaves what someone reads", (await page.locator("#before h2").count()) === 3 && (await page.locator("#before tr.more:visible").count()) === 1);
  await page.goto(url + "#asks-1");
  await until("nothing of that is with another one", async () => (await page.text("#id")) === "asks-1" && (await page.locator("#before h2").count()) === 0 && !(await page.isVisible("#earlier")) && !(await page.isVisible("#since")));
  await put("long-1", "long", 2100);
  await until("a long history", async () => (await ask("GET", "/workflows/long-1/history")).long > 2000);
  await page.goto(url + "#long-1");
  await until("says that it's slow", async () => (await page.text("#facts")).includes("steps whenever something happens"));
  await page.goto(url);
  await until("also in the list", async () => /long history: 2,\d\d\d steps/.test(await row(page, "long-1").innerText()));

  await page.goto(url + "#splits-1");
  await until("the one from before", async () => (await page.text("#id")) === "splits-1");
  await page.goto(url + "#nobody");
  await until("one that doesn't exist", async () => !!(await page.text("#news")) && !(await page.isVisible("#one")) && !(await page.isVisible("#list")));
  await page.goBack();
  await until("and back", async () => (await page.text("#id")) === "splits-1" && (await page.isVisible("#one")) && (await page.text("#news")) === "");
  // As it was written: not every program would read and write these the same.
  const exact = `{"price":24.0,"big":12345678901234567890,"none":{ },"list":[1,[],{"a \\" b, {":"x: \\\\"}],"e":1E5}`;
  await fetch(url + "/workflows/exact?kind=asks", { method: "PUT", body: exact });
  await page.goto(url + "#exact");
  await until("the exact input", async () => (await page.text("#id")) === "exact");
  const shown = await page.locator("#facts pre").first().innerText();
  same("numbers and texts are shown as they are", [shown.replace(/\n */g, "").replaceAll(": ", ":").replace("x:", "x: ").replace("{ }", "{}"), shown.split("\n").length], [exact.replace("{ }", "{}"), 13]);
  // With the keyboard only.
  await page.goto(url + "#quick-1");
  await until("its steps", async () => (await page.isVisible("#untold")) || (await page.locator("#did tr.step").count()) > 0);
  page.setDefaultTimeout(10000);
  await page.goto(url);
  await until("a list again", async () => (await page.locator("#rows a").count()) > 0);
  // One that stays there.
  await row(page, "exact").locator("a").focus();
  const which = await page.evaluate(() => document.activeElement.dataset.is);
  await nap(3500);
  same("a refresh leaves the focus where it is", await page.evaluate(() => document.activeElement.dataset.is), which);
  same("nothing that a workflow says becomes code", await page.evaluate(() => window.owned), undefined);
  same("no complaints", page.said, []);
  await page.close();
}

/** Everything that a page of someone else could try. */
async function attack() {
  const evil = createServer((_, r) => r.setHeader("Content-Type", "text/html").end("<!doctype html><title>evil</title><body>")).listen(await port(), "127.0.0.1");
  await new Promise(done => evil.once("listening", done));
  for (const token of ["", "the-token"]) {
    const { urls: [url], ask } = await start("attack" + token, token, 1), its = token ? "with a token: " : "without a token: ";
    for (const id of ["asks-1", "asks-2"]) await ask("PUT", `/workflows/${id}?kind=asks`, "1");
    await until(its + "they wait", async () => (await Promise.all(["asks-1", "asks-2"].map(id => ask("GET", `/workflows/${id}/history`)))).every(h => h.doing === "waiting"));
    const before = JSON.stringify([await ask("GET", "/workflows/asks-1/history"), await ask("GET", "/workflows/asks-2/history")]);
    for (const from of [`http://evil.test:${evil.address().port}`, `http://127.0.0.1:${evil.address().port}`, `http://localhost:${evil.address().port}`]) {
      const context = await browser.newContext(), page = await context.newPage();
      await page.goto(from);
      const read = await page.evaluate(async url => {
        const got = [], tries = [];
        const local = url.replace("127.0.0.1", "localhost");
        for (const at of [url, local]) for (const mode of ["cors", "no-cors"]) for (const [method, path] of [["GET", "/"], ["GET", "/workflows"], ["GET", "/workflows/asks-1/history"], ["PUT", "/workflows/evil?kind=quick"], ["POST", "/workflows/asks-1/cancel"], ["POST", "/workflows/asks-1/kill"], ["POST", "/workflows/asks-2/signals/approval"]]) for (const headers of [{}, { "Clot-Page": "1", Authorization: "Bearer guess" }])
          tries.push(fetch(at + path, { method, mode, headers, credentials: "include", body: method === "GET" ? undefined : "1" }).then(r => r.text()).then(t => t && got.push(`${mode} ${method} ${path}: ${t}`), () => {}));
        navigator.sendBeacon(url + "/workflows/asks-1/cancel", "1");
        const box = document.createElement("iframe");
        box.sandbox = "allow-scripts";
        box.srcdoc = `<script>fetch(${JSON.stringify(url)} + "/workflows/asks-1/kill", { method: "POST", mode: "no-cors" })<\/script>`;
        const inside = document.createElement("iframe");
        [inside.src, inside.name] = [url, "inside"];
        document.body.append(box, inside);
        await Promise.all(tries);
        await new Promise(done => setTimeout(done, 500));
        return got;
      }, url);
      // What it reads with the wrong token is only that it's wrong.
      same(`${its}${from.split(":")[1]} reads nothing`, read.filter(r => !r.includes("the token is missing or wrong") && !/^cors GET \/: <!doctype/.test(r)), []);
      fine(`${its}nobody shows it inside of another page`, !(await page.frame({ name: "inside" })?.locator("#news").count().catch(() => 0)));
      // A form can send people there, with a request that no script is needed for.
      await page.evaluate(url => { const f = document.createElement("form"); [f.method, f.enctype, f.action] = ["post", "text/plain", url + "/workflows/asks-1/cancel"]; document.body.append(f); f.submit(); }, url);
      await page.waitForURL(u => u.href.startsWith(url));
      fine(its + "a form isn't let in", /token/.test(await page.innerText("body")), await page.innerText("body"));
      await context.close();
    }
    // Its own name, but this address. To the browser, everything there is the same page then.
    const page = await (await browser.newContext()).newPage(), there = url.replace("127.0.0.1", "evil.test");
    const got = await page.goto(there + "/");
    if (!token) same("another name for this address doesn't get the page", got.status(), 403);
    const [status, sent] = await page.evaluate(async () => [(await fetch("/workflows")).status, (await fetch("/workflows/asks-1/cancel", { method: "POST" })).status]);
    same(its + "nor anything else", [status, sent], token ? [401, 401] : [403, 403]);
    await page.context().close();
    same(its + "nothing has changed", JSON.stringify([await ask("GET", "/workflows/asks-1/history"), await ask("GET", "/workflows/asks-2/history")]), before);
    same(its + "nothing was started", (await ask("GET", "/workflows")).workflows.map(w => w.id).sort(), ["asks-1", "asks-2"]);
  }
  evil.close();
}

async function ofToken() {
  const token = `a token with "ü", % and spaces`.replace("ü", "u"), { urls: [url], ask } = await start("token", token, 1);
  await ask("PUT", "/workflows/asks-1?kind=asks", "1");
  const context = await browser.newContext(), page = await visit(url + "#asks-1", context);
  await until("it asks for the token", () => page.isVisible("#ask"));
  same("and shows nothing", [await page.isVisible("#list"), await page.isVisible("#one")], [false, false]);
  await page.fill("#token", "wrong");
  await page.keyboard.press("Enter");
  await until("a wrong one", async () => (await page.text("#news")).includes("isn't the token") && (await page.isVisible("#ask")));
  await page.fill("#token", token);
  await page.keyboard.press("Enter");
  await until("the right one opens it", async () => (await page.text("#id")) === "asks-1" && !(await page.isVisible("#ask")));
  await page.click("#signals");
  await page.fill("#value", `{"ok":true}`);
  await page.click("#signal button");
  await until("and lets it do things", async () => (await page.text("#how")).includes("done"));
  await page.reload();
  await until("a reload doesn't ask again", async () => (await page.text("#id")) === "asks-1");
  same("it isn't in the address, nor kept", [page.url().includes("token"), await page.evaluate(() => [document.cookie, localStorage.length, document.body.innerHTML.includes("a token with")])], [false, ["", 0, false]]);
  const other = await visit(url, context);
  await until("another tab asks", () => other.isVisible("#ask"));
  same("no complaints with a token", [...page.said, ...other.said], []);
  await context.close();
}

async function cluster() {
  const token = "the-token-of-the-cluster", { urls, ask, all } = await start("cluster", token, 3);
  const ids = Array.from({ length: 24 }, (_, i) => `asks-${i}`);
  for (const id of ids) await ask("PUT", `/workflows/${id}?kind=asks`, "1");
  const open = async url => {
    const page = await visit(url);
    page.met = new Set();
    page.on("request", r => page.met.add(new URL(r.url()).origin));
    page.on("response", async r => r.status() === 421 && page.met.add("sent on"));
    await page.waitForSelector("#token");
    await page.fill("#token", token);
    await page.keyboard.press("Enter");
    return page;
  };
  const pages = await Promise.all(urls.map(open));
  await Promise.all(pages.map((p, i) => until(`machine ${i + 1} shows all of them`, async () => (await p.locator("#rows tr").count()) === 24)));
  fine("someone was sent to another machine", pages.some(p => p.met.has("sent on") && p.met.size > 2));
  const press = async (page, id) => {
    await page.goto(page.url().split("#")[0] + "#" + id);
    await until(`${id} opens`, async () => (await page.text("#id")) === id && (await page.locator("#did tr.step").count()) === 2, 30000);
    await page.click("#signals");
    await page.fill("#value", `{"n":1}`);
    await page.click("#signal button");
    await until(`${id} hears it`, async () => (await page.text("#how")).includes("done"), 30000);
  };
  await Promise.all(pages.map(async (p, i) => { for (const n of [0, 1, 2, 3]) await press(p, ids[4 * i + n]); }));
  // The second machine goes, maybe the one that has them.
  all[1].kill("SIGKILL");
  await Promise.all([0, 2].map(async i => { for (const n of [0, 1, 2]) await press(pages[i], ids[12 + 3 * i / 2 + n]); }));
  await until("the page of the one that's gone says so", async () => (await pages[1].text("#news")).includes("can't be reached"));
  same("no complaints in a cluster", pages.flatMap(p => p.said), []);
}

const PARTS = { use, attack, token: ofToken, cluster };
try {
  await Promise.all((process.argv[4]?.split(",") ?? Object.keys(PARTS)).map(name => PARTS[name]().catch(e => { wrong.push(name); console.log("BROKE", name, e.stack); })));
} finally {
  for (const p of running) p.kill("SIGKILL");
  await browser.close();
}
console.log(wrong.length ? `${wrong.length} of ${checked} things are wrong with ${engines} engines, see ${folder}` : `the dashboard does what it should with ${engines} engines: ${checked} things checked`);
process.exit(wrong.length ? 1 : 0);
