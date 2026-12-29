"""Pausing, changing values from outside, failures with data and private workflows, on real servers that keep getting killed.

    python3 pause_check.py CLOT_SERVER [python|typescript] [WORKFLOWS] [KILLS] [SEED]

With CLUSTER=3, that's three machines."""
import json, os, random, socket, subprocess, sys, tempfile, time
here = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(here, "..", "sdk", "python"))
import clot
from raw import Raw

if len(sys.argv) > 1 and sys.argv[1] == "work":
    @clot.step
    def note(what: str):
        with open(sys.argv[2], "a") as f: f.write(what + "\n")
    @clot.workflow
    def works(k: str) -> str:
        with clot.lock(k):
            note(f"in {k} {clot.id()}")
            clot.sleep("10ms")
            note(f"out {k} {clot.id()}")
        return k
    @clot.workflow
    def fails(code: int): raise clot.Failure("no ☃", {"code": code})
    @clot.workflow
    def passes(code: int): clot.start(fails, f"{clot.id()}/kid", code).result()
    clot.serve([works, fails, passes])
    sys.exit()

@clot.workflow
def works(k: str) -> str: ...
@clot.workflow
def fails(code: int): ...
@clot.workflow
def passes(code: int): ...

server, language, total, kills, seed = sys.argv[1], (sys.argv[2:] + ["python"])[0], *(int(a) for a in (sys.argv[3:] + ["400", "8", "1"][max(len(sys.argv) - 3, 0):]))
rng, folder, size, wrong = random.Random(seed), tempfile.mkdtemp(), int(os.environ.get("CLUSTER", "1")), []
def port():
    with socket.socket() as s: s.bind(("127.0.0.1", 0)); return s.getsockname()[1]
ports = [port() for _ in range(size)]
urls = [f"http://127.0.0.1:{p}" for p in ports]
members = ",".join(f"127.0.0.1:{port()}={u}" for u in urls)
env = {k: v for k, v in os.environ.items() if "proxy" not in k.lower()} | {"CLOT_SECRET": "a secret for the test"}
open(os.path.join(folder, "work.ts"), "w").write(f"""import {{ appendFileSync }} from "node:fs";
import {{ Failure, id, lock, serve, sleep, start, step, workflow }} from "{here}/../sdk/typescript/clot.ts";
const note = step("note", what => appendFileSync(process.argv[2], what + "\\n"));
const fails = workflow("fails", code => {{ throw new Failure("no ☃", {{ code }}); }});
await serve([
  workflow("works", async k => {{
    await lock(k, async () => {{ await note(`in ${{k}} ${{id()}}`); await sleep("10ms"); await note(`out ${{k}} ${{id()}}`); }});
    return k;
  }}),
  fails,
  workflow("passes", async code => {{ await (await start(fails, `${{id()}}/kid`, code)).result(); }}),
]);""")
command = [*([sys.executable, os.path.abspath(__file__), "work"] if language == "python" else ["node", os.path.join(folder, "work.ts")]), os.path.join(folder, "locks")]
said = open(os.path.join(folder, "said"), "w")
def boot(i, first=False):
    return subprocess.Popen([server, "--log", os.path.join(folder, f"{i}.log"), "--listen", f"127.0.0.1:{ports[i]}", "--workers", "4", "--idle", "1s", "--private", "fails", "--private", "other",
                             *(["--members", members, "--member", str(i + 1)] if size > 1 else []), *(["--first-time"] if first and size > 1 else []), "--", *command], stderr=said, env=env)
children = [boot(i, True) for i in range(size)]
c, raw = clot.Client(urls), Raw(urls)
def ask(what):
    end = time.time() + 60
    while True:
        try: return what()
        except (clot.Refused, clot.Failure): raise
        except Exception:
            if time.time() > end: raise
            time.sleep(0.02)
def refused(status, what):
    try: ask(what); wrong.append(f"{status} was fine")
    except clot.Refused as e:
        if e.status != status: wrong.append(f"{e.status} and not {status}: {e}")
keys, edits, paused, waited = 5, {}, set(), 0
for n in range(total):
    ask(lambda: c.start(works, f"w{n}", f"k{n % keys}"))
    if n % 3 == 0:
        k, name = f"k{rng.randrange(keys)}", f"e{rng.randrange(6)}"
        value = None if rng.random() < 0.3 else str(n)
        waited += "after" in ask(lambda: raw("DELETE", "keys", k, name) if value is None else raw("PUT", "keys", k, name, body=value))
        edits[k, name] = value
    if n % 10 == 5:
        id = f"w{rng.randrange(n + 1)}"
        # It may have ended by now.
        ask(lambda: c.pause(id))
        paused.add(id)
    if kills and n % (total // kills or 1) == total // kills // 2:
        i = rng.randrange(size)
        children[i].kill(); children[i].wait(); time.sleep(0.2)
        children[i] = boot(i)
time.sleep(2)
# Those behind a paused one wait too.
still = {w["id"] for w in ask(lambda: list(c.list(status="paused")))}
if not still <= paused or any(ask(lambda: c.status(id))["status"] == "running" and id not in still for id in paused): wrong.append(f"paused: {still ^ paused}")
if still and any(ask(lambda: c.history(id))["doing"] != "paused" for id in still): wrong.append("one that's paused does something")
for id in paused: ask(lambda: c.resume(id))
end = time.time() + 60
for n in range(total):
    try:
        if ask(lambda: c.get(works, f"w{n}").result(timeout=f"{max(1, end - time.time()):.0f}s")) != f"k{n % keys}": wrong.append(f"w{n} says something else")
    except Exception as e: wrong.append(f"w{n}: {e!r}")
has, out = {}, set()
for line in open(os.path.join(folder, "locks")).read().splitlines():
    what, k, who = line.split(" ")
    if what == "out": out.add(who)
    elif has.get(k, who) != who and has[k] not in out: wrong.append(f"{who} got {k} while {has[k]} had it")
    if what == "in": has[k] = who
if len(out) != total: wrong.append(f"{len(out)} had their lock")
for k in range(keys):
    want = {name: v for (key, name), v in edits.items() if key == f"k{k}" and v is not None}
    if (got := ask(lambda: raw("GET", "keys", f"k{k}"))["values"]) != want: wrong.append(f"k{k} has {got} and not {want}")
refused(403, lambda: c.start(fails, "f", 1))
refused(404, lambda: c.pause("nobody"))
ask(lambda: c.start(passes, "p", 7))
try: ask(c.get(passes, "p").result); wrong.append("it didn't fail")
except clot.Failure as e:
    if (e.reason, e.data) != ("no ☃", {"code": 7}): wrong.append(f"{e.reason} {e.data}")
# The same with the other client.
open(os.path.join(folder, "client.ts"), "w").write(f"""import {{ Client, Failure, workflow }} from "{here}/../sdk/typescript/clot.ts";
const flow = name => workflow(name, async x => x);
const c = new Client({json.dumps(urls)});
const why = await c.get(flow("passes"), "p").result().catch(e => e);
const q = await c.start(flow("works"), "q", "new");
await c.pause("q");
const paused = []; for await (const w of c.list({{ status: "paused" }})) paused.push(w.id);
await c.resume("q");
console.log(JSON.stringify([why instanceof Failure, why.message, why.data, paused.join() || (await c.status("q")).status, await q.result()]));""")
got = subprocess.run(["node", os.path.join(folder, "client.ts")], capture_output=True, text=True, env=env, timeout=60)
# It may have ended before the pause.
if got.stdout == "" or json.loads(got.stdout) not in ([True, "no ☃", {"code": 7}, x, "new"] for x in ("q", "done")): wrong.append(f"the other client: {got.stdout}{got.stderr[-300:]}")
for p in children: p.kill()
said.close()
bad = [l for l in open(said.name) if "clot:" in l and "damag" in l]
print(f"{total} workflows in {language} on {size}, {kills} kills, {len(edits)} values changed ({waited} changes waited), {len(still)} still paused at the end")
print("fine" if not wrong and not bad else f"{len(wrong)} wrong: {wrong[:6]} {bad[:3]}")
sys.exit(bool(wrong or bad))
