"""Do lists have everyone, and do histories stay as they were, while the servers keep getting killed?

    python3 look_check.py CLOT_SERVER [WORKFLOWS] [KILLS] [SEED]

A third finishes, a third fails after a few steps, and a third waits for a letter. Lists are read all the time
meanwhile. In the end every workflow has to be in the list exactly once and as it is, those that failed still know what
they did, and they can all start again after the steps that went well. With CLUSTER=3, that's three machines, and with ENGINES=3 three engines in each."""
import atexit, glob, json, os, random, socket, subprocess, sys, tempfile, threading, time, urllib.request
here = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(here, "..", "sdk", "python"))
import clot
from raw import Raw

a = clot.signal("a", str)
if len(sys.argv) > 1 and sys.argv[1] == "work":
    @clot.step
    def one(x: str) -> str: return x
    @clot.step
    def two() -> str: return clot.key()
    @clot.workflow
    def fine(x: str) -> str: return one("1") + x
    @clot.workflow
    def bad(x: str) -> list[str]:
        both = [one("first " + x[:9]), two()]
        if "again" not in clot.id(): raise clot.Failure("not today")
        return both
    @clot.workflow
    def letter(x: str) -> str: return a.wait()
    clot.serve([fine, bad, letter])
    sys.exit()

@clot.workflow
def fine(x: str) -> str: ...
@clot.workflow
def bad(x: str) -> list[str]: ...
@clot.workflow
def letter(x: str) -> str: ...

server, total, kills, seed = sys.argv[1], *(int(a) for a in (sys.argv[2:] + ["6000", "8", "1"][len(sys.argv) - 2:]))
rng, folder, size, engines = random.Random(seed), tempfile.mkdtemp(), int(os.environ.get("CLUSTER", "1")), int(os.environ.get("ENGINES", "1"))
def port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0)); return s.getsockname()[1]
ports = [port() for _ in range(size)]
urls = [f"http://127.0.0.1:{p}" for p in ports]
members = ",".join(f"127.0.0.1:{port()}={u}" for u in urls)
env = {k: v for k, v in os.environ.items() if "proxy" not in k.lower()} | {"CLOT_SECRET": "a secret for the test", "CLOT_TOKEN": "a token for the test"}
said = open(os.path.join(folder, "said"), "w")
def boot(i, first=False):
    return subprocess.Popen([server, "--log", os.path.join(folder, f"{i}.log"), "--listen", f"127.0.0.1:{ports[i]}", "--workers", "2", "--idle", "1s", *(["--engines", str(engines)] if engines > 1 else []),
                             *(["--members", members, "--member", str(i + 1)] if size > 1 else []), *(["--first-time"] if first and size > 1 else []), "--",
                             sys.executable, os.path.abspath(__file__), "work"], stderr=said, env=env)
children, wrong, began, slow = [boot(i, True) for i in range(size)], [], time.time(), []
def ask(what):
    while True:
        try: return what()
        except clot.Refused: raise
        except Exception: time.sleep(0.02)
def client(): return clot.Client(urls, token=env["CLOT_TOKEN"])
kinds = [fine, bad, letter]
# Long enough that results and those that wait don't fit in memory.
def text(i): return str(i) if i % 3 == 0 else f"{i} " + "x" * (30000000 * engines // total)
def key(i): return f"k{i % 50}" if i % 3 == 0 or i % 3 == 1 and i % 2 else ""
def full(id, i): return f"@{key(i)}/{id}" if key(i) else id
started, stop = [0] * 8, threading.Event()
def fill(t):
    raw = Raw(urls, env["CLOT_TOKEN"])
    for i in range(t, total, 8):
        ask(lambda: raw("PUT", "workflows", f"w{i}", kind=kinds[i % 3].name, key=key(i), body=json.dumps(text(i))))
        started[t] = i + 8
def look():
    c = client()
    while not stop.is_set():
        there = [i for t in range(8) for i in range(t, started[t], 8)]
        at = time.time()
        got = {w["id"] for w in ask(lambda: list(c.list()))}
        slow.append(time.time() - at)
        lost = [i for i in there if full(f"w{i}", i) not in got]
        if lost: wrong.append(f"a list without {len(lost)} of {len(there)}, like w{lost[0]}")
threads = [threading.Thread(target=fill, args=(t,)) for t in range(8)]
watcher = threading.Thread(target=look, daemon=True)
atexit.register(lambda: [p.kill() for p in children])
for t in threads + [watcher]: t.start()
# With several engines, one that starts again has to stay where it was. Without a key, its name has to begin the same.
def again(i): return f"again{i}" if engines == 1 or key(i) else f"w{i}/again"
def kill():
    i = rng.randrange(size)
    children[i].kill(); children[i].wait()
    if size > 1: time.sleep(rng.random())
    children[i] = boot(i)
for _ in range(kills // 2): time.sleep(rng.uniform(0.5, 2.5)); kill()
for t in threads: t.join()
c, raw = client(), Raw(urls, env["CLOT_TOKEN"])
def files(): return b"".join(open(os.path.join(d, f), "rb").read()[-64:] for d in glob.glob(os.path.join(glob.escape(folder), "*.log*.results")) for f in os.listdir(d))
# Until those that wait are only in files.
def settle():
    end = time.time() + 60
    while any(ask(lambda: [next(iter(c.list(status="running", kind=k)), None) for k in ("fine", "bad")])) or b"CARK" not in files(): time.sleep(0.2) if time.time() < end else sys.exit("nobody goes to disk")
settle()
def as_it_is():
    all = ask(lambda: list(c.list()))
    ids = [w["id"] for w in all]
    if len(ids) != len(set(ids)): wrong.append("someone is in the list twice")
    return {w["id"]: w for w in all}
# After a start, those that wait run once more, and say so. An engine may also move once more by itself. So it's a picture that holds still.
def at_rest(ws): return all(w["status"] != "running" or w["doing"] == "waiting" for w in ws.values())
first, end = as_it_is(), time.time() + 40
while True:
    time.sleep(1)
    last, first = first, as_it_is()
    if first == last and at_rest(first): break
    if time.time() > end: sys.exit("it never comes to rest after a kill")
if set(first) != {full(f"w{i}", i) for i in range(total)}: wrong.append(f"{len(first)} in the list, not {total}")
for i in range(total):
    w = first.get(full(f"w{i}", i), {})
    want = [("done", f"1{i}"), ("failed", "not today"), ("running", None)][i % 3]
    if (w.get("status"), w.get("result", w.get("reason"))) != want or w.get("kind") != kinds[i % 3].name: wrong.append(f"w{i} is {str(w)[:300]}")
    elif not (began * 1000 - 2 <= w["began"] <= time.time() * 1000) or ("ended" in w) != (i % 3 < 2) or w.get("ended", w["began"]) < w["began"] - 2: wrong.append(f"the times of w{i} are {w}")
some = rng.sample(range(1, total, 3), 60) + rng.sample(range(0, total, 3), 10) + rng.sample(range(2, total, 3), 30)
def histories(): return {i: ask(lambda: c.history(full(f"w{i}", i))) for i in some}
before = histories()
for i, h in before.items():
    steps = [(s["what"], s["state"], json.loads(s["answer"]) if s["what"] in ("one", "two") else "") for s in h.get("steps", [])]
    if i % 3 == 1 and steps[:1] != [("one", "done", "first " + text(i)[:9])] or i % 3 == 1 and len(steps) != 2 or i % 3 == 0 and "steps" in h or i % 3 == 2 and h.get("waits_for")!= ["wait a"]: wrong.append(f"history of w{i}: {str(h)[:300]}")
for _ in range(kills - kills // 2): time.sleep(rng.uniform(0.3, 1)); kill()
# Those that weren't on disk run once more after a start.
end = time.time() + 10
while (now := as_it_is()) != first and time.time() < end: time.sleep(0.3)
if now != first: wrong.append(f"the list changed though nothing happened: {[(first.get(k), now.get(k)) for k in first.keys() | now.keys() if first.get(k) != now.get(k)][:2]}"[:900])
if histories() != before: wrong.append("a history changed though nothing happened")
those = [i for i in some if i % 3 == 1]
for n, i in enumerate(those):
    ask(lambda: raw("POST", "workflows", f"w{i}", "restart", as_=again(i), steps=n % 3, key=key(i)))
    if n % 9 == 0: kill()
    ask(lambda: raw("POST", "workflows", f"w{i}", "restart", as_=again(i), steps=n % 3, key=key(i)))
for n, i in enumerate(those):
    (its_one, its_two), old = ask(lambda: c.get(bad, full(again(i), i)).result(timeout="60s")), json.loads(before[i]["steps"][1]["answer"])
    if its_one != ("first " + text(i)[:9]) or (its_two == old) != (n % 3 == 2): wrong.append(f"again{i} says {its_one} {its_two}, and w{i} had {old}")
# The other client says the same.
code = f"""import {{ Client }} from "{here}/../sdk/typescript/clot.ts";
const c = new Client({json.dumps(urls)}, {{ token: "{env['CLOT_TOKEN']}" }}), ids = [];
for await (const w of c.list({{ kind: "bad", status: "failed" }})) ids.push(w.id);
console.log(JSON.stringify([ids, await c.history("@k1/w1"), await c.history("nobody") === undefined]));"""
got = subprocess.run(["node", "--input-type=module", "-e", code], env=env, capture_output=True, text=True)
want = [sorted(w["id"] for w in ask(lambda: list(c.list(kind="bad", status="failed")))), ask(lambda: c.history("@k1/w1")), True]
its = json.loads(got.stdout) if got.returncode == 0 else [[], got.stderr[-300:]]
if [sorted(its[0]), *its[1:]] != want: wrong.append(f"TypeScript says {str(its[1:])[:400]}")
stop.set(); watcher.join()
try: raw("POST", "workflows", "w0", "restart", as_="x", key="k0"); wrong.append("one without a history started again")
except clot.Refused as e:
    if e.status != 409: wrong.append(f"{e.status}: {e}")
ends = files()
if b"CARK" not in ends or b"CBO2" not in ends: wrong.append(f"not on disk: {[k for k in (b"CARK", b"CBO2") if k not in ends]}, {len(ends) // 64} files")
# Every machine says how it's doing, and once they've caught up, nobody is behind.
web = urllib.request.build_opener(urllib.request.ProxyHandler({}))
def metrics(url):
    lines = ask(lambda: web.open(urllib.request.Request(url + "/metrics", headers={"Authorization": "Bearer " + env["CLOT_TOKEN"]}), timeout=5).read().decode()).splitlines()
    return {l.rsplit(" ", 1)[0]: float(l.rsplit(" ", 1)[1]) for l in lines if not l.startswith("#")}
end = time.time() + 20
while True:
    all = [metrics(u) for u in urls]
    # Each engine has its own.
    leads = lambda m, g: m.get("clot_leader" if size == 1 or engines == 1 else f'clot_leader{{engine="{g}"}}', 1)
    leaders = [m for g in range(engines if size > 1 else 1) for m in all if leads(m, g)]
    late = [m for m in leaders for k, v in m.items() if k.startswith("clot_member_behind") and v > 0 or k.startswith("clot_member_silent") and v > 1]
    # A new leader needs a moment until it says how the others are doing.
    known = sum(k.startswith("clot_member_behind") for m in leaders for k in m)
    if len(leaders) == (engines if size > 1 else 1) and not late and known == (size - 1) * (engines if size > 1 else 1): break
    if time.time() > end: wrong.append(f"{len(leaders)} lead, {len(late)} are behind, and they know of {known} others"); break
    time.sleep(0.1)
if leaders:
    # What each machine says is about the engines that it leads.
    m = {k: sum(x.get(k, 0) for x in ([leaders[0]] if size == 1 else all)) for x in all for k in x}
    if m["clot_waiting_on_disk"] + m["clot_workflows_in_memory"] < total // 3 or m['clot_workers{version=""}'] < 1 or m["clot_flush_seconds_count"] < 1 or m["clot_round_seconds_count"] < 1: wrong.append(f"the numbers are {m}")
for p in children: p.kill()
said.close()
bad = [l for l in open(said.name) if "clot:" in l and "damag" in l]
print(f"{total} workflows on {size}, {kills} kills and more, {len(slow)} lists while that happened, the slowest in {max(slow):.1f} s")
print("fine" if not wrong and not bad else f"{len(wrong)} wrong: {wrong[:6]} {bad[:3]}")
sys.exit(bool(wrong or bad))
