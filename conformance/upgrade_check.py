"""Does a new server go on where an old one was, with everything in its log and its files?

Before a key was part of a workflow's id, one with a key was called like one without. They have to keep their names, and starting
one again must not run it twice.

    python3 upgrade_check.py OLD_SERVER NEW_SERVER [WORKFLOWS] [OLD_SDK]

OLD_SDK is a folder with the `clot.py` that belongs to the old server. Its workers use that one."""
import atexit, os, socket, subprocess, sys, tempfile, time
here = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.environ.get("SDK") or os.path.join(here, "..", "sdk", "python"))
import clot

if sys.argv[1] == "work":
    def letter(ctx, x): return ctx.run("one", lambda key: "1", retry="safe") + ctx.wait("a") + x[:3]
    def pay(ctx, x):
        def do(key):
            with open(sys.argv[2], "a") as f: f.write(f"{x}\n")
        ctx.run("pay", do, retry="never")
        n = int(ctx.get("n") or "0") + 1
        ctx.set("n", str(n))
        if x.startswith("wait"): ctx.wait("a")
        return x
    def parent(ctx, x):
        kid = ctx.start("kid", "pay", f"wait {x}", key=f"kid {x}")
        ctx.wait("a")
        return ctx.answer(kid)
    clot.serve({"pay": pay, "parent": parent, "echo": lambda ctx, x: x, "letter": letter})
    sys.exit()

old, new, total = sys.argv[1], sys.argv[2], int((sys.argv[3:] + ["6000"])[0])
folder, wrong = tempfile.mkdtemp(), []
with socket.socket() as s: s.bind(("127.0.0.1", 0)); port = s.getsockname()[1]
env = {k: v for k, v in os.environ.items() if "proxy" not in k.lower()}
c = clot.Client(f"http://127.0.0.1:{port}")
def boot(what, sdk=""): return subprocess.Popen([what, "--log", f"{folder}/log", "--listen", f"127.0.0.1:{port}", "--workers", "2", "--idle", "1s", "--", sys.executable, os.path.abspath(__file__), "work", f"{folder}/paid"], env={**env, "SDK": sdk}, stderr=subprocess.DEVNULL)
def ask(what):
    end = time.time() + 30
    while True:
        try: return what()
        except clot.Refused: raise
        except Exception:
            if time.time() > end: raise
            time.sleep(0.05)
def files():
    try: return [f for f in os.listdir(f"{folder}/log.results") if os.path.getsize(f"{folder}/log.results/{f}") > 100000]
    except OSError: return []
def text(i): return f"{i} " + "x" * (24000000 // total)
old_sdk = (sys.argv[4:] + [""])[0]
p = boot(old, old_sdk)
atexit.register(lambda: p.kill())
for i in range(total): ask(lambda: c.start(f"w{i}", ["echo", "letter"][i % 2], text(i)))
# Some that have ended, some that wait, and some with children that have a key.
some = range(40)
for i in some:
    ask(lambda: c.start(f"done{i}", "pay", f"done {i}", key=f"a{i % 3}"))
    ask(lambda: c.start(f"late{i}", "pay", f"wait late {i}", key=f"b{i % 30}"))
    ask(lambda: c.start(f"p{i}", "parent", str(i), key=f"c{i}" if i % 2 else ""))
before = 2 * len(some) + 30
def paid():
    try: return open(f"{folder}/paid").read().split("\n")[:-1]
    except OSError: return []
end = time.time() + 40
while len(paid()) < before and time.time() < end: time.sleep(0.1)
# One with results, and one with workflows that wait.
while len(files()) < 2 and time.time() < end: time.sleep(0.2)
time.sleep(2)
if len(files()) < 2: wrong.append("the old one wrote no files")
# Older versions didn't write down any times, or can't say.
try: first = c.history("w1")
except clot.Refused: first = None
if [w for w in range(40) if ask(lambda: c.signal(f"p{w}/kid", "nothing")) is False]: wrong.append("the children aren't called what they were before, give OLD_SDK")
times = bool(first) and "began" in first
p.kill(); p.wait(); p = boot(new)
old_names = [f"{a}{i}" for i in some for a in ("done", "late", "p")] + [f"p{i}/kid" for i in some]
for i in some:
    # By its old name, with the key and without. Repeating the start doesn't run it again, but another key can have one like it.
    for id, kind, x, key in (f"done{i}", "pay", f"done {i}", f"a{i % 3}"), (f"late{i}", "pay", f"wait late {i}", f"b{i % 30}"), (f"p{i}", "parent", str(i), f"c{i}" if i % 2 else ""):
        if ask(lambda: c.start(id, kind, x, key=key)): wrong.append(f"{id} was let in again")
        if ask(lambda: c.status(id, key=key))["id"] != id or ask(lambda: c.status(id)) is None: wrong.append(f"{id} isn't found")
    if not ask(lambda: c.start(f"done{i}", "echo", "other", key="another")): wrong.append(f"another done{i} isn't new")
for i in range(0, total, 7):
    s = ask(lambda: c.status(f"w{i}"))
    if (s["status"], s.get("result")) != (("done", text(i)) if i % 2 == 0 else ("running", None)): wrong.append(f"w{i} is {str(s)[:200]}")
there = ask(lambda: [w["id"] for w in c.list()])
if sorted(there) != sorted([f"w{i}" for i in range(total)] + old_names + [f"@another/done{i}" for i in some]): wrong.append(f"{len(set(there))} in the list")
h = c.history("w1")
if [(s["what"], s["state"], "at" in s) for s in h["steps"]][:1] != [("one", "done", times)] or ("began" in h) != times: wrong.append(f"w1 did {str(h)[:300]}")
for i in range(1, total, 2): ask(lambda: c.signal(f"w{i}", "a", "yes"))
for i in some:
    key = f"c{i}" if i % 2 else ""
    ask(lambda: c.signal(f"late{i}", "a", "yes", key=f"b{i % 30}"))
    ask(lambda: c.signal(f"p{i}", "a", "yes", key=key)); ask(lambda: c.signal(f"p{i}/kid", "a", "yes"))
    ask(lambda: c.start(f"new{i}", "pay", f"new {i}", key=f"a{i % 3}"))
    for id, x, k in (f"late{i}", f"wait late {i}", f"b{i % 30}"), (f"p{i}", f"wait {i}", key), (f"new{i}", f"new {i}", f"a{i % 3}"):
        if ask(lambda: c.result(id, timeout=60, key=k)) != x: wrong.append(f"{id} says something else")
did = paid()
if len(did) != 4 * len(some) or len(set(did)) != len(did): wrong.append(f"{len(did)} payments, {len(set(did))} different")
for k in range(3):
    if ask(lambda: c.value(f"a{k}", "n")) != str(2 * len(range(k, len(some), 3))): wrong.append(f"a{k} counted {c.value(f'a{k}', 'n')}")
for i in range(1, total, 2):
    got = ask(lambda: c.result(f"w{i}", timeout=60))
    if got != "1yes" + text(i)[:3]: wrong.append(f"w{i} says {got[:50]}")
for i in range(total, total * 2): ask(lambda: c.start(f"w{i}", "echo", text(i)))
p.kill(); p.wait(); p = boot(new)
there = {w["id"]: w for w in ask(lambda: list(c.list(status="done")))}
if len(there) != total * 2 + 6 * len(some): wrong.append(f"{len(there)} at the end")
if "ended" not in there.get(f"w{total}", {}) or there.get("w1", {}).get("kind") != "letter": wrong.append("new ones don't say what they are")
p.kill()
print("fine" if not wrong else f"{len(wrong)} wrong: {wrong[:5]}")
sys.exit(bool(wrong))
