"""Does a new server go on where an old one was, with everything in its log and its files?

    python3 upgrade_check.py OLD_SERVER NEW_SERVER [WORKFLOWS]"""
import os, socket, subprocess, sys, tempfile, time
here = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(here, "..", "sdk", "python"))
import clot

if sys.argv[1] == "work":
    def letter(ctx, x): return ctx.run("one", lambda key: "1", retry="safe") + ctx.wait("a") + x[:3]
    clot.serve({"echo": lambda ctx, x: x, "letter": letter})
    sys.exit()

old, new, total = sys.argv[1], sys.argv[2], int((sys.argv[3:] + ["6000"])[0])
folder, wrong = tempfile.mkdtemp(), []
with socket.socket() as s: s.bind(("127.0.0.1", 0)); port = s.getsockname()[1]
env = {k: v for k, v in os.environ.items() if "proxy" not in k.lower()}
c = clot.Client(f"http://127.0.0.1:{port}")
def boot(what): return subprocess.Popen([what, "--log", f"{folder}/log", "--listen", f"127.0.0.1:{port}", "--workers", "2", "--idle", "1s", "--", sys.executable, os.path.abspath(__file__), "work"], env=env, stderr=subprocess.DEVNULL)
def ask(what):
    while True:
        try: return what()
        except clot.Refused: raise
        except Exception: time.sleep(0.05)
def files():
    try: return [f for f in os.listdir(f"{folder}/log.results") if os.path.getsize(f"{folder}/log.results/{f}") > 100000]
    except OSError: return []
def text(i): return f"{i} " + "x" * (24000000 // total)
p = boot(old)
for i in range(total): ask(lambda: c.start(f"w{i}", ["echo", "letter"][i % 2], text(i)))
end = time.time() + 40
# One with results, and one with workflows that wait.
while len(files()) < 2 and time.time() < end: time.sleep(0.2)
time.sleep(2)
if len(files()) < 2: wrong.append("the old one wrote no files")
# Older versions didn't write down any times, or can't say.
try: first = c.history("w1")
except clot.Refused: first = None
times = bool(first) and "began" in first
p.kill(); p.wait(); p = boot(new)
for i in range(0, total, 7):
    s = ask(lambda: c.status(f"w{i}"))
    if (s["status"], s.get("result")) != (("done", text(i)) if i % 2 == 0 else ("running", None)): wrong.append(f"w{i} is {str(s)[:200]}")
there = ask(lambda: [w["id"] for w in c.list()])
if sorted(there) != sorted(f"w{i}" for i in range(total)): wrong.append(f"{len(set(there))} in the list")
h = c.history("w1")
if [(s["what"], s["state"], "at" in s) for s in h["steps"]][:1] != [("one", "done", times)] or ("began" in h) != times: wrong.append(f"w1 did {str(h)[:300]}")
for i in range(1, total, 2): ask(lambda: c.signal(f"w{i}", "a", "yes"))
for i in range(1, total, 2):
    got = ask(lambda: c.result(f"w{i}", timeout=60))
    if got != "1yes" + text(i)[:3]: wrong.append(f"w{i} says {got[:50]}")
for i in range(total, total * 2): ask(lambda: c.start(f"w{i}", "echo", text(i)))
p.kill(); p.wait(); p = boot(new)
there = {w["id"]: w for w in ask(lambda: list(c.list(status="done")))}
if len(there) != total * 2: wrong.append(f"{len(there)} at the end")
if "ended" not in there.get(f"w{total}", {}) or there.get("w1", {}).get("kind") != "letter": wrong.append("new ones don't say what they are")
p.kill()
print("fine" if not wrong else f"{len(wrong)} wrong: {wrong[:5]}")
sys.exit(bool(wrong))
