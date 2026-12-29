"""Writes workflows the way someone at an editor does, with `clot dev` running next to it: changes them, breaks them, fixes them, and ends it.

    python3 conformance/dev_check.py bin/clot python|node|bun
"""
import fcntl, os, re, signal, subprocess, sys, tempfile, threading, time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from raw import Raw

server, language = os.path.abspath(sys.argv[1]), sys.argv[2]
root = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
folder, wrong, checked = tempfile.mkdtemp(), [], 0

PY = {"shop.py": """
import clot
@clot.step
def charge(card: str) -> str: return "receipt 1 for " + card
@clot.step(tries=3)
def flaky(n: int):
    raise ValueError("no answer")
""", "orders.py": """
import sys, os
import clot
from lib.shop import charge, flaky
approval = clot.signal("approval", bool)
@clot.workflow
def order(card: str):
    receipt = charge(card)
    if not approval.wait(timeout="3d"): raise clot.Failure("not approved")
    return receipt
@clot.workflow
def unsure(n: int): flaky(n)
@clot.workflow
def naps(n: int):
    clot.sleep("1s")
    return "slept"
print("program", os.getpid(), "STDIO" if "CLOT_STDIO" in os.environ else "", flush=True)
clot.serve([order, unsure, naps])
"""}
TS = {"shop.ts": """
import { step } from "useclot";
export const charge = step("charge", async (card: string) => "receipt 1 for " + card);
export const flaky = step("flaky", async (n: number) => { throw new Error("no answer"); }, { tries: 3 });
""", "orders.ts": """
import * as clot from "useclot";
import { charge, flaky } from "./lib/shop.ts";
const approval = clot.signal<boolean>("approval");
const order = clot.workflow("order", async (card: string) => {
  const receipt = await charge(card);
  if (!(await approval.wait("3d"))) throw new clot.Failure("not approved");
  return receipt;
});
const unsure = clot.workflow("unsure", async (n: number) => { await flaky(n); });
const naps = clot.workflow("naps", async (n: number) => { await clot.sleep("1s"); return "slept"; });
console.log("program", process.pid, "CLOT_STDIO" in process.env ? "STDIO" : "");
await clot.serve([order, unsure, naps]);
"""}
files, end = (PY, "py") if language == "python" else (TS, "ts")
os.mkdir(f"{folder}/lib")
def put(name, text):
    with open(f"{folder}/{'lib/' if name.startswith('shop') else ''}{name}", "w") as f: f.write(text)
for name, text in files.items(): put(name, text)
if end == "ts":
    os.makedirs(f"{folder}/node_modules/useclot")
    with open(f"{folder}/node_modules/useclot/package.json", "w") as f: f.write('{"name":"useclot","type":"module","exports":"./clot.js"}')
    subprocess.run(["bun", "build", f"{root}/sdk/typescript/clot.ts", "--target=node", f"--outfile={folder}/node_modules/useclot/clot.js"], check=True, capture_output=True)
    with open(f"{folder}/package.json", "w") as f: f.write('{"type":"module"}')
    if language == "bun": open(f"{folder}/bun.lock", "w").close()
env = {k: v for k, v in os.environ.items() if not k.startswith("CLOT_")} | {"PYTHONPATH": f"{root}/sdk/python"}


class Dev:
    def __init__(self, *more, args=None):
        self.said = ""
        self.p = subprocess.Popen([server, "dev"] + (args or [f"orders.{end}", "--listen", "127.0.0.1:0"]) + list(more), cwd=folder, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, start_new_session=True)
        threading.Thread(target=self.read, daemon=True).start()
    def read(self):
        for line in self.p.stdout: self.said += line.decode()
    def sees(self, what, text, after=0, patience=15):
        """Waits until it has said that, and returns where."""
        global checked
        checked += 1
        until = time.time() + patience
        while time.time() < until:
            if m := re.search(text, self.said[after:], re.M): return after + m.end()
            time.sleep(0.02)
        wrong.append(what)
        print(f"WRONG {what}: nothing like {text} in\n{self.said[after:]}\n", flush=True)
        return after

def check(what, yes, why=""):
    global checked
    checked += 1
    if not yes: wrong.append(what); print(f"WRONG {what} {why}", flush=True)

def family(pid):
    """This process and everything it started, also what is in groups of its own."""
    parents = {}
    for p in filter(str.isdigit, os.listdir("/proc")):
        try: parents[int(p)] = int(open(f"/proc/{p}/stat").read().rsplit(")", 1)[1].split()[1])
        except (OSError, IndexError): pass
    all_, todo = [], [pid]
    while todo:
        at = todo.pop(); all_.append(at); todo += [p for p, q in parents.items() if q == at]
    return all_
def lives(pid):
    try: return open(f"/proc/{pid}/stat").read().rsplit(")", 1)[1].split()[0] != "Z"
    except OSError: return False

d = Dev()
at = d.sees("says where it is", r"^— clot is at http://127\.0\.0\.1:\d+, with orders")
url = re.search(r"http://[0-9.:]+", d.said).group(0)
raw = Raw([url])
at = d.sees("starts the program", r"^program \d+ $", at)
def start(id, kind, body): raw("PUT", "workflows", id, kind=kind, body=body)
until = time.time() + 10
while True:
    try: start("o1", "order", '"dune"'); break
    except Exception:
        if time.time() > until: raise
        time.sleep(0.1)
a = d.sees("a start", r'^o1  begins order: "dune"$', at)
a = d.sees("a step", r'^o1  charge "dune" → "receipt 1 for dune"$', a)
a = d.sees("a wait", r'^o1  waits for signal "approval", for 3 days at most$', a)
start("u1", "unsure", "7")
a = d.sees("a step that fails", r"^u1  flaky 7 failed: .*no answer.*\. Again in \d+ ms$", at)
a = d.sees("a step that fails for good", r"^u1  flaky 7 failed: .*no answer$", a)
a = d.sees("a failed workflow", r"^u1  (failed|is stuck): .*no answer", a)
check("where it failed, once", len(re.findall(r"shop\.\w+(:|\", line )\d+", d.said)) == 1 and ", attempt" not in d.said, d.said)
start("n1", "naps", "1")
a = d.sees("a sleep", r"^n1  sleeps for (1 s|\d+ ms)$", at)
a = d.sees("the end", r'^n1  is done: "slept"$', a)

# Something it imports changes, while a workflow waits.
at = len(d.said)
put(f"shop.{end}", files[f"shop.{end}"].replace("receipt 1", "receipt 2"))
at = d.sees("a change", rf"^— lib/shop\.{end} changed, so orders\.{end} starts again$", at)
at = d.sees("a new start", r"^program \d+ $", at)
lines = [open(f"/proc/{p}/cmdline", "rb").read().decode().split("\0") for p in family(d.p.pid)]
those = [l for l in lines if f"orders.{end}" in l and os.path.basename(l[0]) not in ("sh", "bash", "dash")]
check("one program", len(those) == 2, f"besides clot dev itself: {those}")
start("o2", "order", '"emma"')
d.sees("new code", r'^o2  charge "emma" → "receipt 2 for emma"$', at)
raw("POST", "workflows", "o1", "signals", "approval", body="true")
a = d.sees("a signal", r'^o1  gets signal "approval": true$', at)
d.sees("an old workflow", r'^o1  is done: "receipt 1 for dune"$', a)

# A mistake, and later it's fixed.
at = len(d.said)
put(f"orders.{end}", files[f"orders.{end}"].replace("approval", "aproval(", 1))
at = d.sees("a mistake", rf"^— orders\.{end} ended\. It starts again once a file changes$", at)
put(f"orders.{end}", files[f"orders.{end}"])
at = d.sees("the mistake is fixed", r"^program \d+ $", at)

# Another step first, so that what's running doesn't fit any more. Then back, and it goes on by itself.
start("o3", "order", '"ulysses"')
at = d.sees("waits", r"^o3  waits", at)
put(f"orders.{end}", files[f"orders.{end}"].replace("receipt = charge(card)", "flaky(1); receipt = charge(card)").replace("const receipt = await", "await flaky(1); const receipt = await"))
at = d.sees("starts again", r"^program \d+ $", at)
raw("POST", "workflows", "o3", "signals", "approval", body="true")
at = d.sees("stuck", r"^o3  is stuck: ", at)
put(f"orders.{end}", files[f"orders.{end}"])
a = d.sees("goes on", r"^o3  goes on$", at)
d.sees("done", r'^o3  is done: "receipt 2 for ulysses"$', a)

# Nobody else gets in at the same log.
second = subprocess.run([server, "dev", f"orders.{end}", "--listen", "127.0.0.1:0"], cwd=folder, env=env, capture_output=True, text=True, timeout=30)
check("only one", second.returncode == 1 and "clot:" in second.stderr, second.stderr)
second = subprocess.run([server, "dev", f"orders.{end}", "--fresh", "--listen", "127.0.0.1:0"], cwd=folder, env=env, capture_output=True, text=True, timeout=30)
check("nobody forgets what another uses", second.returncode == 1 and "another clot uses clot-dev.log" in second.stderr, second.stderr)
start("o4", "order", '"solaris"')
d.sees("still there", r"^o4  waits", at)

# However it ends, nothing stays. And what was running goes on next time.
for how, sig in (("Ctrl-C", signal.SIGINT), ("a kill", signal.SIGKILL), ("a request to end", signal.SIGTERM)):
    all_ = family(d.p.pid)
    check(f"{how}: there are processes", len(all_) >= 4, all_)
    d.p.send_signal(sig)
    d.p.wait(10)
    until = time.time() + 10
    while time.time() < until and any(lives(p) for p in all_): time.sleep(0.02)
    left = [(p, open(f"/proc/{p}/cmdline").read()) for p in all_ if lives(p)]
    check(f"{how}: nothing is left", not left, left)
    for p, _ in left: os.kill(p, signal.SIGKILL)
    d = Dev()
    at = d.sees(f"{how}: starts again", r"^program \d+ $")
    raw = Raw([re.search(r"http://[0-9.:]+", d.said).group(0)])
    check(f"{how}: o4 still waits", raw("GET", "workflows", "o4")["status"] == "running")
raw("POST", "workflows", "o4", "signals", "approval", body="false")
d.sees("a failure", r"^o4  failed: not approved$", at)
# Its engine may take a while to go. Here it's this that still has the log, for a second.
d.p.terminate(); d.p.wait(10)
held = open(os.path.join(folder, "clot-dev.log.lock"), "w")
until = time.time() + 10
while True:
    try: fcntl.flock(held, fcntl.LOCK_EX | fcntl.LOCK_NB); break
    except OSError: time.sleep(0.02) if time.time() < until else sys.exit("the engine stays")
threading.Timer(1, held.close).start()
d = Dev("--fresh")
d.sees("starts afresh", r"^program \d+ $")
raw = Raw([re.search(r"http://[0-9.:]+", d.said).group(0)])
check("nothing is there", raw("GET", "workflows", "o4") is None)
d.p.terminate(); d.p.wait(10)

# Any other command, and what can't be.
d = Dev(args=["--listen", "127.0.0.1:0", "--", {"python": "python3"}.get(language, language), f"orders.{end}"])
d.sees("a command", r"^program \d+ $")
d.p.terminate(); d.p.wait(10)
for args, why in (([], "say which file"), (["nothing.py"], "there's no file nothing.py"), (["lib"], "for anything else, say how"), ([f"orders.{end}", "--fast"], "doesn't know --fast"), (["--log"], "--log needs"), ([f"orders.{end}", "--", "x"], "not both")):
    r = subprocess.run([server, "dev", *args], cwd=folder, env=env, capture_output=True, text=True, timeout=10)
    check(f"dev {args}", r.returncode == 1 and why.lower() in r.stderr.lower(), r.stderr)
print(f"{language}: {checked} things,", "all right" if not wrong else f"{len(wrong)} WRONG: {wrong}, see {folder}")
sys.exit(bool(wrong))
