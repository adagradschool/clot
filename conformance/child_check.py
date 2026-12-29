"""What happens to the workflows that a workflow started, when it's cancelled or killed, or takes its time.

    child_check.py SERVER python|typescript|bun [ENGINES]

The children have names that say nothing about whose they are. Those that it waits for end with it, also if the engine
was just restarted. The ones it doesn't wait for go on, and so do those that someone else started. And how a child
ended is remembered for as long as its parent runs.
"""
import json, os, subprocess, sys, tempfile, time
import urllib.error, urllib.parse, urllib.request
from concurrent.futures import ThreadPoolExecutor

HERE = os.path.dirname(os.path.abspath(__file__))
SDK = os.path.join(os.path.dirname(HERE), "sdk")
SERVER, LANG, ENGINES = os.path.abspath(sys.argv[1]), sys.argv[2], (sys.argv[3:] or ["1"])[0]
N = 12
PY = f'''
import sys; sys.path.insert(0, {os.path.join(SDK, "python")!r}); import clot
@clot.workflow
def kid(t: int):
    clot.sleep(str(t) + "s"); return "kid"
def begin(i, t=60):
    own = clot.start(kid, "own-" + i, t); clot.start(kid, "free-" + i, 60); other = clot.start(kid, "theirs-" + i, 60)
    return own, other
@clot.workflow
def plain(i: str): return begin(i)[0].result()
@clot.workflow
def early(i: str):
    own, other = begin(i); return clot.race(lambda: clot.sleep("1h"), own.result, other.result)
@clot.workflow
def late(i: str):
    own, other = begin(i); return clot.race(other.result, own.result, lambda: clot.sleep("1h"))
@clot.workflow
def slow(i: str):
    own = begin(i, 1)[0]; clot.sleep("6s"); return own.result()
clot.serve([kid, plain, early, late, slow])
'''
TS = f'''
import * as clot from {json.dumps(os.path.join(SDK, "typescript", "clot.ts"))};
const kid = clot.workflow("kid", async (t: number) => {{ await clot.sleep(`${{t}}s`); return "kid"; }});
async function begin(i: string, t = 60) {{
  const own = await clot.start(kid, "own-" + i, t); await clot.start(kid, "free-" + i, 60);
  return [own, await clot.start(kid, "theirs-" + i, 60)] as const;
}}
const plain = clot.workflow("plain", async (i: string) => (await begin(i))[0].result());
const early = clot.workflow("early", async (i: string) => {{ const [own, other] = await begin(i); return clot.race([() => clot.sleep("1h"), () => own.result(), () => other.result()]); }});
const late = clot.workflow("late", async (i: string) => {{ const [own, other] = await begin(i); return clot.race([() => other.result(), () => own.result(), () => clot.sleep("1h")]); }});
const slow = clot.workflow("slow", async (i: string) => {{ const [own] = await begin(i, 1); await clot.sleep("6s"); return own.result(); }});
clot.serve([kid, plain, early, late, slow]);
'''


class Engine:
    def __init__(self, dir, port, *more):
        name = os.path.join(dir, "w.py" if LANG == "python" else "w.ts")
        with open(name, "w") as f: f.write(PY if LANG == "python" else TS)
        run = {"python": [sys.executable], "typescript": ["node"], "bun": ["bun"]}[LANG]
        self.port, self.said = port, os.path.join(dir, "said")
        self.command = [SERVER, "--log", os.path.join(dir, "log"), "--listen", f"127.0.0.1:{port}", "--workers", "1", "--engines", ENGINES, *more, "--", *run, name]
        self.start()

    def start(self):
        self.p = subprocess.Popen(self.command, stderr=open(self.said, "a"))
        until = time.time() + 20
        while True:
            try: return urllib.request.urlopen(f"http://127.0.0.1:{self.port}/health", timeout=5).read()
            except OSError:
                if time.time() > until or self.p.poll() is not None: raise
                time.sleep(0.01)

    def ask(self, method, path, body=None):
        try: return json.loads(urllib.request.urlopen(urllib.request.Request(f"http://127.0.0.1:{self.port}/workflows/{path}", method=method, data=body), timeout=30).read() or b"{}")
        except urllib.error.HTTPError as e: return {"status": f"HTTP {e.code}"}

    def how(self, id):
        a = self.ask("GET", id); return a.get("reason") or a.get("status")

    def stop(self): self.p.kill(); self.p.wait()


def ending(at, case):
    """Starts them, ends the parents one way at one moment, and says what became of everyone."""
    kind, way, moment = case
    wrong = []
    with tempfile.TemporaryDirectory(prefix="clot-child-") as dir:
        e = Engine(dir, 21400 + at)
        try:
            ids = [str(i) for i in range(N)]
            for i in ids: e.ask("PUT", f"theirs-{i}?kind=kid", b"60")
            for i in ids: e.ask("PUT", f"p-{i}?kind={kind}", json.dumps(i).encode())
            until = time.time() + 15
            while time.time() < until and any(e.how("free-" + i) != "running" or e.how("own-" + i) != "running" for i in ids): time.sleep(0.05)
            if moment == "waiting": time.sleep(0.5)
            if moment == "restarted": time.sleep(0.5); e.stop(); e.start()
            for i in ids: e.ask("POST", f"p-{i}/{way}")
            want = "cancelled" if way == "cancel" else "killed"
            until = time.time() + 4
            while time.time() < until and any(e.how(w + i) != want for i in ids for w in ("p-", "own-")): time.sleep(0.05)
            time.sleep(0.3)
            for i in ids:
                got = [e.how(w + i) for w in ("p-", "own-", "free-", "theirs-")]
                if got != [want, want, "running", "running"]: wrong.append(f"{' '.join(case)}: parent, own child, one it doesn't wait for, someone else's: {', '.join(map(str, got))}")
        finally: e.stop()
    return wrong


def memory(at):
    """Results are forgotten after a second, except those of a child whose parent may still ask."""
    with tempfile.TemporaryDirectory(prefix="clot-child-") as dir:
        e = Engine(dir, 21400 + at, "--keep", "1s")
        try:
            with ThreadPoolExecutor(N) as many: got = list(many.map(lambda i: e.ask("PUT", f"p-{i}?kind=slow&wait=20", json.dumps(str(i)).encode()), range(N)))
            time.sleep(4)
            left = [i for i in range(N) if e.how(f"own-{i}") != "HTTP 404"]
        finally: e.stop()
    wrong = [f"a parent that asks late got {g}" for g in got if g.get("result") != '"kid"']
    return wrong + ([f"{len(left)} children are remembered although nobody can ask any more"] if left else [])


CASES = [(kind, way, moment) for kind in ("plain", "early", "late") for way in ("cancel", "kill") for moment in ("waiting", "restarted")]
base = 40 * ["python", "typescript", "bun"].index(LANG) + (20 if ENGINES != "1" else 0)
with ThreadPoolExecutor(3) as some:
    jobs = [some.submit(memory, base)] + [some.submit(ending, base + 1 + k, c) for k, c in enumerate(CASES)]
    wrong = [w for j in jobs for w in j.result()]
for w in wrong[:12]: print(w)
print(f"{LANG}, {ENGINES} engines: {len(CASES) * N} parents ended, {N} asked late:", f"{len(wrong)} WRONG" if wrong else "OK")
sys.exit(bool(wrong))
