#!/usr/bin/env python3
"""More to do than the engine wants to have in line, and more clients that wait than it has places for: everything still happens once,
and clients of both SDKs get every result without doing anything special.

    python3 conformance/busy_check.py ./clot-server [WORKFLOWS]

Also with ENGINES=3.
"""
import collections, json, os, resource, socket, subprocess, sys, tempfile, threading, time, urllib.request

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "sdk", "python"))
import clot

HERE = os.path.dirname(os.path.abspath(__file__))
ENGINES = os.environ.get("ENGINES", "1")
if sys.argv[1] == "work":
    @clot.step(once=True)
    def write(x: str):
        time.sleep(0.004)
        with open(sys.argv[3], "a") as f: f.write(x + "\n")
    @clot.workflow
    def note(x: str) -> str:
        write(x)
        return "wrote " + x
    clot.serve([note], url=sys.argv[2], at_once=2)
    sys.exit()

@clot.workflow
def note(x: str) -> str: ...

CLOT, COUNT = sys.argv[1], int((sys.argv[2:] + ["6000"])[0])
FILES = 700
TS = """
import { Client, workflow } from "%s/../sdk/typescript/clot.ts";
const c = new Client(process.argv[2]), note = workflow("note", async (x: string) => x); let bad = 0;
await Promise.all(Array.from({ length: %d }, async (_, i) => {
  const h = await c.start(note, `t${i}`, `t${i}`);
  if (await h.result("100s") !== `wrote t${i}`) bad++;
}));
console.log(bad);
"""

wrong, seen = [], {}
with tempfile.TemporaryDirectory() as d, socket.socket() as s:
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    url, wrote = f"http://127.0.0.1:{port}", f"{d}/wrote"
    p = subprocess.Popen([CLOT, "--log", f"{d}/log", "--listen", f"127.0.0.1:{port}", "--engines", ENGINES, "--most-waiting", str(300 // int(ENGINES))], stderr=open(f"{d}/err", "w"),
                         preexec_fn=lambda: resource.setrlimit(resource.RLIMIT_NOFILE, (FILES, FILES)))
    for _ in range(200):
        try: socket.create_connection(("127.0.0.1", port)).close(); break
        except OSError: time.sleep(0.05)
    workers = [subprocess.Popen([sys.executable, os.path.abspath(__file__), "work", url, wrote]) for _ in range(2)]
    began = time.monotonic()
    # Half from TypeScript, all at once. Half from Python, in as many threads as don't fit in either.
    open(f"{d}/t.ts", "w").write(TS % (HERE, COUNT // 2))
    node = subprocess.Popen(["node", "--no-warnings", f"{d}/t.ts", url], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    c, left, lock = clot.Client(url, patience="100s"), iter(range(COUNT // 2)), threading.Lock()

    def one_by_one():
        while True:
            with lock: i = next(left, None)
            if i is None: return
            try:
                got = c.start(note, f"p{i}", f"p{i}").result(timeout="100s")
                if got != f"wrote p{i}": wrong.append(f"p{i}: {got}")
            except Exception as e: wrong.append(f"p{i}: {e!r}")
    threads = [threading.Thread(target=one_by_one) for _ in range(500)]
    for t in threads: t.start()
    most = 0
    while any(t.is_alive() for t in threads) and time.monotonic() < began + 110:
        most = max(most, len(os.listdir(f"/proc/{p.pid}/fd")) if p.poll() is None else 0)
        time.sleep(0.05)
    try: said = node.communicate(timeout=max(1, began + 110 - time.monotonic()))[0].strip()
    except subprocess.TimeoutExpired: node.kill(); said = "still busy"
    if said != "0": wrong.append(f"TypeScript: {said[-400:]}")
    took = time.monotonic() - began
    if p.poll() is not None: wrong.append(f"the server ended with {p.returncode}: {open(f'{d}/err').read()[-300:]}")
    else:
        metrics = {}
        for l in urllib.request.urlopen(url + "/metrics", timeout=10).read().decode().splitlines():
            if l and l[0] != "#": n = l.split()[0].split("{")[0]; metrics[n] = metrics.get(n, 0) + float(l.split()[-1])
        seen = {k: int(metrics.get(k, 0)) for k in ("clot_waits_sent_off_total", "clot_starts_refused_total", "clot_connections_reclaimed_total")}
        # Or this didn't test anything.
        for k in ("clot_waits_sent_off_total", "clot_starts_refused_total"):
            if not seen[k]: wrong.append(f"{k} is 0")
    counts = collections.Counter(open(wrote).read().split())
    if len(counts) != COUNT or max(counts.values()) != 1: wrong.append(f"{len(counts)} of {COUNT} were written, {sum(v > 1 for v in counts.values())} more than once")
    if most > FILES - 20: wrong.append(f"it had {most} of {FILES} files open")
    for x in workers + [p]: x.kill(); x.wait()
print(f"{COUNT} workflows in {took:.0f} s with at most 300 in line and {most} of {FILES} files open, {seen}:", "ok" if not wrong else f"WRONG {len(wrong)}: {wrong[:4]}")
sys.exit(bool(wrong))
