#!/usr/bin/env python3
"""Programs with clot inside them that are a cluster together, and get killed.

    python3 conformance/members_check.py ./clot-server [python|node|bun ...]

What has to be true: everything ends, no step that mustn't be repeated runs twice, none is lost, and any of them can start a
workflow and hear how it ended, wherever it ran. ENGINES says how many engines each has.
"""
import collections, os, random, signal, socket, subprocess, sys, tempfile, time

HERE = os.path.dirname(os.path.abspath(__file__))
SDK = os.path.join(os.path.dirname(HERE), "sdk")
sys.path.insert(0, SDK + "/python")
import clot as sdk
@sdk.workflow
def flow() -> str: ...
COUNT, STEPS, AT_ONCE, ENGINES = 400, 5, 4, int(os.environ.get("ENGINES", "3"))

PYTHON = f"""
import json, os, sys, time
sys.path.insert(0, {SDK!r} + "/python")
import clot
me, members, first = int(sys.argv[1]), json.loads(sys.argv[2]), sys.argv[3] == "first"
def note(to, what):
    with open(to, "ab", 0) as f: f.write(what.encode() + b"\\n")
@clot.step(once=True)
def do(i: int):
    note("began", f"{{clot.key().split('#')[0]}}.{{i}}")
    note(f"at{{me}}", clot.key().split("#")[0])
    time.sleep(0.02)
@clot.step
def tell(i: int): note("told", f"{{clot.key().split('#')[0]}}.{{i}}")
@clot.workflow
def flow() -> str:
    for i in range({STEPS}):
        try: do(i)
        except clot.Interrupted: tell(i)
    return "done"
with clot.open(f"app{{me}}.log", [flow], at_once={AT_ONCE}, engines={ENGINES}, cluster=clot.Cluster(me, members, first_time=first), args=["--allow-http"]) as c:
    print("open", clot.start(flow, f"from{{me}}").result(), flush=True)
    sys.stdin.read()
print("closed", flush=True)
"""
SCRIPT = f"""
import {{ appendFileSync }} from "node:fs";
import {{ get, Interrupted, key, open, start, step, workflow }} from {SDK + "/typescript/clot.ts"!r};
const [me, members, first] = [Number(process.argv[2]), JSON.parse(process.argv[3]), process.argv[4] === "first"];
const its = () => key().split("#")[0];
const act = step("do", async (i) => {{ appendFileSync("began", `${{its()}}.${{i}}\\n`); appendFileSync(`at${{me}}`, `${{its()}}\\n`); await new Promise(d => setTimeout(d, 20)); }}, {{ once: true }});
const tell = step("tell", i => appendFileSync("told", `${{its()}}.${{i}}\\n`));
const flow = workflow("flow", async () => {{
  for (let i = 0; i < {STEPS}; i++) {{
    try {{ await act(i); }} catch (e) {{
      if (!(e instanceof Interrupted)) throw e;
      await tell(i);
    }}
  }}
  return "done";
}});
const clot = await open(`app${{me}}.log`, [flow], {{ atOnce: {AT_ONCE}, engines: {ENGINES}, cluster: {{ me, members: members.map(([peer, url]) => ({{ peer, url }})), firstTime: first }}, args: ["--allow-http"] }});
console.log("open", await (await start(flow, `from${{me}}`)).result());
process.stdin.on("end", async () => {{ await clot.close(); console.log("closed"); process.exit(0); }}).resume();
"""


def port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def lines(path):
    try: return open(path).read().split()
    except FileNotFoundError: return []


def check(clot, name, seed):
    import json
    rnd, wrong = random.Random(seed), []
    with tempfile.TemporaryDirectory() as d:
        app = os.path.join(d, "app.py" if name == "python" else "app.ts")
        open(app, "w").write(PYTHON if name == "python" else SCRIPT)
        members = [(f"127.0.0.1:{port()}", f"http://127.0.0.1:{port()}") for _ in range(3)]
        env = {**os.environ, "CLOT_ENGINE": clot, "CLOT_TOKEN": "a token", "CLOT_SECRET": "0123456789abcdef"}
        def boot(i, first=False):
            return subprocess.Popen([sys.executable if name == "python" else name, app, str(i + 1), json.dumps(members), "first" if first else "again"], cwd=d, env=env, stdin=subprocess.PIPE, stdout=open(f"{d}/out{i}", "a"), stderr=open(d + "/err", "a"))
        def until(what, why, most=20):
            end = time.time() + most
            while time.time() < end:
                if what(): return True
                time.sleep(0.02)
            wrong.append(f"{why}: {open(d + '/err').read()[-400:]}")
        opened = lambda i: lines(f"{d}/out{i}").count("open")
        apps = [boot(i, True) for i in range(3)]
        until(lambda: all(opened(i) for i in range(3)), "they didn't all open")
        c = sdk.Client([u for _, u in members], token="a token")
        for i in range(COUNT): c.start(flow, f"w{i}")
        for turn in range(4):
            i, before = rnd.randrange(3), None
            before = opened(i)
            if turn == 1:
                # A polite end isn't one for the cluster.
                apps[i].stdin.close()
                if apps[i].wait(20) != 0: wrong.append("a polite end failed")
            else: apps[i].kill(); apps[i].wait()
            time.sleep(rnd.uniform(0.1, 0.6))
            apps[i] = boot(i)
            until(lambda: opened(i) > before, "it didn't open again")
        end = time.time() + 60
        for i in range(COUNT):
            try:
                if c.get(flow, f"w{i}").result(timeout=f"{max(1, end - time.time()):.0f}s") != "done": wrong.append(f"w{i} isn't done")
            except Exception as e: wrong.append(f"w{i}: {e!r}"); break
        for a in apps: a.stdin.close()
        for a in apps:
            try:
                if a.wait(20) != 0: wrong.append("the last end failed")
            except subprocess.TimeoutExpired: wrong.append("it never ends"); a.kill()
        time.sleep(0.3)
        left = [p for p in filter(str.isdigit, os.listdir("/proc")) if os.path.exists(f"/proc/{p}/cwd") and os.path.realpath(f"/proc/{p}/cwd") == os.path.realpath(d)]
        if left: wrong.append(f"{len(left)} engines were left behind")
        began, told = collections.Counter(lines(d + "/began")), set(lines(d + "/told"))
        if twice := [k for k, n in began.items() if n > 1]: wrong.append(f"ran twice: {twice[:5]}")
        if lost := (COUNT + 3) * STEPS - len(set(began) | told): wrong.append(f"{lost} steps neither ran nor were reported")
        at = [len(lines(f"{d}/at{i + 1}")) for i in range(3)]
        if min(at) < 50: wrong.append(f"they didn't all help: {at}")
    print(f"{name} with {ENGINES} engines: 3 programs, 4 ends, steps on each {at}, {len(told)} interrupted:", "ok" if not wrong else f"WRONG {wrong[:6]}", flush=True)
    return not wrong


if __name__ == "__main__":
    seed = int(os.environ.get("SEED", random.randrange(10**6)))
    print("SEED", seed)
    ok = [check(os.path.abspath(sys.argv[1]), n, seed) for n in sys.argv[2:] or ["python", "node", "bun"]]
    sys.exit(not all(ok))
