#!/usr/bin/env python3
"""Programs with clot inside them, that get killed, and whose engine gets killed.

    python3 conformance/open_check.py ./clot-server [python|node|bun ...]

What has to be true: everything ends, no step that mustn't be repeated runs twice, and hardly any is reported as interrupted that
never ran. When only the program is killed, that can only be those it was in the middle of.
ENGINES says how many engines they have.
"""
import collections, os, random, signal, subprocess, sys, tempfile, time

HERE = os.path.dirname(os.path.abspath(__file__))
SDK = os.path.join(os.path.dirname(HERE), "sdk")
COUNT, STEPS, AT_ONCE = 300, 5, 8
ENGINES = int(os.environ.get("ENGINES", "1"))

PYTHON = f"""
import os, sys, time
sys.path.insert(0, {SDK!r} + "/python")
import clot
def note(to, what):
    with open(to, "ab", 0) as f: f.write(what.encode() + b"\\n")
@clot.step(once=True)
def do(i: int):
    note("began", f"{{clot.key().split('#')[0]}}.{{i}}")
    time.sleep(0.003)
@clot.step
def tell(i: int): note("told", f"{{clot.key().split('#')[0]}}.{{i}}")
@clot.workflow
def flow() -> str:
    for i in range({STEPS}):
        try: do(i)
        except clot.Interrupted: tell(i)
    return "done"
with clot.open("app.log", [flow], at_once={AT_ONCE}, engines={ENGINES}) as c:
    print("open", c._child.pid, flush=True)
    for i in range({COUNT}): clot.start(flow, f"w{{i}}")
    if len(sys.argv) > 1: time.sleep(float(sys.argv[1]))
    else:
        for i in range({COUNT}): assert clot.get(flow, f"w{{i}}").result() == "done"
print("closed", flush=True)
"""
SCRIPT = f"""
import {{ appendFileSync }} from "node:fs";
import {{ get, Interrupted, key, open, start, step, workflow }} from {SDK + "/typescript/clot.ts"!r};
const its = () => key().split("#")[0];
const act = step("do", async (i) => {{ appendFileSync("began", `${{its()}}.${{i}}\\n`); await new Promise(d => setTimeout(d, 3)); }}, {{ once: true }});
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
const clot = await open("app.log", [flow], {{ atOnce: {AT_ONCE}, engines: {ENGINES} }});
console.log("open");
for (let i = 0; i < {COUNT}; i++) await start(flow, `w${{i}}`);
if (process.argv[2]) await new Promise(d => setTimeout(d, 1000 * Number(process.argv[2])));
else for (let i = 0; i < {COUNT}; i++) if (await get(flow, `w${{i}}`).result() !== "done") throw new Error("not done");
await clot.close();
console.log("closed");
"""


def engines(d):
    """The engines whose file is in `d`."""
    out = []
    for p in filter(str.isdigit, os.listdir("/proc")):
        try:
            if os.readlink(f"/proc/{p}/cwd") == d and b"--embedded" in open(f"/proc/{p}/cmdline", "rb").read(): out.append(int(p))
        except OSError: pass
    return out


def lines(path):
    try: return open(path).read().split()
    except FileNotFoundError: return []


def check(clot, name, seed):
    rnd, wrong = random.Random(seed), []
    with tempfile.TemporaryDirectory() as d:
        d = os.path.realpath(d)
        app = os.path.join(d, "app.py" if name == "python" else "app.ts")
        open(app, "w").write(PYTHON if name == "python" else SCRIPT)
        cmd = [sys.executable if name == "python" else name, app]
        env = {**os.environ, "CLOT_ENGINE": clot}
        run = lambda *a: subprocess.Popen([*cmd, *a], cwd=d, env=env, stdout=subprocess.PIPE, stderr=open(d + "/err", "a"), text=True)
        kinds = ["app", "engine", "polite", "slow"] * 4
        rnd.shuffle(kinds)
        for kind in kinds:
            p = run(*(["0.15"] if kind == "polite" else []))
            if not p.stdout.readline().startswith("open"): wrong.append(f"it didn't open: {open(d + '/err').read()[-300:]}"); break
            if kind == "polite":
                if p.wait(20) != 0: wrong.append("a polite end failed")
            else:
                time.sleep(rnd.uniform(0.02, 0.25))
                if kind == "engine":
                    for e in engines(d): os.kill(e, signal.SIGKILL)
                    time.sleep(rnd.uniform(0.1, 0.4))
                if kind == "slow":
                    # The engine hears the last answers late, and is still there when the next one starts.
                    old = engines(d)
                    for e in old: os.kill(e, signal.SIGSTOP)
                    time.sleep(0.1)
                p.kill()
                p.wait()
                if kind == "slow":
                    q = run("0.1")
                    time.sleep(0.4)
                    for e in old: os.kill(e, signal.SIGCONT)
                    if not q.stdout.readline().startswith("open"): wrong.append(f"it didn't wait for the one before: {open(d + '/err').read()[-300:]}")
                    if q.wait(20) != 0: wrong.append("a polite end failed")
                    q.stdout.close()
            p.stdout.close()
        # Another program can't have it at the same time.
        p = run("7")
        p.stdout.readline()
        q = subprocess.run([*cmd, "0"], cwd=d, env=env, capture_output=True, text=True, timeout=30)
        if q.returncode == 0 or "another clot has this log open" not in q.stderr: wrong.append(f"a second one: {q.returncode} {q.stderr[-200:]}")
        p.wait(30)
        p = run()
        try:
            if p.wait(60) != 0: wrong.append(f"the last one failed: {open(d + '/err').read()[-300:]}")
        except subprocess.TimeoutExpired: wrong.append("it never ends"); p.kill()
        time.sleep(0.3)
        if engines(d): wrong.append("an engine was left behind")
        began, told = collections.Counter(lines(d + "/began")), set(lines(d + "/told"))
        if twice := [k for k, n in began.items() if n > 1]: wrong.append(f"ran twice: {twice[:5]}")
        if lost := COUNT * STEPS - len(set(began) | told): wrong.append(f"{lost} steps neither ran nor were reported")

        # Only the program is killed, and nothing else: then the engine can say which ones had begun.
        for f in os.listdir(d):
            if f in ("began", "told") or f.startswith("app.log"): subprocess.run(["rm", "-rf", f"{d}/{f}"])
        for _ in range(5):
            p = run(); p.stdout.readline(); time.sleep(rnd.uniform(0.05, 0.25)); p.kill(); p.wait(); p.stdout.close()
        if run().wait(60) != 0: wrong.append("the second run failed")
        began, again = collections.Counter(lines(d + "/began")), set(lines(d + "/told"))
        if any(n > 1 for n in began.values()): wrong.append("ran twice")
        if len(set(began) | again) != COUNT * STEPS: wrong.append("some were lost")
        # Each connection has at most four that it could have begun.
        if len(again) > 5 * AT_ONCE * 4 * ENGINES: wrong.append(f"{len(again)} reported as interrupted, for {5 * AT_ONCE * 4 * ENGINES} at most")
        # And one whose engine isn't there says so.
        q = subprocess.run([*cmd, "0"], cwd=d, env={**env, "CLOT_ENGINE": "/no/engine"}, capture_output=True, text=True, timeout=30)
        if q.returncode == 0 or "can't start /no/engine" not in q.stderr: wrong.append(f"without an engine: {q.stderr[-200:]}")
    print(f"{name} with {ENGINES} engines: {len(kinds) + 6} ends, {len(told)} then {len(again)} interrupted, {len(again - set(began))} of those never ran:", "ok" if not wrong else f"WRONG {wrong}", flush=True)
    return not wrong


if __name__ == "__main__":
    seed = int(os.environ.get("SEED", random.randrange(10**6)))
    print("SEED", seed)
    ok = [check(os.path.abspath(sys.argv[1]), n, seed) for n in sys.argv[2:] or ["python", "node", "bun"]]
    sys.exit(not all(ok))
