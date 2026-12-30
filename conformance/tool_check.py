"""Brings workflows into every state that a list can have, and compares what `clot list`, `show`, `retry` and `patches` say.

    python3 conformance/tool_check.py bin/clot [ENGINES]
"""
import json, os, re, signal, socket, subprocess, sys, tempfile, time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from raw import Raw, clot

server, engines = os.path.abspath(sys.argv[1]), sys.argv[2] if len(sys.argv) > 2 else "1"
root = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
folder, wrong, checked = tempfile.mkdtemp(), [], 0
with socket.socket() as s:
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
url, token = f"http://127.0.0.1:{port}", "a-token-for-this-check"

WORKER = """
import os, sys, time
sys.path.insert(0, os.environ["SDK"])
import clot
NEW = os.environ["CODE"] == "new"
@clot.step
def charge(n: str) -> str: return f"receipt {n}"
@clot.step
def broken(n: int):
    raise ValueError("card service: \\033[31m503\\nplease wait")
@clot.step
def slow(): time.sleep(60)
@clot.step
def no(): raise clot.Failure("sold out")
@clot.step(limit=1)
def one(): time.sleep(60)
approval = clot.signal("approval", bool)
@clot.workflow
def changed(n: str): return charge("new" if NEW else "old")
@clot.workflow
def stuck(n: str):
    done = charge("new" if NEW else "old")
    approval.wait()
    return done
@clot.workflow
def retrying(n: str): broken(7)
@clot.workflow
def asks(n: str):
    charge("Zoë ☕")
    clot.progress("half way")
    return approval.wait(timeout="6d")
@clot.workflow
def sleeps(n: str): clot.sleep("3h")
@clot.workflow
def works(n: str): slow()
@clot.workflow
def fails(n: str): no()
@clot.workflow
def holds(n: str):
    with clot.lock("dune"): approval.wait()
@clot.workflow
def full(n: str): one()
@clot.workflow
def splits(n: str): clot.all(lambda: approval.wait(), lambda: clot.sleep("5h"))
@clot.workflow
def patched(n: str):
    if NEW and clot.patched("check first"): charge("checked")
    approval.wait()
@clot.workflow
def quick(n: str): return "fine"
flows = [changed, stuck, retrying, asks, sleeps, works, fails, holds, full, splits, patched, quick]
if not NEW: 
    @clot.workflow
    def gone(n: str): approval.wait(timeout="1s")
    flows.append(gone)
clot.serve(flows)
"""
with open(os.path.join(folder, "worker.py"), "w") as f: f.write(WORKER)


def run(code):
    env = {**os.environ, "SDK": os.path.join(root, "sdk/python"), "CODE": code, "CLOT_TOKEN": token, "PYTHONDONTWRITEBYTECODE": "1"}
    said = open(os.path.join(folder, "said"), "a")
    return subprocess.Popen([server, "--listen", f"127.0.0.1:{port}", "--log", os.path.join(folder, "log"), "--engines", engines, "--workers", "2", "--limit", "90", "--", "python3", os.path.join(folder, "worker.py")], env=env, stdout=said, stderr=said)


def tool(*args, code=0, **env):
    got = subprocess.run([server, *args], env={**os.environ, "CLOT_URL": url, "CLOT_TOKEN": token, **env}, capture_output=True, text=True, timeout=30)
    if got.returncode != code: wrong.append(f"clot {' '.join(args)} ended with {got.returncode}: {got.stdout}{got.stderr}")
    return got.stdout if code == 0 else got.stderr


def expect(what, text, pattern):
    global checked
    checked += 1
    if not re.search(pattern, text, re.M): wrong.append(f"{what}: nothing like {pattern!r} in\n{text}")


def until(what, test, seconds=20):
    end = time.time() + seconds
    while time.time() < end:
        try:
            if test(): return
        except Exception as e: last = e
        time.sleep(0.1)
    wrong.append(f"never happened: {what}")


raw = Raw(url, token)
start = lambda kind, name=None: raw("PUT", "workflows", name or kind, kind=kind, body='"x"')
doing = lambda name: (raw("GET", "workflows", name, "history") or {}).get("doing")
status = lambda name: (raw("GET", "workflows", name) or {}).get("status")

server_is = run("old")
try:
    until("the engine is there", lambda: raw("GET", "workflows"))
    expect("an empty list", tool("list"), r"\A\Z")
    for kind in ["retrying", "asks", "sleeps", "works", "fails", "splits", "patched", "quick", "gone", "stuck"]: start(kind)
    start("holds", "first"); until("the first has the lock", lambda: doing("first") == "waiting" and '"approval"' in raw("GET", "workflows", "first", "history")["why"]); start("holds", "second")
    start("full", "in-room"); until("it runs", lambda: doing("in-room") == "running"); start("full", "in-line")
    start("changed", "order/17"); until("changed is done", lambda: status("order/17") == "done")
    raw("POST", "workflows", "sleeps", "pause")
    until("the wait is over", lambda: status("gone") == "done")
    start("asks", "paused-one"); raw("POST", "workflows", "paused-one", "pause")
    until("everything has begun", lambda: all(doing(n) == "waiting" for n in ["asks", "splits", "patched", "stuck"]) and doing("works") == "running" and doing("in-line") == "waiting" and doing("second") == "waiting" and doing("retrying") == "retrying")
    text = tool("list")
    for line in [
        r'^asks +waiting +\d+s +signal "approval", until \d+ \w+',
        r"^sleeps +paused +\d+s",
        r"^works +running +\d+s +slow$",
        r"^retrying +retrying +\d+s +broken, \d+ (try|tries): card service: +\[31m503 please wait( \(again in \d+s\))?$",
        r'^second +waiting +\d+s +for lock "dune", held by first$',
        r'^in-line +waiting +\d+s +for room in "one", 1 of 1 running$',
        r'^splits +waiting +\d+s +.*and 1 more branch$',
    ]: expect("clot list", text, line)
    checked += 2
    if "\033" in text: wrong.append("a list has letters that a terminal obeys")
    if re.search(r"^(quick|fails|order/17)", text, re.M): wrong.append("a list has workflows that ended")
    urgent = [l.split()[1] for l in text.splitlines()]
    if urgent != sorted(urgent, key=["stuck", "retrying", "no", "paused", "waiting", "running"].index): wrong.append(f"not the most urgent first: {urgent}")
    expect("one kind", tool("list", "--kind", "asks", "--doing", "waiting"), r"\Aasks .*\n\Z")
    expect("those that failed", tool("list", "--status", "failed"), r"\Afails +failed +\d+s +sold out\n\Z")
    expect("a few", tool("list", "--most", "2"), r"\A(.*\n){2}\nand \d+ more: .*\d+ waiting.*\n\Z")
    every = json.loads(tool("list", "--json"))["workflows"]
    checked += 3
    if {w["id"] for w in every} != {l.split()[0] for l in text.splitlines()}: wrong.append("--json has others than the list")
    if len(json.loads(tool("list", "--json", "--most", "3"))["workflows"]) != 3: wrong.append("--json --most 3 isn't 3")
    if json.loads(tool("list", "--json", "--kind", "nothing"))["workflows"] != []: wrong.append("--json of nothing")
    text = tool("show", "asks")
    for line in [r"^id +asks$", r"^workflow +asks$", r"^began +\d+s ago, 20\d\d-\d\d-\d\d \d\d:\d\d:\d\d UTC$", r"^now +waiting, for \d+s$", r"^progress +\"half way\"$", r'^input +"x"$', r"^1 +charge +done +\d+s ago$", r'^ +in   "Zoë ☕"$', r'^ +out  "receipt Zoë ☕"$', r"^\d +signal approval +waiting until \d+ \w+( \d+)? +\d+s ago$"]: expect("clot show", text, line)
    checked += 1
    if json.loads(tool("show", "asks", "--json"))["input"] != '"x"': wrong.append("show --json")
    expect("one that ended", tool("show", "order/17"), r'^result +"receipt old"$')
    expect("nobody", tool("show", "nobody", code=1), r"^clot: there's no workflow with this id")
    expect("not stuck", tool("retry", "asks"), r'^asks isn\'t stuck: it\'s waiting: signal "approval"$')
    expect("a wrong option", tool("list", "--wrong", code=1), r"^clot: clot list doesn't know --wrong")
    expect("a wrong value", tool("list", "--doing", "nothing", code=1), r"^clot: doing has to be running")
    expect("no id", tool("show", code=1), r"^clot: say which workflow")
    expect("a wrong token", tool("list", code=1, CLOT_TOKEN="another"), r"^clot: http://127.0.0.1:\d+ doesn't take this CLOT_TOKEN")
    expect("no engine", tool("list", code=1, CLOT_URL="http://127.0.0.1:1"), r"^clot: http://127.0.0.1:1: nobody answers")
    expect("one of two answers", tool("list", "--kind", "asks", CLOT_URL=f"http://127.0.0.1:1, {url}/"), r"^asks ")
    # Now some are in the middle of the old code, and the new one comes.
    server_is.send_signal(signal.SIGKILL); server_is.wait()
    server_is = run("new")
    until("it's back", lambda: raw("GET", "workflows"))
    start("patched", "after"); until("it began", lambda: doing("after") == "waiting")
    expect("clot patches", tool("patches"), r"^patched +check first +1 may still need it, the oldest is patched, \d+s$")
    raw("POST", "workflows", "patched", "signals", "approval", body="true"); until("it's done", lambda: status("patched") == "done")
    expect("nobody needs it, but it's new", tool("patches"), r"^patched +check first +can go in 1d, if no old workers are left$")
    p = json.loads(tool("patches", "--json"))["patches"]
    checked += 1
    if [(x["kind"], x["patch"], x["needed_by"], x["can_go"]) for x in p] != [("patched", "check first", 0, False)]: wrong.append(f"patches --json: {p}")
    raw("POST", "workflows", "stuck", "signals", "approval", body="true"); until("it's stuck", lambda: doing("stuck") == "stuck")
    expect("a stuck one comes first", tool("list"), r'\Astuck +stuck +\d+s +.*input.*"old".*"new"')
    expect("why", tool("show", "stuck"), r'^why +.*input.*"old".*"new"')
    expect("two of them", tool("retry", "stuck", "asks"), r"^stuck goes on\nasks isn't stuck")
    until("it's stuck again", lambda: doing("stuck") == "stuck")
    server_is.send_signal(signal.SIGKILL); server_is.wait()
    server_is = run("old")
    until("it's back", lambda: raw("GET", "workflows"))
    expect("after the fix", tool("retry", "stuck"), r"\Astuck goes on\n\Z")
    until("it's done", lambda: status("stuck") == "done")
    expect("nobody to retry", tool("retry", "nobody", code=1), r"^clot: there's no workflow with this id")
    expect("the yes", tool("show", "after"), r"^\d +patched check first +patched")
finally:
    server_is.kill(); server_is.wait()

# In a cluster, any machine will do.
free = [socket.socket() for _ in range(6)]
for f in free: f.bind(("127.0.0.1", 0))
at = ["127.0.0.1:%d" % f.getsockname()[1] for f in free]
for f in free: f.close()
members = ",".join(f"{at[i]}=http://{at[i + 3]}" for i in range(3))
machines = [subprocess.Popen([server, "--listen", at[i + 3], "--log", os.path.join(folder, f"log{i}"), "--engines", engines, "--member", str(i + 1), "--members", members, "--first-time", "--workers", "1", "--", "python3", os.path.join(folder, "worker.py")],
    env={**os.environ, "SDK": os.path.join(root, "sdk/python"), "CODE": "new", "CLOT_TOKEN": token, "CLOT_SECRET": "a secret for three machines"}, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL) for i in range(3)]
try:
    each = [f"http://{a}" for a in at[3:]]
    raw = Raw(each, token)
    until("the cluster is there", lambda: raw("GET", "workflows"))
    for i in range(6): start("patched", f"c{i}")
    until("all of them wait", lambda: all(doing(f"c{i}") == "waiting" for i in range(6)))
    for u in each:
        ids = set(re.findall(r"^c\d", tool("list", CLOT_URL=u), re.M))
        checked += 1
        if len(ids) != 6: wrong.append(f"{u} lists {ids}")
        for i in range(6): expect("show in a cluster", tool("show", f"c{i}", CLOT_URL=u), rf"\Aid +c{i}$")
        expect("patches in a cluster", tool("patches", CLOT_URL=u), r"^patched +check first +can go in 1d")
    machines[0].kill()
    expect("after one died", tool("list", CLOT_URL=",".join(each)), r"^c0 +(waiting|no worker)")
finally:
    for m in machines: m.kill(); m.wait()
for w in wrong: print("WRONG", w)
print(f"{checked} answers with {engines} {'engine' if engines == '1' else 'engines'}, {'all right' if not wrong else str(len(wrong)) + ' wrong'}")
if wrong: print("see", folder)
sys.exit(bool(wrong))
