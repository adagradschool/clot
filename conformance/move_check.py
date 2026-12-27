"""Moves workflows between versions with a client, and starts the engine with commands that have one.

    move_check.py CLOT_SERVER python|typescript
"""
import json, os, socket, subprocess, sys, tempfile, time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "sdk", "python"))
import clot

if sys.argv[1] == "work":
    def order(ctx, _):
        me = os.environ.get("CLOT_VERSION", "none")
        ctx.run("begin" if me != "odd" else "odd begin", lambda key: me, retry="safe")
        ctx.wait("go")
        return me
    # So that others are there first.
    if sys.argv[2] == "serve" and "CLOT_VERSION" not in os.environ: time.sleep(3)
    clot.serve({"order": order}) if sys.argv[2] == "serve" else clot.connect({"order": order}, sys.argv[2])
    sys.exit()

CLOT, LANGUAGE = os.path.abspath(sys.argv[1]), sys.argv[2]
folder, wrong = tempfile.mkdtemp(), []
with socket.socket() as s:
    s.bind(("127.0.0.1", 0))
    PORT = s.getsockname()[1]
URL = f"http://127.0.0.1:{PORT}"
clean = {k: v for k, v in os.environ.items() if "proxy" not in k.lower() and not k.startswith("CLOT")}
said, procs = open(f"{folder}/said", "w"), []


def run(command, version=None):
    procs.append(subprocess.Popen(command, env=clean | ({"CLOT_VERSION": version} if version else {}), stdout=said, stderr=said))
    return procs[-1]


worker = lambda version: run([sys.executable, __file__, "work", URL], version)
def engine(version=None, log="log"):
    own = ["--workers", "1", "--", sys.executable, __file__, "work", "serve"] if version is not None else []
    return run([CLOT, "--log", f"{folder}/{log}", "--listen", f"127.0.0.1:{PORT}", *own], version)


def client(call, *args):
    """The answer, or `refused` and why."""
    if LANGUAGE == "python":
        name = {"moveVersion": "move_version"}.get(call, call)
        try: return getattr(clot.Client(URL), name)(*args)
        except clot.Refused as e: return f"refused {e}"
    code = f"""import {{ Client, Refused }} from "{HERE}/../sdk/typescript/clot.ts";
        try {{ console.log(JSON.stringify(await new Client("{URL}").{call}(...{json.dumps(args)})) ?? "null"); }}
        catch (e) {{ if (!(e instanceof Refused)) throw e; console.log(JSON.stringify("refused " + e.message)); }}"""
    return json.loads(subprocess.run(["node", "--input-type=module", "-e", code], env=clean, capture_output=True, text=True, check=True).stdout)


def check(what, got, want):
    if got != want: wrong.append(f"{what}: {got}, not {want}")


def until(what, want):
    end = time.time() + 15
    while time.time() < end:
        try:
            if (got := what()) == want: return
        except (OSError, clot.Refused) as e: got = e
        time.sleep(0.05)
    wrong.append(f"still {got}, not {want}")


c = clot.Client(URL)
unfinished = lambda: {v["version"]: v.get("unfinished") for v in c.versions()}
current = lambda: [v["version"] for v in c.versions() if v["current"]]
try:
    p = engine()
    a = worker("old")
    until(current, ["old"])
    for i in "abcd": c.start(i, "order")
    until(unfinished, {"old": 4})
    check("one nobody has", client("promote", "new")[:7], "refused")
    worker("new"), worker("odd")
    until(lambda: {v["version"] for v in c.versions()}, {"old", "new", "odd"})
    check("the current one", client("moveVersion", "old", "new")[:7], "refused")
    check("promote", client("promote", "new"), None)
    check("versions", sorted((v["version"], v["current"], v["workers"], v["unfinished"]) for v in client("versions") if v["version"] != "odd"), [("new", True, 1, 0), ("old", False, 1, 4)])
    # Alone, to a version that it doesn't fit, and back.
    check("move one", client("move", "a", "odd"), None)
    c.signal("a", "go")
    until(lambda: c.status("a")["status"], "stuck")
    check("move it back", client("move", "a", "old"), None)
    c.retry("a")
    check("a", c.result("a", timeout=15), "old")
    # Then all of them, and the old worker can go.
    check("move all", client("moveVersion", "old", "new"), None)
    check("runs on", [v.get("runs_on") for v in client("versions") if v["version"] == "old"], ["new"])
    a.kill(), a.wait()
    for i in "bcd": c.signal(i, "go")
    for i in "bcd": check(i, c.result(i, timeout=15), "new")
    # Commands. The first one with a version is what someone wants.
    p.kill(), p.wait()
    for command, then in (("v1", "v1"), ("v1", "v1"), ("v2", "v2"), ("v2", "new"), ("v1", "v1")):
        if then == "new":
            check("promote another", client("promote", "new"), None)
            p.kill(), p.wait()
        p = engine(command)
        until(current, [then])
        time.sleep(0.7)
        until(current, [then])
        c.start(name := f"{command} {then} {time.time()}", "order")
        c.signal(name, "go")
        check(name, c.result(name, timeout=15), then)
        # The last promotion is made while v2's engine still runs.
        if command != "v2" or then == "new": p.kill(), p.wait()
    # A command without a version, and someone with one who's there first. That doesn't take the work away.
    p.kill(), p.wait()
    early = worker("early")
    time.sleep(0.5)
    p = engine("", "other")
    until(lambda: {v["version"] for v in c.versions() if v["workers"]} >= {"", "early"}, True)
    c.start("plain", "order"), c.signal("plain", "go")
    check("without a version", c.result("plain", timeout=15), "none")
finally:
    for p in procs:
        p.kill()
        p.wait()
print("WRONG" if wrong else "fine", LANGUAGE)
for w in wrong: print("  ", w)
if wrong: print(open(f"{folder}/said").read()[-800:])
sys.exit(bool(wrong))
