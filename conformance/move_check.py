"""Moves workflows between versions with a client, and starts the engine with commands that have one.

    move_check.py CLOT_SERVER python|typescript
"""
import json, os, socket, subprocess, sys, tempfile, time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "sdk", "python"))
import clot

go = clot.signal("go")
if sys.argv[1] == "work":
    me = os.environ.get("CLOT_VERSION", "none")
    def begin() -> str: return me
    if me == "odd": begin.__name__ = "odd_begin"
    begin = clot.step(begin)
    @clot.workflow
    def order() -> str:
        begin()
        go.wait()
        return me
    # So that others are there first.
    if sys.argv[2] == "serve" and "CLOT_VERSION" not in os.environ: time.sleep(3)
    clot.serve([order], url=None if sys.argv[2] == "serve" else sys.argv[2])
    sys.exit()

@clot.workflow
def order() -> str: ...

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
    for i in "abcd": c.start(order, i)
    until(unfinished, {"old": 4})
    check("one nobody has", client("promote", "new")[:7], "refused")
    worker("new"), worker("odd")
    until(lambda: {v["version"] for v in c.versions()}, {"old", "new", "odd"})
    check("the current one", client("moveVersion", "old", "new")[:7], "refused")
    check("promote", client("promote", "new"), None)
    check("versions", sorted((v["version"], v["current"], v["workers"], v["unfinished"]) for v in client("versions") if v["version"] != "odd"), [("new", True, 1, 0), ("old", False, 1, 4)])
    # Alone, to a version that it doesn't fit, and back.
    check("move one", client("move", "a", "odd"), None)
    c.get(order, "a").send(go)
    until(lambda: c.status("a")["status"], "stuck")
    check("move it back", client("move", "a", "old"), None)
    c.retry("a")
    check("a", c.get(order, "a").result(timeout="15s"), "old")
    # Then all of them, and the old worker can go.
    check("move all", client("moveVersion", "old", "new"), None)
    check("runs on", [v.get("runs_on") for v in client("versions") if v["version"] == "old"], ["new"])
    a.kill(), a.wait()
    for i in "bcd": c.get(order, i).send(go)
    for i in "bcd": check(i, c.get(order, i).result(timeout="15s"), "new")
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
        h = c.start(order, f"{command} {then} {time.time()}")
        h.send(go)
        check(h.id, h.result(timeout="15s"), then)
        # The last promotion is made while v2's engine still runs.
        if command != "v2" or then == "new": p.kill(), p.wait()
    # A command without a version, and someone with one who's there first. That doesn't take the work away.
    p.kill(), p.wait()
    early = worker("early")
    time.sleep(0.5)
    p = engine("", "other")
    until(lambda: {v["version"] for v in c.versions() if v["workers"]} >= {"", "early"}, True)
    h = c.start(order, "plain")
    h.send(go)
    check("without a version", h.result(timeout="15s"), "none")
finally:
    for p in procs:
        p.kill()
        p.wait()
print("WRONG" if wrong else "fine", LANGUAGE)
for w in wrong: print("  ", w)
if wrong: print(open(f"{folder}/said").read()[-800:])
sys.exit(bool(wrong))
