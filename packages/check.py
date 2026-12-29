#!/usr/bin/env python3
"""Installs the packages like anyone would, and tries what they promise.

    python3 packages/check.py OUT [npm|bun|pnpm|pip|uv|pure|systems ...]

OUT is where `packages/make.py` put them. The network is only there for what the package managers themselves want.
"""
import fcntl, glob, json, os, re, shutil, signal, subprocess, sys, tempfile, time, urllib.request

OUT = os.path.abspath(sys.argv[1])
folder, wrong, checked = tempfile.mkdtemp(prefix="pkg-"), [], 0
# Nothing of this repository, and no other clot.
CLEAN = {k: v for k, v in os.environ.items() if not k.startswith(("CLOT", "PYTHON", "NODE_PATH", "NODE_OPTIONS", "VIRTUAL", "npm_"))}
CLEAN["PATH"] = ":".join(p for p in CLEAN["PATH"].split(":") if not os.path.exists(os.path.join(p, "clot")))


def check(what, yes, why=""):
    global checked
    checked += 1
    if not yes: wrong.append(what); print(f"WRONG {what}: {why}", flush=True)


def run(*cmd, at, env={}, time=90, fine=True):
    r = subprocess.run(cmd, cwd=at, env={**CLEAN, **env}, capture_output=True, text=True, timeout=time)
    if fine and r.returncode: raise SystemExit(f"{' '.join(cmd)} in {at} ended with {r.returncode}\n{r.stdout[-1500:]}\n{r.stderr[-1500:]}")
    return r


ORDERS = {"ts": """
import { key, serve, sleep, step, workflow } from "useclot";
const charge = step("charge", async (item: { id: string }) => ({ receipt: item.id + key() }));
export const order = workflow("order", async (item: { id: string }) => { const r = await charge(item); await sleep("1s"); return r; });
serve([order]);
""", "py": """
import clot
@clot.step
def charge(item: dict) -> dict: return {"receipt": item["id"] + clot.key()}
@clot.workflow
def order(item: dict) -> dict:
    r = charge(item)
    clot.sleep("1s")
    return r
clot.serve([order])
"""}
INSIDE = {"mjs": """
import { open, simulate, start, step, workflow } from "useclot";
const add = step("add", n => n + 1);
const count = workflow("count", async n => add(await add(n)));
const clot = await open("app.log", [count]);
console.log(await (await start(count, "a", 40)).result());
await clot.close();
await simulate([count], async () => { console.log(await (await start(count, "b", 1)).result()); }, { crashes: true })();
""", "py": """
import clot
@clot.step
def add(n: int) -> int: return n + 1
@clot.workflow
def count(n: int) -> int: return add(add(n))
with clot.open("app.log", [count]) as c: print(clot.start(count, "a", 40).result())
@clot.simulate([count], crashes=True)
def test(t): print(clot.start(count, "b", 1).result())
test()
"""}


def serves(name, at, command, program, env={}):
    """A server with this command. It's killed with -9 while a workflow sleeps, and has to go on."""
    port = 20000 + (os.getpid() * 7 + len(name) * 131 + ord(name[0])) % 20000
    url = f"http://127.0.0.1:{port}"
    def begin():
        p = subprocess.Popen([*command, "--log", "shop.log", "--listen", f"127.0.0.1:{port}", "--workers", "1", "--", *program], cwd=at, env={**CLEAN, **env}, stderr=open(os.path.join(at, "said"), "a"))
        for _ in range(150):
            try: urllib.request.urlopen(url + "/health").read(); return p
            except OSError: time.sleep(0.1)
        raise SystemExit(f"{name}: the server didn't start\n{open(os.path.join(at, 'said')).read()[-1500:]}")
    p = begin()
    ask = lambda method, path, body=None: json.loads(urllib.request.urlopen(urllib.request.Request(url + path, method=method, data=body)).read())
    ask("PUT", "/workflows/o1?kind=order", b'{"id":"dune"}')
    time.sleep(0.5)
    # It's the engine itself, and not something that started it: whoever stops the command stops the engine.
    check(f"{name}: the command is the engine", os.readlink(f"/proc/{p.pid}/exe").endswith(("/clot", "/_engine")), os.readlink(f"/proc/{p.pid}/exe"))
    p.kill(); p.wait()
    p = begin()
    try:
        got = ask("GET", "/workflows/o1?wait=20")
        check(f"{name}: a workflow goes on", got.get("result") == '{"receipt":"duneo1#1"}', got)
        check(f"{name}: the dashboard is there", b"<!doctype html>" in urllib.request.urlopen(url + "/").read())
    finally:
        p.send_signal(signal.SIGTERM)
        check(f"{name}: it ends when asked to", p.wait(20) is not None)


def develops(name, at, command, file):
    """`clot dev`, which always listens at the same place, so only one at a time."""
    with open(os.path.join(tempfile.gettempdir(), "clot-dev-check.lock"), "w") as turn:
        fcntl.flock(turn, fcntl.LOCK_EX)
        said = open(at + "/dev-said", "w+")
        p = subprocess.Popen([*command, "dev", file], cwd=at, env=CLEAN, stdout=said, stderr=said, start_new_session=True)
        got = None
        for _ in range(100):
            try: got = urllib.request.urlopen(urllib.request.Request("http://127.0.0.1:7878/workflows/d1?kind=order&wait=20", method="PUT", data=b'{"id":"dune"}')).read().decode(); break
            except OSError: time.sleep(0.1)
        # Ctrl-C goes to everything the terminal runs, and nothing may stay.
        os.killpg(p.pid, signal.SIGINT)
        p.wait(20)
        time.sleep(0.3)
        left = subprocess.run(["pgrep", "-g", str(p.pid)], capture_output=True, text=True).stdout.split()
        check(f"{name}: nothing is left of clot dev", not left, left)
        check(f"{name}: clot dev", got and "duned1#1" in got, f"{got} {open(at + '/dev-said').read()}")


def node(manager):
    at = os.path.join(folder, manager)
    os.makedirs(at)
    tgz, = glob.glob(OUT + "/useclot-*.tgz")
    open(at + "/package.json", "w").write('{"name":"app","private":true,"type":"module"}')
    run(manager, "add" if manager != "npm" else "install", tgz, at=at)
    for end, text in (("orders.ts", ORDERS["ts"]), ("inside.mjs", INSIDE["mjs"])): open(f"{at}/{end}", "w").write(text)
    command, js = at + "/node_modules/.bin/clot", "bun" if manager == "bun" else "node"
    v = re.search(r"useclot-(.+)\.tgz", tgz)[1]
    check(f"{manager}: the command", run(command, "--version", at=at).stdout == f"clot {v}\n")
    # Also through more links, and from anywhere.
    if manager != "pnpm":  # Its commands are scripts of its own, and those don't work through one more link.
        os.symlink(command, at + "/linked")
        check(f"{manager}: through a link", run(at + "/linked", "--version", at="/").stdout == f"clot {v}\n")
    got = run(js, "inside.mjs", at=at)
    check(f"{manager}: open and simulate find the engine", got.stdout.split()[0] == "42" and set(got.stdout.split()[1:]) == {"3"}, got.stdout + got.stderr)
    serves(manager, at, [command], [js, "orders.ts"])
    if manager in ("npm", "bun"): develops(manager, at, ["npx", "--no-install", "clot"] if manager == "npm" else ["bunx", "clot"], "orders.ts")
    if manager == "npm":
        check("npm: npx", run("npx", "--no-install", "clot", "--version", at=at).stdout == f"clot {v}\n")
        check("npm: from CommonJS", run("node", "-e", 'console.log(typeof require("useclot").workflow)', at=at).stdout == "function\n")
        run("npm", "install", "--no-save", "typescript@5", "@types/node@22", at=at)
        open(at + "/bad.ts", "w").write('import { step } from "useclot";\nconst f = step("f", async (n: number) => n);\nf("text");\n')
        for how in (["--module", "nodenext"], ["--module", "esnext", "--moduleResolution", "bundler"]):
            tsc = [at + "/node_modules/.bin/tsc", "--noEmit", "--strict", "--target", "es2022", "--types", "node", *how]
            r = run(*tsc, "orders.ts", at=at, fine=False)
            check(f"npm: types with {how[-1]}", r.returncode == 0, r.stdout)
            r = run(*tsc, "bad.ts", at=at, fine=False)
            check(f"npm: a mistake is seen with {how[-1]}", r.stdout.count("error") == 1 and "bad.ts(3" in r.stdout, r.stdout)


def python(manager):
    at = os.path.join(folder, manager)
    os.makedirs(at)
    # Another system's wheel isn't taken by mistake: the manager chooses.
    if manager == "pip":
        run(sys.executable, "-m", "venv", "env", at=at)
        run(at + "/env/bin/pip", "install", "--no-index", "--find-links", OUT, "useclot", at=at)
    else:
        run("uv", "venv", "-q", "env", at=at)
        run("uv", "pip", "install", "-q", "--no-index", "--find-links", OUT, "useclot", at=at, env={"VIRTUAL_ENV": at + "/env"})
    for name, text in (("orders.py", ORDERS["py"]), ("inside.py", INSIDE["py"])): open(f"{at}/{name}", "w").write(text)
    command, py = at + "/env/bin/clot", at + "/env/bin/python3"
    v = run(command, "--version", at=at).stdout
    check(f"{manager}: the command", re.fullmatch(r"clot \d+\.\d+\.\d+\n", v), v)
    check(f"{manager}: python -m clot", run(py, "-m", "clot", "--version", at=at).stdout == v)
    check(f"{manager}: the same version in Python", run(py, "-c", "import clot; print('clot', clot.__version__)", at=at).stdout == v)
    got = run(py, "inside.py", at=at)
    check(f"{manager}: open and simulate find the engine", got.stdout.split()[0] == "42" and set(got.stdout.split()[1:]) == {"3"}, got.stdout + got.stderr)
    # Nobody activated the environment, and `python3` has to be the one in it all the same.
    serves(manager, at, [command], ["python3", "orders.py"])
    if manager == "pip": develops("pip", at, [command], "orders.py")
    if manager == "uv":
        run("uv", "pip", "install", "-q", "mypy", at=at, env={"VIRTUAL_ENV": at + "/env"})
        open(at + "/bad.py", "w").write("import clot\n@clot.step\ndef f(n: int) -> int: return n\nf('text')\n")
        r = run(at + "/env/bin/mypy", "--strict", "bad.py", at=at, fine=False)
        check("uv: mypy sees the types", "bad.py:4" in r.stdout and "Found 1 error" in r.stdout, r.stdout)


def systems():
    """Every system gets its own engine from the npm package. `uname` is made up here, and the engines only say which they are."""
    at = os.path.join(folder, "systems")
    os.makedirs(at + "/fake")
    tgz, = glob.glob(OUT + "/useclot-*.tgz")
    run("tar", "xzf", tgz, at=at)
    there = sorted(os.listdir(at + "/package/engine"))
    for name in there:
        with open(f"{at}/package/engine/{name}/clot", "w") as f: f.write(f"#!/bin/sh\necho {name}\n")
    for system, machine, its in (("Linux", "x86_64", "linux-x64"), ("Linux", "aarch64", "linux-arm64"), ("Darwin", "arm64", "darwin-arm64"), ("Darwin", "x86_64", None), ("FreeBSD", "amd64", None)):
        with open(at + "/fake/uname", "w") as f: f.write(f"#!/bin/sh\n[ $1 = -s ] && echo {system} || echo {machine}\n")
        os.chmod(at + "/fake/uname", 0o755)
        r = run(at + "/package/bin/clot", at=at, env={"PATH": at + "/fake:" + CLEAN["PATH"]}, fine=False)
        if its in there: check(f"systems: {its}", r.stdout == its + "\n", r.stdout + r.stderr)
        else: check(f"systems: none for {system} on {machine}", r.returncode == 1 and f"no engine for {system} on {machine}" in r.stderr, r.stdout + r.stderr)


def pure():
    """The one for systems without an engine."""
    at = os.path.join(folder, "pure")
    run(sys.executable, "-m", "venv", at, at="/")
    whl, = glob.glob(OUT + "/*-none-any.whl")
    run(at + "/bin/pip", "install", "--no-index", whl, at=at)
    r = run(at + "/bin/clot", "--version", at=at, fine=False)
    check("pure: the command says what's missing", r.returncode == 1 and "has no engine for linux" in r.stderr, r.stderr)
    open(at + "/inside.py", "w").write(INSIDE["py"])
    r = run(at + "/bin/python3", "inside.py", at=at, fine=False)
    check("pure: so does open", r.returncode and "can't start clot" in r.stderr and "CLOT_ENGINE" in r.stderr, r.stderr)


for name in sys.argv[2:] or ["npm", "bun", "pnpm", "pip", "uv", "pure", "systems"]:
    if name not in ("pure", "systems", "pip") and not shutil.which(name): print(f"{name} isn't here"); continue
    {"pure": pure, "systems": systems}.get(name, (lambda: python(name)) if name in ("pip", "uv") else (lambda: node(name)))()
print(f"{checked} things about the packages,", "all right" if not wrong else f"{len(wrong)} WRONG: {wrong}, see {folder}")
sys.exit(bool(wrong))
