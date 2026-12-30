"""Does clot work as a package in a Blood project of its own, added as docs/blood.md says?

    python3 conformance/apart_check.py bin/clot

It takes the example in Blood out of this repository, adds clot as it is here from a copy in git, tests it, sees a failing test say where
the crash was, builds it, and has the engine do an order with it. Needs `blood` and `git`."""
import os, re, shutil, subprocess, sys, tempfile, time

from raw import Raw

root = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")
engine = os.path.abspath(sys.argv[1])
folder = tempfile.mkdtemp()
env = {k: v for k, v in os.environ.items() if not k.startswith("CLOT_")}


def run(what, *args, cwd, fails=False, seconds=280):
    r = subprocess.run(args, cwd=cwd, env=env, stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=seconds)
    said = r.stdout + r.stderr
    if (r.returncode != 0) != fails: sys.exit(f"{said[-3000:]}\nWRONG {what}, in {folder}")
    return said


copy, shop = os.path.join(folder, "clot"), os.path.join(folder, "bookshop")
files = run("the files", "git", "ls-files", "--cached", "--others", "--exclude-standard", cwd=root).splitlines()
for f in files:
    if not os.path.exists(os.path.join(root, f)): continue
    os.makedirs(os.path.dirname(os.path.join(copy, f)), exist_ok=True); shutil.copy(os.path.join(root, f), os.path.join(copy, f))
me = ["-c", "user.name=check", "-c", "user.email=check@localhost", "-c", "commit.gpgsign=false"]
for args in (["init", "-q"], ["add", "-A"], [*me, "commit", "-qm", "clot"]): run("a copy in git", "git", *args, cwd=copy)
rev = run("its commit", "git", "rev-parse", "HEAD", cwd=copy).strip()

os.mkdir(shop)
with open(os.path.join(shop, "package.blood"), "w") as f: f.write('Package { name: "bookshop", version: "0.1.0", entry: "bookshop.main" }\n')
for name in os.listdir(os.path.join(root, "examples", "blood")):
    if name == "package.blood" or not name.endswith(".blood"): continue
    text = open(os.path.join(root, "examples", "blood", name)).read()
    with open(os.path.join(shop, name), "w") as f: f.write(re.sub(r"^namespace shop$", "namespace bookshop", text, flags=re.M))

# What the docs say, with this copy in place of GitHub.
docs = open(os.path.join(root, "docs", "blood.md")).read()
caps = re.search(r"blood pkg add github:adagradschool/clot@v[0-9.]+ --path clot --caps ([A-Za-z,]+)", docs)
if not caps: sys.exit("WRONG docs/blood.md doesn't say how to add clot")
run("adding clot", "blood", "pkg", "add", "file://" + copy, "--rev", rev, "--path", "clot", "--caps", caps[1], cwd=shop)
run("the check", "blood", "check", cwd=shop)
run("the tests", "blood", "test", cwd=shop)

tests = os.path.join(shop, "shop_tests.blood")
good = open(tests).read()
# True without a crash. After one right before the text, nobody knows whether it went out, and the order says so.
bad = good.replace('orders.result("o1")?.starts_with("shipped")', 'orders.result("o1")? == "shipped"')
if bad == good: sys.exit("WRONG there's no test to break")
with open(tests, "w") as f: f.write(bad)
said = run("a failing test", "blood", "test", "shop_tests.blood", cwd=shop, fails=True)
with open(tests, "w") as f: f.write(good)
if not re.search(r'it crashes right before "text" .*\n.*failure', said): sys.exit(f"{said[-3000:]}\nWRONG a failing test doesn't say where the crash was, in {folder}")

run("the build", "blood", "build", "bookshop.main", "-o", "bookshop", cwd=shop)
out = open(os.path.join(folder, "said"), "w+")
p = subprocess.Popen([engine, "dev", "--pipe", "--listen", "127.0.0.1:0", "--", "./bookshop"], cwd=shop, env=env, stdin=subprocess.DEVNULL, stdout=out, stderr=subprocess.STDOUT)
try:
    until, url = time.time() + 20, None
    while not (url := re.search(r"http://[0-9.:]+", open(out.name).read())):
        if time.time() > until: sys.exit("WRONG the engine doesn't start")
        time.sleep(0.1)
    raw = Raw([url[0]])
    raw("PUT", "workflows", "o1", kind="order", body='{"id":"1","book":"Dune"}')
    raw("POST", "workflows", "o1", "signals", "approval", body="true")
    while (o1 := raw("GET", "workflows", "o1"))["status"] != "done":
        if time.time() > until: sys.exit(f"WRONG the order doesn't end: {o1}")
        time.sleep(0.1)
finally: p.terminate(); p.wait(10)
print("clot works in a project of its own")
shutil.rmtree(folder)
