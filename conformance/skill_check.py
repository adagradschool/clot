"""Runs the examples of the skill in skills/clot: the programs and tests for TypeScript and Python, each on its own as a reader would
have them. Those in Blood, also in docs/blood.md, have to be in examples/blood word for word, where `blood test` runs them.

    python3 conformance/skill_check.py bin/clot [TSC]
"""
import glob, os, re, shutil, subprocess, sys, tempfile

clot = os.path.abspath(sys.argv[1])
tsc = sys.argv[2] if len(sys.argv) > 2 else None
root = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
read = lambda *path: open(os.path.join(root, *path), encoding="utf8").read()
blocks = lambda page, language: re.findall(rf"```{language}\n(.*?)```", page, re.S)
folder, wrong = tempfile.mkdtemp(), []

os.makedirs(os.path.join(folder, "node_modules"))
os.makedirs(os.path.join(folder, "useclot"))
with open(os.path.join(folder, "useclot", "package.json"), "w") as f: f.write('{"name":"useclot","type":"module","exports":"./clot.ts"}')
shutil.copy(os.path.join(root, "sdk/typescript/clot.ts"), os.path.join(folder, "useclot"))
os.symlink("../useclot", os.path.join(folder, "node_modules", "useclot"))
with open(os.path.join(folder, "package.json"), "w") as f: f.write('{"type":"module"}')
files = []
for language, page in (("ts", "typescript.md"), ("python", "python.md")):
    for code in blocks(read("skills/clot/references", page), language):
        name = re.match(r"(?://|#) (\S+\.(?:ts|py))\n", code)
        if name: files.append(name[1]); open(os.path.join(folder, name[1]), "w").write(code)
if sorted(files) != ["buy.py", "buy.ts", "orders.py", "orders.test.ts", "orders.ts", "test_orders.py", "worker.py", "worker.ts"]: wrong.append(f"the files are {files}")

env = {**os.environ, "CLOT_ENGINE": clot, "PYTHONPATH": os.path.join(root, "sdk/python"), "PYTHONDONTWRITEBYTECODE": "1"}
def run(what, *command):
    out = subprocess.run(command, capture_output=True, text=True, cwd=folder, env=env, timeout=60)
    if out.returncode: wrong.append(f"{what}:\n{(out.stdout + out.stderr)[-3000:]}")
run("node", "node", "--test", "orders.test.ts")
if shutil.which("bun"): run("bun", "bun", "test", "orders.test.ts")
# What pytest does with these is to call them.
run("python", sys.executable, "-c", "import test_orders as t\nits = [f for n, f in vars(t).items() if n.startswith('test_')]\nassert len(its) == 2\nfor f in its: f()")
run("python's others", sys.executable, "-c", "import clot, runpy\nclot.serve = lambda its: print(its)\nrunpy.run_path('worker.py')\ncompile(open('buy.py').read(), 'buy.py', 'exec')")
if tsc: run("types", tsc, "--noEmit", "--strict", "--target", "esnext", "--module", "nodenext", "--moduleResolution", "nodenext", "--allowImportingTsExtensions", "--skipLibCheck", "--types", "node",
            "--typeRoots", os.path.join(os.path.dirname(os.path.realpath(tsc)), "..", "..", "@types"), "orders.ts", "worker.ts", "buy.ts", "orders.test.ts")

blood = "\n".join(read(p) for p in glob.glob(os.path.join(root, "examples/blood/*.blood")))
for page in ("skills/clot/references/blood.md", "docs/blood.md"):
    for code in blocks(read(page), "blood"):
        # What isn't about this example is in clot's own tests.
        if not re.search(r"Shop|Hotel", code) or "MyShop" in code: continue
        if code.strip("\n") not in blood: wrong.append(f"{page}: not in examples/blood as it is there:\n{code[:200]}")

for w in wrong: print(w)
print("the skill is", "all right" if not wrong else f"WRONG, see {folder}")
if not wrong: shutil.rmtree(folder)
sys.exit(bool(wrong))
