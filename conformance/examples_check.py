"""Runs what's in examples/ as someone would who has just cloned this: `clot dev` in one terminal, and a client in another. Each
program works with the clients of both languages.

    blood build shop.main --release -o bin/shop
    python3 conformance/examples_check.py bin/clot bin/shop
"""
import os, shutil, signal, socket, subprocess, sys, tempfile, time

root = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
clot, shop = os.path.abspath(sys.argv[1]), os.path.abspath(sys.argv[2])
folder, wrong = tempfile.mkdtemp(), []
its_shop = os.path.join(folder, "shop")
shutil.copy(shop, its_shop)

def free():
    with socket.socket() as s: s.bind(("127.0.0.1", 0)); return s.getsockname()[1]

def go(name, *command, then=None):
    port, said = free(), os.path.join(folder, name + ".txt")
    env = {**os.environ, "PATH": os.path.dirname(clot) + ":" + os.environ["PATH"], "CLOT_URL": f"http://127.0.0.1:{port}", "PYTHONPATH": os.path.join(root, "sdk/python"), "PYTHONDONTWRITEBYTECODE": "1"}
    dev = subprocess.Popen([clot, "dev", "--log", os.path.join(folder, name + ".log"), "--listen", f"127.0.0.1:{port}", *command], cwd=root, env=env, stdout=open(said, "w"), stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL)
    def buy(*args):
        out = subprocess.run(args, cwd=root, env=env, capture_output=True, text=True, timeout=30)
        return out.stdout.strip() or out.stderr[-500:]
    try:
        got = [buy("node", "examples/buy.ts", "1"), buy(sys.executable, "examples/buy.py", "2", "no"), buy("node", "examples/buy.ts", "1")]
        if then: then(); got.append(buy(sys.executable, "examples/buy.py", "3")); got.append(buy("node", "examples/buy.ts", "1"))
    except subprocess.TimeoutExpired as e: got = [f"no answer: {e.cmd}"]
    dev.send_signal(signal.SIGTERM); dev.wait(20)
    want = ["shipped", "cancelled", "shipped"] + ["shipped"] * 2 * bool(then)
    text = open(said).read()
    if got != want: wrong.append(f"{name}: {got}\n{text[-2000:]}")
    if text.count("begins order") != len(set(want)) + bool(then): wrong.append(f"{name}: began the wrong number of orders\n{text[-2000:]}")
    return text

go("typescript", "examples/orders.ts")
go("python", "examples/orders.py")

def build_again():
    # As a compiler would: for a moment there's no program.
    os.remove(its_shop); time.sleep(1); shutil.copy(shop, its_shop); time.sleep(1.5)
said = go("blood", "--pipe", "--", its_shop, then=build_again)
if "new order: Dune" not in said: wrong.append("blood: what clot.log says isn't there")
if said.count("starts again") != 1 or "ended" in said: wrong.append(f"blood: it should start again once\n{said}")

for w in wrong: print(w)
print("the examples are", "all right" if not wrong else f"WRONG, see {folder}")
if not wrong: shutil.rmtree(folder)
sys.exit(bool(wrong))
