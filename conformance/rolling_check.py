"""New versions of the code, one after the other, while workflows run and engines and workers get killed.

    rolling_check.py CLOT_SERVER [SECONDS] [SEED]        with CLUSTER=3, that's three machines, and with ENGINES=3 each has three engines.
        With PARTIAL=1, one worker of each version only has the orders, and the other one only their children.

For each version, its workers come, it's promoted, and the ones before go once the engine says that nothing of theirs is
left. Every workflow has to do all its steps, and those of its child, with one version. And whatever is
started after a promotion was confirmed has to get that version or a later one.
"""
import os, random, signal, socket, subprocess, sys, tempfile, threading, time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "sdk", "python"))
import clot

CLOT = os.path.abspath(sys.argv[1])
SECONDS, SEED = (int(sys.argv[i]) if len(sys.argv) > i else x for i, x in ((2, 25), (3, random.randrange(10**6))))
SIZE = int(os.environ.get("CLUSTER", "1"))
dice = random.Random(SEED)
folder = tempfile.mkdtemp()


def port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


ports = [port() for _ in range(SIZE)]
urls = [f"http://127.0.0.1:{p}" for p in ports]
members = ",".join(f"127.0.0.1:{port()}={u}" for u in urls)
env = {k: v for k, v in os.environ.items() if "proxy" not in k.lower()} | {"CLOT_SECRET": "only for this check"}
said = open(f"{folder}/said", "w")


def boot(i, first=False):
    # They're idle for so short that many of them are on disk while the version changes. And logs get rewritten.
    more = ["--members", members, "--member", str(i + 1), *(["--first-time"] if first else [])] if SIZE > 1 else []
    return subprocess.Popen([CLOT, "--log", f"{folder}/{i}.log", "--listen", f"127.0.0.1:{ports[i]}", "--idle", "1s", "--engines", os.environ.get("ENGINES", "1"), *more], env=env, stdout=said, stderr=said)


def helper(version, i):
    only = [("order", "kid")[i]] if os.environ.get("PARTIAL") else []
    return subprocess.Popen([sys.executable, f"{HERE}/rolling.py", ",".join(urls), version, *only], env=env, stdout=said, stderr=said)


@clot.workflow
def order() -> list[str]: ...
go = clot.signal("go")


machines = [boot(i, True) for i in range(SIZE)]
fleets, lock = {1: [helper("v1", 0), helper("v1", 1)]}, threading.Lock()
wrong, least, killed, over = [], {}, {"machines": 0, "workers": 0}, threading.Event()
confirmed, newest, retired = 1, 1, 0


def ask(what):
    while True:
        try:
            return what()
        except clot.Refused:
            raise
        except Exception:
            time.sleep(0.02)


def visit(me):
    """Starts orders, and signals each some time later."""
    c, mine, n, open_ = clot.Client(urls), random.Random(f"{SEED} {me}"), 0, []
    while not over.is_set():
        name, at_least = f"o{me}-{n}", confirmed
        n += 1
        ask(lambda: c.start(order, name))
        least[name] = at_least
        open_.append((time.time() + mine.choice([0, 0.5, 2, 6]), name))
        for due, who in [x for x in open_ if x[0] < time.time()]:
            ask(lambda: c.get(order, who).send(go))
            open_.remove((due, who))
        time.sleep(0.03)
    for _, who in open_: ask(lambda: c.get(order, who).send(go))


def trouble():
    while not over.is_set():
        time.sleep(dice.uniform(0.3, 1.5))
        with lock:
            if dice.random() < 0.5:
                i = dice.randrange(SIZE)
                machines[i].kill()
                machines[i].wait()
                killed["machines"] += 1
                machines[i] = boot(i)
            else:
                v = dice.choice(list(fleets))
                i = dice.randrange(2)
                fleets[v][i].kill()
                fleets[v][i].wait()
                killed["workers"] += 1
                fleets[v][i] = helper(f"v{v}", i)


began = time.time()
c = clot.Client(urls)
while not any(v["current"] for v in ask(c.versions)): time.sleep(0.05)
threads = [threading.Thread(target=visit, args=(i,)) for i in range(6)] + [threading.Thread(target=trouble)]
for t in threads: t.start()


def retire(all_=False):
    """Those that aren't needed any more go."""
    global retired
    for v in ask(c.versions):
        n = int(v["version"][1:])
        if n in fleets and n < confirmed and v.get("unfinished") == 0:
            with lock:
                for p in fleets.pop(n): p.kill(); p.wait()
            retired += 1


def ready(version):
    """A version can only be promoted once the engine has seen a worker with it."""
    while True:
        try:
            return ask(lambda: c.promote(version))
        except clot.Refused:
            time.sleep(0.05)


while time.time() < began + SECONDS:
    time.sleep(dice.uniform(0.5, 2.5))
    retire()
    if len(fleets) < 6:
        newest += 1
        with lock: fleets[newest] = [helper(f"v{newest}", 0), helper(f"v{newest}", 1)]
        ready(f"v{newest}")
        confirmed = newest
over.set()
for t in threads: t.join()
# In the end only the newest is left.
until = time.time() + 60
while len(fleets) > 1 and time.time() < until:
    retire()
    time.sleep(0.2)
if len(fleets) > 1: wrong.append(f"still there: {ask(c.versions)}")
used = set()
for name, at_least in least.items():
    try:
        got = ask(lambda: c.get(order, name).result(timeout="30s"))
    except (clot.Stuck, clot.Failure, clot.TimedOut) as e:
        wrong.append(f"{name}: {type(e).__name__} {e}")
        continue
    used.add(got[0])
    if len(got) != 3 or len(set(got)) != 1: wrong.append(f"{name} ran on {got}")
    elif int(got[0][1:]) < at_least: wrong.append(f"{name} began on {got[0]}, but v{at_least} had been promoted")
left = ask(c.versions)
if any(v.get("unfinished") or v.get("ready") for v in left): wrong.append(f"left over: {left}")
for p in [*machines, *(p for f in fleets.values() for p in f)]:
    p.kill()
    p.wait()
print(f"{'WRONG' if wrong else 'fine'}: {len(least)} orders on {len(used)} of {newest} versions, {retired} retired, killed {killed}, {time.time() - began:.0f} s, seed {SEED}")
for w in wrong[:8]: print("  ", w)
if wrong: print(open(f"{folder}/said").read()[-1200:])
sys.exit(bool(wrong))
