"""Several engines in one server that keeps getting killed: does everything between them happen, and only once?

    python3 conformance/engines_check.py CLOT_SERVER [ENGINES] [python|typescript|bun] [ORDERS] [KILLS] [SEED]

Each order starts two payments, sends a signal to one workflow and waits for the end of another, and all of these belong to any
engine. Each payment needs a lock, which can be at yet another engine. No two may ever have the same lock, and nothing is
charged twice. The last thing it does is list everything, and compare what the engines say together with what was started. Half of the workers are started by the server, and half connect.

With CLUSTER=3, that's three machines, each with all the engines, and they get killed one at a time.
"""
import atexit, collections, os, random, signal, socket, subprocess, sys, tempfile, threading, time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "sdk", "python"))
import clot

if len(sys.argv) > 1 and sys.argv[1] == "work":
    where = sys.argv[2]

    def note(file, line):
        with open(f"{where}/{file}", "a") as f: f.write(line + "\n")

    @clot.step
    def enter(key: str, who: str): note("locks", f"in {key} {who}")
    @clot.step
    def leave(key: str, who: str): note("locks", f"out {key} {who}")
    @clot.step(once=True)
    def charge(): note("charges", clot.key())
    from_ = clot.signal("from", str)

    @clot.workflow
    def pay(its: tuple[str, str]) -> str:
        key, who = its
        with clot.lock(key):
            enter(key, who)
            try: charge()
            except clot.Interrupted: pass  # A crash left it unsure. What matters is that nothing is charged twice.
            leave(key, who)
        return who

    @clot.workflow
    def partner() -> str: return from_.wait()

    @clot.workflow
    def watched() -> str:
        clot.sleep("300ms")
        return "seen"

    @clot.workflow
    def order(its: list[str]) -> list:
        me, a, b, other, seen = its
        first = clot.start(pay, f"{me}/a", (a, f"{me}/a"))
        second = clot.start(pay, f"{me}/b", (b, f"{me}/b"))
        told = clot.get(partner, other).send(from_, me)
        return [told, clot.get(watched, seen).result(), first.result(), second.result()]
    clot.serve([pay, order, partner, watched], **({"url": sys.argv[3].split(","), "at_once": 2} if len(sys.argv) > 3 else {}))
    sys.exit()

# Only their names and types are for here.
@clot.workflow
def order(its: list[str]) -> list: ...
@clot.workflow
def partner() -> str: ...
@clot.workflow
def watched() -> str: ...


args = sys.argv[1:] + ["3", "python", "2000", "12", str(random.randrange(10**6))][len(sys.argv) - 2:]
CLOT, ENGINES, LANGUAGE = os.path.abspath(args[0]), int(args[1]), args[2]
ORDERS, KILLS, SEED = (int(a) for a in args[3:6])
KEYS, SIZE = 40, int(os.environ.get("CLUSTER", "1"))
dice, folder = random.Random(SEED), tempfile.mkdtemp()
def port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0)); return s.getsockname()[1]


PORTS = [port() for _ in range(SIZE)]
URL = [f"http://127.0.0.1:{p}" for p in PORTS]
MEMBERS = ",".join(f"127.0.0.1:{port()}={u}" for u in URL)
env = {k: v for k, v in os.environ.items() if "proxy" not in k.lower()} | {"CLOT_TOKEN": "a token for this check", "CLOT_SECRET": "a secret for this check"}
said, wrong, over = open(f"{folder}/said", "w"), [], threading.Event()
program = {"python": [sys.executable, os.path.abspath(__file__), "work", folder], "typescript": ["node", "--no-warnings", f"{HERE}/engines.ts", folder], "bun": ["bun", f"{HERE}/engines.ts", folder]}[LANGUAGE]


def boot(i, first=False):
    more = ["--members", MEMBERS, "--member", str(i + 1), *(["--first-time"] if first else [])] if SIZE > 1 else []
    return subprocess.Popen([CLOT, "--log", f"{folder}/{i}.log", "--listen", f"127.0.0.1:{PORTS[i]}", *more, "--engines", str(ENGINES), "--idle", "1s", "--workers", str(ENGINES), "--", *program], env=env, stdout=said, stderr=said)


def helper(): return subprocess.Popen([*program, ",".join(URL)], env=env, stdout=said, stderr=said)


def ask(what):
    until = time.time() + 60
    while True:
        try: return what()
        except clot.Refused: raise
        except Exception:
            if time.time() > until: raise
            time.sleep(0.02)


servers, workers = [boot(i, True) for i in range(SIZE)], [helper()]
orders = [[f"o{i}", f"k{dice.randrange(KEYS)}", f"k{dice.randrange(KEYS)}", f"p{i}", f"s{i}"] for i in range(ORDERS)]


def visit(t):
    c = clot.Client(URL, token=env["CLOT_TOKEN"])
    try:
        for i in range(t, ORDERS, 16):
            ask(lambda: c.start(partner, f"p{i}"))
            ask(lambda: c.start(watched, f"s{i}"))
            ask(lambda: c.start(order, f"o{i}", orders[i]))
        for i in range(t, ORDERS, 16):
            its = ask(lambda: c.get(order, f"o{i}").result(timeout="60s"))
            if its != [True, "seen", f"o{i}/a", f"o{i}/b"]: wrong.append(f"o{i} says {its}")
            letter = ask(lambda: c.get(partner, f"p{i}").result(timeout="60s"))
            if letter != f"o{i}": wrong.append(f"p{i} got another letter: {letter}")
    except Exception as e: wrong.append(repr(e))


def stop_all():
    for p in [*servers, *workers]: p.kill(); p.wait()


# Whatever goes wrong in here, nothing stays behind.
atexit.register(stop_all)
began, killed = time.time(), 0
threads = [threading.Thread(target=visit, args=(t,)) for t in range(16)]
for t in threads: t.start()
while any(t.is_alive() for t in threads):
    time.sleep(dice.uniform(0.2, 1.2))
    for i, s in enumerate(servers):
        if s.poll() is not None: wrong.append(f"a server ended by itself with {s.returncode}"); servers[i] = boot(i)
    if killed < KILLS:
        killed += 1
        if dice.random() < 0.75:
            i = dice.randrange(SIZE)
            servers[i].kill(); servers[i].wait()
            # So that others take over sometimes, and sometimes not.
            if SIZE > 1: time.sleep(dice.uniform(0, 1))
            servers[i] = boot(i)
        else: workers[0].kill(); workers[0].wait(); workers[0] = helper()
    if time.time() - began > 150: wrong.append("took too long"); break
c, waited = clot.Client(URL, token=env["CLOT_TOKEN"]), 0
if not wrong:
    # Whoever goes in before the one before has been out had the lock at the same time.
    holder, out = {}, set()
    for line in open(f"{folder}/locks").read().split("\n")[:-1]:
        what, key, who = line.split(" ")
        if what == "out": out.add(who)
        elif holder.get(key, who) != who and holder[key] not in out: wrong.append(f"{who} got {key} while {holder[key]} had it")
        if what == "in": holder[key] = who
    if len(out) != 2 * ORDERS: wrong.append(f"{len(out)} had their lock")
    charges = open(f"{folder}/charges").read().split("\n")[:-1]
    if len(set(charges)) != len(charges) or len(charges) < 2 * ORDERS - 40 * KILLS - 1: wrong.append(f"{len(charges)} charges, {len(set(charges))} of them different")
    # All of them, each once.
    listed = collections.Counter(w["id"] for w in ask(lambda: list(c.list())))
    twice = [w for w, n in listed.items() if n > 1]
    missing = [w for i in range(ORDERS) for w in (f"o{i}", f"p{i}", f"s{i}", f"o{i}/a", f"o{i}/b") if w not in listed]
    if len(listed) != 5 * ORDERS: wrong.append(f"{len(listed)} in the list")
    if twice or missing: wrong.append(f"listed twice: {twice[:4]}, not at all: {missing[:4]}")
for s in servers: s.send_signal(signal.SIGTERM)
for s in servers: s.wait()
for w in workers: w.kill(); w.wait()
print(f"{ENGINES} engines on {SIZE}, {LANGUAGE}: {ORDERS} orders, {killed} kills, {time.time() - began:.0f} s, seed {SEED}: {'; '.join(wrong[:5]) or 'nothing wrong'}")
if wrong: print("see", folder)
sys.exit(bool(wrong))
