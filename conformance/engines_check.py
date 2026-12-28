"""Several engines in one server that keeps getting killed: does everything between them happen, and only once?

    python3 conformance/engines_check.py CLOT_SERVER [ENGINES] [python|typescript|bun] [ORDERS] [KILLS] [SEED]

Each order starts two payments whose keys belong to any engine, sends a signal to one workflow and waits for the end of
another. Each payment counts up its key's number. So every key has to end with as many as it had payments, and no payment
may see the same number as another. The last thing it does is list everything, and compare what the engines say together
with what was started. Half of the workers are started by the server, and half connect.

With CLUSTER=3, that's three machines, each with all the engines, and they get killed one at a time.
"""
import atexit, collections, os, random, signal, socket, subprocess, sys, tempfile, threading, time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "sdk", "python"))
import clot

if len(sys.argv) > 1 and sys.argv[1] == "work":
    where = sys.argv[2]

    def pay(ctx, _):
        n = int(ctx.get("n") or "0") + 1
        ctx.set("n", str(n))

        def charge(key):
            with open(f"{where}/charges", "a") as f: f.write(key + "\n")
        try: ctx.run("charge", charge, retry="never")
        except clot.Interrupted: pass  # A crash left it unsure. What matters is that nothing is charged twice.
        return str(n)

    def order(ctx, input):
        a, b, partner, watched, key, other = [w.strip("-") for w in input.split(" ")]
        first = ctx.start("a", "pay", input, key=a)
        second = ctx.start("b", "pay", input, key=b)
        told = ctx.send(partner, "from", input, key=key)
        r = ctx.result(watched, key=other)
        return f"{ctx.answer(first)} {ctx.answer(second)} {'true' if told else 'false'} {r.text}"

    def watched(ctx, _):
        ctx.sleep(0.3)
        return "seen"
    workflows = {"pay": pay, "order": order, "partner": lambda ctx, _: ctx.wait("from"), "watched": watched}
    if len(sys.argv) > 3: clot.connect(workflows, sys.argv[3], at_once=2)
    else: clot.serve(workflows)
    sys.exit()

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
orders = [[f"k{dice.randrange(KEYS)}", f"k{dice.randrange(KEYS)}", f"p{i}", f"s{i}", f"-other{i % 50}" if i % 2 else "-", f"-another/{i % 200}" if i % 3 else "-"] for i in range(ORDERS)]
def own(i): return f"o{i % 300}" if i % 4 == 0 else ""
def full(id, key): return f"@{key.replace('/', '%2F')}/{id}" if key else id
answers = {}


def visit(t):
    c = clot.Client(URL, token=env["CLOT_TOKEN"])
    try:
        for i in range(t, ORDERS, 16):
            o = orders[i]
            ask(lambda: c.start(o[2], "partner", key=o[4][1:]))
            ask(lambda: c.start(o[3], "watched", key=o[5][1:]))
            ask(lambda: c.start(f"o{i}", "order", " ".join(o), key=own(i)))
        for i in range(t, ORDERS, 16):
            o = orders[i]
            answers[i] = ask(lambda: c.result(f"o{i}", timeout=60, key=own(i))).split(" ")
            if answers[i][2:] != ["true", "seen"]: wrong.append(f"o{i} says {answers[i]}")
            if ask(lambda: c.result(o[2], timeout=60, key=o[4][1:])) != " ".join(o): wrong.append(f"{o[2]} got another letter")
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
c, seen = clot.Client(URL, token=env["CLOT_TOKEN"]), collections.defaultdict(list)
if not wrong:
    for i, o in enumerate(orders):
        for key, n in zip(o[:2], answers[i]): seen[key].append(int(n))
    for key, all_ in seen.items():
        if sorted(all_) != list(range(1, len(all_) + 1)): wrong.append(f"{key} counted {sorted(all_)[:9]}...")
        if ask(lambda: c.value(key, "n")) != str(len(all_)): wrong.append(f"{key} is {c.value(key, 'n')} after {len(all_)}")
    charges = open(f"{folder}/charges").read().split("\n")[:-1]
    if len(set(charges)) != len(charges) or len(charges) < 2 * ORDERS - 40 * KILLS - 1: wrong.append(f"{len(charges)} charges, {len(set(charges))} of them different")
    # All of them, each once. The payments are at any engine.
    listed = collections.Counter(w["id"] for w in ask(lambda: list(c.list())))
    twice = [w for w, n in listed.items() if n > 1]
    missing = [w for i, o in enumerate(orders) for w in (full(f"o{i}", own(i)), full(f"p{i}", o[4][1:]), full(f"s{i}", o[5][1:]), f"@{o[0]}//{full(f'o{i}', own(i))}/a", f"@{o[1]}//{full(f'o{i}', own(i))}/b") if w not in listed]
    if len(listed) != 5 * ORDERS: wrong.append(f"{len(listed)} in the list")
    if twice or missing: wrong.append(f"listed twice: {twice[:4]}, not at all: {missing[:4]}")
for s in servers: s.send_signal(signal.SIGTERM)
for s in servers: s.wait()
for w in workers: w.kill(); w.wait()
print(f"{ENGINES} engines on {SIZE}, {LANGUAGE}: {ORDERS} orders, {killed} kills, {time.time() - began:.0f} s, seed {SEED}: {'; '.join(wrong[:5]) or 'nothing wrong'}")
if wrong: print("see", folder)
sys.exit(bool(wrong))
