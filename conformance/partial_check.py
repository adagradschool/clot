"""Workers that only have some of the workflows, each kind in a team of its own, while workers, teams and servers get killed.

    python3 conformance/partial_check.py CLOT_SERVER [LANGUAGES] [ORDERS] [KILLS] [SEED]

ORDERS is the least: more come until all of KILLS have happened. LANGUAGES are those of the teams for `order`, `pay` and `mail`, like python,typescript,bun. An order starts a payment and a
mail, which other teams have. With ENGINES=3 the server has several engines, and with CLUSTER=3 there are three machines.

First without any trouble: many workflows of a kind that nobody has don't keep the others waiting and cost no time, and they
run once somebody has it. Then with trouble: everything has to end, each payment counts once, and nobody may ever get a
workflow that they don't have. The team for `pay` is started by the server, and the others connect.
"""
import atexit, collections, os, random, signal, socket, subprocess, sys, tempfile, threading, time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "sdk", "python"))
import clot

if len(sys.argv) > 1 and sys.argv[1] == "work":
    kind, where = sys.argv[2:4]

    def note(file, line):
        with open(f"{where}/{file}", "a") as f: f.write(line + "\n")

    def order(ctx, input):
        note("ran", f"order {kind}")
        paid = ctx.start("pay", "pay", input, key=input)
        sent = ctx.start("mail", "mail", input)
        return f"{ctx.answer(paid)} {ctx.answer(sent)}"

    def pay(ctx, _):
        note("ran", f"pay {kind}")
        n = int(ctx.get("n") or "0") + 1
        ctx.set("n", str(n))
        try: ctx.run("charge", lambda key: note("charges", key), retry="never")
        except clot.Interrupted: pass
        return str(n)

    def mail(ctx, input):
        note("ran", f"mail {kind}")
        ctx.sleep(0.1)
        return ctx.run("send", lambda key: f"to-{input}", retry="safe")
    mine = {kind: {"order": order, "pay": pay, "mail": mail}[kind]}
    if len(sys.argv) > 4: clot.connect(mine, sys.argv[4].split(","), at_once=2, partial=True)
    else: clot.serve(mine, partial=True)
    sys.exit()

args = sys.argv[1:] + ["python,typescript,bun", "1500", "14", str(random.randrange(10**6))][len(sys.argv) - 2:]
CLOT, LANGUAGES = os.path.abspath(args[0]), dict(zip(("order", "pay", "mail"), args[1].split(",")))
ORDERS, KILLS, SEED = (int(a) for a in args[2:5])
KEYS, SIZE, ENGINES = 40, int(os.environ.get("CLUSTER", "1")), int(os.environ.get("ENGINES", "1"))
dice, folder = random.Random(SEED), tempfile.mkdtemp()


def port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0)); return s.getsockname()[1]


PORTS = [port() for _ in range(SIZE)]
URLS = [f"http://127.0.0.1:{p}" for p in PORTS]
MEMBERS = ",".join(f"127.0.0.1:{port()}={u}" for u in URLS)
env = {k: v for k, v in os.environ.items() if "proxy" not in k.lower()} | {"CLOT_SECRET": "a secret for this check"}
said, wrong, over = open(f"{folder}/said", "w"), [], threading.Event()


def program(kind):
    return {"python": [sys.executable, os.path.abspath(__file__), "work"], "typescript": ["node", "--no-warnings", f"{HERE}/partial.ts"], "bun": ["bun", f"{HERE}/partial.ts"]}[LANGUAGES[kind]] + [kind, folder]


def boot(i, first=False):
    more = ["--members", MEMBERS, "--member", str(i + 1), *(["--first-time"] if first else [])] if SIZE > 1 else []
    return subprocess.Popen([CLOT, "--log", f"{folder}/{i}.log", "--listen", f"127.0.0.1:{PORTS[i]}", *more, "--engines", str(ENGINES), "--idle", "1s", "--workers", str(ENGINES), "--", *program("pay")], env=env, stdout=said, stderr=said)


def helper(kind): return subprocess.Popen([*program(kind), ",".join(URLS)], env=env, stdout=said, stderr=said)


def ask(what):
    until = time.time() + 60
    while True:
        try: return what()
        except clot.Refused: raise
        except Exception:
            if time.time() > until: raise
            time.sleep(0.02)


def busy():
    """The seconds of processor time that all servers have used."""
    return sum(sum(int(x) for x in open(f"/proc/{s.pid}/stat").read().rsplit(")", 1)[1].split()[11:13]) for s in servers) / os.sysconf("SC_CLK_TCK")


def stop_all():
    for p in [*servers, *(p for t in teams.values() for p in t)]: p.kill(); p.wait()


servers, teams = [boot(i, True) for i in range(SIZE)], {"order": [helper("order") for _ in range(2)], "mail": []}
atexit.register(stop_all)
c, began, killed = clot.Client(URLS), time.time(), collections.Counter()

# Nobody has `mail` yet.
MANY = 3000
ask(lambda: c.start("first", "pay", "x", key="first"))
ask(lambda: c.result("first", timeout=30, key="first"))
def flood(t):
    mine = clot.Client(URLS)
    for i in range(t, MANY, 8): ask(lambda: mine.start(f"m{i}", "mail", f"m{i}"))
threads = [threading.Thread(target=flood, args=(t,)) for t in range(8)]
for t in threads: t.start()
for t in threads: t.join()
waits = []
for i in range(30):
    at = time.time()
    ask(lambda: c.start(f"p{i}", "pay", "", key=f"p{i}"))
    ask(lambda: c.result(f"p{i}", timeout=30, key=f"p{i}"))
    waits.append(time.time() - at)
if sorted(waits)[15] > 0.25: wrong.append(f"others waited for {sorted(waits)[15]:.2f} s behind a kind that nobody has")
time.sleep(1.5)
used = busy(); time.sleep(2); used = (busy() - used) / 2
if used > 0.15 * SIZE * max(1, ENGINES / 2): wrong.append(f"the servers use {used:.2f} of a core to wait for a team")
if ask(lambda: c.status("m0"))["status"] in ("done", "failed"): wrong.append("m0 ended, but nobody has it")
teams["mail"] = [helper("mail") for _ in range(2)]
at = time.time()
for i in range(MANY):
    if ask(lambda: c.result(f"m{i}", timeout=60)) != f"to-m{i}": wrong.append(f"m{i} got another answer")
late = time.time() - at

# Now with trouble.
orders, answers = {}, {}


def visit(t):
    mine, some, i = clot.Client(URLS), random.Random(f"{SEED} {t}"), t
    try:
        while i < ORDERS or not over.is_set():
            orders[i] = f"k{some.randrange(KEYS)}"
            ask(lambda: mine.start(f"o{i}", "order", orders[i]))
            i += 16
            time.sleep(0.05)
        for i in range(t, i, 16): answers[i] = ask(lambda: mine.result(f"o{i}", timeout=90)).split(" ")
    except Exception as e: wrong.append(f"o{i}: {e!r}")


threads = [threading.Thread(target=visit, args=(t,)) for t in range(16)]
for t in threads: t.start()
trouble = time.time()
while any(t.is_alive() for t in threads):
    time.sleep(dice.uniform(0.1, 0.7))
    for i, s in enumerate(servers):
        if s.poll() is not None: wrong.append(f"a server ended by itself with {s.returncode}"); servers[i] = boot(i)
    if sum(killed.values()) < KILLS:
        what, team = dice.choice(["a server", "a worker", "a team"]), dice.choice(["order", "mail"])
        killed[what] += 1
        if what == "a server":
            i = dice.randrange(SIZE)
            servers[i].kill(); servers[i].wait()
            if SIZE > 1: time.sleep(dice.uniform(0, 1))
            servers[i] = boot(i)
        else:
            some = [dice.randrange(2)] if what == "a worker" else [0, 1]
            for i in some: teams[team][i].kill(); teams[team][i].wait()
            # Without one for a while, its workflows wait, and those of the others don't.
            if what == "a team": time.sleep(dice.uniform(0, 1.5))
            for i in some: teams[team][i] = helper(team)
    else: over.set()
    if time.time() - trouble > 120: over.set(); wrong.append("took too long"); break
if not wrong:
    seen = collections.defaultdict(list)
    for i, key in orders.items():
        n, sent = answers[i]
        seen[key].append(int(n))
        if sent != f"to-{key}": wrong.append(f"o{i} got the mail {sent}")
    for key, all_ in seen.items():
        if sorted(all_) != list(range(1, len(all_) + 1)): wrong.append(f"{key} counted {sorted(all_)[:9]}...")
    charges = open(f"{folder}/charges").read().split("\n")[:-1]
    if len(set(charges)) != len(charges) or len(charges) < len(orders) - 10 * KILLS: wrong.append(f"{len(charges)} charges, {len(set(charges))} of them different")
    left = [w["id"] for s in ("running", "stuck", "paused", "failed") for w in ask(lambda: list(c.list(status=s)))]
    if left: wrong.append(f"left over: {left[:5]}")
ran = collections.Counter(open(f"{folder}/ran").read().split("\n")[:-1])
if set(ran) != {"order order", "pay pay", "mail mail"}: wrong.append(f"ran: {dict(ran)}")
for s in servers: s.send_signal(signal.SIGTERM)
for s in servers: s.wait()
print(f"{SIZE} x {ENGINES} engines, {args[1]}: {MANY} waited for a team ({used:.2f} of a core, others typically took {sorted(waits)[15] * 1000:.0f} ms), done {late:.1f} s after it came; {len(orders)} orders, killed {dict(killed)}, {time.time() - began:.0f} s, seed {SEED}: {'; '.join(wrong[:5]) or 'nothing wrong'}")
if wrong: print("see", folder)
sys.exit(bool(wrong))
