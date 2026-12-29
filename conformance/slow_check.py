"""Steps that take a while, while engines and workers get killed: is each of them done, and those that mustn't be repeated only once?

    python3 conformance/slow_check.py CLOT_SERVER [python|typescript|bun|CLOT_CONFORMANCE] [WORKFLOWS] [KILLS] [SEED]

Each workflow has steps of up to 400 ms, one after another and side by side. Each says when it begins and when it ends. Some
fail, and some take longer than they may. Half of the workers are started by the server, and half connect. Those in Blood, for which
this takes the path of the comparison program, are all started by the server.

With POLITE=1, workers are only told to stop, and the server isn't touched. Then nothing is cut off, and nothing is done twice.
Before all that, one workflow has 24 steps side by side, which have to be done at the same time, and others have many steps that take about
as long as a worker waits for one before it does something else. Some end long after their time was up, when their worker has nothing
else to do. What they say then mustn't end up as the answer of the next step.

CLUSTER=3 is for three machines, and ENGINES for several engines.
"""
import atexit, collections, os, random, signal, socket, subprocess, sys, tempfile, threading, time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "sdk", "python"))
import clot

if len(sys.argv) > 1 and sys.argv[1] == "work":
    folder = sys.argv[2]

    def note(line):
        with open(f"{folder}/did", "a") as f: f.write(line + "\n")

    def act(p: dict) -> str:
        note(f"B {clot.key()}")
        time.sleep(p["ms"] / 1000)
        note(f"E {clot.key()}")
        if p["how"] == "fails": raise clot.Failure("no")
        return p["id"]

    def named(name, **options):
        def its(p: dict) -> str: return act(p)
        its.__name__ = name
        return clot.step(**options)(its)
    late = {"timeout": "100ms", "tries": 2}
    steps = {"safe": named("safe"), "once": named("once", once=True), "safe_late": named("safe_late", **late), "once_late": named("once_late", once=True, **late)}

    def one(p):
        try: return steps[("once" if p["once"] else "safe") + ("_late" if p["how"] == "late" else "")](p)
        except clot.Interrupted: return "?"
        except clot.Failure: return "!"

    @clot.workflow
    def mix(its: list[list[dict]]) -> list[str]:
        before, beside, after = its
        said = [one(p) for p in before]
        said += clot.all(*[lambda p=p: one(p) for p in beside])
        return said + [one(p) for p in after]
    clot.serve([mix], **({"url": sys.argv[3].split(","), "at_once": 2} if len(sys.argv) > 3 else {}))
    sys.exit()

@clot.workflow
def mix(its: list[list[dict]]) -> list[str]: ...


args = sys.argv[1:] + ["python", "600", "12", str(random.randrange(10**6))][len(sys.argv) - 2:]
CLOT, LANGUAGE = os.path.abspath(args[0]), args[1]
COUNT, KILLS, SEED = (int(a) for a in args[2:5])
SIZE, ENGINES, POLITE = int(os.environ.get("CLUSTER", "1")), int(os.environ.get("ENGINES", "1")), os.environ.get("POLITE") == "1"
dice, folder = random.Random(SEED), tempfile.mkdtemp()
def port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0)); return s.getsockname()[1]


PORTS = [port() for _ in range(SIZE)]
URL = [f"http://127.0.0.1:{p}" for p in PORTS]
MEMBERS = ",".join(f"127.0.0.1:{port()}={u}" for u in URL)
env = {k: v for k, v in os.environ.items() if "proxy" not in k.lower()} | {"CLOT_TOKEN": "a token for this check", "CLOT_SECRET": "a secret for this check"}
said, wrong = open(f"{folder}/said", "w"), []
open(f"{folder}/did", "w").close()
program = {"python": [sys.executable, os.path.abspath(__file__), "work", folder], "typescript": ["node", "--no-warnings", f"{HERE}/slow.ts", folder], "bun": ["bun", f"{HERE}/slow.ts", folder]}.get(LANGUAGE) or [os.path.abspath(LANGUAGE), "slow", folder]
BLOOD = LANGUAGE not in ("python", "typescript", "bun")


def boot(i, first=False):
    more = ["--members", MEMBERS, "--member", str(i + 1), *(["--first-time"] if first else [])] if SIZE > 1 else []
    if ENGINES > 1: more += ["--engines", str(ENGINES)]
    # A run may only take a second, but slow steps don't count.
    return subprocess.Popen([CLOT, "--log", f"{folder}/{i}.log", "--listen", f"127.0.0.1:{PORTS[i]}", *more, "--limit", "2", "--workers", str(max(ENGINES, 2)), "--", *program], env=env, stdout=said, stderr=said)


def helper(): return subprocess.Popen([*program, ",".join(URL)], env=env, stdout=said, stderr=said)


def kill_one():
    """One of those that a server started. They're all it starts, apart from its courier."""
    mine = {str(s.pid) for s in servers}
    its = []
    for p in os.listdir("/proc"):
        try:
            if p.isdigit() and open(f"/proc/{p}/stat").read().rsplit(")", 1)[1].split()[1] in mine and b"\0slow\0" in open(f"/proc/{p}/cmdline", "rb").read(): its.append(int(p))
        except (OSError, IndexError): pass
    if its: os.kill(dice.choice(its), signal.SIGKILL)


def ask(what):
    until = time.time() + 60
    while True:
        try: return what()
        except clot.Refused: raise
        except Exception:
            if time.time() > until: raise
            time.sleep(0.02)


servers, workers = [boot(i, True) for i in range(SIZE)], [] if BLOOD else [helper(), helper()]
def part(i, n):
    how = dice.choice(["ok"] * 8 + ["fails", "late"])
    return {"id": f"s{i}.{n}", "ms": 400 if how == "late" else dice.choice([0, 0, 10, 100, 400]), "once": dice.random() < 0.5, "how": how}
work = []
for i in range(COUNT):
    n = [dice.randrange(3), dice.randrange(5), dice.randrange(3)]
    parts = [part(i, k) for k in range(sum(n))]
    work.append([parts[:n[0]], parts[n[0]:n[0] + n[1]], parts[n[0] + n[1]:]])
answers = {}


def warm_up():
    """Nobody is killed yet."""
    c = clot.Client(URL, token=env["CLOT_TOKEN"])
    def its(i, n, ms): return [{"id": f"{i}.{k}", "ms": ms, "once": k % 2 == 0, "how": "ok"} for k in range(n)]
    ask(lambda: c.start(mix, "first", [its("first", 1, 0), [], []]))
    ask(lambda: c.get(mix, "first").result(timeout="60s"))
    t = time.time()
    ask(lambda: c.start(mix, "wide", [[], its("wide", 24, 400), []]))
    if ask(lambda: c.get(mix, "wide").result(timeout="60s")) != [f"wide.{k}" for k in range(24)]: wrong.append("the wide one has wrong answers")
    if time.time() - t > 4: wrong.append(f"24 steps of 0.4 s side by side took {time.time() - t:.1f} s")
    for i in range(12): ask(lambda: c.start(mix, f"edge{i}", [its(f"edge{i}", 60, 5), [], []]))
    for i in range(12):
        if ask(lambda: c.get(mix, f"edge{i}").result(timeout="60s")) != [f"edge{i}.{k}" for k in range(60)]: wrong.append(f"edge{i} has wrong answers")
    # Waiting a little for each of these would take longer than the 2 s that a run may take. Python goes through the workflow again after
    # each slow step, so it can't have as many.
    wide = 200 if LANGUAGE == "python" else 2000
    ask(lambda: c.start(mix, "wider", [[], its("wider", wide, 10), []]))
    if ask(lambda: c.get(mix, "wider").result(timeout="60s")) != [f"wider.{k}" for k in range(wide)]: wrong.append("the wider one has wrong answers")
    # More than a Blood worker has threads for. Those that never got one in time mustn't be begun afterwards.
    many = [{"id": f"many.{k}", "ms": 400, "once": True, "how": "late"} for k in range(80)]
    ask(lambda: c.start(mix, "many", [[], many, []]))
    if ask(lambda: c.get(mix, "many").result(timeout="60s")) != ["?"] * 80: wrong.append("the many have wrong answers")
    time.sleep(1.5)
    begun = open(f"{folder}/did").read().count("B many#")
    if BLOOD and begun > 32 or not begun: wrong.append(f"{begun} of 80 were begun")
    for i in range(16): ask(lambda: c.start(mix, f"next{i}", [its(f"next{i}", 2, 0), [], []]))
    for i in range(16):
        if ask(lambda: c.get(mix, f"next{i}").result(timeout="60s")) != [f"next{i}.{k}" for k in range(2)]: wrong.append(f"next{i} has wrong answers")


def visit(t):
    c = clot.Client(URL, token=env["CLOT_TOKEN"])
    try:
        for i in range(t, COUNT, 32):
            ask(lambda: c.start(mix, f"w{i}", work[i]))
            answers[i] = ask(lambda: c.get(mix, f"w{i}").result(timeout="60s"))
    except Exception as e: wrong.append(f"{t}: {e!r}")


def stop_all():
    for p in [*servers, *workers]: p.kill(); p.wait()


atexit.register(stop_all)
warm_up()
began, stopped = time.time(), collections.Counter()
threads = [threading.Thread(target=visit, args=(t,)) for t in range(32)]
for t in threads: t.start()
while any(t.is_alive() for t in threads):
    time.sleep(dice.uniform(0.2, 1))
    for i, s in enumerate(servers):
        if s.poll() is not None: wrong.append(f"a server ended by itself with {s.returncode}"); servers[i] = boot(i)
    if sum(stopped.values()) < KILLS:
        if not POLITE and dice.random() < 0.5:
            i = dice.randrange(SIZE)
            servers[i].kill(); servers[i].wait()
            if SIZE > 1: time.sleep(dice.uniform(0, 1))
            servers[i] = boot(i)
            stopped["servers"] += 1
        elif BLOOD:
            kill_one()
            stopped["workers"] += 1
        else:
            i = dice.randrange(2)
            workers[i].send_signal(signal.SIGTERM if POLITE else signal.SIGKILL)
            if (code := workers[i].wait(10)) != 0 and POLITE: wrong.append(f"a worker that was told to stop ended with {code}")
            workers[i] = helper()
            stopped["workers"] += 1
    if time.time() - began > 100: wrong.append("took too long"); break
# Whatever still goes on may end.
time.sleep(0.6)
did = collections.Counter(open(f"{folder}/did").read().split("\n"))
unsure = again = steps = 0
for i, w in enumerate(work):
    if i not in answers: continue
    lanes = [(0, n + 1, p) for n, p in enumerate(w[0])] + [(n + 1, 1, p) for n, p in enumerate(w[1])] + [(0, len(w[0]) + 2 + n, p) for n, p in enumerate(w[2])]
    for (lane, step, p), a in zip(lanes, answers[i], strict=True):
        steps += 1
        key = f"w{i}#{lane}.{step}" if lane else f"w{i}#{step}"
        b, e = did[f"B {key}"], did[f"E {key}"]
        if p["how"] == "late":
            # Twice, or nobody knows, because the first time was too long.
            if a != ("?" if p["once"] else "!") or b > 1 and p["once"] or POLITE and b != (1 if p["once"] else 2): wrong.append(f"{key} was too slow, began {b} times, and said {a}")
        elif p["how"] == "fails":
            if a != "!" and not (a == "?" and p["once"]) or b > 1 and (p["once"] or POLITE): wrong.append(f"{key} failed, began {b} times, and said {a}")
            unsure += a == "?"
        elif p["once"]:
            if b > 1: wrong.append(f"{key} was begun {b} times")
            if a == "?": unsure += 1
            elif a != p["id"] or e != 1: wrong.append(f"{key} said {a}, and ended {e} times")
        else:
            again += b > 1
            if a != p["id"] or e < 1: wrong.append(f"{key} said {a}, and ended {e} times")
if POLITE and (unsure or again): wrong.append(f"{unsure} cut off and {again} repeated, but nobody was killed")
for s in servers: s.send_signal(signal.SIGTERM)
for s in servers: s.wait()
for w in workers: w.kill(); w.wait()
print(f"{'blood' if BLOOD else LANGUAGE}, {SIZE} machines, {ENGINES} engines: {COUNT} workflows with {steps} steps, {time.time() - began:.0f} s, stopped {dict(stopped)}, {unsure} unsure, {again} repeated, seed {SEED}: {'; '.join(wrong[:5]) or 'nothing wrong'}")
if wrong: print("see", folder)
sys.exit(bool(wrong))
