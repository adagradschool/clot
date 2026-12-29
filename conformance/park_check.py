"""Do workflows that wait on disk get every letter and wake in time, while the servers keep getting killed?

    python3 park_check.py CLOT_SERVER [WORKFLOWS] [KILLS] [SEED]

A third sleeps, a third waits for two letters, and a third holds a lock while it waits for one. They have to
be right about what they had before, and nobody may get a lock that someone else has. They're idle for so long
that nearly all of them are only on disk. With CLUSTER=3, that's three machines."""
import os, random, socket, subprocess, sys, tempfile, threading, time
here = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(here, "..", "sdk", "python"))
import clot

a, b = clot.signal("a", str), clot.signal("b", str)
def text(i): return f"{i}:" + "x" * (300 + int(i) % 600)
if len(sys.argv) > 1 and sys.argv[1] == "work":
    @clot.step
    def note(what: str) -> str:
        with open(sys.argv[2], "a") as f: f.write(what + "\n")
        return what
    @clot.workflow
    def nap(x: str) -> str:
        clot.sleep(f"{8 + int(x.split(':')[0]) % 30}s")
        return "rested " + x
    @clot.workflow
    def letters(x: str) -> str:
        return f"{a.wait()} {b.wait('1h')} {x}"
    @clot.workflow
    def hold(x: str) -> str:
        i = int(x.split(":")[0])
        with clot.lock(f"k{i // 6}"):
            mine = note(f"in {i // 6} {i}")
            got = a.wait()
            note(f"out {i // 6} {i}")
        return f"{got} {mine} {x}"
    clot.serve([nap, letters, hold])
    sys.exit()

@clot.workflow
def nap(x: str) -> str: ...
@clot.workflow
def letters(x: str) -> str: ...
@clot.workflow
def hold(x: str) -> str: ...

server, total, kills, seed = sys.argv[1], *(int(a) for a in (sys.argv[2:] + ["15000", "8", "1"][len(sys.argv) - 2:]))
rng = random.Random(seed)
folder = tempfile.mkdtemp()
size = int(os.environ.get("CLUSTER", "1"))
def port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0)); return s.getsockname()[1]
ports = [port() for _ in range(size)]
urls = [f"http://127.0.0.1:{p}" for p in ports]
members = ",".join(f"127.0.0.1:{port()}={u}" for u in urls)
env = os.environ | {"CLOT_SECRET": "a secret for the test", "CLOT_TOKEN": "a token for the test"}
logs = [os.path.join(folder, f"{i}.log") for i in range(size)]
# With several engines, each has its own.
engines = int(os.environ.get("ENGINES", "1"))
said = open(os.path.join(folder, "said"), "w")
def boot(i, first=False):
    return subprocess.Popen([server, "--log", logs[i], "--listen", f"127.0.0.1:{ports[i]}", "--workers", "2", "--idle", "1s", *(["--engines", str(engines)] if engines > 1 else []),
                             *(["--members", members, "--member", str(i + 1)] if size > 1 else []), *(["--first-time"] if first and size > 1 else []), "--",
                             sys.executable, os.path.abspath(__file__), "work", os.path.join(folder, "locks")], stderr=said, env=env)
children = [boot(i, True) for i in range(size)]
wrong, unsure = [], [0]
def ask(what):
    while True:
        try: return what()
        except Exception as e:
            if isinstance(e, clot.Refused): raise
            time.sleep(0.02)
kinds = [nap, letters, hold]
# Two workflows want each lock, one after the other.
def begin(c, i): ask(lambda: c.start(kinds[i % 3], f"w{i}", text(i)))
def write(c, i):
    # If the answer got lost, it's sent once more, and the second letter must not take the place of another.
    if i % 3: ask(lambda: c.get(kinds[i % 3], f"w{i}").send(a, f"a{i}"))
    if i % 3 == 1: ask(lambda: c.get(letters, f"w{i}").send(b, f"b{i}"))
def check(c, i):
    got, x = ask(lambda: c.get(kinds[i % 3], f"w{i}").result(timeout="60s")), text(i)
    want = [f"rested {x}"] if i % 3 == 0 else [f"a{i} b{i} {x}"] if i % 3 == 1 else [f"a{i} in {i // 6} {i} {x}"]
    if got not in want: wrong.append(f"w{i} says {str(got)[:40]}")
def phase(what):
    def work(t):
        c = clot.Client(urls, token=env["CLOT_TOKEN"])
        try:
            for i in range(t, total, 16):
                what(c, i)
        except Exception as e: wrong.append(repr(e))
    threads = [threading.Thread(target=work, args=(t,)) for t in range(16)]
    for t in threads: t.start()
    return threads
def parks():
    n = 0
    for l in [l + (f".{e}" if e else "") for l in logs for e in range(engines)]:
        d = l + ".results"
        for f in os.listdir(d) if os.path.isdir(d) else []:
            try:
                with open(os.path.join(d, f), "rb") as h: h.seek(-64, 2); n += b"CARK" in h.read()
            except OSError: pass
    return n
def memory(): return [int(open(f"/proc/{p.pid}/statm").read().split()[1]) >> 8 for p in children if p.poll() is None]
t0, killed, most = time.time(), 0, 0
def carry_on(threads, seconds, n):
    """Kills one at a time, until the threads have ended and that much time has passed."""
    global killed, most
    back, pause, end = {}, time.time() + 0.5, time.time() + seconds
    # After the last kill they need some peace until they go to disk.
    while any(t.is_alive() for t in threads) or time.time() < end or back:
        time.sleep(0.05); most = max(most, parks())
        for i in list(back):
            if time.time() > back[i]: children[i] = boot(i); del back[i]
        for i in range(size):
            if i not in back and children[i].poll() is not None: wrong.append(f"machine {i + 1} ended by itself"); children[i] = boot(i)
        if n and not back and time.time() > pause:
            i = rng.randrange(size)
            children[i].kill(); children[i].wait(); killed += 1; n -= 1
            end = max(end, time.time() + 4)
            back[i] = time.time() + (rng.choice([0, 0.5, 4]) if size > 1 else 0)
            pause = back[i] + rng.uniform(0.2, 2)
        if time.time() - t0 > 400: wrong.append("took too long"); return
carry_on(phase(begin), 5, kills)
low = memory()
for what, seconds in (write, 3), (check, 0):
    if not wrong: carry_on(phase(what), seconds, kills)
has, out = {}, set()
for line in open(os.path.join(folder, "locks")).read().splitlines():
    what, k, who = line.split(" ")
    if what == "out": out.add(who)
    elif has.get(k, who) != who and has[k] not in out: wrong.append(f"{who} got lock {k} while {has[k]} had it")
    if what == "in": has[k] = who
if not wrong and len(out) != len(range(2, total, 3)): wrong.append(f"{len(out)} had their lock")
if most < 1: wrong.append("hardly anyone was on disk")
for p in children: p.kill(); p.wait()
print(f"{total} workflows, {killed} kills, {time.time() - t0:.0f} s; at most {most} files of waiting ones; {low} MB while all waited; {'; '.join(wrong[:5]) or 'nothing wrong'}")
if wrong: print("see", folder)
sys.exit(bool(wrong))
