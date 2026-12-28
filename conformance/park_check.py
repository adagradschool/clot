"""Do workflows that wait on disk get every letter and wake in time, while the servers keep getting killed?

    python3 park_check.py CLOT_SERVER [WORKFLOWS] [KILLS] [SEED]

A third sleeps, a third waits for two letters, and a third holds a key while it waits for one. Everyone adds 1 to
a number of their own when they carry on, so running twice or losing what they had shows. They're idle for so long
that nearly all of them are only on disk. With CLUSTER=3, that's three machines."""
import os, random, socket, subprocess, sys, tempfile, threading, time
here = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(here, "..", "sdk", "python"))
import clot

def text(i): return f"{i}:" + "x" * (300 + int(i) % 600)
if len(sys.argv) > 1 and sys.argv[1] == "work":
    def nap(ctx, x):
        ctx.sleep((8 + int(x.split(":")[0]) % 30))
        return "rested " + x
    def letters(ctx, x):
        a = ctx.wait("a")
        b = ctx.wait("b", 3600)
        return f"{a} {b} {x}"
    def hold(ctx, x):
        n = int(ctx.get("n") or "0")
        ctx.set("n", str(n + 1)); ctx.set("text", x)
        a = ctx.wait("a")
        if ctx.get("text") != x or ctx.get("n") != str(n + 1): return "lost its values"
        return f"{a} {n} {x}"
    clot.serve({"nap": nap, "letters": letters, "hold": hold})
    sys.exit()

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
                             sys.executable, os.path.abspath(__file__), "work"], stderr=said, env=env)
children = [boot(i, True) for i in range(size)]
wrong, unsure = [], [0]
def ask(what):
    while True:
        try: return what()
        except Exception as e:
            if isinstance(e, clot.Refused): raise
            time.sleep(0.02)
kinds = ["nap", "letters", "hold"]
# Two workflows want each key, one after the other.
def key(i): return f"k{i // 6}" if i % 3 == 2 else ""
def begin(c, i): ask(lambda: c.start(f"w{i}", kinds[i % 3], text(i), key=key(i)))
def write(c, i):
    # If the answer got lost, it's sent once more, and the second letter must not take the place of another.
    if i % 3: ask(lambda: c.signal(f"w{i}", "a", f"a{i}", key=key(i)))
    if i % 3 == 1: ask(lambda: c.signal(f"w{i}", "b", f"b{i}"))
def check(c, i):
    got, x = ask(lambda: c.result(f"w{i}", timeout=60, key=key(i))), text(i)
    want = [f"rested {x}"] if i % 3 == 0 else [f"a{i} b{i} {x}"] if i % 3 == 1 else [f"a{i} 0 {x}", f"a{i} 1 {x}"]
    if got not in want: wrong.append(f"w{i} says {str(got)[:40]}")
    return got.split(" ")[1] if i % 3 == 2 and got in want else ""
turns = {}
def phase(what):
    def work(t):
        c = clot.Client(urls, token=env["CLOT_TOKEN"])
        try:
            for i in range(t, total, 16):
                r = what(c, i)
                if what is check and i % 3 == 2: turns.setdefault(i // 6, []).append(r)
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
    while any(t.is_alive() for t in threads) or time.time() < end or back:
        time.sleep(0.05); most = max(most, parks())
        for i in list(back):
            if time.time() > back[i]: children[i] = boot(i); del back[i]
        for i in range(size):
            if i not in back and children[i].poll() is not None: wrong.append(f"machine {i + 1} ended by itself"); children[i] = boot(i)
        if n and not back and time.time() > pause:
            i = rng.randrange(size)
            children[i].kill(); children[i].wait(); killed += 1; n -= 1
            back[i] = time.time() + (rng.choice([0, 0.5, 4]) if size > 1 else 0)
            pause = back[i] + rng.uniform(0.2, 2)
        if time.time() - t0 > 400: wrong.append("took too long"); return
carry_on(phase(begin), 5, kills)
low = memory()
for what, seconds in (write, 3), (check, 0):
    if not wrong: carry_on(phase(what), seconds, kills)
for k, t in turns.items():
    if len(t) == 2 and sorted(t) != ["0", "1"]: wrong.append(f"key {k} went {t}")
if most < 1: wrong.append("hardly anyone was on disk")
for p in children: p.kill(); p.wait()
print(f"{total} workflows, {killed} kills, {time.time() - t0:.0f} s; at most {most} files of waiting ones; {low} MB while all waited; {'; '.join(wrong[:5]) or 'nothing wrong'}")
if wrong: print("see", folder)
sys.exit(bool(wrong))
