"""Does the log stay small and is nothing lost, while results are forgotten and the server keeps getting killed?

    python3 forget_check.py CLOT_SERVER [WORKFLOWS] [KILLS] [SEED]

Results are kept for 3 seconds. Every workflow has a step that leaves a line and must never run twice, not even if someone
starts the workflow again right after it was forgotten: everyone here only starts theirs once. The log is rewritten again and again while that goes on.

With CLUSTER=3, that's three machines, and now and then one of them is away for so long that the others have
dropped what it needs next."""
import os, random, signal, socket, subprocess, sys, tempfile, threading, time
here = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(here, "..", "sdk", "python"))
import clot

if len(sys.argv) > 1 and sys.argv[1] == "work":
    @clot.step(once=True)
    def leave(i: int):
        with open(sys.argv[2], "a") as f: f.write(f"{i}\n")
    @clot.step
    def unsure(i: int):
        with open(sys.argv[2], "a") as f: f.write(f"unsure {i}\n")
    @clot.workflow
    def count(i: int) -> int:
        try: leave(i)
        except clot.Interrupted: unsure(i)
        return i
    clot.serve([count])
    sys.exit()

@clot.workflow
def count(i: int) -> int: ...

server, total, kills, seed = sys.argv[1], *(int(a) for a in (sys.argv[2:] + ["30000", "8", "1"][len(sys.argv) - 2:]))
rng = random.Random(seed)
folder = tempfile.mkdtemp()
log = os.path.join(folder, "forget.log")
size = int(os.environ.get("CLUSTER", "1"))
def port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0)); return s.getsockname()[1]
ports = [port() for _ in range(size)]
urls = [f"http://127.0.0.1:{p}" for p in ports]
members = ",".join(f"127.0.0.1:{port()}={u}" for u in urls)
env = os.environ | {"CLOT_SECRET": "a secret for the test", "CLOT_TOKEN": "a token for the test"}
logs = [log if size == 1 else f"{log}{i}" for i in range(size)]
said = open(os.path.join(folder, "said"), "w")
def boot(i, first=False):
    return subprocess.Popen([server, "--log", logs[i], "--listen", f"127.0.0.1:{ports[i]}", "--workers", "2", "--keep", "1h", "--keep", "count=3s",
                             *(["--members", members, "--member", str(i + 1)] if size > 1 else []), *(["--first-time"] if first and size > 1 else []), "--",
                             sys.executable, os.path.abspath(__file__), "work", os.path.join(folder, "ran")], stderr=said, env=env)
children = [boot(i, True) for i in range(size)]
wrong, done, lock = [], [0], threading.Lock()
# So many that it can't be anything else: whoever is let in twice would be counted twice.
def client(mine):
    c = clot.Client(urls, token=env["CLOT_TOKEN"])
    for i in mine:
        while True:
            try:
                c.start(count, f"w{i}", i)
                break
            except Exception as e:
                if isinstance(e, clot.Refused): wrong.append(str(e)); return
                time.sleep(0.02)
        with lock: done[0] += 1
threads = [threading.Thread(target=client, args=(range(t, total, 16),)) for t in range(16)]
for t in threads: t.start()
biggest = killed = absent = 0
rewritten, last = 0, [0] * size
inodes = [None] * size
back = {}
begun = time.time()
while any(t.is_alive() for t in threads):
    time.sleep(0.02)
    for i in range(size):
        if i in back:
            if time.time() > back[i]: children[i] = boot(i); del back[i]
            continue
        if children[i].poll() is not None: raise SystemExit(f"a machine ended by itself: {open(said.name).read()[-600:]}")
        try: s = os.stat(logs[i])
        except OSError: continue
        if inodes[i] not in (None, s.st_ino): rewritten += 1
        inodes[i], biggest = s.st_ino, max(biggest, s.st_size)
    if killed < kills and not back and done[0] > total * (killed + rng.random()) / kills:
        i = rng.randrange(size)
        children[i].send_signal(signal.SIGKILL); children[i].wait(); killed += 1
        away = 0
        if size > 1 and rng.random() < 0.5: away = rng.uniform(2, 5); absent += 1
        back[i] = time.time() + away
for i in back: children[i] = boot(i)
c = clot.Client(urls, token=env["CLOT_TOKEN"])
def patiently(f):
    for _ in range(500):
        try: return f()
        except Exception: time.sleep(0.05)
    raise SystemExit("the server doesn't answer any more")
until = time.time() + 30
while True:
    lines = open(os.path.join(folder, "ran")).read().splitlines()
    ran, asked = [l for l in lines if l.isdigit()], {l.split()[1] for l in lines if not l.isdigit()}
    if len(set(ran) | asked) >= total or time.time() > until: break
    time.sleep(0.2)
time.sleep(4)
if len(ran) != len(set(ran)): wrong.append(f"{len(ran) - len(set(ran))} ran twice")
if len(set(ran) | asked) != total: wrong.append(f"{total - len(set(ran) | asked)} are lost")
# Each of the two workers has up to 256 at once, and those are in doubt when it dies.
if len(asked) > 2 * 256 * kills: wrong.append(f"{len(asked)} are unsure")
if patiently(lambda: c.status(f"w{total - 1}")) is not None: wrong.append("the last one is still remembered")
memory = max(next(int(l.split()[1]) for l in open(f"/proc/{x.pid}/status") if l.startswith("VmRSS")) // 1024 for x in children)
for x in children: x.kill(); x.wait()
if size > 1:
    left = [os.path.getsize(l) for l in logs]
    if max(left) > 3 * min(left) + 3e6: wrong.append(f"one log is much longer: {left}")
print("wrong: " + "; ".join(wrong[:5]) if wrong else "ok", f"- {total} workflows, {len(asked)} unsure, in {time.time() - begun:.0f} s, {killed} kills{f", {absent} of them away for long" if size > 1 else ""}, rewritten at least {rewritten} times, "
      f"log at most {biggest / 1e6:.1f} MB, {memory} MB of memory in the end")
sys.exit(bool(wrong))
