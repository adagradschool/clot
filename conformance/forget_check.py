"""Does the log stay small and is nothing lost, while results are forgotten and the server keeps getting killed?

    python3 forget_check.py CLOT_SERVER [WORKFLOWS] [KILLS] [SEED]

Results are kept for 3 seconds. Every workflow adds 1 to one of 20 counters. In the end the counters have to say
exactly how many there were. The log is rewritten again and again while that goes on."""
import os, random, signal, socket, subprocess, sys, tempfile, threading, time
here = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(here, "..", "sdk", "python"))
import clot

if len(sys.argv) > 1 and sys.argv[1] == "work":
    def count(ctx, x):
        n = int(ctx.get("n") or "0")
        ctx.set("n", str(n + 1))
        return x
    clot.serve({"count": count})
    sys.exit()

server, total, kills, seed = sys.argv[1], *(int(a) for a in (sys.argv[2:] + ["30000", "8", "1"][len(sys.argv) - 2:]))
rng = random.Random(seed)
folder = tempfile.mkdtemp()
log = os.path.join(folder, "forget.log")
with socket.socket() as s:
    s.bind(("127.0.0.1", 0)); port = s.getsockname()[1]
def boot():
    return subprocess.Popen([server, "--log", log, "--listen", f"127.0.0.1:{port}", "--workers", "2", "--keep", "1h", "--keep", "count=3s", "--",
                             sys.executable, os.path.abspath(__file__), "work"], stderr=subprocess.DEVNULL)
child = boot()
wrong, done, lock = [], [0], threading.Lock()
# So many that it can't be anything else: whoever is let in twice would be counted twice.
def client(mine):
    c = clot.Client(f"http://127.0.0.1:{port}")
    for i in mine:
        while True:
            try:
                c.start(f"w{i}", "count", str(i), key=f"k{i % 20}")
                break
            except Exception as e:
                if isinstance(e, clot.Refused): wrong.append(str(e)); return
                time.sleep(0.02)
        with lock: done[0] += 1
threads = [threading.Thread(target=client, args=(range(t, total, 16),)) for t in range(16)]
for t in threads: t.start()
biggest = killed = 0
rewritten, last = 0, 0
begun = time.time()
while any(t.is_alive() for t in threads):
    time.sleep(0.02)
    try: size = os.path.getsize(log)
    except OSError: continue
    if size < last: rewritten += 1
    last, biggest = size, max(biggest, size)
    if killed < kills and done[0] > total * (killed + rng.random()) / kills:
        child.send_signal(signal.SIGKILL); child.wait(); child = boot(); killed += 1
c = clot.Client(f"http://127.0.0.1:{port}")
def patiently(f):
    for _ in range(500):
        try: return f()
        except Exception: time.sleep(0.05)
    raise SystemExit("the server doesn't answer any more")
until = time.time() + 30
while True:
    counts = [int(patiently(lambda: c.value(f"k{k}", "n")) or 0) for k in range(20)]
    if sum(counts) >= total or time.time() > until: break
    time.sleep(0.2)
time.sleep(4)
if sum(counts) != total: wrong.append(f"{total} workflows, but the counters say {sum(counts)}")
if patiently(lambda: c.status(f"w{total - 1}")) is not None: wrong.append("the last one is still remembered")
memory = next(int(l.split()[1]) for l in open(f"/proc/{child.pid}/status") if l.startswith("VmRSS")) // 1024
child.kill(); child.wait()
print("wrong: " + "; ".join(wrong[:5]) if wrong else "ok", f"- {total} workflows in {time.time() - begun:.0f} s, {killed} kills, rewritten at least {rewritten} times, "
      f"log at most {biggest / 1e6:.1f} MB, {memory} MB of memory in the end")
sys.exit(bool(wrong))
