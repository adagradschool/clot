"""Does everyone in a queue that's too long for memory get their turn once, while the servers keep getting killed?

    python3 queue_check.py CLOT_SERVER [WORKFLOWS] [KILLS] [SEED]

They all come while there's no worker. Then workers come, and the servers and the workers get killed until all is done. Some are
stopped while they're in line, and must never run. With CLUSTER=3, that's three machines, and with ENGINES=3, each has three engines."""
import collections, os, random, socket, subprocess, sys, tempfile, threading, time, urllib.request
here = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(here, "..", "sdk", "python"))
import clot

TOKEN = "a token for the test"
def text(i): return f"{i}:" + "x" * (2000 + int(i) % 900)
if len(sys.argv) > 1 and sys.argv[1] == "work":
    @clot.step(once=True)
    def write(i: str):
        with open(sys.argv[3], "a") as f: f.write(i + "\n")
    @clot.workflow
    def order(x: str) -> str:
        i = x.split(":")[0]
        if x != text(i): return "wrong input"
        try: write(i)
        except clot.Interrupted: return "unsure"
        return "done " + i
    clot.serve([order], url=sys.argv[2].split(","), token=TOKEN)
    sys.exit()

@clot.workflow
def order(x: str) -> str: ...

server, total, kills, seed = sys.argv[1], *(int(a) for a in (sys.argv[2:] + ["30000", "8", "1"][len(sys.argv) - 2:]))
rng, folder = random.Random(seed), tempfile.mkdtemp()
size, engines = int(os.environ.get("CLUSTER", "1")), int(os.environ.get("ENGINES", "1"))
def port():
    with socket.socket() as s: s.bind(("127.0.0.1", 0)); return s.getsockname()[1]
ports = [port() for _ in range(size)]
urls = [f"http://127.0.0.1:{p}" for p in ports]
members = ",".join(f"127.0.0.1:{port()}={u}" for u in urls)
env = os.environ | {"CLOT_SECRET": "a secret for the test", "CLOT_TOKEN": TOKEN}
said, wrote = open(f"{folder}/said", "a"), f"{folder}/wrote"
open(wrote, "w").close()
def boot(i, first=False):
    return subprocess.Popen([server, "--log", f"{folder}/{i}.log", "--listen", f"127.0.0.1:{ports[i]}", "--engines", str(engines), *(["--members", members, "--member", str(i + 1)] if size > 1 else []),
                             *(["--first-time"] if first and size > 1 else [])], stderr=said, env=env)
def hire(): return subprocess.Popen([sys.executable, os.path.abspath(__file__), "work", ",".join(urls), wrote], stderr=said)
servers, workers, wrong = [boot(i, True) for i in range(size)], [], []
def metric(name):
    most = 0
    for u in urls:
        try: lines = urllib.request.urlopen(urllib.request.Request(u + "/metrics", headers={"Authorization": "Bearer " + TOKEN}), timeout=3).read().decode().splitlines()
        except OSError: continue
        most += sum(float(l.split()[-1]) for l in lines if l.startswith((name + " ", name + "{")))
    return int(most)
def memory():
    try: return max(int(open(f"/proc/{p.pid}/statm").read().split()[1]) >> 8 for p in servers)
    except (OSError, IndexError, ValueError): return 0
def ask(what):
    while True:
        try: return what()
        except Exception as e:
            if isinstance(e, (clot.Refused, clot.Failure)) or time.time() > began + 100: raise
            time.sleep(0.02)
def stops(i): return i % 97 == 5
def many(what):
    def work(t):
        c = clot.Client(urls, token=TOKEN)
        try:
            for i in range(t, total, 16): what(c, i)
        except Exception as e: wrong.append(repr(e)[:200])
    threads = [threading.Thread(target=work, args=(t,)) for t in range(16)]
    for t in threads: t.start()
    return threads
def begin(c, i):
    ask(lambda: c.start(order, f"w{i}", text(i)))
    # Long after it got in line.
    if i > 8000 and stops(i - 8000): ask(lambda: c.kill(f"w{i - 8000}"))
def check(c, i):
    try: got = ask(lambda: c.get(order, f"w{i}").result(timeout="60s"))
    except clot.Failure: got = "stopped"
    answers[i] = got
    if got not in ("done " + str(i), "unsure") and not (got == "stopped" and stops(i)): wrong.append(f"w{i} says {str(got)[:60]}")
def rough(threads, times):
    done = 0
    while any(t.is_alive() for t in threads):
        time.sleep(rng.uniform(0.2, 1.2))
        if done == times: continue
        done += 1
        k = rng.randrange(size + (len(workers) if workers else 0))
        if k >= size: workers[k - size].kill(); workers[k - size].wait(); workers[k - size] = hire(); continue
        servers[k].kill(); servers[k].wait()
        time.sleep(rng.uniform(0, 0.4))
        servers[k] = boot(k)
    return done

began, answers, shot = time.time(), {}, 0
shot += rough(many(begin), kills)
time.sleep(3)
waiting, on_disk, mb = metric("clot_workflows_ready"), metric("clot_workflows_ready_on_disk"), memory()
if on_disk < total / 10: wrong.append(f"only {on_disk} of {waiting} in line are on disk, so this tests little")
workers += [hire(), hire()]
shot += rough(many(check), kills)
for x in workers + servers: x.kill(); x.wait()
times = collections.Counter(open(wrote).read().split())
for i in range(total):
    n, got = times.get(str(i), 0), answers.get(i)
    if n > 1 or got == f"done {i}" and n != 1 or got == "stopped" and n: wrong.append(f"w{i} was written {n} times, and says {got}")
print(f"{total} workflows, {shot} kills, {time.time() - began:.0f} s; {waiting} in line, {on_disk} of them on disk, {mb} MB of memory; {sum(a == 'unsure' for a in answers.values())} unsure, "
      f"{sum(a == 'stopped' for a in answers.values())} stopped;", f"WRONG {len(wrong)} {wrong[:4]} {folder}" if wrong else "nothing wrong")
if not wrong: import shutil; shutil.rmtree(folder)
sys.exit(bool(wrong))
