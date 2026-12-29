"""Is every result still there, and does nothing run twice, while results go to files and the servers keep getting killed?

    python3 results_check.py CLOT_SERVER [WORKFLOWS] [KILLS] [SEED]

Results are about 1 KB, so a few thousand make a file. Every workflow leaves a line somewhere. All of them are
started again, right away and at the end, and have to say what they said before. Nobody may have left two lines.

With CLUSTER=3, that's three machines. Sometimes one of them is away for long, and once each, one that's down loses a
file, gets one that's cut short and gets one with a changed byte."""
import os, random, signal, socket, subprocess, sys, tempfile, threading, time
here = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(here, "..", "sdk", "python"))
import clot

def text(i): return f"{i}:" + "x" * (700 + int(i) % 600)
if len(sys.argv) > 1 and sys.argv[1] == "work":
    @clot.step(once=True)
    def leave(i: int):
        with open(sys.argv[2], "a") as f: f.write(f"{i}\n")
    @clot.workflow
    def count(i: int) -> str:
        try: leave(i)
        except clot.Interrupted: pass
        return text(i)
    @clot.workflow
    def short(i: int) -> str: return text(i)
    clot.serve([count, short])
    sys.exit()

@clot.workflow
def count(i: int) -> str: ...
@clot.workflow
def short(i: int) -> str: ...

server, total, kills, seed = sys.argv[1], *(int(a) for a in (sys.argv[2:] + ["30000", "8", "1"][len(sys.argv) - 2:]))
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
said = open(os.path.join(folder, "said"), "w")
def boot(i, first=False):
    return subprocess.Popen([server, "--log", logs[i], "--listen", f"127.0.0.1:{ports[i]}", "--workers", "2", "--keep", "1h", "--keep", "short=5s",
                             *(["--members", members, "--member", str(i + 1)] if size > 1 else []), *(["--first-time"] if first and size > 1 else []), "--",
                             sys.executable, os.path.abspath(__file__), "work", os.path.join(folder, "ran")], stderr=said, env=env)
children = [boot(i, True) for i in range(size)]
wrong, done, lock = [], [0], threading.Lock()
def ask(what):
    while True:
        try: return what()
        except Exception as e:
            if isinstance(e, clot.Refused): raise
            time.sleep(0.02)
def client(mine, again):
    c = clot.Client(urls, token=env["CLOT_TOKEN"])
    try:
        for i in mine:
            if i % 7 == 0: ask(lambda: c.start(short, f"s{i}", i))
            if not again: ask(lambda: c.start(count, f"w{i}", i))
            old = i if again else i // 2
            if again or i % 5 == 0:
                ask(lambda: c.start(count, f"w{old}", old))
                got = ask(lambda: c.get(count, f"w{old}").result(timeout="60s") if again else "")
                if again and got != text(old): wrong.append(f"w{old} says {str(got)[:40]}")
            with lock: done[0] += 1
    except Exception as e: wrong.append(repr(e))
def run(again):
    threads = [threading.Thread(target=client, args=(range(t, total, 16), again)) for t in range(16)]
    for t in threads: t.start()
    return threads
def files(i):
    d = logs[i] + ".results"
    return [os.path.join(d, f) for f in (os.listdir(d) if os.path.isdir(d) else []) if f.isdigit()]
harm = ["lose", "shorten", "change"] if size > 1 else []
def damage(i):
    global harm
    have = files(i)
    if not harm or not have: return
    f, how = rng.choice(have), harm.pop(0)
    if how == "lose": os.remove(f)
    elif how == "shorten": os.truncate(f, os.path.getsize(f) // 2)
    else:
        with open(f, "r+b") as h:
            at = rng.randrange(os.path.getsize(f)); h.seek(at); b = h.read(1); h.seek(at); h.write(bytes([b[0] ^ 1]))
    print(f"machine {i + 1}: {how} {os.path.basename(f)}", flush=True)
t0, killed, most = time.time(), 0, 0
for again in (False, True):
    threads = run(again)
    back = {}
    pause = time.time() + 1
    left = kills
    while any(t.is_alive() for t in threads):
        time.sleep(0.05)
        most = max([most] + [len(files(i)) for i in range(size)])
        for i in list(back):
            if time.time() > back[i]: damage(i); children[i] = boot(i); del back[i]
        for i in range(size):
            # One with a changed file ends by itself once it notices, and then the others give it a good one.
            if i not in back and children[i].poll() is not None: children[i] = boot(i)
        if left and not back and time.time() > pause:
            i = rng.randrange(size)
            children[i].kill(); children[i].wait()
            back[i] = time.time() + (rng.choice([0, 0.5, 4]) if size > 1 else 0)
            pause = back[i] + rng.uniform(0.2, 1.5)
            left -= 1; killed += 1
        if time.time() - t0 > 400: wrong.append(f"took too long, {done[0]} done"); break
    for i in back: children[i] = boot(i)
    if wrong: break
if not wrong:
    ran = open(os.path.join(folder, "ran")).read().splitlines()
    # One that was cut off may be missing, and nobody may be there twice.
    # Each of the two workers has up to 256 at once, and those are in doubt when it dies.
    if len(set(ran)) != len(ran) or len(ran) < total - 2 * 256 * killed: wrong.append(f"{len(ran)} lines for {total}, {len(set(ran))} different")
    if most < 3: wrong.append("there were hardly any files")
sizes = [(len(files(i)), sum(os.path.getsize(f) for f in files(i)) >> 20, os.path.getsize(logs[i]) >> 20) for i in range(size)]
for p in children: p.kill(); p.wait()
print(f"{total} workflows, {killed} kills, {time.time() - t0:.0f} s; files, MB in them, MB of log: {sizes}; {'; '.join(wrong[:5]) or 'nothing wrong'}")
if wrong: print("see", folder)
sys.exit(bool(wrong))
