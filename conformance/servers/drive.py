"""Breaks a cluster of three real servers in every way we could think of, and measures it. Runs on a fourth one.

    drive.py CLOT RESULTS PHASE...       # start, check, faults, speed, move2, move3; each with a label, like faults:cities
    LOCAL=1 drive.py ...                 # tries this script itself, with everything on one computer and no network cuts

The machines are 10.77.0.11 to 13. This one needs to get into them as root with /root/id. It never needs to reach anything else.
"""
import collections, http.client, json, os, random, re, shlex, subprocess, sys, tempfile, threading, time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, ".."))
from outcome import judge

CLOT, OUT, LOCAL = os.path.abspath(sys.argv[1]), os.path.abspath(sys.argv[2]), bool(os.environ.get("LOCAL"))
SHORT = float(os.environ.get("SHORT", 1))  # shortens the waits, to try this script
ALL = (1, 2, 3)
at = lambda i: f"127.0.0.1{i}" if LOCAL else f"10.77.0.1{i}"
URLS = ",".join(f"http://{at(i)}:7878" for i in ALL)
MEMBERS = ",".join(f"{at(i)}:7900=http://{at(i)}:7878" for i in ALL)
home = lambda i: f"{OUT}/m{i}" if LOCAL else "/var/lib/clot"
program = lambda i: CLOT if LOCAL else "/root/clot-server"
os.makedirs(OUT, exist_ok=True)
SECRETS = f"{OUT}/../secrets.json"  # not where the results are
if not os.path.exists(SECRETS):
    with open(os.open(SECRETS, os.O_CREAT | os.O_WRONLY, 0o600), "w") as f: json.dump({"CLOT_SECRET": os.urandom(32).hex(), "CLOT_TOKEN": os.urandom(32).hex()}, f)
KEYS = json.load(open(SECRETS))
ENV = {**{k: v for k, v in os.environ.items() if "proxy" not in k.lower()}, **KEYS}
HEAD = {"Authorization": f"Bearer {KEYS['CLOT_TOKEN']}"}
SEED = int(os.environ.get("SEED", random.randrange(10**6)))
dice, wrong, serial = random.Random(SEED), [], iter(range(10**9))
SSH = ["ssh", "-i", "/root/id", "-o", "StrictHostKeyChecking=no", "-o", "UserKnownHostsFile=/dev/null", "-o", "LogLevel=ERROR", "-o", "ConnectTimeout=3",
       "-o", "ServerAliveInterval=2", "-o", "ServerAliveCountMax=3", "-o", "BatchMode=yes"]


def say(*a):
    line = " ".join(map(str, a))
    print(line, flush=True)
    with open(f"{OUT}/results.txt", "a") as f: f.write(time.strftime("%H:%M:%S ", time.gmtime()) + line + "\n")


def on(i, command, input=None, limit=60):
    """Runs something on machine i, and gives what it said. `None` if that failed."""
    try: p = subprocess.run(["bash", "-c", command] if LOCAL else [*SSH, f"root@{at(i)}", command], input=input, capture_output=True, timeout=limit)
    except subprocess.TimeoutExpired: return None
    return p.stdout.decode(errors="replace") if p.returncode == 0 else None


PIDS = r"pgrep -f '^{program} --log {home}/log '"
pids = lambda i: PIDS.format(program=program(i), home=home(i))


def start(i, *flags):
    args = f"{program(i)} --log {home(i)}/log --listen {at(i)}:7878 --member {i} --members {MEMBERS} {' '.join(flags)}"
    # The secrets come over stdin, so that nobody sees them in a list of processes.
    on(i, f"mkdir -p {home(i)}; ulimit -n 65536; set -a; . /dev/stdin; set +a; setsid nohup {args} >> {home(i)}/said 2>&1 < /dev/null & sleep 0.1", "".join(f"{k}={v}\n" for k, v in KEYS.items()).encode())


def signal(i, what):
    """Gives when it had happened for certain. What was acknowledged before that says nothing about a takeover."""
    if on(i, f"kill -{what} $({pids(i)})") is None: say(f"  (no clot to send {what} to on machine {i})")
    return time.monotonic()


def lose_power(*who):
    """At once, and nothing that Linux has only in memory gets written: it restarts on the spot, without a sync. Gives when."""
    do = lambda i: f"kill -KILL $({pids(i)})" if LOCAL else "echo 1 > /proc/sys/kernel/sysrq; echo b > /proc/sysrq-trigger"
    ts = [threading.Thread(target=on, args=(i, f"setsid nohup bash -c {shlex.quote('sleep 0.5; ' + do(i))} > /dev/null 2>&1 < /dev/null &", None, 8)) for i in who]
    for t in ts: t.start()
    for t in ts: t.join()
    time.sleep(0.55)
    return time.monotonic()


def back(i, *flags):
    """Waits for the machine itself, and starts clot there."""
    began = time.monotonic()
    while on(i, "true", limit=5) is None:
        if time.monotonic() > began + 300: raise SystemExit(f"machine {i} doesn't come back")
        time.sleep(0.3)
    start(i, *flags)


def cut(i, *rules):
    """Rules like `INPUT 10.77.0.12`. It heals by itself after two minutes, in case this program can't do it."""
    lines = ["iptables -N CLOTIN 2>/dev/null; iptables -N CLOTOUT 2>/dev/null; iptables -C INPUT -j CLOTIN 2>/dev/null || iptables -I INPUT -j CLOTIN; iptables -C OUTPUT -j CLOTOUT 2>/dev/null || iptables -I OUTPUT -j CLOTOUT",
             "systemd-run --quiet --on-active=120 bash -c 'iptables -F CLOTIN; iptables -F CLOTOUT'"]
    # Only clot's own ports, so that this program can still get in to undo it.
    for r in rules:
        way, other = r.split()
        chain, side = ("CLOTIN", "-s") if way == "INPUT" else ("CLOTOUT", "-d")
        lines += [f"iptables -A {chain} {side} {other} -p tcp --{p} {n} -j DROP" for p in ("sport", "dport") for n in (7878, 7900)]
    if on(i, "; ".join(lines)) is None: raise SystemExit("can't cut the network")


def heal(i): on(i, "iptables -F CLOTIN; iptables -F CLOTOUT")


def ask(i, method, path, wait=1.0, why=None):
    c, stage = http.client.HTTPConnection(at(i), 7878, timeout=wait), "connecting"
    try:
        c.connect(); stage = "answering"
        c.request(method, path, headers=HEAD)
        r = c.getresponse()
        return r.status, r.read().decode()
    except (OSError, http.client.HTTPException) as e:
        if why is not None: why.append(f"{stage}: {type(e).__name__} {e.errno if isinstance(e, OSError) and e.errno else ''}".strip())
        return 0, ""
    finally: c.close()


def put(i, wait=0.5, why=None):
    code = ask(i, "PUT", f"/workflows/probe-{SEED}-{next(serial)}?kind=nothing", wait, why)[0]
    if code and code not in (200, 201) and why is not None: why.append(f"says {code}")
    return code in (200, 201)


def numbers(i): return {m[1]: float(m[2]) for m in re.finditer(r"^(clot_\S+) ([0-9.]+)$", ask(i, "GET", "/metrics")[1], re.M)}


def leader(limit=60, but=None):
    end = time.monotonic() + limit
    while time.monotonic() < end:
        for i in ALL:
            if i != but and '"role":"leader"' in ask(i, "GET", "/health")[1] and put(i): return i
        time.sleep(0.02)
    raise SystemExit(f"nobody leads after {limit} s")


def term(): return max(numbers(i).get("clot_term", 0) for i in ALL)


# Entries. What's on its way to another city doesn't count, and that can be some dozens under load.
NEAR = 100


def settled(limit=120):
    """Waits until all three have everything. Gives how long that took."""
    began = time.monotonic()
    while time.monotonic() < began + limit:
        try: l = leader(5)
        except SystemExit: continue
        m = numbers(l)
        if all(m.get(f'clot_member_silent_seconds{{member="{i}"}}', 9) < 0.5 and m.get(f'clot_member_behind{{member="{i}"}}', 999) <= NEAR for i in ALL if i != l): return time.monotonic() - began
        time.sleep(0.02)
    say("  they don't catch up:", " ".join(f"{k}={v}" for k, v in sorted(numbers(leader()).items()) if "member" in k or k == "clot_term"))
    raise SystemExit("one of them doesn't catch up")


class Probe:
    """Asks for something new all the time, to see when that works."""
    def __init__(self):
        self.good, self.failed, self.stop, self.began = [], [], False, time.monotonic()
        self.t = threading.Thread(target=self.run, daemon=True)
        self.t.start()
    def run(self):
        i = 1
        while not self.stop:
            t = time.monotonic()
            why = []
            if put(i, 0.5, why): self.good.append((t, time.monotonic())); time.sleep(0.005)
            else: self.failed.append((t, f"machine {i} {why[0]}")); i = i % 3 + 1; time.sleep(0.002)
    def after(self, t, limit=90):
        """How long after `t` something was acknowledged that was asked for after `t`."""
        while time.monotonic() < t + limit:
            if self.good and self.good[-1][0] >= t: return min(got for asked, got in self.good if asked >= t) - t
            time.sleep(0.01)
        return None
    def longest(self, since):
        g = [got for _, got in self.good if got >= since]
        return max((b - a for a, b in zip([since, *g], g)), default=0)
    def stalls(self, over=1.0):
        """Every time that nothing worked for longer than that, and why."""
        g, out = [got for _, got in self.good], []
        for a, b in zip(g, g[1:]):
            if b - a > over: out.append(f"from {a - self.began:.1f} to {b - self.began:.1f} s ({', '.join(f'{n} x {w}' for w, n in collections.Counter(w for t, w in self.failed if a <= t <= b).most_common(5))})")
        return out
    def end(self): self.stop = True; self.t.join()


class Load:
    """Real workflows, until told to stop, and then the verdict."""
    def __init__(self, seconds):
        self.d, self.run = tempfile.mkdtemp(dir=f"{OUT}/..", prefix="load"), f"{SEED}-{next(serial)}-"
        env = {**ENV, "EFFECTS": f"{self.d}/effects", "RUN": self.run, "PATIENCE": "300"}
        say_to = lambda n: open(f"{self.d}/{n}", "w")
        self.workers = [subprocess.Popen([sys.executable, f"{HERE}/../api.py", "far", URLS, "4"], env=env, stdout=say_to(f"far{k}"), stderr=subprocess.STDOUT) for k in range(2)]
        self.client = subprocess.Popen([sys.executable, f"{HERE}/../api.py", "client", URLS, f"{int(seconds)}s"], env=env, stdout=say_to("out"), stderr=say_to("client.err"))
        self.acked = subprocess.Popen([sys.executable, f"{HERE}/acked.py", "put", URLS, f"{self.d}/acked", str(int(seconds))], env=env, stdout=say_to("put"), stderr=subprocess.STDOUT)
        self.env = env
    def verdict(self, limit=400):
        bad = []
        try: self.client.wait(limit); self.acked.wait(60)
        except subprocess.TimeoutExpired: bad.append("the client hangs")
        for w in self.workers: w.kill(); w.wait()
        began = re.search(r"began (\d+)", open(f"{self.d}/client.err").read())
        n = int(began[1]) if began else -1
        ended = unsure = maybe = 0
        try: more, ended, unsure, maybe = judge(self.d, n); bad += more[:5]
        except OSError as e: bad.append(str(e))
        c = subprocess.run([sys.executable, f"{HERE}/acked.py", "check", URLS, f"{self.d}/acked"], env=self.env, capture_output=True, text=True)
        if c.returncode: bad.append(c.stdout + c.stderr[-500:])
        if ended < 20: bad.append(f"only {ended} workflows, so this shows nothing")
        kept = c.stdout.split(" ack")[0]
        if bad: keep(self.d)
        return bad, f"{ended} workflows, {unsure} signals and {maybe} steps unsure, {kept} acknowledged starts all there" if not bad else f"WRONG {bad}"


def keep(d=None):
    """Everything that could explain a failure."""
    to = f"{OUT}/evidence-{next(serial)}"
    os.makedirs(to)
    if d: subprocess.run(["cp", "-r", d, to])
    for i in ALL:
        with open(f"{to}/said{i}", "w") as f: f.write(on(i, f"tail -c 200000 {home(i)}/said") or "")


ms = lambda s: "never" if s is None else f"{1000 * s:.0f} ms"


def case(name, times, seconds, do, most=3.0):
    """`do(probe)` breaks something and mends it, and gives when it broke and who shouldn't be asked."""
    for k in range(times):
        settled()
        before, load, probe = term(), Load(seconds * SHORT + 6), Probe()
        time.sleep(2)
        led = leader()
        notes = do(probe, led) or {}
        caught = settled()
        load_bad, text = load.verdict()
        gap = probe.longest(probe.good[0][1])
        probe.end()
        took = notes.get("took")
        bad = load_bad + notes.get("bad", [])
        if most and "took" in notes and (took is None or took > most): bad.append(f"that took {ms(took)}")
        say(f"  {name} [{k + 1}/{times}]: machine {led} led;" + (f" something new after {ms(took)}," if "took" in notes else "") + f" longest gap {ms(gap)}, all caught up {ms(caught)} after it was mended, {term() - before:.0f} new terms; {text}" + ("" if not notes.get("bad") else f" WRONG {notes['bad']}"))
        for s in probe.stalls(): say("    nothing new", s)
        say("    clients that keep their connection:", open(f"{load.d}/put").read().strip())
        if bad: wrong.append(f"{name}: {bad}"); load_bad or keep()


pause = lambda s: time.sleep(s * SHORT)


def nothing(p, l): pause(60)


def killed(p, l):
    t = signal(l, "KILL")
    took = p.after(t); pause(3); start(l)
    return {"took": took}


def reset(p, l):
    t = lose_power(l)
    took = p.after(t); back(l)
    return {"took": took}


def all_reset(p, l):
    lose_power(*ALL)
    time.sleep(1 if LOCAL else 4)
    for i in ALL: back(i)
    up = time.monotonic(); leader(120)
    return {"bad": [] if p.after(up, 60) is not None else ["it doesn't start again"]}


def isolated(seconds):
    def do(p, l):
        others = [at(j) for j in (*ALL, 4) if j != l]
        cut(l, *[f"{w} {o}" for w in ("INPUT", "OUTPUT") for o in others])
        t = time.monotonic(); took = p.after(t); pause(seconds); heal(l)
        return {"took": took}
    return do


def one_way(way):
    def do(p, l):
        cut(l, *[f"{way} {at(j)}" for j in ALL if j != l])
        t = time.monotonic(); took = p.after(t); pause(8); heal(l)
        return {"took": took}
    return do


def no_pair(p, l):
    o, before = l % 3 + 1, term()
    cut(l, f"INPUT {at(o)}", f"OUTPUT {at(o)}")
    t = time.monotonic(); took = p.after(t); pause(15); n = term() - before; heal(l)
    return {"took": took, "bad": [f"{n:.0f} new terms in 15 s"] if n > 3 else []}


def alone(p, l):
    others = [j for j in ALL if j != l]
    for j in others: signal(j, "KILL")
    time.sleep(1)
    t = time.monotonic(); pause(8)
    got = sum(asked > t for asked, _ in p.good)
    start(others[0]); up = time.monotonic(); took = p.after(up); start(others[1])
    return {"took": took, "bad": [f"it acknowledged {got} alone"] if got else []}


def frozen(p, l):
    t = signal(l, "STOP"); took = p.after(t); pause(10); before = term(); signal(l, "CONT"); time.sleep(1)
    return {"took": took}


def chaos(p, l):
    end, done = time.monotonic() + 600 * SHORT, []
    # Without a network there's nothing to cut.
    ways = [killed, reset, frozen] + ([] if LOCAL else [isolated(5), one_way("INPUT"), one_way("OUTPUT"), no_pair])
    while time.monotonic() < end:
        do = dice.choice(ways); done.append(getattr(do, "__qualname__", "").split(".")[0])
        do(p, leader()); settled(); pause(dice.uniform(5, 20))
    say(f"  chaos, seed {SEED}: {' '.join(done)}")


def cut_off_longer(p, l): return isolated(60)(p, l)


def gaps(label):
    say(f"== what stalls, seed {SEED}")
    case("nothing broken", 1, 90, lambda p, l: pause(90), None)
    case("the leader loses power", 2, 60, reset)


def faults(label):
    few = 1 if label == "cities" else 3
    say(f"== faults, {label}, seed {SEED}")
    case("nothing broken", 1, 60, nothing)
    case("the leader's process is killed", 3 if few == 1 else 10, 8, killed)
    case("the leader loses power", 3, 40, reset)
    case("all three lose power at once", 3 if few == 1 else 5, 40, all_reset, None)
    if not LOCAL:
        case("the leader is cut off", few, 12, isolated(5))
        case("the leader is cut off for a minute", few, 65, cut_off_longer)
        case("nobody hears the leader", few, 14, one_way("OUTPUT"))
        case("the leader hears nobody", few, 14, one_way("INPUT"))
        case("the leader and one other don't reach each other", few, 20, no_pair)
    case("only one is left", few, 14, alone, 5)
    case("the leader freezes for 10 s", few, 16, frozen)
    case("trouble at random", 1, 620, chaos)


def install(i):
    """The same program as here."""
    if LOCAL: return
    with open(CLOT, "rb") as f:
        if on(i, "cat > /root/clot-server.new && chmod 755 /root/clot-server.new && mv /root/clot-server.new /root/clot-server", f.read()) is None: raise SystemExit(f"can't install on {i}")
    say(f"machine {i}:", (on(i, "sha256sum /root/clot-server | cut -c1-12; uname -r; nproc; findmnt -no FSTYPE,OPTIONS -T /var/lib") or "").replace("\n", " "))


def first(label):
    for i in ALL:
        began = time.monotonic()
        while on(i, "true", limit=5) is None:
            if time.monotonic() > began + 300: raise SystemExit(f"can't get into machine {i}")
            time.sleep(1)
        install(i)
    # From an earlier run, with other secrets.
    for i in ALL: on(i, f"kill -KILL $({pids(i)}); rm -rf {home(i)}")
    for i in ALL: start(i, "--first-time")
    say("cluster: machine", leader(), "leads, everyone has everything after", ms(settled()))


def check(label):
    """These checks have to be able to fail."""
    l = Load(3); time.sleep(4)
    bad, text = l.verdict()
    say("checks, nothing broken:", text)
    if bad: wrong.append(f"checks: {bad}")
    lines = open(f"{l.d}/effects").read().split("\n")
    with open(f"{l.d}/effects", "a") as f: f.write(lines[0] + "\n")
    with open(f"{l.d}/acked", "a") as f: f.write("never-there\n")
    n = int(re.search(r"began (\d+)", open(f"{l.d}/client.err").read())[1])
    twice = judge(l.d, n)[0]
    lost = subprocess.run([sys.executable, f"{HERE}/acked.py", "check", URLS, f"{l.d}/acked"], env=l.env, capture_output=True, text=True)
    say("checks, with a step done twice and one lost start planted:", "both noticed" if twice and lost.returncode else "NOT NOTICED")
    if not (twice and lost.returncode): wrong.append("the checks don't notice anything")


DISK = """python3 -c "
import os,time
f=os.open('/var/lib/clot/disktest',os.O_CREAT|os.O_WRONLY|os.O_APPEND); t=[]
for _ in range(1000): os.write(f,b'x'*300); a=time.perf_counter(); os.fdatasync(f); t.append(time.perf_counter()-a)
t.sort(); print(f'{t[500]*1000:.2f} {t[990]*1000:.2f}'); os.remove('/var/lib/clot/disktest')" """


def speed(label):
    say(f"== speed, {label}")
    if not LOCAL:
        for i in ALL: say(f"  machine {i}: a flush takes (typical, p99) {(on(i, DISK) or '?').strip()} ms; round trips", " ".join(f"to {j}: {(re.search(r'= [0-9.]+/([0-9.]+)/', on(i, f'ping -c 20 -i 0.05 -q {at(j)}') or '') or [0, '?'])[1]} ms" for j in (*ALL, 4) if j != i))
    settled()
    run = lambda *a: subprocess.run([sys.executable, f"{HERE}/speed.py", *a], env=ENV, capture_output=True, text=True, timeout=600)
    from_leader = leader()
    r = run("three", URLS); say(f"  three machines, {from_leader} leads:", r.stdout.strip() or r.stderr[-600:])
    if r.returncode: wrong.append(f"speed: {r.stderr[-300:]}"); return
    rate = int(re.search(r"([\d,]+) a second", r.stdout)[1].replace(",", "")) // 2
    p = subprocess.Popen([sys.executable, f"{HERE}/speed.py", "steady", URLS, str(rate), str(int(120 * SHORT))], env=ENV, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    broken = []
    time.sleep(6)
    for k in range(7 if SHORT == 1 else 2):
        l = leader()
        # The last time, the machine loses power.
        (lose_power if k == 6 or SHORT < 1 and k == 1 else lambda i: signal(i, "KILL"))(l); broken.append(time.time())
        time.sleep(2); back(l); settled(); pause(9)
    out, err = p.communicate(timeout=300)
    if p.returncode: say("  half that:", err[-600:]); wrong.append(f"steady: {err[-300:]}"); return
    d = json.loads(out)
    after = [min((e for s, e in d["done"] if s > t), default=None) for t in broken]
    took = [None if e is None else e - t for e, t in zip(after, broken)]
    say(f"  {rate:,} a second for {int(120 * SHORT)} s, with the leader killed {len(broken) - 1} times and losing power once: {d['asked']:,} asked, {d['asked'] - len(d['done'])} not done; new work done after {' '.join(ms(x) for x in took)}; slowest of all {ms(max(e - s for s, e in d['done']))}")
    if d["asked"] != len(d["done"]) or None in took or max(took) > 15: wrong.append("steady: not all done, or not in time")
    if label == "cities": return
    for i in ALL: signal(i, "TERM")
    time.sleep(1)
    on(1, f"cd {home(1)}; rm -rf single*; ulimit -n 65536; set -a; . /dev/stdin; set +a; setsid nohup {program(1)} --log {home(1)}/single --listen {at(1)}:7879 > single.said 2>&1 < /dev/null & sleep 1", f"CLOT_TOKEN={KEYS['CLOT_TOKEN']}\n".encode())
    r = run("one", f"http://{at(1)}:7879"); say("  one machine:", r.stdout.strip() or r.stderr[-600:])
    on(1, f"kill $(pgrep -f '^{program(1)} --log {home(1)}/single ')")
    for i in ALL: start(i)
    settled()


def move(i):
    """The machine is deleted from outside meanwhile, and an empty one comes with the same address."""
    def do(label):
        settled(); before, load, probe = term(), Load(SHORT * 420), Probe()
        time.sleep(2)
        if LOCAL: signal(i, "KILL"); on(i, f"rm -rf {home(i)}")
        else:
            say(f"READY to replace machine {i}")
            began = time.monotonic()
            while on(i, "test -e /root/clot-server", limit=5) is not None or on(i, "true", limit=5) is None:
                if time.monotonic() > began + 900: raise SystemExit(f"no new machine {i}")
                time.sleep(1)
            install(i)
        t = time.monotonic(); start(i, "--replace")
        while on(i, f"grep 'has everything now' {home(i)}/said") is None:
            if time.monotonic() > t + 300: raise SystemExit(f"machine {i} doesn't get its place")
            time.sleep(0.1)
        took = time.monotonic() - t; settled()
        say(f"  machine {i} has been replaced: it had everything {ms(took)} after it started, which was {on(i, f"du -sm {home(i)} | cut -f1").strip()} MB; longest gap {ms(probe.longest(probe.good[0][1]))}, {term() - before:.0f} new terms")
        probe.end()
        bad, text = load.verdict(900); say(f"  meanwhile: {text}")
        if bad: wrong.append(f"replacing {i}: {bad}")
    return do


PHASES = {"chaos": lambda label: case("trouble at random", 1, 620, chaos), "start": first, "gaps": gaps, "check": check, "faults": faults, "speed": speed, "move2": move(2), "move3": move(3)}
try:
    for p in sys.argv[3:]:
        name, _, label = p.partition(":")
        PHASES[name](label or "one place")
        say("PHASE", p, "done")
except BaseException as e:
    say("STOPPED:", type(e).__name__, e); wrong.append(str(e)); keep()
    if not isinstance(e, (SystemExit, KeyboardInterrupt)): import traceback; say(traceback.format_exc())
say("FINISHED:", "ok" if not wrong else f"{len(wrong)} WRONG: {wrong}")
