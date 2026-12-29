"""Breaks a cluster of three real servers in every way we could think of, and measures it. Runs on a fourth one.

    drive.py CLOT RESULTS PHASE...       # start, check, faults, speed, move2, move3; each with a label, like faults:cities
                                         # leaders: one engine against several, in new clusters. big: several on machine 1 alone
    ENGINES=3 drive.py ...               # each machine has three engines, and each of those has a leader of its own
    LOCAL=1 drive.py ...                 # tries this script itself, with everything on one computer and no network cuts

The machines are 10.77.0.11 to 13. This one needs to get into them as root with /root/id. It never needs to reach anything else.
"""
import collections, http.client, json, os, random, re, shlex, subprocess, sys, tempfile, threading, time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, ".."))
sys.path.insert(0, os.path.join(HERE, "../../sdk/python"))
from outcome import judge
from clot import _home_of

CLOT, OUT, LOCAL = os.path.abspath(sys.argv[1]), os.path.abspath(sys.argv[2]), bool(os.environ.get("LOCAL"))
SHORT = float(os.environ.get("SHORT", 1))  # shortens the waits, to try this script
ENGINES = int(os.environ.get("ENGINES", 1))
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
    args = f"{program(i)} --log {home(i)}/log --listen {at(i)}:7878 --member {i} --members {MEMBERS} --engines {ENGINES} {' '.join(flags)}"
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


def put(i, wait=0.5, why=None, engine=0):
    names = (f"probe-{SEED}-{next(serial)}" for _ in range(1000))
    name = next(n for n in names if ENGINES == 1 or _home_of(["workflows", n], None, ENGINES) == engine)
    code = ask(i, "PUT", f"/workflows/{name}?kind=seq&after=2592000", wait, why)[0]
    if code and code not in (200, 201) and why is not None: why.append(f"says {code}")
    return code in (200, 201)


def numbers(i): return {m[1]: float(m[2]) for m in re.finditer(r"^(clot_\S+) ([0-9.]+)$", ask(i, "GET", "/metrics")[1], re.M)}


def leader(limit=60, but=None, engine=0):
    end = time.monotonic() + limit
    while time.monotonic() < end:
        for i in ALL:
            if i != but and '"role":"leader"' in ask(i, "GET", f"/health?engine={engine}")[1] and put(i, engine=engine): return i
        time.sleep(0.02)
    raise SystemExit(f"nobody leads engine {engine} after {limit} s")


def leaders(limit=60): return [leader(limit, engine=e) for e in range(ENGINES)]


def number(m, name, engine, more=""):
    """One of `numbers`. With several engines, each has its own."""
    inside = ",".join(x for x in (f'engine="{engine}"' if ENGINES > 1 else "", more) if x)
    return m.get(name + (f"{{{inside}}}" if inside else ""))


def term():
    """Goes up by one or more whenever an engine gets another leader."""
    all = [numbers(i) for i in ALL]
    return sum(max(number(m, "clot_term", e) or 0 for m in all) for e in range(ENGINES))


# Entries. What's on its way to another city doesn't count, and that can be some dozens under load.
NEAR = 100


def settled(limit=120, home=False):
    """Waits until all three have everything. Gives how long that took. With `home`, also until each engine is led where it belongs."""
    began = time.monotonic()
    while time.monotonic() < began + limit:
        try: who = leaders(5)
        except SystemExit: continue
        near = True
        for e, l in enumerate(who):
            m = numbers(l)
            silent, behind = ({i: number(m, name, e, f'member="{i}"') for i in ALL if i != l} for name in ("clot_member_silent_seconds", "clot_member_behind"))
            near = near and all(x is not None and x < 0.5 for x in silent.values()) and all(x is not None and x <= NEAR for x in behind.values())
        if near and (not home or ENGINES == 1 or who == [e % 3 + 1 for e in range(ENGINES)]): return time.monotonic() - began
        time.sleep(0.02)
    say("  they don't catch up:", " ".join(f"{i}: {k}={v}" for i in ALL for k, v in sorted(numbers(i).items()) if "member" in k or "clot_term" in k))
    raise SystemExit("one of them doesn't catch up")


class Probe:
    """Asks one engine for something new all the time, to see when that works."""
    def __init__(self, engine=0):
        self.engine, self.good, self.failed, self.stop, self.began = engine, [], [], False, time.monotonic()
        self.t = threading.Thread(target=self.run, daemon=True)
        self.t.start()
    def run(self):
        i = self.engine % 3 + 1
        while not self.stop:
            t = time.monotonic()
            why = []
            if put(i, 0.5, why, self.engine): self.good.append((t, time.monotonic())); time.sleep(0.005)
            else: self.failed.append((t, f"machine {i} {why[0]}")); i = i % 3 + 1; time.sleep(0.002)
    def after(self, t, limit=90):
        """How long after `t` something was acknowledged that was asked for after `t`."""
        while time.monotonic() < t + limit:
            if self.good and self.good[-1][0] >= t: return min(got for asked, got in self.good if asked >= t) - t
            time.sleep(0.01)
        return None
    def longest(self):
        g = [got for _, got in self.good]
        return max((b - a for a, b in zip(g, g[1:])), default=0)
    def stalls(self, over=1.0):
        """Every time that nothing worked for longer than that, and why."""
        g, out = [got for _, got in self.good], []
        for a, b in zip(g, g[1:]):
            if b - a > over: out.append(f"engine {self.engine}, from {a - self.began:.1f} to {b - self.began:.1f} s ({', '.join(f'{n} x {w}' for w, n in collections.Counter(w for t, w in self.failed if a <= t <= b).most_common(5))})")
        return out


class Probes:
    """One for each engine. It only works again when all of them do."""
    def __init__(self): self.all = [Probe(e) for e in range(ENGINES)]
    def after(self, t, limit=90):
        took = [p.after(t, max(0.1, t + limit - time.monotonic())) for p in self.all]
        return None if None in took else max(took)
    def longest(self): return max(p.longest() for p in self.all)
    def stalls(self): return [s for p in self.all for s in p.stalls()]
    def since(self, t): return sum(asked > t for p in self.all for asked, _ in p.good)
    def end(self):
        for p in self.all: p.stop = True
        for p in self.all: p.t.join()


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
        before, load, probe = term(), Load(seconds * SHORT + 6), Probes()
        time.sleep(2)
        # With several engines, most machines lead something. So each gets its turn.
        who = leaders()
        led = who[k % ENGINES]
        notes = do(probe, led) or {}
        caught = settled()
        load_bad, text = load.verdict()
        gap = probe.longest()
        probe.end()
        took = notes.get("took")
        bad = load_bad + notes.get("bad", [])
        if most and "took" in notes and (took is None or took > most): bad.append(f"that took {ms(took)}")
        say(f"  {name} [{k + 1}/{times}]: machine {led} led{'' if ENGINES == 1 else f" engine {' and '.join(str(e) for e in range(ENGINES) if who[e] == led)}"};" + (f" something new after {ms(took)}," if "took" in notes else "") + f" longest gap {ms(gap)}, all caught up {ms(caught)} after it was mended, {term() - before:.0f} new terms; {text}" + ("" if not notes.get("bad") else f" WRONG {notes['bad']}"))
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
    up = time.monotonic(); leaders(120)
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
    return {"took": took, "bad": [f"{n:.0f} new terms in 15 s"] if n > 3 * ENGINES else []}


def alone(p, l):
    others = [j for j in ALL if j != l]
    for j in others: signal(j, "KILL")
    time.sleep(1)
    t = time.monotonic(); pause(8)
    got = p.since(t)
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
        do(p, leader(engine=dice.randrange(ENGINES))); settled(); pause(dice.uniform(5, 20))
    say(f"  chaos, seed {SEED}: {' '.join(done)}")


def cut_off_longer(p, l): return isolated(60)(p, l)


def gaps(label):
    say(f"== what stalls, seed {SEED}")
    case("nothing broken", 1, 90, lambda p, l: pause(90), None)
    case("the leader loses power", 2, 60, reset)


def faults(label):
    few = 1 if label in ("cities", "once each") else 3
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
    say(f"cluster with {ENGINES} engine{'s' * (ENGINES > 1)}: led by", " ".join(map(str, leaders())), "- everyone has everything after", ms(settled()))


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


# How busy a machine is for some seconds: all of it, clot, clot's busiest thread, and what other customers of the same computer took.
BUSY = """python3 -c "
import os,time
P='{pid}'
def look():
    c=list(map(int,open('/proc/stat').readline().split()[1:9])); t=dict()
    for x in os.listdir('/proc/'+P+'/task') if P else []:
        try: t[x]=sum(map(int,open('/proc/'+P+'/task/'+x+'/stat').read().rsplit(')',1)[1].split()[11:13]))
        except OSError: pass
    return time.time(),c,t
a=look(); time.sleep({seconds}); b=look(); s=b[0]-a[0]; z=[(y-x)/100/s for x,y in zip(a[1],b[1])]; d=[(b[2][x]-a[2].get(x,0))/100/s for x in b[2]]
print(f'{{sum(z)-z[3]-z[4]:.1f}} of {{os.cpu_count()}} cores'+(f', clot {{sum(d):.1f}}, its busiest thread {{max(d):.2f}}' if d else '')+(f', {{z[7]:.1f}} stolen' if z[7]>.05 else ''))" """


def busy(i, seconds, which=None):
    """The same for machine i, or for this one with 0."""
    pid = (on(i, which or pids(i)) or "").split("\n")[0] if i else ""
    command = BUSY.format(pid=pid, seconds=seconds)
    if i: return (on(i, command) or "?").strip()
    return subprocess.run(["bash", "-c", command], capture_output=True, text=True).stdout.strip()


def quick(urls, machines=ALL, which=None, **more):
    """Runs speed.py and says what it found, and how busy everyone was meanwhile. Gives the last rate."""
    env = {**ENV, "ENGINES": str(ENGINES), **({"NODES": "2", "PROCESSES": "2", "CLIENTS": "100", "SECONDS": "4"} if LOCAL else {"NODES": "5", "PROCESSES": "6", "CLIENTS": "200,800"}), **{k: str(v) for k, v in more.items()}}
    p = subprocess.Popen([sys.executable, f"{HERE}/speed.py", "quick", urls], env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    rate, looks, seconds = 0, [], int(env.get("SECONDS", 10))
    for line in p.stdout:
        if line.startswith("now"):
            time.sleep(1); looks = {}
            ts = [threading.Thread(target=lambda i: looks.__setitem__(i, busy(i, seconds - 2, which)), args=(i,)) for i in (*machines, 0)]
            for t in ts: t.start()
            continue
        say("   ", line.strip())
        if looks:
            for t in ts: t.join()
            for i, x in sorted(looks.items()): say(f"        {f'machine {i}' if i else 'the load, with its Node.js'}: {x}")
            looks = []
        if m := re.search(r"([\d,]+) a second", line): rate = int(m[1].replace(",", ""))
    err = p.stderr.read()
    if p.wait(): say("    ", err[-600:]); wrong.append(f"speed: {err[-300:]}")
    return rate


def distances():
    if LOCAL: return
    for i in ALL: say(f"  machine {i}: a flush takes (typical, p99) {(on(i, DISK) or '?').strip()} ms; round trips", " ".join(f"to {j}: {(re.search(r'= [0-9.]+/([0-9.]+)/', on(i, f'ping -c 20 -i 0.05 -q {at(j)}') or '') or [0, '?'])[1]} ms" for j in (*ALL, 4) if j != i))


def fresh(engines):
    """A new cluster on the same machines."""
    global ENGINES
    for i in ALL: on(i, f"kill -KILL $({pids(i)}); sleep 0.2; rm -rf {home(i)}")
    ENGINES = engines
    for i in ALL: start(i, "--first-time")
    settled(home=True)


def one_or_several(label):
    """What several leaders bring, with nothing broken. One and three take turns, because a rented machine isn't always as fast."""
    global ENGINES
    given = ENGINES
    say("== one leader or several")
    distances()
    rounds = [(e, 3) for k in range(1 if LOCAL else 3) for e in ((1, 3) if k % 2 == 0 else (3, 1))] + [(1, 10), (3, 10)] + ([] if LOCAL else [(6, 3)])
    for e, steps in rounds:
        fresh(e)
        say(f"  {e} engine{'s' * (e > 1)}, led by {' '.join(map(str, leaders()))}, {steps} steps each:")
        before, who = term(), leaders()
        quick(URLS, STEPS=steps)
        if term() != before or leaders() != who: say("    NOT COUNTING: the leaders changed meanwhile, now", " ".join(map(str, leaders())))
    fresh(given)


def most(label):
    """As much as they can do: more and more clients, 950 for each engine at most, because it doesn't take more than 1000."""
    global ENGINES
    given = ENGINES
    say("== one leader or several, with more and more clients")
    for e in (1, 3) if LOCAL else (1, 3, 3, 1):
        fresh(e)
        say(f"  {e} engine{'s' * (e > 1)}, led by {' '.join(map(str, leaders()))}:")
        before, who = term(), leaders()
        quick(URLS, PINNED=1, **({} if LOCAL else {"NODES": 8, "PROCESSES": 10, "SECONDS": 8}), CLIENTS=",".join(str(n * (1 if LOCAL else 10)) for n in ((45, 95) if e == 1 else (45, 95, 190, 285)) if not LOCAL or n < 99))
        if term() != before or leaders() != who: say("    NOT COUNTING: the leaders changed meanwhile, now", " ".join(map(str, leaders())))
    fresh(given)


def big(label):
    """One machine for everything but the load: clot and its Node.js. With one engine and with several."""
    global ENGINES
    given = ENGINES
    if not LOCAL:
        say("READY for a bigger machine 1")
        began = time.monotonic()
        while on(1, "test -e /root/clot-server", limit=5) is not None or on(1, "true", limit=5) is None:
            if time.monotonic() > began + 900: raise SystemExit("no bigger machine")
            time.sleep(1)
        install(1)
        tar = subprocess.run("tar cz -C /root --exclude=.git --exclude=.blood node-v22.24.0-linux-x64 clot", shell=True, capture_output=True).stdout
        if on(1, "tar xz -C /root", tar, 300) is None: raise SystemExit("can't copy Node.js")
    say("== several engines on one bigger machine")
    top = "/root/clot" if not LOCAL else os.path.abspath(f"{HERE}/../..")
    node = "node" if LOCAL else "/root/node-v22.24.0-linux-x64/bin/node"
    which = PIDS.format(program=program(1), home=f"{home(1)}-big")
    for e, workers in [(1, 2), (2, 2)] if LOCAL else [(1, 8), (4, 8), (2, 8), (8, 8), (4, 8), (1, 8), (1, 4), (4, 4)]:
        ENGINES = e
        on(1, f"kill -KILL $({which}); sleep 0.2; rm -rf {home(1)}-big; mkdir -p {home(1)}-big; ulimit -n 65536; set -a; . /dev/stdin; set +a; setsid nohup {program(1)} --log {home(1)}-big/log --listen {at(1)}:7879 --engines {e} --workers {workers} -- {node} {top}/bench/app.ts > {home(1)}-big/said 2>&1 < /dev/null & sleep 2", f"CLOT_TOKEN={KEYS['CLOT_TOKEN']}\n".encode())
        say(f"  {e} engine{'s' * (e > 1)}, {workers} processes of Node.js on the same machine:")
        quick(f"http://{at(1)}:7879", (1,), which, NODES=0, PINNED=1, **({} if LOCAL else {"PROCESSES": 12, "SECONDS": 8, "CLIENTS": ",".join(str(950 * k) for k in (1, 2, 4) if k <= e)}))
    on(1, f"kill -KILL $({which})")
    ENGINES = given


def speed(label):
    say(f"== speed, {label}, {ENGINES} engine{'s' * (ENGINES > 1)}")
    distances()
    settled(home=True)
    say("  three machines, led by", " ".join(map(str, leaders())))
    rate = quick(URLS) // 2
    if not rate: return
    p = subprocess.Popen([sys.executable, f"{HERE}/speed.py", "steady", URLS, str(rate), str(int(120 * SHORT))], env={**ENV, "ENGINES": str(ENGINES), **({} if LOCAL else {"NODES": "5", "PROCESSES": "6"})}, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    broken = []
    time.sleep(6)
    for k in range(7 if SHORT == 1 else 2):
        who = leaders(); l = who[k % ENGINES]
        # The last time, the machine loses power.
        t = (lose_power if k == 6 or SHORT < 1 and k == 1 else lambda i: signal(i, "KILL"))(l)
        broken.append((time.time(), {e for e in range(ENGINES) if who[e] == l}))
        time.sleep(2); back(l); settled(); pause(9)
    out, err = p.communicate(timeout=300)
    if p.returncode: say("  half that:", err[-600:]); wrong.append(f"steady: {err[-300:]}"); return
    d = json.loads(out)
    # Only what the broken machine led. The others just go on.
    after = [min((e for s, e, its in d["done"] if s > t and its in led), default=None) for t, led in broken]
    took = [None if e is None else e - t for e, (t, _) in zip(after, broken)]
    say(f"  {rate:,} a second for {int(120 * SHORT)} s, with a leader killed {len(broken) - 1} times and losing power once: {d['asked']:,} asked, {d['asked'] - len(d['done'])} not done; new work done after {' '.join(ms(x) for x in took)}; slowest of all {ms(max(e - s for s, e, _ in d['done']))}")
    if d["asked"] != len(d["done"]) or None in took or max(took) > 15: wrong.append("steady: not all done, or not in time")


def move(i):
    """The machine is deleted from outside meanwhile, and an empty one comes with the same address."""
    def do(label):
        settled(); before, load, probe = term(), Load(SHORT * 420), Probes()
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
        while on(i, f"test $(grep -c 'has everything now' {home(i)}/said) -ge {ENGINES}") is None:
            if time.monotonic() > t + 300: raise SystemExit(f"machine {i} doesn't get its place")
            time.sleep(0.1)
        took = time.monotonic() - t; settled()
        say(f"  machine {i} has been replaced: it had everything {ms(took)} after it started, which was {on(i, f"du -sm {home(i)} | cut -f1").strip()} MB; longest gap {ms(probe.longest())}, {term() - before:.0f} new terms")
        probe.end()
        bad, text = load.verdict(900); say(f"  meanwhile: {text}")
        if bad: wrong.append(f"replacing {i}: {bad}")
    return do


PHASES = {"chaos": lambda label: case("trouble at random", 1, 620, chaos), "start": first, "gaps": gaps, "check": check, "faults": faults, "speed": speed, "leaders": one_or_several, "most": most, "big": big, "move2": move(2), "move3": move(3)}
try:
    for p in sys.argv[3:]:
        name, _, label = p.partition(":")
        PHASES[name](label or "one place")
        say("PHASE", p, "done")
except BaseException as e:
    say("STOPPED:", type(e).__name__, e); wrong.append(str(e)); keep()
    if not isinstance(e, (SystemExit, KeyboardInterrupt)): import traceback; say(traceback.format_exc())
say("FINISHED:", "ok" if not wrong else f"{len(wrong)} WRONG: {wrong}")
