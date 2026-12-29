"""A cluster whose machines really have a network between them, which gets slow, loses packets and is cut.

    network_check.py CLOT [COUNT] [SEED] [ONLY]      # needs root: it makes four network namespaces

Each machine has its own network stack, and the kernel's own TCP. This program is the router between them. So a cut link
is silence, as in real life, and no connection hears that it's broken. With ENGINES=3, each machine has three engines, and
each of those has its own leader. It only works again once all of them do.
"""
import asyncio, ctypes, fcntl, heapq, http.client, json, os, random, select, shutil, struct, subprocess, sys, tempfile, threading, time

from outcome import judge

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "../sdk/python"))
from clot import _home_of

ENGINES = int(os.environ.get("ENGINES", 1))
CLOT, COUNT = os.path.abspath(sys.argv[1]), int(sys.argv[2]) if len(sys.argv) > 2 else 1500
SEED = int(sys.argv[3]) if len(sys.argv) > 3 else random.randrange(10**6)
ONLY = sys.argv[4] if len(sys.argv) > 4 else ""
ALL, NET = (1, 2, 3), f"clot{os.getpid()}n"
# Each run has its own addresses, so that several can run at once.
PART = os.getpid() % 200 + 20
at = lambda i: f"10.{PART}.0.{i}"
LIBC = ctypes.CDLL(None, use_errno=True)
run = lambda *a: subprocess.run(a, check=True)
env = {k: v for k, v in os.environ.items() if "proxy" not in k.lower()} | {"CLOT_SECRET": "a secret for the test", "CLOT_TOKEN": "a token for the test"}


home = os.open("/proc/thread-self/ns/net", os.O_RDONLY)


def enter(i):
    """This thread's network is that of machine i from here on, or with 0, the one it started with."""
    fd = os.open(f"/run/netns/{NET}{i}", os.O_RDONLY) if i else home
    if LIBC.setns(fd, 0x40000000): raise OSError(ctypes.get_errno(), "setns")
    if i: os.close(fd)


class Router(threading.Thread):
    """Carries every packet between the four, late, or not at all."""

    def __init__(self):
        super().__init__(daemon=True)
        self.delay, self.jitter, self.loss, self.cut, self.count, self.lost, self.last = 0, 0, 0, set(), 0, 0, {}
        self.dice, self.taps = random.Random(SEED), {}
        for i in (*ALL, 4):
            run("ip", "netns", "add", f"{NET}{i}")
            enter(i)
            fd = os.open("/dev/net/tun", os.O_RDWR | os.O_NONBLOCK)
            fcntl.ioctl(fd, 0x400454CA, struct.pack("16sH22x", b"net0", 0x1001))
            for c in (f"addr add {at(i)}/24 dev net0", "link set net0 up", "link set lo up"): run("ip", *c.split())
            enter(0)
            self.taps[i] = fd

    def run(self):
        late, n = [], 0
        while True:
            wait = max(0, late[0][0] - time.monotonic()) if late else 0.1
            for fd in select.select(list(self.taps.values()), [], [], wait)[0]:
                for _ in range(64):
                    try: b = os.read(fd, 65536)
                    except BlockingIOError: break
                    if b[0] >> 4 != 4: continue
                    a, z = b[15], b[19]
                    if (a, z) in self.cut or z not in self.taps or self.dice.random() < self.loss: self.lost += 1; continue
                    # A reset says that nobody knows this connection any more. It's only sent once, so losing one has to be fine.
                    if b[9] == 6 and b[(b[0] & 15) * 4 + 13] & 4 and self.dice.random() < 0.5: self.lost += 1; continue
                    n += 1
                    self.count += 1
                    # Packets stay in order, as they mostly do.
                    when = self.last[a, z] = max(self.last.get((a, z), 0), time.monotonic() + self.delay + self.dice.random() * self.jitter)
                    heapq.heappush(late, (when, n, z, b))
            now = time.monotonic()
            while late and late[0][0] <= now:
                _, _, z, b = heapq.heappop(late)
                try: os.write(self.taps[z], b)
                except OSError: self.lost += 1


def inside(i, *command, **more): return subprocess.Popen(["ip", "netns", "exec", f"{NET}{i}", *command], env=env | {"EFFECTS": f"{d}/effects"}, **more)


def machine(i, new=False):
    members = ",".join(f"{at(j)}:7979=http://{at(j)}:7878" for j in ALL)
    return inside(i, CLOT, "--member", str(i), "--members", members, *(["--first-time"] if new else []), "--log", f"{d}/{i}.log", "--listen", f"{at(i)}:7878", "--engines", str(ENGINES), stdout=open(f"{d}/{i}.out", "a"), stderr=subprocess.STDOUT)


def leader(engine=0):
    mine = "clot: leads now, in term" if ENGINES == 1 else f"clot: engine {engine}: leads now, in term"
    terms = [(int(l.split()[-1]), i) for i in ALL for l in open(f"{d}/{i}.out") if l.startswith(mine)]
    return max(terms)[1] if terms else None


names = iter(range(10**9))


def put(i, wait=2.0, engine=0):
    """Starts something at machine i, for this engine. True if it's acknowledged."""
    name = next(x for x in (f"told{n}" for n in names) if _home_of(["workflows", x], None, ENGINES) == engine)
    try:
        c = http.client.HTTPConnection(at(i), 7878, timeout=wait)
        c.request("PUT", f"/workflows/{name}?kind=nap&after=2592000", headers={"Authorization": f"Bearer {env['CLOT_TOKEN']}"})
        return c.getresponse().status in (200, 201)
    except OSError: return False
    except http.client.HTTPException: return False
    finally: c.close()


def until_led(limit, but=None):
    began, left = time.monotonic(), set(range(ENGINES))
    while time.monotonic() < began + limit:
        for i in ALL:
            if i != but: left -= {g for g in left if put(i, 0.5, g)}
        if not left: return time.monotonic() - began
        time.sleep(0.01)
    sys.exit(f"seed {SEED}: nobody leads after {limit} s\n" + "".join(open(f"{d}/{i}.out").read()[-600:] for i in ALL))


def in_turn():
    """Until each engine is led by the machine whose turn it is."""
    until = time.monotonic() + 40
    while ENGINES > 1 and any(leader(g) != g % 3 + 1 for g in range(ENGINES)):
        if time.monotonic() > until: sys.exit(f"seed {SEED}: the machines don't take turns: {[leader(g) for g in range(ENGINES)]}")
        time.sleep(0.05)


def median(v): return sorted(v)[len(v) // 2]


def main():
    ms = lambda v: f"{1000 * v:.0f} ms"
    procs = {i: machine(i, True) for i in ALL}
    helpers = [inside(4, sys.executable, f"{HERE}/api.py", "far", ",".join(f"http://{at(i)}:7878" for i in ALL), "2", stdout=open(f"{d}/helpers", "a"), stderr=subprocess.STDOUT) for _ in range(2)]
    # This thread is the client's machine. Everything else here doesn't use the network.
    enter(4)
    bad = []
    try:
        until_led(20)
        for what, delay, jitter, loss in [("the same building", 0.0002, 0.0001, 0), ("across a city", 0.001, 0.001, 0), ("across a country", 0.015, 0.003, 0), ("one packet in 100 lost", 0.001, 0.001, 0.01), ("one in 20 lost", 0.001, 0.001, 0.05)]:
            if ONLY and ONLY not in what: continue
            net.delay, net.jitter, net.loss = delay, jitter, loss
            until_led(20)
            in_turn()
            until_led(20)
            before, times, began = leaders(), [], time.monotonic()
            while time.monotonic() < began + 5:
                t = time.monotonic()
                if put(leader()): times.append(time.monotonic() - t)
            changed = leaders() - before
            print(f"{what}: acknowledged after {ms(median(times))}, slowest {ms(max(times))}, {changed} new leaders", flush=True)
            if changed and loss < 0.05: bad.append(f"{what}: the leader changed {changed} times for nothing")
        net.delay, net.jitter, net.loss = 0.001, 0.001, 0
        time.sleep(1)
        both = lambda i: {(i, j) for j in (*ALL, 4)} | {(j, i) for j in (*ALL, 4)}
        for what, how, long in [
            ("the leader is killed", None, 1), ("the leader is cut off", both, 4), ("cut off for longer", both, 25),
            ("nobody hears the leader", lambda i: {(i, j) for j in ALL}, 4), ("the leader hears nobody", lambda i: {(j, i) for j in ALL}, 4),
            ("the leader and one other don't reach each other", lambda i: {(i, i % 3 + 1), (i % 3 + 1, i)}, 6),
        ]:
            if ONLY and ONLY not in what: continue
            until_led(20)
            in_turn()
            i, before = leader(), leaders()
            if how is None:
                procs[i].kill(); procs[i].wait()
                subprocess.run(["pkill", "-9", "-f", f"{d}/{i}.log"])
            else: net.cut = how(i)
            began = time.monotonic()
            one_way = what.startswith("the leader and one")
            took = until_led(20, None if one_way else i)
            time.sleep(max(0, began + long - time.monotonic()))
            during = leaders() - before
            if how is None: procs[i] = machine(i)
            net.cut = set()
            healed = time.monotonic()
            # It's back once it has what the others have.
            while behind(i) and time.monotonic() < healed + 60: time.sleep(0.02)
            back = time.monotonic() - healed
            time.sleep(0.5)
            print(f"{what}: works again after {ms(took)}, {during} new leaders meanwhile. Afterwards, that machine has everything after {ms(back)}", flush=True)
            if took > 3 or back > 5: bad.append(f"{what}: that took too long")
            if during > 3 * ENGINES: bad.append(f"{what}: {during} leaders")
        if not ONLY or ONLY == "all": bad += all_at_once()
        for i in ALL:
            if procs[i].poll() is not None: bad.append(f"machine {i} ended by itself: {open(f'{d}/{i}.out').read()[-300:]}")
    finally:
        for p in [*procs.values(), *helpers]: p.kill()
    print(f"seed {SEED}, {ENGINES} engines, {net.count} packets, {net.lost} lost:", "ok" if not bad else f"WRONG {bad}")
    return bool(bad)


def leaders(): return sum("leads now" in l for i in ALL for l in open(f"{d}/{i}.out"))


def behind(i):
    """Whether a leader has something that machine i hasn't. Or nobody leads."""
    return any(lacks(i, g) for g in range(ENGINES))


def lacks(i, engine):
    l = leader(engine)
    if l == i: return not put(i, 0.5, engine)
    its = f'member="{i}"' if ENGINES == 1 else f'engine="{engine}",member="{i}"'
    try:
        c = http.client.HTTPConnection(at(l), 7878, timeout=1)
        c.request("GET", "/metrics", headers={"Authorization": f"Bearer {env['CLOT_TOKEN']}"})
        text = c.getresponse().read().decode()
        silent = [float(x.split()[-1]) for x in text.splitlines() if x.startswith("clot_member_silent_seconds{" + its)]
        gap = [float(x.split()[-1]) for x in text.splitlines() if x.startswith("clot_member_behind{" + its)]
        return not silent or silent[0] > 0.5 or gap[0] > 3
    except (OSError, http.client.HTTPException): return True


def all_at_once():
    """Workflows, while links are cut and packets get lost."""
    client = inside(4, sys.executable, f"{HERE}/api.py", "client", ",".join(f"http://{at(i)}:7878" for i in ALL), str(COUNT), stdout=open(f"{d}/out", "w"), stderr=open(f"{d}/client.err", "w"))
    dice, began, cuts = random.Random(SEED), time.monotonic(), 0
    pairs = [(a, b) for a in ALL for b in ALL if a != b]
    while client.poll() is None and time.monotonic() < began + 120:
        if time.monotonic() < began + 30:
            i = dice.choice(ALL)
            net.loss = dice.choice([0, 0, 0.01, 0.05])
            net.cut = dice.choice([{p for p in pairs if i in p}, {p for p in pairs if p[0] == i}, {p for p in pairs if p[1] == i}, {dice.choice(pairs)}, set(dice.sample(pairs, 3))])
            cuts += 1
            time.sleep(dice.uniform(0.1, 2.5))
        net.cut, net.loss = set(), 0
        time.sleep(dice.uniform(0.1, 1.5))
    if client.poll() != 0: return [f"the client {'failed' if client.poll() else 'hangs'}: {open(f'{d}/client.err').read()[-500:]}"]
    if not os.path.exists(f"{d}/effects"): return [f"no workflow ran: " + open(f"{d}/helpers").read()[-500:] + open(f"{d}/client.err").read()[-500:]]
    wrong, ended, unsure, maybe = judge(d, COUNT)
    print(f"{ended} workflows while links were cut {cuts} times, in {time.monotonic() - began:.0f} s, {unsure} signals and {maybe} effects unsure", flush=True)
    if wrong:
        wrong.append(open(f"{d}/client.err").read()[-1500:])
        if os.environ.get("KEEP"): shutil.copytree(d, f"{os.environ['KEEP']}/{SEED}", dirs_exist_ok=True)
    return wrong[:5]


with tempfile.TemporaryDirectory() as d:
    net = Router()
    net.start()
    try: failed = main()
    finally:
        enter(0)
        for i in (*ALL, 4): subprocess.run(["ip", "netns", "del", f"{NET}{i}"])
sys.exit(failed)
