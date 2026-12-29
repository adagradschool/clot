"""A cluster of three, while its machines are killed, frozen, and cut off from each other.

    cluster_check.py CLOT CLIENT WORKER [COUNT] [SECONDS] [SEED]      # each is python, typescript or bun

The machines reach each other through relays in this program, so any direction can be cut. Meanwhile, others keep asking
every machine about something that was just acknowledged. None may say that it doesn't know it, however long it was away.

With ENGINES=3, each machine has three engines, and each of those has its own leader.

With REPLACE=1, machines also lose their disk, and new ones come for them. Sometimes the old one comes back after all.
"""
import asyncio, collections, ctypes, os, random, shutil, signal, socket, subprocess, sys, tempfile, time

from outcome import judge

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "../sdk/python"))
from clot import _home_of

HERE = os.path.dirname(os.path.abspath(__file__))
CLOT, CLIENT, WORKER = os.path.abspath(sys.argv[1]), sys.argv[2], sys.argv[3]
COUNT, SECONDS, SEED = (int(sys.argv[i]) if len(sys.argv) > i else x for i, x in ((4, 1500), (5, 25), (6, random.randrange(10**6))))
RUN = {"python": [sys.executable, f"{HERE}/api.py"], "typescript": ["node", f"{HERE}/api.ts"], "bun": ["bun", f"{HERE}/api.ts"]}
ALL = (1, 2, 3)
dice = random.Random(SEED)
REPLACE = os.environ.get("REPLACE") == "1"
carried = [0, 0]
ENGINES = int(os.environ.get("ENGINES", 1))


LIBC = ctypes.CDLL(None, use_errno=True)
SEIZE, INTERRUPT, DETACH, WALL = 0x4206, 0x4207, 17, 0x40000000


def trace(what, pid):
    if LIBC.ptrace(ctypes.c_long(what), ctypes.c_long(pid), ctypes.c_void_p(), ctypes.c_void_p()): raise OSError(ctypes.get_errno(), "ptrace")


def keepers(pid, port):
    """The threads that talk to the other machines, one for each engine: those that wait for connections to `port`."""
    lines = [l.split() for l in open(f"/proc/{pid}/net/tcp")][1:]
    door, = [l[9] for l in lines if l[1].endswith(f":{port:04X}") and l[3] == "0A"]
    ours, = [f for f in os.listdir(f"/proc/{pid}/fd") if os.readlink(f"/proc/{pid}/fd/{f}") == f"socket:[{door}]"]
    found, until = set(), time.time() + 5
    while len(found) < ENGINES:
        if time.time() > until: raise SystemExit(f"only {len(found)} threads talk to the other machines")
        for t in os.listdir(f"/proc/{pid}/task"):
            call = open(f"/proc/{pid}/task/{t}/syscall").read().split()
            # One that's busy says nothing. An epoll says what it waits for.
            if len(call) < 3: continue
            try: waits = open(f"/proc/{pid}/fdinfo/{int(call[1], 16)}").read()
            except (OSError, ValueError): continue
            if f"tfd: {int(ours):8d}" in waits: found.add(int(t))
    return sorted(found)


def ports(n):
    taken = [socket.socket() for _ in range(n)]
    for s in taken: s.bind(("127.0.0.1", 0))
    got = [s.getsockname()[1] for s in taken]
    for s in taken: s.close()
    return got


class Relay:
    """Carries what one machine says to another. While it's cut, everything stops where it is, as if packets got lost."""

    def __init__(self, to):
        self.to, self.open = to, asyncio.Event()
        self.open.set()

    async def start(self, port):
        self.server = await asyncio.start_server(self.meet, "127.0.0.1", port)

    async def meet(self, r, w):
        try:
            await self.open.wait()
            r2, w2 = await asyncio.open_connection("127.0.0.1", self.to)
        except OSError:
            return w.close()
        await asyncio.gather(self.carry(r, w2), self.carry(r2, w))

    async def carry(self, r, w):
        try:
            while data := await r.read(65536):
                carried[0] += len(data)
                if b"told" in data or b"nothing" in data or b"only for this" in data: carried[1] += 1
                await self.open.wait()
                w.write(data)
                await w.drain()
        except OSError:
            pass
        w.close()


async def main(d):
    peer, web = dict(zip(ALL, ports(3))), dict(zip(ALL, ports(3)))
    pairs = [(a, b) for a in ALL for b in ALL if a != b]
    way = dict(zip(pairs, ports(6)))
    relays = {(a, b): Relay(peer[b]) for a, b in pairs}
    for x in pairs: await relays[x].start(way[x])
    env = {k: v for k, v in os.environ.items() if "proxy" not in k.lower()} | {"EFFECTS": f"{d}/effects", "CLOT_SECRET": "only for this check"}
    urls = ",".join(f"http://127.0.0.1:{web[i]}" for i in ALL)
    logs = {i: open(f"{d}/{i}.out", "a") for i in ALL}

    disk = {i: f"{d}/{i}.log" for i in ALL}
    moves, waits = [], []

    def machine(i, new=False, replace=False):
        everyone = ",".join(f"127.0.0.1:{peer[j] if j == i else way[i, j]}=http://127.0.0.1:{web[j]}" for j in ALL)
        return subprocess.Popen([CLOT, "--member", str(i), "--members", everyone, *(["--first-time"] if new else ["--replace"] if replace else []), "--log", disk[i], "--listen", f"127.0.0.1:{web[i]}", "--engines", str(ENGINES)], env=env, stdout=logs[i], stderr=logs[i])

    helper = lambda: subprocess.Popen([*RUN[WORKER], "far", urls, "2"], env=env, stdout=open(f"{d}/helpers", "a"), stderr=subprocess.STDOUT)
    procs, helpers = {i: machine(i, True) for i in ALL}, [helper(), helper()]
    did, began, tasks = collections.Counter(), time.time(), set()
    busy = set()

    def stall(i):
        """Only the threads that talk to the other machines. The engines still answer, and don't know."""
        them = keepers(procs[i].pid, peer[i])
        for t in them:
            trace(SEIZE, t)
            trace(INTERRUPT, t)
            os.waitpid(t, WALL)
        return them

    def release(them):
        for t in them: trace(DETACH, t)

    def said(i, what, since=0): return open(f"{d}/{i}.out").read()[since:].count(what) >= ENGINES

    async def swap(i):
        """Machine i is lost, and a new one gets its place. If the old one still works at first, the new one has to wait."""
        busy.add(i)
        n = len(moves)
        old_disk, old, early = disk[i], procs[i], n % 2 == 1
        size = os.path.getsize(f"{d}/{i}.out")
        if not early:
            old.kill()
            old.wait()
        disk[i] = f"{d}/{i}.{n}.log"
        # Half of them come at another address, and the others have to find out.
        elsewhere = early or n % 4 == 2
        if elsewhere: peer[i], = ports(1)
        if early:
            keep, web[i] = web[i], ports(1)[0]
            procs[i] = machine(i, replace=True)
            await asyncio.sleep(12)
            if "has everything now" in open(f"{d}/{i}.out").read()[size:]: sys.exit(f"seed {SEED}: machine {i} was replaced while it worked\n{says()}")
            old.kill()
            old.wait()
            web[i], new = keep, procs[i]
            new.kill()
            new.wait()
            procs[i] = machine(i, replace=True)
        else:
            procs[i] = machine(i, replace=True)
            for a in ALL:
                if a != i and not elsewhere: relays[a, i].to = peer[i]
        gone, until = time.time(), time.time() + 45
        waits.append(i)
        while not said(i, "has everything now", size):
            if time.time() > until: sys.exit(f"seed {SEED}: machine {i} doesn't get its place\n{says()}")
            if procs[i].poll() is not None: sys.exit(f"seed {SEED}: the new machine {i} ended\n{says()}")
            await asyncio.sleep(0.05)
        moves.append(time.time() - gone)
        waits.clear()
        did["swap"] += 1
        # The old one comes back. It may still think that it leads.
        port, w = ports(2)
        everyone = ",".join(f"127.0.0.1:{port if j == i else way[i, j]}=http://127.0.0.1:{web[j]}" for j in ALL)
        old_one = lambda *more: subprocess.Popen([CLOT, "--member", str(i), "--members", everyone, "--log", old_disk, "--listen", f"127.0.0.1:{w}", "--engines", str(ENGINES), *more], env=env, stderr=subprocess.PIPE, text=True)
        for more in ([], ["--replace"]):
            back = old_one(*more)
            until = time.time() + 40
            while back.poll() is None and time.time() < until: await asyncio.sleep(0.05)
            back.kill()
            heard = back.stderr.read()
            if "place in the cluster now" not in heard: sys.exit(f"seed {SEED}: the old machine {i} came back {more}\n{heard}\n{says()}")
            # It has to know that by itself from now on, also if it can't ask anyone.
            if not any(os.path.exists(old_disk + g + ".replaced") for g in ["", *(f".{g}" for g in range(1, ENGINES))]): sys.exit(f"seed {SEED}: the old machine {i} has forgotten that it was replaced")
        busy.discard(i)

    async def swaps():
        while time.time() < began + SECONDS - 20:
            await asyncio.sleep(dice.uniform(0.5, 2))
            i = l if len(moves) % 2 == 0 and (l := leader()) else dice.choice(ALL)
            if i not in busy: await swap(i)

    async def trouble():
        what = dice.choice(["kill", "kill", "freeze", "daze", "daze", "cut", "alone", "all", "worker"])
        i = dice.choice(ALL)
        # Usually whoever leads, because that's when it matters.
        if dice.random() < 0.6 and (l := leader()): i = l
        long = dice.uniform(0.05, 2.5)
        # Only a leader that lasts for ten seconds knows that a machine is gone.
        if waits: what, long = dice.choice(["cut", "worker", "freeze"]), long / 25
        if what in ("kill", "freeze", "daze"):
            if i in busy: return
            busy.add(i)
            if what == "kill":
                procs[i].kill()
                procs[i].wait()
            elif what == "freeze": procs[i].send_signal(signal.SIGSTOP)
            else: them = stall(i)
            did[what] += 1
            await asyncio.sleep(long)
            if what == "kill": procs[i] = machine(i)
            elif what == "freeze": procs[i].send_signal(signal.SIGCONT)
            else: release(them)
            busy.discard(i)
        elif what == "all":
            if busy or REPLACE: return
            busy.update(ALL)
            for j in ALL: procs[j].kill()
            for j in ALL: procs[j].wait()
            did[what] += 1
            for j in ALL: procs[j] = machine(j)
            busy.clear()
        elif what == "worker":
            j = dice.randrange(2)
            helpers[j].kill()
            helpers[j].wait()
            did[what] += 1
            helpers[j] = helper()
        else:
            mine = [dice.choice(pairs)] if what == "cut" else [p for p in pairs if i in p]
            did[what] += 1
            for p in mine: relays[p].open.clear()
            await asyncio.sleep(long)
            for p in mine: relays[p].open.set()

    async def ask(link, i, method, path):
        """The status, or None. `link` keeps the connection."""
        try:
            if not link: link += await asyncio.open_connection("127.0.0.1", web[i])
            link[1].write(f"{method} {path} HTTP/1.1\r\nHost: localhost\r\nContent-Length: 0\r\n\r\n".encode())
            head = (await asyncio.wait_for(link[0].readuntil(b"\r\n\r\n"), 8)).decode().lower()
            await link[0].readexactly(int(head.split("content-length:")[1].split("\r\n")[0]))
            return int(head.split()[1])
        except (OSError, EOFError, asyncio.TimeoutError):
            if link: link[1].close()
            link.clear()

    newest, old, asked = 0, [], collections.Counter()

    async def tell():
        nonlocal newest
        links, n = {i: [] for i in ALL}, 0
        while True:
            n += 1
            while not any([await ask(links[i], i, "PUT", f"/workflows/told{n}?kind=nap&after=2592000") in (200, 201) for i in ALL if i not in busy]): await asyncio.sleep(0.02)
            newest = n
            await asyncio.sleep(0.02)

    async def doubt(i):
        link, mine = [], random.Random(f"{SEED} {i}")
        while True:
            await asyncio.sleep(mine.uniform(0, 1.5))
            if n := newest:
                got = await ask(link, i, "GET", f"/workflows/told{n}")
                asked[got] += 1
                if got == 404: old.append(f"machine {i} didn't know told{n}")

    def leader(engine=None):
        if engine is None: engine = dice.randrange(ENGINES)
        mine = "clot: leads now" if ENGINES == 1 else f"clot: engine {engine}: leads now"
        terms = [(int(l.split()[-1]), i) for i in ALL for l in open(f"{d}/{i}.out") if l.startswith(mine)]
        return max(terms)[1] if terms else None

    open(f"{d}/client.err", "w").close()
    says = lambda: "\n".join(f"-- {x}: {open(f'{d}/{x}').read()[-700:]}" for x in ("1.out", "2.out", "3.out", "helpers", "client.err"))

    async def put(i, name): return await ask([], i, "PUT", f"/workflows/{name}?kind=nap&after=2592000") in (200, 201)

    async def scene():
        """Under load, a leader that was replaced gets stuck at its next save. One with nothing to do could still give old answers."""
        until = time.time() + 20
        while not any([await put(i, "first") for i in ALL]):
            if time.time() > until: sys.exit(f"nobody leads\n{says()}")
            await asyncio.sleep(0.05)
        await asyncio.sleep(0.5)
        engine = _home_of(["workflows", "first"], None, ENGINES)
        second = next(x for x in (f"second{n}" for n in range(1000)) if _home_of(["workflows", x], None, ENGINES) == engine)
        i, link = leader(engine), []
        assert await ask(link, i, "GET", "/workflows/first") == 200
        them = stall(i)
        while not any([await put(j, second) for j in ALL if j != i]):
            if time.time() > until: sys.exit(f"nobody took over\n{says()}")
            await asyncio.sleep(0.05)
        late = asyncio.create_task(ask(link, i, "GET", f"/workflows/{second}"))
        await asyncio.sleep(0.3)
        release(them)
        if await late == 404: old.append("a leader that was replaced gave an old answer")

    await scene()
    client = subprocess.Popen([*RUN[CLIENT], "client", urls, str(COUNT)], env=env, stdout=open(f"{d}/out", "w"), stderr=open(f"{d}/client.err", "w"))
    began = time.time()
    watchers = [asyncio.create_task(x) for x in (tell(), *([swaps()] if REPLACE else []), *(doubt(i) for i in ALL for _ in range(30)))]
    try:
        while client.poll() is None and time.time() < began + SECONDS + 60:
            await asyncio.sleep(dice.uniform(0.05, 0.8))
            for x in watchers:
                if x.done(): x.result()
            for i in ALL:
                if i not in busy and procs[i].poll() is not None: sys.exit(f"seed {SEED}: machine {i} ended by itself\n{says()}")
            for h in helpers:
                if h.poll() is not None: sys.exit(f"seed {SEED}: a worker ended by itself\n{says()}")
            if time.time() < began + SECONDS and len(tasks) < 3:
                t = asyncio.create_task(trouble())
                tasks.add(t)
                t.add_done_callback(tasks.discard)
        took = time.time() - began
        if client.poll() != 0: sys.exit(f"seed {SEED}: the client {'failed' if client.poll() else 'hangs'}\n{says()}")
    finally:
        for t in [*tasks, *watchers]: t.cancel()
        for x in [client, *helpers, *procs.values()]: x.kill()
    wrong, ended, unsure, maybe = judge(d, COUNT)
    wrong = [*old, *wrong]
    if carried[1] or not carried[0]: wrong.append(f"something could be read on the way: {carried}")
    if REPLACE and not moves: wrong.append("nobody was replaced")
    terms = sum("leads now" in l for i in ALL for l in open(f"{d}/{i}.out"))
    print(f"seed {SEED}, {CLIENT} -> {WORKER}: {ENGINES} engines, {ended} workflows in {took:.0f} s, {terms} leaders, {dict(did)}, {unsure} signals and {maybe} effects unsure, {asked[200]} of {sum(asked.values())} doubts answered,", f"places given after {[round(m) for m in moves]} s:" if moves else "", "ok" if not wrong else f"{len(wrong)} WRONG {wrong[:4]}")
    if wrong and os.environ.get("KEEP"): shutil.copytree(d, os.environ["KEEP"], dirs_exist_ok=True)
    return bool(wrong)


with tempfile.TemporaryDirectory() as d: sys.exit(asyncio.run(main(d)))
