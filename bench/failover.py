"""What it costs to have three machines, and what happens when the leader dies under load.

    bench/failover.py CLOT                    # `blood build program.main --release -o CLOT`

Everything runs on this computer, so there's no distance between the machines, and they share its cores.
"""
import asyncio, os, random, socket, subprocess, sys, tempfile, time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, f"{HERE}/../sdk/python")
from clot import _home_of

CLOT = os.path.abspath(sys.argv[1])
KIND, INPUT = os.environ.get("KIND", "seq"), os.environ.get("INPUT", "3")
KILLS = int(os.environ.get("KILLS", "6"))
# With several, each machine leads some of them. A client has a connection to each leader, and knows who has what, as in the SDKs.
ENGINES = int(os.environ.get("ENGINES", "1"))


def ports(n):
    s = [socket.socket() for _ in range(n)]
    for x in s: x.bind(("127.0.0.1", 0))
    got = [x.getsockname()[1] for x in s]
    for x in s: x.close()
    return got


class Cluster:
    def __init__(self, n, d):
        self.n, self.d, self.web, self.peer, self.at = n, d, ports(n), ports(n), [0] * ENGINES
        self.env = {k: v for k, v in os.environ.items() if "proxy" not in k.lower()} | {"CLOT_SECRET": "only for this benchmark"}
        self.procs = [self.machine(i, True) for i in range(n)]
        env = self.env | {"ENGINE": ",".join(f"http://127.0.0.1:{p}" for p in self.web)}
        self.helpers = [subprocess.Popen(["node", f"{HERE}/app.ts"], env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL) for _ in range(2)]

    def machine(self, i, new=False):
        args = [CLOT, "--log", f"{self.d}/{i}.log", "--listen", f"127.0.0.1:{self.web[i]}", *(["--engines", str(ENGINES)] if ENGINES > 1 else [])]
        if self.n > 1:
            args += ["--member", str(i + 1), "--members", ",".join(f"127.0.0.1:{p}=http://127.0.0.1:{w}" for p, w in zip(self.peer, self.web)), *(["--first-time"] if new else [])]
        return subprocess.Popen(args, env=self.env, stdout=open(f"{self.d}/{i}.out", "a"), stderr=subprocess.STDOUT)

    def stop(self):
        for p in self.procs + self.helpers: p.kill()


class Client:
    """Follows the leader of each engine, and tries again until it has an answer."""

    def __init__(self, c): self.c, self.to = c, [Line(c, e) for e in range(ENGINES)]

    async def ask(self, method, id, query="", body=""):
        return await self.to[_home_of(["workflows", id], None, ENGINES)].ask(method, f"/workflows/{id}{query}", body)


class Line:
    """One connection to whoever leads one engine."""

    def __init__(self, c, engine): self.c, self.engine, self.at, self.r, self.w = c, engine, c.at[engine], None, None

    async def ask(self, method, path, body):
        while True:
            try:
                if not self.w: self.r, self.w = await asyncio.open_connection("127.0.0.1", self.c.web[self.at])
                self.w.write(f"{method} {path} HTTP/1.1\r\nHost: localhost\r\nContent-Length: {len(body)}\r\n\r\n{body}".encode())
                head = (await asyncio.wait_for(self.r.readuntil(b"\r\n\r\n"), 5)).decode().lower()
                size = int(head.split("content-length:")[1].split("\r\n")[0])
                text = (await self.r.readexactly(size)).decode()
                code = int(head.split()[1])
                # Only the leader says that, so it's the one to kill next.
                if code in (200, 201): self.c.at[self.engine] = self.at; return text
                if code == 307: self.move(int(head.split("location: http://127.0.0.1:")[1].split("/")[0]))
                elif code == 503: self.move(); await asyncio.sleep(0.01)
                else: sys.exit(f"{code} {text}")
            except (OSError, asyncio.TimeoutError, asyncio.IncompleteReadError):
                self.move()
                await asyncio.sleep(0.01)

    def move(self, port=None):
        if self.w: self.w.close()
        self.w = None
        self.at = self.c.web.index(port) if port else (self.at + 1) % self.c.n
        if port: self.c.at[self.engine] = self.at


async def load(c, clients, seconds, tag, rate=None, kills=0):
    """`rate` in workflows a second, or as many as it takes. Gives when each was asked for and done, and by which engine."""
    done, stop, began, n = [], time.time() + seconds, time.time(), [0]

    async def one(k):
        me = Client(c)
        while time.time() < stop:
            n[0] += 1
            i, asked = n[0], time.time()
            if rate:
                asked = began + i / rate
                if asked > stop: return
                await asyncio.sleep(max(0, asked - time.time()))
            got = await me.ask("PUT", f"{tag}{i}", f"?kind={KIND}&wait=60", INPUT)
            assert '"done"' in got, got
            done.append((asked, time.time(), _home_of(["workflows", f"{tag}{i}"], None, ENGINES)))

    async def killer():
        for k in range(kills):
            await asyncio.sleep(began + (k + 1) * seconds / (kills + 1) - time.time())
            i = c.at[k % ENGINES]
            its = {e for e in range(ENGINES) if c.at[e] == i}
            c.killed.append(i + 1)
            c.procs[i].kill(); c.procs[i].wait()
            dead.append((time.time(), its))
            await asyncio.sleep(1.5)
            c.procs[i] = c.machine(i)
    dead, c.killed = [], []
    await asyncio.gather(killer(), *(one(k) for k in range(clients)))
    return done, dead


async def still_there(c, tag, count):
    """Ask for 10,000 of the finished ones again, by name. Results move out of the log, so looking for them in there isn't enough."""
    left = random.sample(range(1, count + 1), min(count, 10000))

    async def some():
        me = Client(c)
        while left:
            i = left.pop()
            got = await me.ask("GET", f"{tag}{i}")
            assert '"done"' in got, (tag, i, got)
    await asyncio.gather(*(some() for _ in range(50)))


def ms(xs, q): return f"{sorted(xs)[min(len(xs) - 1, int(len(xs) * q))] * 1000:.1f}"


async def main():
    for n in (1, 3):
        with tempfile.TemporaryDirectory() as d:
            c = Cluster(n, d)
            try:
                await load(c, 4, 2, "warm")
                a, _ = await load(c, 1, 3, "alone")
                b, _ = await load(c, 200, 6, "many")
                span = max(y for _, y, _ in b) - min(x for x, _, _ in b)
                await still_there(c, "many", len(b))
                print(f"{n} machine{'s' if n > 1 else ''}: one at a time {ms([y - x for x, y, _ in a], .5)} ms each, 200 at a time {len(b) / span:,.0f} a second, half within {ms([y - x for x, y, _ in b], .5)} ms", flush=True)
                if n == 3:
                    e, dead = await load(c, 400, 5 * (KILLS + 1), "steady", len(b) / span / 2, KILLS)
                    if os.environ.get("TIMELINE"):
                        t0 = min(x for x, _, _ in e)
                        print("done in each half second:", [sum(t0 + h / 2 <= y < t0 + h / 2 + .5 for _, y, _ in e) for h in range(int(2 * 5 * (KILLS + 1)) + 8)], "kills at", [f"{t - t0:.1f}" for t, _ in dead])
                        for i in range(3): print(open(f"{d}/{i}.out").read()[-900:])
                    await still_there(c, "steady", len(e))
                    # How long until something that was asked for after the kill was done, by an engine that the dead machine led.
                    back = [min(y for x, y, its in e if x > t and its in led) - t for t, led in dead]
                    assert len(set(c.killed)) > 1, "it can't always have been the same one"
                    print("killed", c.killed, "back after", [f"{x:.2f}" for x in back])
                    print(f"at half that, with the leader killed {len(dead)} times: all {len(e):,} done, none failed; new work done after {ms(back, .5)} ms, at worst {ms(back, 1)}; slowest of all {ms([y - x for x, y, _ in e], 1)} ms", flush=True)
            finally: c.stop()


asyncio.run(main())
