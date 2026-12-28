"""How fast it is from another machine. Some steps of TypeScript for each workflow, on Node.js processes here.

    speed.py quick URLS                          # one at a time, then many at a time
    speed.py steady URLS RATE SECONDS            # that many a second. Prints when each was asked for and done, and by which engine, as JSON

ENGINES says how many the servers have. CLIENTS=200,800 are those at a time, from PROCESSES processes, with NODES of Node.js and
STEPS steps. SECONDS is for each. With PINNED=1, each client only has a connection to one engine, and only starts what belongs there. That way there
can be more of them than an engine takes connections. Before each measurement it prints a line that begins with "now".
"""
import asyncio, json, multiprocessing, os, resource, subprocess, sys, time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, f"{HERE}/../../sdk/python")
from clot import _home_of

how, urls = sys.argv[1], sys.argv[2].split(",")
hosts = [(u.split("/")[2].split(":")[0], int(u.rsplit(":", 1)[1])) for u in urls]
RUN, AUTH = os.urandom(4).hex(), os.environ["CLOT_TOKEN"]
number = lambda name, other: int(os.environ.get(name, other))
ENGINES, PROCESSES, NODES, STEPS, SECONDS = number("ENGINES", 1), number("PROCESSES", 1), number("NODES", 2), number("STEPS", 3), number("SECONDS", 10)
PINNED = number("PINNED", 0) and ENGINES > 1
now = [0] * ENGINES
home = lambda id: _home_of(["workflows", id], None, ENGINES) if ENGINES > 1 else 0


class Line:
    """One connection that follows the leader of one engine, and tries again until it has an answer."""
    def __init__(self, engine): self.engine, self.at, self.w = engine, now[engine], None
    async def ask(self, method, path, body=""):
        while True:
            try:
                if not self.w: self.r, self.w = await asyncio.wait_for(asyncio.open_connection(*hosts[self.at]), 1)
                self.w.write(f"{method} {path} HTTP/1.1\r\nHost: clot\r\nAuthorization: Bearer {AUTH}\r\nContent-Length: {len(body)}\r\n\r\n{body}".encode())
                head = (await asyncio.wait_for(self.r.readuntil(b"\r\n\r\n"), 2)).decode().lower()
                text = (await self.r.readexactly(int(head.split("content-length:")[1].split("\r\n")[0]))).decode()
                code = int(head.split()[1])
                if code in (200, 201): now[self.engine] = self.at; return text
                if code == 307:
                    to = head.split("location: http://")[1].split("/")[0].split(":")
                    self.move(hosts.index((to[0], int(to[1]))))
                elif code == 503: self.move(); await asyncio.sleep(0.01)
                else: sys.exit(f"{code} {text}")
            except (OSError, asyncio.TimeoutError, asyncio.IncompleteReadError): self.move(); await asyncio.sleep(0.01)
    def move(self, to=None):
        if self.w: self.w.close()
        self.w, self.at = None, (self.at + 1) % len(hosts) if to is None else to


async def load(clients, seconds, tag, rate=None, part=0, parts=1, began=None):
    """This process's part of it."""
    done, began, n = [], began or time.time(), [part]
    async def one(k):
        mine = (k * parts + part) % ENGINES
        lines = [Line(e) for e in range(ENGINES)]
        while time.time() < began + seconds:
            i = n[0]; n[0] += parts
            asked = began + i / rate if rate else time.time()
            if asked >= began + seconds: n[0] -= parts; break
            await asyncio.sleep(max(0, asked - time.time()))
            id = f"{RUN}{tag}{i}"
            while PINNED and home(id) != mine: id += "x"
            # Short waits, so that a dead machine is noticed soon.
            got, engine = "", home(id)
            while '"done"' not in got: got = await lines[engine].ask("PUT", f"/workflows/{id}?kind=seq&wait=1", f"{STEPS}")
            done.append((asked, time.time(), engine))
        for l in lines:
            if l.w: l.w.close()
    await asyncio.gather(*(one(k) for k in range(clients)))
    return done, (n[0] - part) // parts


def share(args):
    part, clients, seconds, tag, rate, began = args
    used = lambda: sum(resource.getrusage(resource.RUSAGE_SELF)[:2])
    before = used()
    done, asked = asyncio.run(load(clients // PROCESSES, seconds, tag, rate, part, PROCESSES, began))
    return done, asked, (used() - before) / seconds


def all_of(clients, seconds, tag, rate=None):
    """Gives what was done, how many were asked for, and how busy each process was."""
    began = time.time() + 0.3
    with multiprocessing.get_context("fork").Pool(PROCESSES) as pool: got = pool.map(share, [(p, clients, seconds, tag, rate, began) for p in range(PROCESSES)], 1)
    return [d for g in got for d in g[0]], sum(g[1] for g in got), [g[2] for g in got]


def ms(xs, q): return f"{sorted(xs)[min(len(xs) - 1, int(len(xs) * q))] * 1000:.1f}"


def main():
    asyncio.run(load(8, 3, "warm"))
    if how == "steady":
        done, asked, _ = all_of(800, int(sys.argv[4]), "s", float(sys.argv[3]))
        print(json.dumps({"done": done, "asked": asked})); return
    a = [y - x for x, y, _ in asyncio.run(load(1, 5, "alone"))[0]]
    print(f"one at a time {ms(a, .5)} ms each (p99 {ms(a, .99)})", flush=True)
    for clients in map(int, os.environ.get("CLIENTS", "200").split(",")):
        # The first seconds don't count.
        all_of(clients, 2, f"warm{clients}-")
        print(f"now {clients}", flush=True)
        b, _, busy = all_of(clients, SECONDS, f"many{clients}-")
        span, each = max(y for _, y, _ in b) - min(x for x, _, _ in b), [y - x for x, y, _ in b]
        print(f"{clients} at a time {len(b) / span:,.0f} a second, half within {ms(each, .5)} ms, 99% within {ms(each, .99)} ms, the busiest client process used {100 * max(busy):.0f}% of a core", flush=True)


helpers = [subprocess.Popen(["node", f"{HERE}/../../bench/app.ts"], env={**os.environ, "ENGINE": ",".join(urls)}, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL) for _ in range(NODES)]
try: main()
finally:
    for h in helpers: h.kill()
