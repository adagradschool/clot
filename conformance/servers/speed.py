"""How fast it is from another machine. Three steps of TypeScript for each workflow, on 2 Node.js processes here.

    speed.py one|three URLS                      # one at a time, then 200 at a time
    speed.py steady URLS RATE SECONDS            # that many a second. Prints when each was asked for and done, as JSON
"""
import asyncio, json, os, resource, subprocess, sys, time

HERE, how, urls = os.path.dirname(os.path.abspath(__file__)), sys.argv[1], sys.argv[2].split(",")
hosts = [(u.split("/")[2].split(":")[0], int(u.rsplit(":", 1)[1])) for u in urls]
RUN, AUTH = os.urandom(4).hex(), os.environ["CLOT_TOKEN"]
now = [0]


class Client:
    """One connection that follows the leader, and tries again until it has an answer."""
    def __init__(self): self.at, self.w = now[0], None
    async def ask(self, method, path, body=""):
        while True:
            try:
                if not self.w: self.r, self.w = await asyncio.wait_for(asyncio.open_connection(*hosts[self.at]), 1)
                self.w.write(f"{method} {path} HTTP/1.1\r\nHost: clot\r\nAuthorization: Bearer {AUTH}\r\nContent-Length: {len(body)}\r\n\r\n{body}".encode())
                head = (await asyncio.wait_for(self.r.readuntil(b"\r\n\r\n"), 2)).decode().lower()
                text = (await self.r.readexactly(int(head.split("content-length:")[1].split("\r\n")[0]))).decode()
                code = int(head.split()[1])
                if code in (200, 201): now[0] = self.at; return text
                if code == 307:
                    to = head.split("location: http://")[1].split("/")[0].split(":")
                    self.move(hosts.index((to[0], int(to[1]))))
                elif code == 503: self.move(); await asyncio.sleep(0.01)
                else: sys.exit(f"{code} {text}")
            except (OSError, asyncio.TimeoutError, asyncio.IncompleteReadError): self.move(); await asyncio.sleep(0.01)
    def move(self, to=None):
        if self.w: self.w.close()
        self.w, self.at = None, (self.at + 1) % len(hosts) if to is None else to


async def load(clients, seconds, tag, rate=None):
    done, began, n = [], time.time(), [0]
    async def one():
        me = Client()
        while time.time() < began + seconds:
            i = n[0]; n[0] += 1
            asked = began + i / rate if rate else time.time()
            if asked >= began + seconds: n[0] -= 1; return
            await asyncio.sleep(max(0, asked - time.time()))
            # Short waits, so that a dead machine is noticed soon.
            got = ""
            while '"done"' not in got: got = await me.ask("PUT", f"/workflows/{RUN}{tag}{i}?kind=seq&wait=1", "3")
            done.append((asked, time.time()))
    await asyncio.gather(*(one() for _ in range(clients)))
    return done, n[0]


def ms(xs, q): return f"{sorted(xs)[min(len(xs) - 1, int(len(xs) * q))] * 1000:.1f}"


async def main():
    await load(4, 3, "warm")
    if how == "steady":
        done, asked = await load(800, int(sys.argv[4]), "s", float(sys.argv[3]))
        print(json.dumps({"done": done, "asked": asked})); return
    a, _ = await load(1, 5, "alone")
    used, t = resource.getrusage(resource.RUSAGE_SELF), time.time()
    b, _ = await load(200, 10, "many")
    cpu = resource.getrusage(resource.RUSAGE_SELF).ru_utime + resource.getrusage(resource.RUSAGE_SELF).ru_stime - used.ru_utime - used.ru_stime
    span = max(y for _, y in b) - min(x for x, _ in b)
    x, y = [y - x for x, y in a], [y - x for x, y in b]
    print(f"one at a time {ms(x, .5)} ms each (p99 {ms(x, .99)}); 200 at a time {len(b) / span:,.0f} a second, half within {ms(y, .5)} ms, 99% within {ms(y, .99)} ms, the client used {100 * cpu / (time.time() - t):.0f}% of a core")


helpers = [subprocess.Popen(["node", f"{HERE}/../../bench/app.ts"], env={**os.environ, "ENGINE": ",".join(urls)}, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL) for _ in range(2)]
try: asyncio.run(main())
finally:
    for h in helpers: h.kill()
