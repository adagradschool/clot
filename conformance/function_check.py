#!/usr/bin/env python3
"""Functions that only run while there's work: called when needed, never too many, and nothing lost when they get killed.

    python3 conformance/function_check.py ./clot-server [python|node|bun ...]

ENGINES says how many engines there are.
"""
import collections, http.client, os, random, re, signal, socket, struct, subprocess, sys, tempfile, time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "../sdk/python"))
import clot

ENGINE, MOST, ENGINES = os.path.abspath(sys.argv[1]), 5, int(os.environ.get("ENGINES", "1"))
SEED = int(os.environ.get("SEED", random.randrange(10**6)))


def port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@clot.workflow
def steps(its: list[int]) -> str: ...
@clot.workflow
def nap(ms: int) -> str: ...


class World:
    def __init__(self, name, d, path="/web", **env):
        self.d, self.at, self.path = d, port(), path
        self.command = [sys.executable, f"{HERE}/function.py"] if name == "python" else [name, f"{HERE}/function.ts"]
        self.env = {**os.environ, "CLOT_TOKEN": "secret", "CLOT_URL": f"http://127.0.0.1:{self.at}", **env}
        self.log, self.functions, self.wrong = open(f"{d}/engine", "a"), {}, []
        self.client = clot.Client(f"http://127.0.0.1:{self.at}", token="secret")

    def platform(self, version="", at=None):
        at = at or port()
        self.functions[version] = at, subprocess.Popen([*self.command, str(at), self.d], env={**self.env, "CLOT_VERSION": version}, stdout=self.log, stderr=self.log)
        for _ in range(200):
            try: return socket.create_connection(("127.0.0.1", at)).close()
            except OSError: time.sleep(0.02)
        sys.exit("the platform doesn't start")

    def engine(self):
        f = [x for v, (at, _) in self.functions.items() for x in ("--function", (v and v + "=") + f"http://127.0.0.1:{at}{self.path}")]
        self.p = subprocess.Popen([ENGINE, "--log", f"{self.d}/log", "--listen", f"127.0.0.1:{self.at}", "--allow-http", "--allow-private", "--function-calls", str(MOST), "--engines", str(ENGINES), *f],
                                  env=self.env, stdout=self.log, stderr=self.log)

    def lines(self, name):
        try: return open(f"{self.d}/{name}").read().splitlines()
        except FileNotFoundError: return []

    def check(self, what, ok, more=""):
        if not ok: self.wrong.append(f"{what} {more}".strip())

    def stop(self):
        for p in [self.p, *(p for _, p in self.functions.values())]: p.kill(); p.wait()

    def quiet(self):
        """Waits until no function runs."""
        for _ in range(200):
            if len(self.lines("calls")) == len(self.lines("ended")): return
            time.sleep(0.02)
        self.check("they end when there's nothing to do", False)


def orderly(name, path):
    with tempfile.TemporaryDirectory() as d:
        w = World(name, d, path)
        w.platform(); w.engine()
        c = w.client
        try:
            c.start(steps, "one", [10, 0])
            began = time.time()
            c.get(steps, "one").result()
            took = time.time() - began
            w.quiet()
            w.check("one call for ten steps", len(w.lines("calls")) == 1, w.lines("calls"))
            # Asleep, nobody runs. Then someone is called again.
            c.start(nap, "nap", 1500)
            time.sleep(0.9)
            w.check("nobody runs while it sleeps", len(w.lines("ended")) == 2, w.lines("ended"))
            w.check("wakes up", c.get(nap, "nap").result(timeout="10s") == "rested")
            w.quiet()
            w.check("one more call to wake up", len(w.lines("calls")) == 3, w.lines("calls"))
            # A long step isn't the same as nothing to do.
            c.start(steps, "long", [3, 400])
            c.get(steps, "long").result(timeout="10s")
            w.quiet()
            w.check("one call for long steps", len(w.lines("calls")) == 4, w.lines("calls"))
            # A lot that takes a while needs more of them, but never more than allowed.
            for i in range(150): c.start(steps, f"slow{i}", [2, 150])
            for i in range(150): c.get(steps, f"slow{i}").result(timeout="60s")
            most = max(map(int, w.lines("calls")))
            w.check("more of them when there's more to do", 1 < most <= MOST, most)
            w.quiet()
            # Strangers can't run it.
            before = len(w.lines("began"))
            for method, auth, want in (("POST", None, 401), ("POST", "Bearer nope", 401), ("GET", "Bearer secret", 405)):
                h = http.client.HTTPConnection("127.0.0.1", w.functions[""][0], timeout=15)
                h.request(method, path, headers={"Authorization": auth} if auth else {})
                got = h.getresponse().status
                w.check(f"{method} with {auth}", got == want, got)
            w.quiet()
            # It's broken for a while.
            calls = len(w.lines("calls"))
            open(f"{d}/down", "w").close()
            c.start(steps, "later", [1, 0])
            time.sleep(1.6)
            os.remove(f"{d}/down")
            w.check("goes on once it works again", c.get(steps, "later").result(timeout="10s") == "")
            # A worker that only has other workflows doesn't make up for a function.
            w.quiet()
            with socket.create_connection(("127.0.0.1", w.at), timeout=10) as s:
                s.sendall(b"GET /worker HTTP/1.1\r\nHost: localhost\r\nConnection: Upgrade\r\nUpgrade: clot-worker-1\r\nAuthorization: Bearer secret\r\n\r\nELLO" + struct.pack("<III", 0, 1, 5) + b"other" + b"\0\0\0\0")
                w.check("a partial worker gets in", b" 101 " in s.recv(4096))
                time.sleep(0.2)
                c.start(steps, "beside", [1, 0])
                try: w.check("called next to a partial worker", c.get(steps, "beside").result(timeout="5s") == "")
                except clot.TimedOut: w.check("called next to a partial worker", False)
            log = open(f"{d}/engine").read()
            w.check("says what's wrong, and doesn't hurry", 1 <= log.count("down for maintenance") <= 3, log.count("down for maintenance"))
            began = w.lines("began")
            w.check("nothing twice", len(began) == len(set(began)) and not w.lines("told"))
            h = http.client.HTTPConnection("127.0.0.1", w.at)
            h.request("GET", "/metrics", headers={"Authorization": "Bearer secret"})
            m = h.getresponse().read().decode()
            w.check("metrics", 'clot_function_calls_total{version="",ended="badly"} ' in m and 'clot_function_calls_total{version="",ended="well"} ' in m)
        finally: w.stop()
        print(f"{name} {path}: a ten-step workflow in {took * 1000:.0f} ms, at most {most} at once:", "ok" if not w.wrong else f"WRONG {w.wrong}", flush=True)
        return not w.wrong


def limited(name, path):
    """What takes longer than a function may run goes on in the next one, and no step gets cut off."""
    with tempfile.TemporaryDirectory() as d:
        w = World(name, d, path, MOST="600")
        w.platform(); w.engine()
        try:
            w.client.start(steps, "long", [50, 50])
            w.client.get(steps, "long").result(timeout="30s")
            w.quiet()
            began, calls = w.lines("began"), len(w.lines("calls"))
            w.check("several calls", 4 <= calls <= 8, calls)
            w.check("each step once, none cut off", len(began) == len(set(began)) == 50 and not w.lines("told"), len(began))
        finally: w.stop()
        print(f"{name} {path}: 2.5 s of work in {calls} calls of 0.6 s:", "ok" if not w.wrong else f"WRONG {w.wrong}", flush=True)
        return not w.wrong


def killed(name):
    """Each function may only run for a moment, and they and the engine get killed."""
    dice, count, many = random.Random(SEED), 60, 40
    with tempfile.TemporaryDirectory() as d:
        w = World(name, d, MOST="400", IDLE="100")
        w.platform(); w.engine()
        c = w.client
        try:
            for i in range(count): c.start(steps, f"w{i}", [many, 30])
            for _ in range(8):
                time.sleep(dice.uniform(0.1, 0.5))
                if dice.random() < 0.5:
                    at, p = w.functions[""]
                    p.send_signal(signal.SIGKILL); p.wait(); w.platform(at=at)
                else:
                    w.p.kill(); w.p.wait(); w.engine()
            aside = 0
            for i in range(count):
                while True:
                    try: c.get(steps, f"w{i}").result(timeout="60s"); break
                    except clot.Stuck as e:
                        # It was what a function was on three times in a row when it was killed. Nobody can tell that from a crash.
                        if "crashed" not in str(e): raise
                        aside += 1
                        c.retry(f"w{i}")
            began, told = collections.Counter(w.lines("began")), set(w.lines("told"))
            w.check("nothing twice", max(began.values()) == 1, began.most_common(3))
            w.check("few set aside", aside <= 3, aside)
            w.check("nothing lost", len(set(began) | told) == count * many, len(set(began) | told))
        finally: w.stop()
        print(f"{name}: 8 kills, {len(w.lines('calls'))} calls, {len(told)} of {count * many} steps reported as interrupted, {aside} set aside:", "ok" if not w.wrong else f"WRONG {w.wrong}", flush=True)
        return not w.wrong


def versions(name):
    with tempfile.TemporaryDirectory() as d:
        w = World(name, d)
        w.platform("v1"); w.platform("v2"); w.engine()
        c = w.client
        try:
            c.start(steps, "a", [1, 0])
            w.check("the first is current", c.get(steps, "a").result(timeout="10s") == "v1")
            c.start(steps, "old", [40, 50])
            time.sleep(0.3)
            c.promote("v2")
            c.start(steps, "new", [1, 0])
            w.check("new ones get the new version", c.get(steps, "new").result(timeout="10s") == "v2")
            w.check("old ones keep theirs", c.get(steps, "old").result(timeout="20s") == "v1")
        finally: w.stop()
        print(f"{name}: versions:", "ok" if not w.wrong else f"WRONG {w.wrong}", flush=True)
        return not w.wrong


def cluster(name):
    """Only the leader calls. When it's killed, the next one does, and the function finds it."""
    with tempfile.TemporaryDirectory() as d:
        at, peers = [port() for _ in range(3)], [port() for _ in range(3)]
        w = World(name, d, CLOT_SECRET="0123456789abcdef", CLOT_URL=",".join(f"http://127.0.0.1:{p}" for p in at))
        w.platform()
        members = ",".join(f"127.0.0.1:{p}=http://127.0.0.1:{a}" for p, a in zip(peers, at))
        def machine(i, *more):
            return subprocess.Popen([ENGINE, "--log", f"{d}/log{i}", "--listen", f"127.0.0.1:{at[i]}", "--member", str(i + 1), "--members", members, "--allow-http", "--allow-private",
                                     "--function-calls", str(MOST), "--engines", str(ENGINES), "--function", f"http://127.0.0.1:{w.functions[''][0]}/web", *more], env=w.env, stdout=w.log, stderr=w.log)
        machines = [machine(i, "--first-time") for i in range(3)]
        w.p = machines[0]
        c = clot.Client([f"http://127.0.0.1:{p}" for p in at], token="secret")
        try:
            # The function has to get by without the first address it knows.
            machines[0].kill(); machines[0].wait()
            c.start(steps, "without", [1, 0])
            try: c.get(steps, "without").result(timeout="10s")
            except TimeoutError: w.check("works without the first machine", False)
            machines[0] = machine(0)
            w.quiet()
            os.remove(f"{d}/began")
            for i in range(40): c.start(steps, f"w{i}", [20, 15])
            for _ in range(2):
                time.sleep(0.5)
                def leads(p):
                    try:
                        h = http.client.HTTPConnection("127.0.0.1", p, timeout=2)
                        h.request("GET", "/metrics", headers={"Authorization": "Bearer secret"})
                        return re.search(r"\nclot_leader(\{[^}]*\})? 1", h.getresponse().read().decode())
                    except OSError: return False
                for i in range(3):
                    if leads(at[i]):
                        machines[i].kill(); machines[i].wait(); time.sleep(0.5); machines[i] = machine(i)
                        break
                else: w.check("somebody leads", False)
            for i in range(40): c.get(steps, f"w{i}").result(timeout="60s")
            began, told = collections.Counter(w.lines("began")), set(w.lines("told"))
            w.check("nothing twice", max(began.values()) == 1, began.most_common(3))
            w.check("nothing lost", len(set(began) | told) == 800, len(set(began) | told))
        finally:
            for m in machines: m.kill(); m.wait()
            w.stop()
        print(f"{name}: a cluster that loses its leader twice, {len(told)} of 800 steps reported as interrupted:", "ok" if not w.wrong else f"WRONG {w.wrong}", flush=True)
        return not w.wrong


if __name__ == "__main__":
    print("SEED", SEED, "with", ENGINES, "engines")
    only = os.environ.get("ONLY")
    ok = [f(n, *more) for n in sys.argv[2:] or ["python", "node", "bun"] for f, *more in ((orderly, "/web"), (orderly, "/lambda"), (limited, "/web"), (limited, "/lambda"), (killed,), (versions,), (cluster,)) if not only or f.__name__ == only]
    sys.exit(not all(ok))
