"""Pretends to be a worker that connects to the server, and does everything it shouldn't.

    guest_check.py CLOT
"""
import http.client, json, os, signal, socket, struct, subprocess, sys, tempfile, time

CLOT = os.path.abspath(sys.argv[1])
SAVING, ENDED = 1, 3


def text(s): return struct.pack("<I", len(s.encode())) + s.encode()
def frame(b): return struct.pack("<I", len(b)) + b
def reply(how, status, said="", fresh=b"\0\0\0\0", records=b""):
    return frame(struct.pack("<BQ", how, 0) + b"\x06" + struct.pack("<QB", 0, status) + text(said) + fresh + b"\0\0\0\0" + records)


BEGUN = struct.pack("<BQII", 3, 0, 0, 1) + text("pay") + text("") + b"\0"
FRESH = struct.pack("<III", 1, 0, 1)


def away(ticket, limit, safe=True, what="pay", records=BEGUN):
    """The run ends, but the step it had begun goes on."""
    ask = struct.pack("<BQII", 9, 0, 0, 1) + text(what) + struct.pack("<QQBQQQQ", ticket, int(limit * 1e9), safe, 0, 1, 0, 2**64 - 1)
    return frame(struct.pack("<BQ", 0, 2**63 - 1) + b"\x06" + struct.pack("<QB", 0, 3) + text("") + b"\0\0\0\0" + struct.pack("<I", 1) + ask + records)
def news(ticket, how, said=""): return frame(struct.pack("<BQB", 4, ticket, how) + text(said) + struct.pack("<QQ", 0, 0))


class Server:
    def __init__(self, d, *more, token=None):
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            self.port = s.getsockname()[1]
        self.log = open(f"{d}/server", "a")
        self.args = [CLOT, "--log", f"{d}/log", "--listen", f"127.0.0.1:{self.port}", "--limit", "1", *more]
        self.env = {k: v for k, v in os.environ.items() if k != "CLOT_TOKEN"} | ({"CLOT_TOKEN": token} if token else {})
        self.start()

    def start(self):
        self.p = subprocess.Popen(self.args, env=self.env, stdout=self.log, stderr=self.log)
        for _ in range(200):
            try: return socket.create_connection(("127.0.0.1", self.port)).close()
            except OSError: time.sleep(0.02)
        sys.exit("the server doesn't start")

    def http(self, method, path, body="", **headers):
        c = http.client.HTTPConnection("127.0.0.1", self.port, timeout=20)
        c.request(method, path, body, headers)
        r = c.getresponse()
        return r.status, r.read().decode()

    def begin(self, id): assert self.http("PUT", f"/workflows/{id}?kind=k", "in")[0] == 201
    def how(self, id, wait=0):
        r = json.loads(self.http("GET", f"/workflows/{id}?wait={wait}")[1])
        return r["status"], r.get("result", r.get("reason", ""))


def hello_of(version="", kinds=None, signals=None):
    """What a worker says first. `None` for one that doesn't say what it has."""
    def names(all): return b"\xff" * 4 if all is None else struct.pack("<I", len(all)) + b"".join(text(x) for x in all)
    return b"ELLO" + (frame(version) if isinstance(version, bytes) else text(version)) + names(kinds) + names(signals)


class Guest:
    def __init__(self, server, hello=None, **headers):
        self.s = socket.create_connection(("127.0.0.1", server.port), timeout=10)
        head = {"Connection": "Upgrade", "Upgrade": "clot-worker-1", "Host": "localhost"} | {k.replace("_", "-"): v for k, v in headers.items()}
        self.s.sendall(("GET /worker HTTP/1.1\r\n" + "".join(f"{k}: {v}\r\n" for k, v in head.items() if v) + "\r\n").encode() + (hello_of() if hello is None else hello))
        self.got = b""
        while b"\r\n\r\n" not in self.got: self.got += self.more()
        head, self.got = self.got.split(b"\r\n\r\n", 1)
        self.status, self.head = int(head.split()[1]), head.decode()

    def more(self):
        d = self.s.recv(65536)
        if not d: raise EOFError
        return d

    def job(self, wait=10):
        """The next job, `None` if there's none yet, or `EOFError` if the server hung up."""
        self.s.settimeout(wait)
        try:
            while True:
                if len(self.got) >= 4:
                    n = int.from_bytes(self.got[:4], "little")
                    if len(self.got) >= 4 + n:
                        b, self.got = self.got[4:4 + n], self.got[4 + n:]
                        return b
                self.got += self.more()
        except TimeoutError: return None
        except ConnectionError: raise EOFError

    def say(self, b): self.s.sendall(b)
    def hung_up(self, wait=10):
        try:
            while self.job(wait) is not None: pass
            return False
        except EOFError: return True


# The short form means that everything is as the worker left it, the grant too.
def is_fresh(job): return job[20] == 1 or struct.unpack_from("<I", job, 21)[0] == 1
def about(job, name): return text(name) in job


wrong = 0
def refused(server, hello):
    try: return Guest(server, hello=hello).hung_up(5)
    except EOFError: return True  # Even before the welcome.


def check(what, ok, more=""):
    global wrong
    wrong += not ok
    if not ok: print("WRONG", what, more)


with tempfile.TemporaryDirectory() as d:
    os.mkdir(f"{d}/a"); os.mkdir(f"{d}/b")
    s, t = Server(f"{d}/a"), Server(f"{d}/b", token="secret")
    try:
        # Who gets in.
        check("no token", Guest(t).status == 401)
        check("wrong token", Guest(t, Authorization="Bearer nope").status == 401)
        check("right token", Guest(t, Authorization="Bearer secret").status == 101)
        check("web page", Guest(s, Origin="http://evil.example").status == 403)
        check("other name", Guest(s, Host="evil.example").status == 403)
        check("old version", Guest(s, Upgrade="clot-worker-0").status == 426)
        check("no upgrade", Guest(s, Upgrade="").status == 426)
        # Nothing runs while nobody's there.
        s.begin("w1")
        time.sleep(0.2)
        check("waits for a worker", s.how("w1") == ("running", ""))
        # One that hasn't said hello gets nothing. That may come in pieces, like everything else.
        g = Guest(s, hello=b"")
        check("limit", "Clot-Limit-Ms: 1000" in g.head)
        check("no hello, no work", g.job(0.3) is None)
        g.say(b"EL"); time.sleep(0.05); g.say(hello_of()[2:])
        j = g.job()
        check("gets the job", j and about(j, "w1"))
        for b in reply(ENDED, 0, "one"): g.say(bytes([b]))
        check("slow answer", s.how("w1", 5) == ("done", "one"))
        # Still there?
        g.say(b"\0\0\0\0")
        check("echo", g.job(2) == b"")
        # One that wants little at once gets little at once, and the next when it's done with one.
        small = Guest(s, Clot_Ahead="2")
        g.say(b"\xff\xff\xff\xff")
        check("the other one leaves", g.hung_up(2))
        for i in range(6): s.begin(f"few{i}")
        check("two at first", small.job() and small.job() and small.job(0.3) is None)
        for i in range(6):
            small.say(reply(ENDED, 0, "ok"))
            if i < 4: check("one for each it does", small.job(3))
        for i in range(6): check("few at once", s.how(f"few{i}", 5) == ("done", "ok"))
        # But when they're all full, the others get the rest.
        for i in range(6): s.begin(f"rest{i}")
        time.sleep(0.2)
        g = Guest(s)
        check("the rest goes to one with room", all(g.job(3) for _ in range(4)))
        for _ in range(4): g.say(reply(ENDED, 0, "ok"))
        for _ in range(2): small.say(reply(ENDED, 0, "ok"))
        for i in range(6): check("the rest", s.how(f"rest{i}", 5) == ("done", "ok"))
        small.say(b"\xff\xff\xff\xff")
        check("the small one leaves", small.hung_up(2))
        # Goodbye gives everything back, without a mark against it, and hangs up.
        for i in range(5): s.begin(f"bye{i}")
        first = g.job()
        g.say(b"\xff\xff\xff\xff")
        check("hangs up after goodbye", g.hung_up(2))
        g = Guest(s)
        for i in range(5):
            j = g.job()
            check("all given back", j is not None)
            g.say(reply(ENDED, 0, "ok"))
        for i in range(5): check("after goodbye", s.how(f"bye{i}", 5) == ("done", "ok"))
        # The last answers of one that leaves right after them count. They're as long as what the server
        # reads at once, so that it sees the end of the connection together with them.
        for n in range(5):
            for i in range(4): s.begin(f"last{n}{i}")
            for i in range(4): g.job()
            said = "x" * (4096 - len(reply(ENDED, 0)))
            s.p.send_signal(signal.SIGSTOP)
            g.say(reply(ENDED, 0, said) * 4)
            g.s.close()
            s.p.send_signal(signal.SIGCONT)
            for i in range(4): check("answers before leaving", s.how(f"last{n}{i}", 1) == ("done", said), s.how(f"last{n}{i}")[0])
            g = Guest(s)
        # A step that mustn't be repeated: granted once. Cut off, it isn't granted again.
        s.begin("never"); s.begin("behind")
        whose = {j[:8]: n for j in (g.job(), g.job()) for n in ("never", "behind") if about(j, n)}
        g.say(reply(SAVING, 3, fresh=FRESH, records=BEGUN) + reply(SAVING, 3, fresh=FRESH, records=BEGUN))
        a, b = g.job(), g.job()
        check("granted", is_fresh(a) and is_fresh(b))
        g.s.close()
        g = Guest(s)
        jobs = {whose[j[:8]]: j for j in (g.job(), g.job())}
        check("cut off: not granted again", not is_fresh(jobs[whose[a[:8]]]))
        # What it said about the first may have got lost with the connection, so the second may have begun as well.
        check("behind it: not granted again either", not is_fresh(jobs[whose[b[:8]]]))
        g.say(reply(ENDED, 0) * 2)
        # After a goodbye it's certain that nothing was begun.
        s.begin("polite"); s.begin("polite-too")
        for _ in range(2): g.job()
        g.say(reply(SAVING, 3, fresh=FRESH, records=BEGUN) * 2)
        check("granted to a polite one", all(is_fresh(g.job()) for _ in range(2)))
        g.say(b"\xff\xff\xff\xff")
        check("the polite one leaves", g.hung_up(2))
        g = Guest(s)
        check("given back after a goodbye: still granted", all(is_fresh(g.job()) for _ in range(2)))
        g.say(reply(ENDED, 0) * 2)
        # Only four at a time can be about to do such a step, so that no more than these are in doubt. The rest come when it answers.
        for i in range(9): s.begin(f"many{i}")
        for i in range(9): g.job()
        g.say(reply(SAVING, 3, fresh=FRESH, records=BEGUN) * 9)
        check("four risky ones", all(is_fresh(g.job()) for _ in range(4)) and g.job(0.3) is None)
        g.say(reply(ENDED, 0))
        check("one more for one that's done", is_fresh(g.job()) and g.job(0.3) is None)
        # Others aren't held up.
        s.begin("harmless")
        check("a harmless one", (j := g.job()) is not None and about(j, "harmless"))
        g.s.close()
        g = Guest(s)
        again = [is_fresh(g.job()) for _ in range(9)]
        check("four in doubt, four never sent, one new", sum(again) == 4, again)
        g.say(reply(ENDED, 0) * 9)
        # Too late: the connection is closed, and three in a row set it aside.
        s.begin("late")
        for i in range(3):
            check("late: gets it again", g.job() is not None)
            began = time.time()
            check("late: hung up", g.hung_up(5) and 0.8 < time.time() - began < 2, time.time() - began)
            g = Guest(s)
        check("late: set aside", s.how("late", 5)[0] == "stuck" and "1000 ms" in s.how("late")[1], s.how("late"))
        # A slow step may take longer than a run may. Meanwhile the worker does other things.
        s.begin("slow"); g.job(); g.say(away(1, 60))
        time.sleep(1.5)
        s.begin("quick"); j = g.job(1)
        check("others aren't held up by a slow step", j and about(j, "quick"))
        g.say(reply(ENDED, 0, "ok"))
        check("it's still going", s.how("slow") == ("running", "") and g.job(0.1) is None)
        g.say(news(1, 0, "paid"))
        j = g.job(1)
        check("it ended, so the workflow goes on", j and about(j, "slow") and about(j, "paid"))
        g.say(news(1, 0, "paid twice") + news(77, 0, "never heard of it") + reply(ENDED, 0, "ok"))
        check("only the first time counts", s.how("slow", 2) == ("done", "ok"))
        # Steps end in any order.
        s.begin("two-a"); g.job(); g.say(away(31, 60)); s.begin("two-b"); g.job(); g.say(away(32, 60))
        g.say(news(32, 0, "paid for b")); j = g.job(1)
        check("the second one ended", j and about(j, "two-b") and about(j, "paid for b"), j)
        g.say(reply(ENDED, 0, "ok") + news(31, 0, "paid for a")); j = g.job(1)
        check("and then the first", j and about(j, "two-a") and about(j, "paid for a"), j)
        g.say(reply(ENDED, 0, "ok"))
        # If a worker doesn't stop a step in time, the engine does, a few seconds later. What comes after that is ignored.
        s.begin("endless"); g.job(); g.say(away(2, 0.1)); began = time.time()
        j = g.job(8)
        check("too long: again", j and about(j, "endless") and 4.5 < time.time() - began < 7, time.time() - began)
        g.say(news(2, 0, "paid late") + away(3, 60))
        time.sleep(0.2)
        g.say(news(3, 0, "paid"))
        j = g.job(1)
        check("the second try counts", j and about(j, "paid") and not about(j, "paid late"))
        g.say(reply(ENDED, 0, "ok"))
        s.begin("endless-once"); g.job(); g.say(away(33, 0.1, safe=False)); j = g.job(8)
        check("too long, and not to be repeated", j and struct.pack("<BQII", 3, 0, 0, 1) + text("pay") + text("") + b"\x02" in j, j)
        g.say(reply(ENDED, 0, "ok"))
        # After a goodbye it still says how its steps end, and only then the connection closes. It gets nothing new.
        s.begin("leaving"); g.job(); g.say(away(4, 60) + b"\xff\xff\xff\xff")
        s.begin("after"); time.sleep(0.3)
        check("nothing new after a goodbye", g.job(0.3) is None)
        g.say(news(4, 0, "paid"))
        check("then it hangs up", g.hung_up(2))
        g = Guest(s)
        for _ in range(2): j = g.job(); check("both are for the next one", j and (about(j, "after") or about(j, "paid"))); g.say(reply(ENDED, 0, "ok"))
        # Slow steps count towards what it can have at once.
        small = Guest(s, Clot_Ahead="2")
        g.say(b"\xff\xff\xff\xff"); g.hung_up(2)
        for i in range(3): s.begin(f"slow{i}")
        for i in range(2): small.job(); small.say(away(20 + i, 60))
        check("no more than two slow ones", small.job(0.4) is None)
        small.say(news(20, 0, "paid"))
        two = [small.job(1), small.job(0.3)]
        check("room for one", two[0] and two[1] is None, two)
        small.s.close(); g = Guest(s)
        for _ in range(3): g.job(1); g.say(reply(ENDED, 0))
        # If it dies in a slow step, that's done again, unless it mustn't be.
        s.begin("dies"); s.begin("dies-once")
        whose = [about(g.job(), "dies-once") for _ in range(2)]
        for n, once in enumerate(whose): g.say(away(5 + n, 60, not once))
        time.sleep(0.2); g.s.close(); g = Guest(s)
        jobs = [g.job(), g.job()]
        lost = next((j for j in jobs if j and about(j, "dies-once")), b"")
        check("cut off in slow steps", all(jobs) and struct.pack("<BQII", 3, 0, 0, 1) + text("pay") + text("") + b"\x02" in lost, jobs)
        g.say(reply(ENDED, 0) * 2)
        # Handing over what it hasn't begun, or for no time at all.
        for id, b in {"unbegun": away(8, 60, records=b""), "other": away(8, 60, what="other"), "no-time": away(8, 0)}.items():
            s.begin(id); g.job(); g.say(b)
            check(f"{id}: set aside", s.how(id, 2)[0] == "stuck", s.how(id))
        for bad in (b"\x04what?", news(99, 0, "ok")[4:] + b"\0", news(99, 5, "ok")[4:]):
            g.say(frame(bad))
            check("news that make no sense: hung up", g.hung_up(5), bad)
            g = Guest(s)
        # Nonsense only hurts the one who sends it, and the workflow it was about.
        for what, b in {"too big": b"\xfe\xff\xff\xff", "wasn't asked": reply(ENDED, 0)}.items():
            g.say(b)
            check(f"{what}: hung up", g.hung_up(5))
            g = Guest(s)
        s.begin("bad"); g.job(); g.say(frame(b"what?"))
        check("bad answer", s.how("bad", 5)[0] == "stuck")
        check("not hello", refused(s, b"GET / HTTP/1.1\r\n\r\n"))
        # Workers share the work, and a killed server lets them come back.
        h = Guest(s)
        for i in range(40): s.begin(f"both{i}")
        n = [0, 0]
        for k, x in enumerate((g, h)):
            while x.job(0.5) is not None:
                n[k] += 1
                x.say(reply(ENDED, 0, "ok"))
        check("both get some", min(n) > 5 and sum(n) == 40, n)
        s.begin("carried-on"); g.job(); s.p.send_signal(signal.SIGKILL); s.p.wait(); s.start()
        g = Guest(s); g.job(); g.say(reply(ENDED, 0, "ok"))
        check("after a restart", s.how("carried-on", 5) == ("done", "ok"))
        # One that's silent without work is dropped, and one that isn't stays.
        h = Guest(s)
        for _ in range(12):
            g.say(b"\0\0\0\0")
            time.sleep(2)
        check("talks, so it stays", not g.hung_up(0.2))
        check("silent, so it's dropped", h.hung_up(0.2))
        # A version that makes no sense, or one that comes in pieces. Then it only gets what's for that version.
        for bad in (b"v" * 201, b"a b", b"a\n", b"\xff\xfe"):
            check(f"version {bad[:9]}", refused(s, hello_of(bad)))
        check("version without an end", refused(s, b"ELLO\xff\xff\xff\xffabc"))
        g.s.close()
        g = Guest(s, hello=b"")
        for b in hello_of("é" * 100): g.say(bytes([b])); time.sleep(0.001)
        s.begin("versioned")
        check("work for its version", about(g.job() or b"", "versioned"))
        other = Guest(s, hello=hello_of("v2"))
        plain = Guest(s)
        s.begin("versioned2")
        check("nothing for others", other.job(0.4) is None and plain.job(0.1) is None)
        # Those that only have some of the workflows only get these, however the greeting arrives.
        def some(*kinds, version="v2"): return hello_of(version, kinds)
        for what, bad in {"too many": some(*map(str, range(10001))), "bad text": some("ab").replace(b"ab", b"\xff\xfe"), "bad version": some("a", version="a b"), "endless": b"ELLO" + text("") + b"\1\0\0\0\xff\xff\xff\x7f"}.items():
            check(f"some workflows, {what}", refused(s, bad))
        for x in (g, other, plain): x.s.close()
        time.sleep(0.2)
        g, h = Guest(s, hello=b""), Guest(s, hello=some("b", "c", version="é" * 100))
        for b in some("a", "é" * 50, "a", version="é" * 100): g.say(bytes([b])); time.sleep(0.001)
        for i in range(12): said = s.http("PUT", f"/workflows/some{i}?kind={'abcd'[i % 4]}")
        # The first ones here didn't say what they have, so there might be someone with a `d`.
        check("`d` may come", said[0] == 201, said)
        got = [[], []]
        for x, mine in ((g, got[0]), (h, got[1])):
            while (j := x.job(0.5)) is not None:
                mine.append(next(k for k in "abcd" if text(k) in j))
                x.say(reply(ENDED, 0, "ok"))
        check("each gets what it has", [sorted(x) for x in got] == [["a"] * 3, ["b"] * 3 + ["c"] * 3], got)
        check("both servers are up", s.p.poll() is None and t.p.poll() is None)
    finally:
        s.p.kill(); t.p.kill()
    if wrong: print(open(f"{d}/a/server").read()[-800:])
print("guests are handled" if not wrong else f"{wrong} WRONG")
sys.exit(bool(wrong))
