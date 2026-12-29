"""Rude clients, and the promise that nothing is answered before it's on disk. Needs strace.

    http_check.py CLOT [ENGINES]
"""
import collections, json, traceback, os, random, re, socket, subprocess, sys, tempfile, threading, time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, f"{HERE}/../sdk/python")
import clot

with socket.socket() as s:
    s.bind(("127.0.0.1", 0))
    PORT = s.getsockname()[1]
wrong = []


def check(what, ok, seen=""):
    if not ok: wrong.append(f"{what} {seen!r}"[:300])


def connect():
    s = socket.create_connection(("127.0.0.1", PORT), timeout=10)
    return s


def req(method, target, body="", headers="", version="1.1"):
    return f"{method} {target} HTTP/{version}\r\nHost: localhost\r\nContent-Length: {len(body)}\r\n{headers}\r\n{body}".encode()


def read(s, count):
    """The next `count` answers, as (status, body)."""
    out, have = [], b""
    while len(out) < count:
        while b"\r\n\r\n" not in have or len(have) < have.index(b"\r\n\r\n") + 4 + int(re.search(rb"Content-Length: (\d+)", have)[1]):
            data = s.recv(65536)
            if not data: return out
            have += data
        at = have.index(b"\r\n\r\n") + 4
        n = int(re.search(rb"Content-Length: (\d+)", have)[1])
        out.append((int(have[9:12]), have[at:at + n].decode()))
        have = have[at + n:]
    return out


def closed(s):
    try: return s.recv(10) == b""
    except ConnectionResetError: return True


def rude():
    # Several at once, one of which has to wait: the answers keep their order.
    s = connect()
    s.sendall(req("PUT", "/workflows/p1?kind=echo&wait=9", "one") + req("PUT", "/workflows/p2?kind=nap&wait=9", "two") + req("GET", "/workflows/p1") + req("GET", "/nope") + req("PUT", "/workflows/p3?kind=echo", "3"))
    got = read(s, 5)
    check("pipelining", [x[0] for x in got] == [201, 201, 200, 404, 201] and '"one"' in got[0][1] and '"two"' in got[1][1] and '"one"' in got[2][1], got)
    # The second comes while the first waits.
    s.sendall(req("PUT", "/workflows/p4?kind=rest&wait=9", "four"))
    time.sleep(0.1)
    s.sendall(req("GET", "/health"))
    got = read(s, 2)
    check("taking turns", len(got) == 2 and '"four"' in got[0][1] and "true" in got[1][1], got)
    # One byte at a time.
    for b in req("PUT", "/workflows/slow?kind=echo&wait=9", "drip"): s.sendall(bytes([b]))
    check("drip", '"drip"' in read(s, 1)[0][1])
    # Told to close.
    for r in (req("GET", "/health", headers="Connection: close\r\n"), req("GET", "/health", version="1.0"), b"nonsense\r\n\r\n", b"HEAD /health HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n"):
        s = connect()
        s.sendall(r)
        check("one answer", len(read(s, 1)) == 1, r)
        check("closed", closed(s), r)
    # Waits to be told to go on.
    s = connect()
    s.sendall(req("PUT", "/workflows/go?kind=echo&wait=9", "x" * 9, "Expect: 100-continue\r\n")[:-9])
    check("continue", s.recv(100) == b"HTTP/1.1 100 Continue\r\n\r\n")
    s.sendall(b"x" * 9)
    check("after continue", "xxxxxxxxx" in read(s, 1)[0][1])
    # Times out while it waits, and the connection is still good.
    s = connect()
    t = time.time()
    s.sendall(req("PUT", "/workflows/never?kind=never&wait=1"))
    got = read(s, 1)
    check("wait", 0.9 < time.time() - t < 1.6 and '"running"' in got[0][1], [got, time.time() - t])
    s.sendall(req("GET", "/health"))
    check("after wait", read(s, 1)[0][0] == 200)
    # Being set aside ends the wait too, for a mistake as well as for a crash.
    s, t = connect(), time.time()
    s.sendall(req("PUT", "/workflows/b1?kind=bug&wait=9") + req("PUT", "/workflows/b2?kind=die&wait=9"))
    got = read(s, 2)
    check("stuck", time.time() - t < 5 and all('"stuck"' in x[1] for x in got), got)
    # A big answer to someone who reads slowly.
    s = connect()
    big = "y" * 1000000
    s.sendall(req("PUT", "/workflows/big?kind=echo&wait=9", big))
    time.sleep(0.3)
    check("big", big in read(s, 1)[0][1])
    # Sends more and more without reading.
    s = connect()
    try:
        s.sendall(req("GET", "/workflows/never?wait=60"))
        for _ in range(400): s.sendall(b"z" * 65536)
        check("flood", False)
    except OSError: pass


def stopping():
    c = clot.Client(f"http://127.0.0.1:{PORT}")
    def ends(id, key=""):
        try: return c.result(id, timeout=5, key=key)
        except clot.Failure as e: return f"failed {e.reason}"
    c.start("undo", "undo", key="one")
    c.start("behind", "echo", "next", key="one")
    c.start("called off", "echo", "never", key="one")
    c.cancel("called off", key="one")
    check("called off", ends("called off", "one") == "failed cancelled", c.status("called off", key="one"))
    c.cancel("undo", key="one"); c.cancel("@one/undo")
    check("cancelled", ends("undo", "one") == "failed undone: cancelled", c.status("undo", key="one"))
    check("its key is free", ends("behind", "one") == "next")
    # Another key can have one with the same id, and so can nobody.
    check("of its key", c.status("undo") is None and c.start("undo", "echo", "2", key="two") and c.start("undo", "echo", "3") and not c.start("undo", "undo", key="one")
          and [ends("undo", "two"), ends("undo"), ends("@two/undo"), ends("undo", "one")] == ["2", "3", "2", "failed undone: cancelled"])
    odd = "a/b%2F é@☃"
    check("an odd key", c.start("x/y", "echo", "odd", key=odd) and c.result("x/y", 5, key=odd) == "odd" and c.status("x/y", key=odd)["id"] == "@a%2Fb%252F é@☃/x/y" and not c.start("@a%2Fb%252F é@☃/x/y", "echo", "odd"))
    c.start("stubborn", "never"); c.kill("stubborn"); c.kill("stubborn")
    check("killed", ends("stubborn") == "failed killed")
    t = time.time()
    c.start("later", "echo", "at last", after=0.7)
    check("later", ends("later") == "at last" and 0.99 < time.time() - t < 2, time.time() - t)
    for target in ("/workflows/x?kind=echo&after=soon", "/workflows/x?kind=echo&after=99999999999"):
        s = connect(); s.sendall(req("PUT", target)); check("odd after", read(s, 1)[0][0] == 400, target)
    s = connect(); s.sendall(req("POST", "/workflows/nobody/cancel") + req("GET", "/workflows/undo/kill")); check("odd stops", [x[0] for x in read(s, 2)] == [404, 405])


def undo(ctx, _):
    try: return ctx.wait("never")
    except clot.Cancelled as e:
        ctx.sleep(0.05)
        raise clot.Failure(f"undone: {e.reason}")


def walk_away():
    """Waits for something and leaves, so that the next one gets its place."""
    for i in range(300):
        s = connect()
        s.sendall(req("PUT", f"/workflows/away{i}?kind=nap&wait=9", "away"))
        time.sleep(random.random() / 200)
        s.close()


def polite(n):
    c = clot.Client(f"http://127.0.0.1:{PORT}")
    for i in range(80):
        id = f"{n}-{i}"
        c.start(id, random.choice(["echo", "nap"]), id)
        check("result", c.result(id) == id, id)


def in_order(trace):
    """Between hearing something and telling anyone, there has to be a flush, by the same thread: each engine has its own log.
    One may hear a request, and leave the connection to another."""
    heard, dirty, answers, bad, workers, greeted, flushes, halves = {}, {}, 0, [], set(), 0, {}, {}
    for n, line in enumerate(open(trace)):
        who, line = line.split(" ", 1) if line[0].isdigit() else ("", line)
        line = line.lstrip()
        # Another thread came between the two halves of this one.
        if line.rstrip().endswith("<unfinished ...>"): halves[who] = line.rstrip()[:-len("<unfinished ...>")]; continue
        if m := re.match(r"<\.\.\. \w+ resumed>", line): line = halves.pop(who, "") + line[m.end():]
        if m := re.match(r'read\((\d+), "(ELLO|PUT|POST|GET)?.*= [1-9]', line):
            if m[2] == "ELLO": workers.add(m[1]); greeted += 1
            elif m[2]: workers.discard(m[1])
            if m[2] in ("PUT", "POST"): heard[m[1]] = n
            if m[1] in workers: dirty[who] = True
        elif line.startswith(("fdatasync(", "fsync(")) and line.rstrip().endswith("= 0"): flushes[who], dirty[who] = n, False
        elif m := re.match(r'sendto\((\d+), "HTTP/1.1 (\d+)', line):
            answers += 1
            if m[2] in ("201", "202") and heard.pop(m[1], -1) > flushes.get(who, -2) or '\\"done\\"' in line and dirty.get(who): bad.append(line[:120])
    check("the trace has enough in it", answers > 500 and greeted >= 2, [answers, greeted])
    check(f"{len(bad)} answers before they were saved", not bad, bad[:2])
    return answers


if sys.argv[1] == "worker":
    clot.serve({"echo": lambda ctx, x: x, "nap": lambda ctx, x: (ctx.sleep(0.01), x)[1], "undo": undo, "rest": lambda ctx, x: (ctx.sleep(0.4), x)[1], "never": lambda ctx, x: ctx.wait("never"), "bug": lambda ctx, x: {}[1], "die": lambda ctx, x: os._exit(3)})
    sys.exit()
with tempfile.TemporaryDirectory() as d:
    log = open(f"{d}/out", "w")
    p = subprocess.Popen(["strace", "-f", "-o", f"{d}/trace", "-s", "200", "-e", "trace=sendto,read,fsync,fdatasync", os.path.abspath(sys.argv[1]), "--log", f"{d}/log", "--listen", f"127.0.0.1:{PORT}", "--engines", (sys.argv[2:] + ["1"])[0], "--workers", "2", "--", sys.executable, __file__, "worker"], stdout=log, stderr=log)
    try:
        clot.Client(f"http://127.0.0.1:{PORT}").status("x")
        def safely(f, *a):
            try: f(*a)
            except Exception as e: wrong.append("".join(traceback.format_exception(e))[-300:])
        threads = [threading.Thread(target=safely, args=a) for a in [(rude,), (walk_away,), (stopping,), *((polite, n) for n in range(8))]]
        for t in threads: t.start()
        for t in threads: t.join()
        check("the server is still there", p.poll() is None)
    finally:
        subprocess.run(["pkill", "-9", "-P", str(p.pid)])
        p.wait()
    if os.environ.get("KEEP"): os.system(f"cp {d}/trace {os.environ['KEEP']}")
    n = in_order(f"{d}/trace")
    print(f"{n} answers, each after its flush, and rude clients:", "ok" if not wrong else f"WRONG {wrong[:6]}", "" if not wrong else open(f"{d}/out").read()[-300:])
sys.exit(bool(wrong))
