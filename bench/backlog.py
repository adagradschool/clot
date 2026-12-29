"""What does a long queue cost? Starts COUNT workflows while no worker is there, then lets workers catch up.

    backlog.py CLOT_SERVER [COUNT] [ENGINES]
"""
import multiprocessing, os, shutil, socket, subprocess, sys, tempfile, time, urllib.request
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "sdk", "python"))
import clot

ADDRESS = ("127.0.0.1", int(os.environ.get("PORT", "7992")))
@clot.workflow
def order(x: str) -> str: return "ok"
if sys.argv[1] == "work":
    clot.serve([order], url=f"http://{ADDRESS[0]}:{ADDRESS[1]}")
    sys.exit()

server, n, engines = sys.argv[1], int((sys.argv[2:] + ["1000000"])[0]), (sys.argv[3:] + ["1"])[0]
folder = tempfile.mkdtemp()


def begin(k):
    """Many requests at once in one connection, so that this isn't what takes the time."""
    s, body, seen = socket.create_connection(ADDRESS), b"customer 1234567, 3 books, 12 Long Street", 0
    for at in range(k, n, 4 * 200):
        ids = range(at, min(n, at + 800), 4)
        s.sendall(b"".join(b"PUT /workflows/order-%d?kind=order HTTP/1.1\r\nhost: localhost\r\ncontent-length: %d\r\n\r\n%s" % (i, len(body), body) for i in ids))
        got = b""
        while got.count(b"HTTP/1.1 ") < len(ids) or not got.endswith(b"}"):
            more = s.recv(1 << 20)
            assert more, got[-300:]
            got += more
        assert got.count(b"HTTP/1.1 201") == len(ids), got[-300:]


def boot(): return subprocess.Popen([server, "--log", f"{folder}/x.log", "--listen", "%s:%d" % ADDRESS, "--engines", engines], stderr=open(f"{folder}/said", "a"))
def memory(): return int(open(f"/proc/{p.pid}/statm").read().split()[1]) >> 8
def disk(): return sum(os.path.getsize(os.path.join(d, f)) for d, _, fs in os.walk(folder) for f in fs) >> 20
def metric(name): return sum(int(float(l.split()[-1])) for l in urllib.request.urlopen(f"http://{ADDRESS[0]}:{ADDRESS[1]}/metrics").read().decode().splitlines() if l.startswith(name + " ") or l.startswith(name + "{"))
def wait():
    while True:
        try: urllib.request.urlopen("http://%s:%d/metrics" % ADDRESS).read(); return
        except OSError: time.sleep(0.01)


if __name__ == "__main__":
    p = boot()
    wait()
    t, most = time.time(), 0
    them = [multiprocessing.Process(target=begin, args=(k,)) for k in range(4)]
    for x in them: x.start()
    while any(x.is_alive() for x in them): most = max(most, memory()); time.sleep(0.1)
    assert all(x.exitcode == 0 for x in them)
    print(f"started {n:,} in {time.time() - t:.0f} s: at most {most} MB of memory", flush=True)
    time.sleep(3)
    print(f"then {memory()} MB of memory, {disk()} MB on disk", flush=True)
    p.kill(); p.wait()
    t, p = time.time(), boot()
    wait()
    print(f"restarted in {time.time() - t:.2f} s: {memory()} MB", flush=True)
    t, most = time.time(), 0
    them = [subprocess.Popen([sys.executable, os.path.abspath(__file__), "work"]) for _ in range(2)]
    while (left := metric("clot_workflows_ready")) > 0 and time.time() < t + 240: most = max(most, memory()); time.sleep(0.5)
    print(f"{n - left:,} done in {time.time() - t:.0f} s: at most {most} MB of memory", flush=True)
    for x in them: x.kill()
    c = clot.Client("http://%s:%d" % ADDRESS)
    time.sleep(1)
    print("all there:", all(c.get(order, f"order-{i}").result("5s") == "ok" for i in range(0, n, max(n // 200, 1))) if left == 0 else "not yet")
    p.kill(); p.wait()
    shutil.rmtree(folder)
