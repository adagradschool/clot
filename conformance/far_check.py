"""What real workers do when they connect: endless loops, slow steps side by side, a wrong token, a long rest.

    far_check.py CLOT python|typescript|bun
"""
import json, os, signal, socket, subprocess, sys, tempfile, time, urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
CLOT, LANGUAGE = os.path.abspath(sys.argv[1]), sys.argv[2]
RUN = {"python": [sys.executable, f"{HERE}/api.py"], "typescript": ["node", f"{HERE}/api.ts"], "bun": ["bun", f"{HERE}/api.ts"]}[LANGUAGE]
wrong = 0


def check(what, ok, more=""):
    global wrong
    wrong += not ok
    if not ok: print("WRONG", LANGUAGE, what, more)


with socket.socket() as s:
    s.bind(("127.0.0.1", 0))
    PORT = s.getsockname()[1]
URL = f"http://127.0.0.1:{PORT}"
clean = {k: v for k, v in os.environ.items() if "proxy" not in k.lower() and k != "CLOT_TOKEN"}
opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def http(method, path, body=""):
    r = urllib.request.Request(URL + path, method=method, data=body.encode() if method == "PUT" else None, headers={"Authorization": "Bearer secret"})
    return json.loads(opener.open(r, timeout=70).read())


with tempfile.TemporaryDirectory() as d:
    log = open(f"{d}/out", "w+")
    out = lambda: open(f"{d}/out").read()
    server = subprocess.Popen([CLOT, "--log", f"{d}/log", "--listen", f"127.0.0.1:{PORT}", "--limit", "2"], env=clean | {"CLOT_TOKEN": "secret"}, stdout=log, stderr=log)
    far = lambda at_once, token="secret": subprocess.Popen([*RUN, "far", URL, str(at_once)], env=clean | {"CLOT_TOKEN": token, "EFFECTS": f"{d}/effects"}, stdout=log, stderr=log)
    procs = [server]
    try:
        p = far(1, "wrong")
        procs.append(p)
        check("wrong token ends it", p.wait(10) not in (0, None) and "token is missing or wrong" in out(), out()[-300:])
        # Ten connections: twenty half-second steps take a bit more than a second.
        p = far(10)
        procs.append(p)
        http("PUT", "/workflows/first?kind=nap&wait=20")
        began = time.time()
        for i in range(20): http("PUT", f"/workflows/nap{i}?kind=nap")
        ok = all(http("GET", f"/workflows/nap{i}?wait=20")["status"] == "done" for i in range(20))
        check("side by side", ok and time.time() - began < 1.9, time.time() - began)
        # Told to stop, it finishes the steps it's on.
        for i in range(10): http("PUT", f"/workflows/last{i}?kind=nap")
        time.sleep(0.2)
        p.send_signal(signal.SIGTERM)
        check("stops when told", p.wait(5) == 0, p.returncode)
        # Those behind the one it's on go to the next worker, and nobody thinks they were cut off.
        p = far(1)
        procs.append(p)
        # This one only has to hear how they ended.
        ended = all(http("GET", f"/workflows/last{i}?wait=5")["status"] == "done" for i in range(10))
        naps = open(f"{d}/effects").read().split("\n")
        check("finished its steps first", ended and all(naps.count(f"nap last{i}") == 1 for i in range(10)), naps)
        http("PUT", "/workflows/second?kind=nap&wait=20")
        for i in range(6): http("PUT", f"/workflows/once{i}?kind=once")
        time.sleep(0.5)
        p.send_signal(signal.SIGTERM)
        began = time.time()
        check("stops without going through the line", p.wait(5) == 0 and time.time() - began < 0.7, time.time() - began)
        p = far(1)
        procs.append(p)
        hows = [http("GET", f"/workflows/once{i}?wait=20") for i in range(6)]
        check("none was cut off", all(h["status"] == "done" for h in hows), hows)
        # Answers that don't fit in the connection all at once.
        many = [str(i) for i in range(10, 90)]
        http("PUT", "/workflows/third?kind=nap")
        for x in many: http("PUT", f"/workflows/big-{x}?kind=big", json.dumps(x))
        check("big answers", all(http("GET", f"/workflows/big-{x}?wait=20").get("result") == json.dumps(x * 150000) for x in many))
        p.kill()
        p.wait()
        time.sleep(0.2)
        # An endless loop takes down the process it's in, every time, and is set aside after three.
        http("PUT", "/workflows/spin?kind=spin")
        for i in range(3):
            began = time.time()
            p = far(1)
            procs.append(p)
            check("endless loop ends it", p.wait(20) != 0 and time.time() - began < 8, time.time() - began)
        check("says why", out().count("ran for more than 2") >= 3, out()[-500:])
        how = http("GET", "/workflows/spin?wait=10")
        check("set aside", how["status"] == "stuck", how)
        # A long rest, longer than either side would wait for the other to say something.
        p = far(1)
        procs.append(p)
        http("PUT", "/workflows/before?kind=nap&wait=20")
        said = len(out())
        time.sleep(25)
        check("stays connected", len(out()) == said and p.poll() is None, out()[said:])
        check("still works", http("PUT", "/workflows/after?kind=nap&wait=20")["status"] == "done")
        # The server is away for a while.
        check("server is up", server.poll() is None)
    finally:
        for p in procs: p.kill()
print(f"{LANGUAGE}: far workers are fine" if not wrong else f"{LANGUAGE}: {wrong} WRONG")
sys.exit(bool(wrong))
