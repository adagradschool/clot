"""The leader goes silent without closing its connections, as if it lost its power. How long do clients and workers stay with it?

    gone_check.py CLOT python|typescript|bun
"""
import http.server, json, os, signal, subprocess, sys, tempfile, threading, time, urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
CLOT, LANGUAGE = os.path.abspath(sys.argv[1]), sys.argv[2]
ALL, NET = (1, 2, 3), f"127.{os.getpid() % 200 + 20}.{os.getpid() // 200 % 250}"
at = lambda i: f"{NET}.{i}"
URLS = [f"http://{at(i)}:7878" for i in ALL]
clean = {k: v for k, v in os.environ.items() if "proxy" not in k.lower()} | {"CLOT_TOKEN": "secret", "CLOT_SECRET": "sixteen letters or more"}
opener, wrong = urllib.request.build_opener(urllib.request.ProxyHandler({})), 0

PYTHON = """
import sys, threading, time
sys.path.insert(0, sys.argv[1]); import clot
@clot.workflow
def collect(n: int) -> list[str]: ...
c, m = clot.Client(sys.argv[2].split(","), token="secret"), clot.signal("m", str)
t = threading.Thread(target=lambda: print("waited", c.get(collect, "waits").result(), flush=True)); t.start()
end, last, longest, n = time.time() + 9, time.time(), 0, 0
while time.time() < end:
    n += 1; c.start(collect, f"c{n}", 1); longest, last = max(longest, time.time() - last), time.time(); time.sleep(0.01)
print("longest", longest, flush=True)
c.get(collect, "waits").send(m, "end"); t.join()
"""
SCRIPT = """
const { Client, signal, workflow } = await import(process.argv[2] + "/clot.ts");
const c = new Client(process.argv[3].split(","), { token: "secret" }), collect = workflow("collect", async n => n), h = c.get(collect, "waits");
const waits = h.result().then(x => console.log("waited", x));
let [end, last, longest, n] = [Date.now() + 9000, Date.now(), 0, 0];
while (Date.now() < end) {
  await c.start(collect, `c${++n}`, 1); longest = Math.max(longest, Date.now() - last); last = Date.now(); await new Promise(d => setTimeout(d, 10));
}
console.log("longest", longest / 1000);
await h.send(signal("m"), "end"); await waits;
"""


def check(what, ok, more=""):
    global wrong
    wrong += not ok
    print("" if ok else "WRONG ", LANGUAGE, ": ", what, " ", more, sep="", flush=True)


def ask(i, method, path, wait=1):
    r = urllib.request.Request(URLS[i - 1] + path, method=method, data=b"1" if method == "PUT" else None, headers={"Authorization": "Bearer secret"})
    try: return json.loads(opener.open(r, timeout=wait).read())
    except (OSError, ValueError): return {}


def leader(but=0, within=15):
    end = time.time() + within
    while time.time() < end:
        for i in ALL:
            if i != but and ask(i, "GET", "/health").get("role") == "leader": return i
        time.sleep(0.02)
    sys.exit("nobody leads")


class Closes(http.server.BaseHTTPRequestHandler):
    """A proxy that closes the connection after each answer."""
    protocol_version = "HTTP/1.1"
    def do_PUT(self):
        self.rfile.read(int(self.headers.get("content-length") or 0))
        self.send_response(201); self.send_header("Content-Length", "2"); self.send_header("Connection", "close"); self.end_headers()
        self.wfile.write(b"{}")
    def log_message(self, *_): pass


proxy = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Closes)
threading.Thread(target=proxy.serve_forever, daemon=True).start()
to = f"http://127.0.0.1:{proxy.server_port}"
TWICE = {"python": [sys.executable, "-c", "import sys; sys.path.insert(0, sys.argv[1]); import clot; c = clot.Client(sys.argv[2]); exec('@clot.workflow\\ndef k(): pass'); [c.start(k, f'x{i}') for i in range(3)]; print('fine')", f"{HERE}/../sdk/python", to]}.get(
    LANGUAGE, [{"typescript": "node"}.get(LANGUAGE, LANGUAGE), "-e", f"import('{HERE}/../sdk/typescript/clot.ts').then(async m => {{ const c = new m.Client('{to}'); for (const i of [1, 2, 3]) await c.start(m.workflow('k', async () => 1), `x${{i}}`); console.log('fine'); }})"])
p = subprocess.run(TWICE, env=clean, capture_output=True, text=True, timeout=30)
check("a proxy may close each connection", p.stdout.strip() == "fine", p.stderr[-200:])

with tempfile.TemporaryDirectory() as d:
    procs = []
    try:
        for i in ALL:
            os.mkdir(f"{d}/{i}")
            procs.append(subprocess.Popen([CLOT, "--log", f"{d}/{i}/log", "--listen", f"{at(i)}:7878", "--member", str(i), "--members", ",".join(f"{at(j)}:7900={URLS[j - 1]}" for j in ALL), "--first-time"], env=clean, stdout=open(f"{d}/{i}/out", "w"), stderr=subprocess.STDOUT))
        old = leader()
        run = [sys.executable, f"{HERE}/api.py"] if LANGUAGE == "python" else [{"typescript": "node"}.get(LANGUAGE, LANGUAGE), f"{HERE}/api.ts"]
        # It has nothing to do when it happens, so only the silence can tell it.
        worker = subprocess.Popen([*run, "far", ",".join(URLS), "1"], env=clean | {"EFFECTS": f"{d}/effects"}, stdout=open(f"{d}/worker", "w"), stderr=subprocess.STDOUT)
        procs.append(worker)
        check("a worker works", ask(old, "PUT", "/workflows/first?kind=nap&wait=9", 10).get("status") == "done", open(f"{d}/worker").read()[-300:])
        ask(old, "PUT", "/workflows/waits?kind=collect")
        if LANGUAGE == "python": args = [sys.executable, "-c", PYTHON, f"{HERE}/../sdk/python", ",".join(URLS)]
        else:
            open(f"{d}/client.mjs", "w").write(SCRIPT); args = [run[0], f"{d}/client.mjs", f"{HERE}/../sdk/typescript", ",".join(URLS)]
        client = subprocess.Popen(args, env=clean, stdout=open(f"{d}/client", "w"), stderr=subprocess.STDOUT)
        # Something that takes long isn't gone.
        time.sleep(3.5)
        said = open(f"{d}/worker").read()
        check("nobody leaves a leader that's there", "again" not in said, said[-200:])
        procs[old - 1].send_signal(signal.SIGSTOP)
        t = time.time(); new = leader(old)
        check("another one leads", True, f"after {time.time() - t:.2f} s")
        ask(new, "PUT", "/workflows/second?kind=nap")
        while ask(new, "GET", "/workflows/second").get("status") != "done" and time.time() < t + 30: time.sleep(0.02)
        check("the worker is back within 7 s", time.time() - t < 7, f"after {time.time() - t:.2f} s")
        client.wait(40)
        said = open(f"{d}/client").read()
        longest = [float(l.split()[1]) for l in said.splitlines() if l.startswith("longest")]
        check("the client is back within 5 s", longest and longest[0] < 5, said.strip().replace("\n", ", ")[-300:])
    finally:
        for p in procs: p.kill()
sys.exit(wrong > 0)
