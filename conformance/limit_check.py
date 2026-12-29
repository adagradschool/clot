"""Do limits hold on real servers, whatever SDK asks for them, while the servers keep getting killed?

    python3 limit_check.py CLOT_SERVER [python|typescript] [WORKFLOWS] [KILLS] [SEED]

Workflows call a small web server of ours, which counts how many of each pool are there at once. The limits
change meanwhile. With CLUSTER=3, that's three machines, and ENGINES says
how many engines there are."""
import collections, http.server, os, random, socket, subprocess, sys, tempfile, threading, time, urllib.request
here = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(here, "..", "sdk", "python"))
import clot
from raw import Raw

if len(sys.argv) > 1 and sys.argv[1] == "work":
    url = sys.argv[2]
    def ask_for(path): return urllib.request.urlopen(f"{url}/{path}").read().decode()
    @clot.step
    def call(id: str) -> str: return ask_for(id)
    # Together at most two, whoever they belong to.
    @clot.step(limit=2)
    def few(id: str) -> str: return ask_for(f"{id}.few")
    def twice() -> str:
        call(clot.id())
        few(clot.id())
        clot.sleep("50ms")
        return call(clot.id())
    pay, job = clot.workflow(twice), clot.workflow(twice)
    pay.name, job.name = "pay", "job"
    clot.serve([pay, job])
    sys.exit()

@clot.workflow
def twice() -> str: ...

server, language, total, kills, seed = sys.argv[1], (sys.argv[2:] + ["python"])[0], *(int(a) for a in (sys.argv[3:] + ["400", "6", "1"][max(len(sys.argv) - 3, 0):]))
rng, folder, size = random.Random(seed), tempfile.mkdtemp(), int(os.environ.get("CLUSTER", "1"))
wrong, lock, there, most, limits, seen, epoch = [], threading.Lock(), collections.Counter(), collections.Counter(), {}, collections.Counter(), 0

def pools(id):
    pool = id.rsplit(".", 1)[1].split("-")
    return ["-".join(pool[:i + 1]) for i in range(len(pool))]

class Counter(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    def do_GET(self):
        id = self.path[1:].replace("%2F", "/")
        with lock:
            mine = epoch
            for p in pools(id):
                there[p] += 1
                seen[p] = max(seen[p], there[p])
                if there[p] > limits.get(p, 10**9): wrong.append(f"{there[p]} of {p}, and the limit is {limits[p]}")
        time.sleep(0.01)
        with lock:
            # Calls from before a crash don't count: the engine can't know about them.
            if mine == epoch:
                for p in pools(id): there[p] -= 1
        try: self.send_response(200); self.send_header("Content-Length", "2"); self.end_headers(); self.wfile.write(b"ok")
        except OSError: self.close_connection = True
    def log_message(self, *a): pass
class Web(http.server.ThreadingHTTPServer): request_queue_size = 200
web = Web(("127.0.0.1", 0), Counter); web.daemon_threads = True
threading.Thread(target=web.serve_forever, daemon=True).start()
counter = f"http://127.0.0.1:{web.server_port}"

def port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0)); return s.getsockname()[1]
ports = [port() for _ in range(size)]
urls = [f"http://127.0.0.1:{p}" for p in ports]
members = ",".join(f"127.0.0.1:{port()}={u}" for u in urls)
env = {k: v for k, v in os.environ.items() if "proxy" not in k.lower()} | {"CLOT_SECRET": "a secret for the test"}
script = f"""import {{ id, serve, sleep, step, workflow }} from "{here}/../sdk/typescript/clot.ts";
const ask = async path => await (await fetch("{counter}/" + path)).text();
const call = step("call", ask), few = step("few", who => ask(who + ".few"), {{ limit: 2 }});
const twice = async () => {{ await call(id()); await few(id()); await sleep("50ms"); return await call(id()); }};
await serve([workflow("pay", twice), workflow("job", twice)]);"""
open(os.path.join(folder, "work.ts"), "w").write(script)
command = [sys.executable, os.path.abspath(__file__), "work", counter] if language == "python" else ["node", os.path.join(folder, "work.ts")]
said = open(os.path.join(folder, "said"), "w")
def boot(i, first=False):
    return subprocess.Popen([server, "--log", os.path.join(folder, f"{i}.log"), "--listen", f"127.0.0.1:{ports[i]}", "--workers", "4", "--allow-http", "--allow-private", "--engines", os.environ.get("ENGINES", "1"),
                             *(["--members", members, "--member", str(i + 1)] if size > 1 else []), *(["--first-time"] if first and size > 1 else []), "--", *command], stderr=said, env=env)
children = [boot(i, True) for i in range(size)]
c, raw = clot.Client(urls), Raw(urls)
def all_limits(): return ask(lambda: raw("GET", "limits"))["limits"]
def ask(what):
    while True:
        try: return what()
        except clot.Refused: raise
        except Exception: time.sleep(0.02)
def limit(pool, most):
    # Once it's higher, more may come before we hear about it. Once it's lower, those that are there may stay.
    with lock:
        before = limits.get(pool, 10**9)
        limits[pool] = max(before, most)
    ask(lambda: raw("PUT", "limits", pool=pool.replace("-", "/"), most=most))
    # Some of those may still be on their way to us, so only the engine knows when they're gone.
    end = time.time() + 20
    while next(x["running"] for x in all_limits() if x["pool"] == pool.replace("-", "/")) > most:
        if time.time() > end: wrong.append(f"more than {most} of {pool} for 20 s"); return
        time.sleep(0.005)
    with lock: limits[pool] = most
def kill():
    global epoch
    i = rng.randrange(size)
    children[i].kill(); children[i].wait(); time.sleep(0.2)
    with lock: epoch += 1; there.clear()
    children[i] = boot(i)
for pool, n in (("pay", 5), ("pay-a", 2), ("job", 1)): limit(pool, n)
limits["few"] = 2
names = ["pay.pay", "pay.pay-a", "pay.pay-b", "job.job", "pay.pay-b"]
ids = {}
for n in range(total):
    kind, pool = names[n % 5].split(".") if n % 25 else ("pay", "pay-a")
    id = f"w{n}.{pool}"
    ids[id] = kind
    ask(lambda: raw("PUT", "workflows", id, kind=kind, pool="" if pool == kind else pool.replace("-", "/")))
    if n % (total // 8 or 1) == 1: limit("pay", rng.randrange(1, 7)); limit("pay-a", rng.randrange(1, 4))
    if kills and n % (total // kills or 1) == total // kills // 2: kill()
try: raw("PUT", "limits", pool="a//b", most=1); wrong.append("a bad name was fine")
except clot.Refused: pass
end = time.time() + 90
for id, kind in ids.items():
    got = ask(lambda: c.get(twice, id).result(timeout=f"{max(1, end - time.time()):.0f}s")) if time.time() < end else "too late"
    if got != "ok": wrong.append(f"{id} says {got}")
left = {x["pool"]: x for x in all_limits()}
if set(left) != {"pay", "pay/a", "job"} or any(x["running"] or x["waiting"] for x in left.values()): wrong.append(f"in the end: {left}")
if left["pay"]["most"] != limits["pay"]: wrong.append("the limit is another one")
ask(lambda: raw("DELETE", "limits", pool="pay"))
if "pay" in {x["pool"] for x in all_limits()}: wrong.append("a limit is still there")
for p in children: p.kill()
said.close()
bad = [l for l in open(said.name) if "clot:" in l and "damag" in l]
print(f"{total} workflows in {language} on {size} with {os.environ.get("ENGINES", "1")} engines, {kills} kills, at most {dict(seen)} at once")
print("fine" if not wrong and not bad else f"{len(wrong)} wrong: {wrong[:6]} {bad[:3]}")
sys.exit(bool(wrong or bad))
