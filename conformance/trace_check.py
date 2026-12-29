"""Do traces say what happened? Runs a pretend OpenTelemetry collector, which is down at first.

    python3 trace_check.py CLOT_SERVER [python|node|bun] [WORKFLOWS]

ENGINES says how many engines there are. If `opentelemetry-proto` is installed, everything has to be right for that too."""
import collections, http.server, json, os, random, socket, subprocess, sys, tempfile, threading, time
here = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(here, "..", "sdk", "python"))
import clot

if sys.argv[1] == "work":
    tried = set()
    def order(ctx, url):
        def slow(c, s): time.sleep(s); return c.traceparent or ""
        inside = ctx.run("charge", lambda key: slow(ctx, 0.06), retry="safe")
        kid = ctx.start("kid", "ship", key="k")
        seen = ctx.fetch(f"{url}/seen?secret=1", retry="safe").body
        both = ctx.all([lambda c, i=i: c.run(f"side {i}", lambda key: slow(c, 0.02), retry="safe") for i in (1, 2)])
        ctx.sleep(0.15)
        said = ctx.wait("go")
        return json.dumps({"own": ctx.traceparent or "", "inside": inside, "seen": seen, "both": both, "said": said, "kid": ctx.result(kid).text})
    def ship(ctx, x):
        def pack(key):
            if ctx.id not in tried:
                tried.add(ctx.id)
                raise OSError("no box")
        ctx.run("pack", pack, retry="safe", backoff=clot.Backoff(first=0.05))
        return ctx.traceparent or ""
    def broken(ctx, x):
        def no(key): raise clot.Failure("no luck")
        ctx.run("try", no, retry="safe")
    clot.serve({"order": order, "ship": ship, "broken": broken})
    sys.exit()

server, language, total = sys.argv[1], (sys.argv[2:] + ["python"])[0], int((sys.argv[3:] + ["40"])[0])
engines, folder, rng = os.environ.get("ENGINES", "1"), tempfile.mkdtemp(), random.Random(7)
spans, refused, wrong, lock = {}, 0, [], threading.Lock()
try:
    from google.protobuf import json_format
    from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import ExportTraceServiceRequest
except ImportError:
    json_format = None

class Web(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    def answer(self, status, body=b"{}"):
        self.send_response(status); self.send_header("Content-Length", str(len(body))); self.end_headers(); self.wfile.write(body)
    def do_GET(self): self.answer(200, (self.headers.get("traceparent") or "").encode())
    def do_POST(self):
        global refused
        body = self.rfile.read(int(self.headers["Content-Length"]))
        with lock:
            if refused < 3:
                refused += 1
                return self.answer(503)
            if self.path != "/v1/traces" or self.headers["Content-Type"] != "application/json" or self.headers["api-key"] != "a b": wrong.append(f"asked for {self.path} with {dict(self.headers)}")
            sent = json.loads(body)
            for r in sent["resourceSpans"]:
                if {"key": "service.name", "value": {"stringValue": "shop"}} not in r["resource"]["attributes"]: wrong.append("the service has another name")
                for scope in r["scopeSpans"]:
                    for s in scope["spans"]:
                        if s["spanId"] in spans: wrong.append(f"it came twice: {s} {spans[s['spanId']]}")
                        spans[s["spanId"]] = json.loads(json.dumps(s))
                        # The format has these in hex, but the library's JSON has them in base64.
                        s["traceId"], s["spanId"], s["parentSpanId"] = "AAAA", "AAAA", "AAAA"
            if json_format:
                try: json_format.Parse(json.dumps(sent), ExportTraceServiceRequest())
                except json_format.ParseError as e: wrong.append(f"not OTLP: {e}")
        self.answer(200)
    def log_message(self, *a): pass
class Webs(http.server.ThreadingHTTPServer): request_queue_size = 200
web = Webs(("127.0.0.1", 0), Web); web.daemon_threads = True
threading.Thread(target=web.serve_forever, daemon=True).start()
url = f"http://127.0.0.1:{web.server_port}"
with socket.socket() as s: s.bind(("127.0.0.1", 0)); port = s.getsockname()[1]
env = {k: v for k, v in os.environ.items() if "proxy" not in k.lower()} | {"OTEL_EXPORTER_OTLP_HEADERS": "api-key=a%20b", "OTEL_SERVICE_NAME": "shop"}
command = [sys.executable, os.path.abspath(__file__), "work"] if language == "python" else [language, os.path.join(here, "trace_work.ts")]
def boot(*more):
    return subprocess.Popen([server, "--log", os.path.join(folder, "log"), "--listen", f"127.0.0.1:{port}", "--workers", "4", "--allow-http", "--allow-private", "--engines", engines, "--traces", f"{url}/v1/traces", *more, "--", *command],
                            stderr=open(os.path.join(folder, "said"), "a"), env=env)
child = boot()
c = clot.Client(f"http://127.0.0.1:{port}")

began, given = time.time_ns(), {}
for i in range(total):
    # Some are a part of something else already, and some of those shouldn't be traced.
    given[f"o{i}"] = t = rng.choice([None, f"00-{rng.getrandbits(128) | 1:032x}-{rng.getrandbits(64) | 1:016x}-01", f"00-{rng.getrandbits(128) | 1:032x}-{rng.getrandbits(64) | 1:016x}-00"])
    c.start(f"o{i}", "order", url, traceparent=t)
c.start("bad", "broken")
# Until all of them wait for it.
for i in range(total):
    while "wait go" not in c.history(f"o{i}").get("waits_for", []): time.sleep(0.05)
time.sleep(0.2)
for i in range(total): c.signal(f"o{i}", "go", "yes")
answers = {f"o{i}": json.loads(c.result(f"o{i}", 60)) for i in range(total)}
try: c.result("bad", 30); wrong.append("it should have failed")
except clot.Failure: pass
took = {k: time.time_ns() for k in answers}

def arrived(n):
    end = time.time() + 20
    while time.time() < end:
        with lock:
            if len(spans) >= n: return
        time.sleep(0.1)
traced = [k for k, t in given.items() if not t or t.endswith("-01")]
arrived(len(traced) * 11 + 2)
time.sleep(1.5)

def about(s, key): return next((a["value"]["stringValue"] for a in s["attributes"] if a["key"] == key), None)
flows = collections.defaultdict(list)
for s in spans.values(): flows[about(s, "clot.workflow.id")].append(s)
def check(yes, what):
    if not yes: wrong.append(what)
def ms(s): return (int(s["endTimeUnixNano"]) - int(s["startTimeUnixNano"])) / 1e6
for id, t in given.items():
    a, own = answers[id], flows.get(id, [])
    if t: check(a["own"][3:35] == t[3:35] and a["own"][-2:] == t[-2:], f"{id} got {a['own']} from {t}")
    if id not in traced:
        check(not own, f"{id} shouldn't be traced"); check(a["seen"][3:35] == t[3:35], f"{id} didn't pass it on: {a}")
        continue
    names = collections.Counter(s["name"] for s in own)
    check(names == collections.Counter(["order", "charge", "start ship", "fetch GET", "side 1", "side 2", "sleep", "wait go", "result"]), f"{id} has {names}")
    if len(own) != sum(names.values()) or "order" not in names: continue
    by = {s["name"]: s for s in own}
    root = by["order"]
    check(root.get("parentSpanId") == (t[36:52] if t else None), f"{id} has the parent {root.get('parentSpanId')}, not {t}")
    check(all(s["traceId"] == a["own"][3:35] for s in own), f"{id} is in several traces")
    check(root["kind"] == 2 and by["fetch GET"]["kind"] == 3 and by["start ship"]["kind"] == 4, f"{id} has the wrong kinds")
    check(root["spanId"] == a["own"][36:52], f"{id} thinks its span is another")
    for s in own:
        if s is root: continue
        check(s["parentSpanId"] == root["spanId"], f"{s['name']} of {id} isn't below it")
        check(int(root["startTimeUnixNano"]) <= int(s["startTimeUnixNano"]) <= int(s["endTimeUnixNano"]) <= int(root["endTimeUnixNano"]), f"{s['name']} of {id} is outside of it")
        check("status" not in s, f"{s} didn't fail")
    check(began <= int(root["startTimeUnixNano"]) and int(root["endTimeUnixNano"]) <= max(took.values()), f"{id} happened at another time")
    check(by["charge"]["spanId"] == a["inside"][36:52], f"{id} got another span for charge")
    check([by["side 1"]["spanId"], by["side 2"]["spanId"]] == [x[36:52] for x in a["both"]], f"{id} got other spans for its sides")
    check(by["fetch GET"]["spanId"] == a["seen"][36:52], f"{id} passed on another span")
    check(about(by["fetch GET"], "clot.step") == f"fetch GET {url}/seen", f"{id} says {about(by['fetch GET'], 'clot.step')}")
    check(59 <= ms(by["charge"]) < 100, f"charge took {ms(by['charge'])} ms"); check(145 <= ms(by["sleep"]) < 155, f"it slept {ms(by['sleep'])} ms")
    check(19 <= ms(by["side 1"]) < 60 and 19 <= ms(by["side 2"]) < 60, f"the sides took {ms(by['side 1'])} and {ms(by['side 2'])} ms")
    check(ms(by["wait go"]) > 100, f"it waited {ms(by['wait go'])} ms")
    kid = [s for s in spans.values() if s.get("parentSpanId") == by["start ship"]["spanId"]]
    check(len(kid) == 1 and kid[0]["name"] == "ship" and kid[0]["traceId"] == root["traceId"], f"{id} has the children {kid}")
    if len(kid) == 1:
        check(about(kid[0], "clot.workflow.key") == "k" and a["kid"][36:52] == kid[0]["spanId"], f"{kid[0]} isn't {a['kid']}")
        packs = [s for s in spans.values() if s.get("parentSpanId") == kid[0]["spanId"]]
        check(len(packs) == 1 and packs[0]["name"] == "pack" and int(about(packs[0], "clot.tries") or 0) >= 2 and "status" not in packs[0], f"it packed {packs}")
bad = {s["name"]: s for s in flows["bad"]}
check(set(bad) == {"broken", "try"} and all(s.get("status") == {"code": 2, "message": "no luck"} for s in bad.values()), f"bad is {bad}")
metrics = c.metrics() if hasattr(c, "metrics") else ""
check(refused == 3, "it never tried again")

# Nobody gets a trace on their own now, but whoever asks for one does. And what's said in the last moment gets there too, also after a crash.
child.kill(); child.wait(); spans.clear()
child = boot("--traced", "0")
c.start("p1", "broken"); c.start("p2", "broken", traceparent="00-" + "ab" * 16 + "-" + "cd" * 8 + "-01"); c.start("p3", "broken", traceparent="nonsense")
for p in ("p1", "p2", "p3"):
    try: c.result(p, 30)
    except clot.Failure: pass
arrived(2); time.sleep(1.5)
check(collections.Counter(about(s, "clot.workflow.id") for s in spans.values()) == {"p2": 2} and all(s["traceId"] == "ab" * 16 for s in spans.values()), f"with none, there are {spans}")
child.kill(); child.wait()

# A program with clot inside. What happened last gets out before it ends, and that doesn't take long, whichever engine has it.
os.environ.update(env); spans.clear()
inside = clot.open(os.path.join(folder, "inside"), {"nothing": lambda ctx, x: x}, engine=os.path.abspath(server), engines=int(engines), args=["--traces", f"{url}/v1/traces", "--allow-http", "--allow-private"])
for i in range(8): inside.start(f"i{i}", "nothing")
for i in range(8): inside.result(f"i{i}")
at = time.time(); inside.close(); at = time.time() - at
check(len(spans) == 8, f"{len(spans)} of 8 spans were there at the end")
check(at < 1, f"it took {at:.1f} s to close")
said = open(os.path.join(folder, "said")).read()
check("503" in said, "nobody was told that the collector was down")
print(f"{language}, {engines} engine(s): {total} workflows,", "all right" if not wrong else f"{len(wrong)} WRONG, see {folder}", "" if json_format else "(without opentelemetry-proto)")
for w in wrong[:12]: print("  ", w[:600])
sys.exit(bool(wrong))
