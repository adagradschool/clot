"""Do traces say what happened? Runs a pretend OpenTelemetry collector, which is down at first.

    python3 trace_check.py CLOT_SERVER [python|node|bun] [WORKFLOWS]

Needs `opentelemetry-api`. ENGINES says how many engines there are. If `opentelemetry-proto` is installed, everything has to be right for that too. For
Node and Bun, OTEL_FROM=FOLDER/package.json is where OpenTelemetry is installed, or they use a stand-in."""
import atexit, collections, http.server, json, os, random, socket, subprocess, sys, tempfile, threading, time, urllib.request
here = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(here, "..", "sdk", "python"))
import clot
import opentelemetry.context
from opentelemetry import trace

go = clot.signal("go", str)
if sys.argv[1] == "work":
    tried = set()
    def current():
        c = trace.get_current_span().get_span_context()
        return f"00-{c.trace_id:032x}-{c.span_id:016x}-{c.trace_flags:02x}" if c.is_valid else ""
    @clot.step
    def charge() -> str: time.sleep(0.06); return current()
    @clot.step
    async def side(i: int) -> str:
        import asyncio
        await asyncio.sleep(0.02)
        return current()
    @clot.step
    def look(url: str) -> str:
        with urllib.request.urlopen(urllib.request.Request(f"{url}/seen", headers={"traceparent": current()})) as got: return got.read().decode()
    @clot.step
    def pack(who: str) -> str:
        if who not in tried:
            tried.add(who)
            raise OSError("no box")
        return current()
    @clot.step
    def attempt(): raise clot.Failure("no luck")
    @clot.workflow
    def ship() -> str: return pack(clot.id())
    @clot.workflow
    def order(url: str) -> dict:
        inside = charge()
        kid = clot.start(ship, f"{clot.id()}/kid")
        seen = look(url)
        both = clot.all(*[lambda i=i: side(i) for i in (1, 2)])
        clot.sleep("150ms")
        said = go.wait()
        return {"inside": inside, "seen": seen, "both": list(both), "said": said, "kid": kid.result()}
    @clot.workflow
    def broken(): attempt()
    @clot.workflow
    def nothing(): pass
    clot.serve([order, ship, broken, nothing])
    sys.exit()

@clot.workflow
def order(url: str) -> dict: ...
@clot.workflow
def broken(): ...
@clot.workflow
def nothing(): pass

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
    return subprocess.Popen([server, "--log", os.path.join(folder, "log"), "--listen", f"127.0.0.1:{port}", "--workers", "4", "--engines", engines, "--traces", f"{url}/v1/traces", *more, "--", *command],
                            stderr=open(os.path.join(folder, "said"), "a"), env=env)
child = boot()
atexit.register(lambda: child.kill())
c = clot.Client(f"http://127.0.0.1:{port}")
def start(flow, id, input=None, of=None):
    """Like a program that's in the middle of that."""
    span = trace.NonRecordingSpan(trace.SpanContext(int(of[3:35], 16), int(of[36:52], 16), True, trace.TraceFlags(int(of[53:], 16)))) if of else trace.INVALID_SPAN
    with trace.use_span(span): return c.start(flow, id, *([] if input is None else [input]))

began, given = time.time_ns(), {}
for i in range(total):
    # Some are a part of something else already, and some of those shouldn't be traced.
    given[f"o{i}"] = t = rng.choice([None, f"00-{rng.getrandbits(128) | 1:032x}-{rng.getrandbits(64) | 1:016x}-01", f"00-{rng.getrandbits(128) | 1:032x}-{rng.getrandbits(64) | 1:016x}-00"])
    start(order, f"o{i}", url, t)
start(broken, "bad")
# Until all of them wait for it.
for i in range(total):
    while "wait go" not in (h := c.history(f"o{i}")).get("waits_for", []):
        if h["status"] != "running": sys.exit(f"o{i} is {h}")
        time.sleep(0.05)
time.sleep(0.2)
for i in range(total): c.get(order, f"o{i}").send(go, "yes")
answers = {f"o{i}": c.get(order, f"o{i}").result("60s") for i in range(total)}
try: c.get(broken, "bad").result("30s"); wrong.append("it should have failed")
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
    if t: check(a["inside"][3:35] == t[3:35] and a["inside"][-2:] == t[-2:], f"{id} got {a['inside']} from {t}")
    if id not in traced:
        check(not own, f"{id} shouldn't be traced"); check(a["seen"][3:35] == t[3:35], f"{id} didn't pass it on: {a}")
        continue
    names = collections.Counter(s["name"] for s in own)
    check(names == collections.Counter(["order", "charge", "start ship", "look", "side", "side", "sleep", "wait go", "result"]), f"{id} has {names}")
    if len(own) != sum(names.values()) or "order" not in names: continue
    by = {s["name"]: s for s in own}
    root = by["order"]
    check(root.get("parentSpanId") == (t[36:52] if t else None), f"{id} has the parent {root.get('parentSpanId')}, not {t}")
    check(all(s["traceId"] == a["inside"][3:35] for s in own), f"{id} is in several traces")
    check(root["kind"] == 2 and by["look"]["kind"] == 1 and by["start ship"]["kind"] == 4, f"{id} has the wrong kinds")
    for s in own:
        if s is root: continue
        check(s["parentSpanId"] == root["spanId"], f"{s['name']} of {id} isn't below it")
        check(int(root["startTimeUnixNano"]) <= int(s["startTimeUnixNano"]) <= int(s["endTimeUnixNano"]) <= int(root["endTimeUnixNano"]), f"{s['name']} of {id} is outside of it")
        check("status" not in s, f"{s} didn't fail")
    check(began <= int(root["startTimeUnixNano"]) and int(root["endTimeUnixNano"]) <= max(took.values()), f"{id} happened at another time")
    check(by["charge"]["spanId"] == a["inside"][36:52], f"{id} got another span for charge")
    sides = [s for s in own if s["name"] == "side"]
    check({s["spanId"] for s in sides} == {x[36:52] for x in a["both"]}, f"{id} got other spans for its sides")
    check(by["look"]["spanId"] == a["seen"][36:52], f"{id} passed on another span")
    # Each engine has four workers, which all start at once.
    check(59 <= ms(by["charge"]) < 60 + 40 * int(engines), f"charge took {ms(by['charge'])} ms"); check(130 <= ms(by["sleep"]) < 130 + 30 * int(engines), f"it slept {ms(by['sleep'])} ms")
    check(all(19 <= ms(s) < 20 + 40 * int(engines) for s in sides), f"the sides took {[ms(s) for s in sides]} ms")
    check(ms(by["wait go"]) > 100, f"it waited {ms(by['wait go'])} ms")
    kid = [s for s in spans.values() if s.get("parentSpanId") == by["start ship"]["spanId"]]
    check(len(kid) == 1 and kid[0]["name"] == "ship" and kid[0]["traceId"] == root["traceId"], f"{id} has the children {kid}")
    if len(kid) == 1:
        check(about(kid[0], "clot.workflow.id") == f"{id}/kid", f"{kid[0]} isn't the child of {id}")
        packs = [s for s in spans.values() if s.get("parentSpanId") == kid[0]["spanId"]]
        check(len(packs) == 1 and packs[0]["name"] == "pack" and packs[0]["spanId"] == a["kid"][36:52] and int(about(packs[0], "clot.tries") or 0) >= 2 and "status" not in packs[0], f"it packed {packs}")
bad = {s["name"]: s for s in flows["bad"]}
check(set(bad) == {"broken", "attempt"} and all(s.get("status") == {"code": 2, "message": "no luck"} for s in bad.values()), f"bad is {bad}")
check(refused == 3, "it never tried again")

# Nobody gets a trace on their own now, but whoever asks for one does. And what's said in the last moment gets there too, also after a crash.
child.kill(); child.wait(); spans.clear()
child = boot("--traced", "0")
start(broken, "p1"); start(broken, "p2", of="00-" + "ab" * 16 + "-" + "cd" * 8 + "-01"); c._engine.call("PUT", ["workflows", "p3"], {"kind": "broken"}, "", headers={"traceparent": "nonsense"})
for p in ("p1", "p2", "p3"):
    try: c.get(broken, p).result("30s")
    except clot.Failure: pass
arrived(2); time.sleep(1.5)
check(collections.Counter(about(s, "clot.workflow.id") for s in spans.values()) == {"p2": 2} and all(s["traceId"] == "ab" * 16 for s in spans.values()), f"with none, there are {spans}")
child.kill(); child.wait()

# A program with clot inside. What happened last gets out before it ends, and that doesn't take long, whichever engine has it.
os.environ.update(env); spans.clear()
inside = clot.open(os.path.join(folder, "inside"), [nothing], engine=os.path.abspath(server), engines=int(engines), args=["--traces", f"{url}/v1/traces"])
for i in range(8): inside.start(nothing, f"i{i}")
for i in range(8): inside.get(nothing, f"i{i}").result()
at = time.time(); inside.close(); at = time.time() - at
check(len(spans) == 8, f"{len(spans)} of 8 spans were there at the end")
check(at < 1, f"it took {at:.1f} s to close")
said = open(os.path.join(folder, "said")).read()
check("503" in said, "nobody was told that the collector was down")
print(f"{language}, {engines} engine(s): {total} workflows,", "all right" if not wrong else f"{len(wrong)} WRONG, see {folder}", "" if json_format else "(without opentelemetry-proto)")
for w in wrong[:12]: print("  ", w[:600])
sys.exit(bool(wrong))
