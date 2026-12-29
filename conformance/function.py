"""Pretends to be a platform for functions, on one machine: `function.py PORT DIR`. Every request runs one."""
import http.server, os, sys, threading, time

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "../sdk/python"))
import clot

PORT, DIR = int(sys.argv[1]), sys.argv[2]
lock, running = threading.Lock(), 0


def note(to, what):
    with open(f"{DIR}/{to}", "ab", 0) as f: f.write(what.encode() + b"\n")


@clot.step(once=True)
def do(i: int, ms: int) -> str:
    note("began", f"{clot.key().split('#')[0]}.{i}")
    time.sleep(ms / 1000)
    return "ok"
@clot.step
def tell(i: int): note("told", f"{clot.key().split('#')[0]}.{i}")
@clot.step
def quick() -> str: return "ok"


@clot.workflow
def steps(its: list[int]) -> str:
    count, ms = its
    for i in range(count):
        try: do(i, ms)
        except clot.Interrupted: tell(i)
    return os.environ.get("CLOT_VERSION", "")


@clot.workflow
def nap(ms: int) -> str:
    quick()
    clot.sleep(f"{ms}ms")
    return "rested"


IDLE, MOST = int(os.environ.get("IDLE", 200)), int(os.environ.get("MOST", 50000))
web = clot.on_request([steps, nap], idle=f"{IDLE}ms", most=f"{MOST}ms")
on_lambda = clot.on_lambda([steps, nap], idle=f"{IDLE}ms")


class Context:
    def get_remaining_time_in_millis(self): return 2 * MOST


class Platform(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    def log_message(self, *_): pass
    def do_POST(self):
        global running
        if os.path.exists(f"{DIR}/down"): return self.say(500, "down for maintenance")
        with lock: running += 1; note("calls", str(running))
        time.sleep(0.03)
        if self.path == "/lambda":
            got = on_lambda({"headers": dict(self.headers), "requestContext": {"http": {"method": self.command}}}, Context())
            status, text = got["statusCode"], got["body"]
        else:
            said = []
            text = b"".join(web({"REQUEST_METHOD": self.command, "HTTP_AUTHORIZATION": self.headers.get("Authorization")}, lambda s, h: said.append(int(s[:3])))).decode()
            status = said[0]
        with lock: running -= 1
        note("ended", f"{status} {text}")
        self.say(status, text)
    do_GET = do_POST
    def say(self, status, text):
        self.send_response(status)
        self.send_header("Content-Length", str(len(text.encode())))
        self.end_headers()
        self.wfile.write(text.encode())


class Server(http.server.ThreadingHTTPServer): request_queue_size = 128
Server(("127.0.0.1", PORT), Platform).serve_forever()
