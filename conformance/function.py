"""Pretends to be a platform for functions, on one machine: `function.py PORT DIR`. Every request runs one."""
import http.server, os, sys, threading, time

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "../sdk/python"))
import clot

PORT, DIR = int(sys.argv[1]), sys.argv[2]
lock, running = threading.Lock(), 0


def note(to, what):
    with open(f"{DIR}/{to}", "ab", 0) as f: f.write(what.encode() + b"\n")


def steps(ctx, input):
    count, ms = map(int, input.split())
    for i in range(count):
        def do(key):
            note("began", f"{ctx.id}.{i}")
            time.sleep(ms / 1000)
            return "ok"
        try: ctx.run(f"step {i}", do, retry="never")
        except clot.Interrupted: ctx.run(f"tell {i}", lambda key: note("told", f"{ctx.id}.{i}"), retry="safe")
    return os.environ.get("CLOT_VERSION", "")


def nap(ctx, input):
    ctx.run("a", lambda key: "ok", retry="safe")
    ctx.sleep(int(input) / 1000)
    return "rested"


IDLE, MOST = float(os.environ.get("IDLE", 200)) / 1000, float(os.environ.get("MOST", 50000)) / 1000
web = clot.on_request({"steps": steps, "nap": nap}, idle=IDLE, most=MOST)
on_lambda = clot.on_lambda({"steps": steps, "nap": nap}, idle=IDLE)


class Context:
    def get_remaining_time_in_millis(self): return 2000 * MOST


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
