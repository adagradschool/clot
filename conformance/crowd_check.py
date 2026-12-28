#!/usr/bin/env python3
"""More connections than the server may have open files: the others have to wait, but it goes on working, and connections that nobody uses make way.

    python3 conformance/crowd_check.py ./clot-server [FILES] [WORKFLOWS]

With ENGINES=3 and 2000 files, that many share the connections, and more come in than one of them would take.
"""
import os, resource, socket, subprocess, sys, tempfile, time

CLOT, FILES, COUNT = sys.argv[1], int((sys.argv[2:] + ["300"])[0]), int((sys.argv[3:] + ["20000"])[0])
ENGINES = int(os.environ.get("ENGINES", "1"))


def ask(c, method, path, body=b""):
    c.sendall(f"{method} {path} HTTP/1.1\r\nhost: 127.0.0.1\r\ncontent-length: {len(body)}\r\n\r\n".encode() + body)
    return c.recv(4096)[9:12].decode()


class Guest:
    """Keeps its connection until the server says that it's the last answer, like any client."""
    conn, slowest = None, 0

    def ask(self, *what):
        t = time.monotonic()
        if not self.conn: self.conn = connect()
        try: self.conn.sendall(b"")
        except OSError: self.conn = connect()
        c, (method, path, body) = self.conn, (*what, b"")[:3]
        c.sendall(f"{method} {path} HTTP/1.1\r\nhost: 127.0.0.1\r\ncontent-length: {len(body)}\r\n\r\n".encode() + body)
        got = c.recv(4096)
        if b"Connection: close" in got: c.close(); self.conn = None
        self.slowest = max(self.slowest, time.monotonic() - t)
        return got[9:12].decode()


with tempfile.TemporaryDirectory() as d, socket.socket() as s:
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    p = subprocess.Popen([CLOT, "--log", f"{d}/log", "--listen", f"127.0.0.1:{port}", "--engines", str(ENGINES)], stderr=open(f"{d}/err", "w"),
                         preexec_fn=lambda: resource.setrlimit(resource.RLIMIT_NOFILE, (FILES, FILES)))
    connect = lambda: socket.create_connection(("127.0.0.1", port), timeout=10)
    for _ in range(100):
        try: connect().close(); break
        except OSError: time.sleep(0.05)
    wrong, crowd, began = [], [], time.monotonic()
    # Two of three places are taken by those who all want the same workflow, and so the same engine.
    for k in range(FILES * 2 // 3 - 100):
        crowd.append(connect())
        try: got = ask(crowd[-1], "GET", "/workflows/nothing")
        except OSError as e: got = repr(e)
        if got != "404": wrong.append(f"number {k + 1} for one engine hears {got!r}"); break
    for c in crowd: c.close()
    time.sleep(0.3)
    try:
        crowd = [connect() for _ in range(FILES + 200)]
        time.sleep(0.5)
        used = len(os.listdir(f"/proc/{p.pid}/fd"))
        if used > FILES - 50: wrong.append(f"it has {used} of {FILES} files open")
        early = Guest()
        # Enough of them that it needs new files for results.
        for i in range(COUNT):
            got = early.ask("PUT", f"/workflows/{i}?kind=x", b"x" * 1000), early.ask("POST", f"/workflows/{i}/kill")
            if got != ("201", "200"): wrong.append(f"workflow {i}: {got}"); break
            if time.monotonic() > began + 60: wrong.append(f"only {i} workflows in a minute"); break
        if early.slowest > 5: wrong.append(f"someone had to wait for {early.slowest:.1f} s")
        for c in crowd: c.close()
        time.sleep(0.5)
        if ask(connect(), "PUT", "/workflows/after?kind=x") != "201": wrong.append("nobody gets in afterwards")
    except OSError as e: wrong.append(repr(e))
    if p.poll() is not None: wrong.append(f"it ended with {p.returncode}: {open(f'{d}/err').read()[-300:]}")
    p.kill(); p.wait()
print(f"{COUNT} workflows with {FILES + 200} connections and {FILES} files:", "ok" if not wrong else f"WRONG {wrong}")
sys.exit(bool(wrong))
