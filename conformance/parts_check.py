#!/usr/bin/env python3
"""A cluster with several engines, started the wrong way.

    python3 conformance/parts_check.py ./clot-server

With another number of engines, with one of its logs missing, or with old logs of just one engine, it has to say what's wrong and do
nothing. After a crash during the very first start, starting again has to work.
"""
import glob, json, os, shutil, signal, socket, subprocess, sys, tempfile, time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "../sdk/python"))
import clot

CLOT = os.path.abspath(sys.argv[1])
ENV = {k: v for k, v in os.environ.items() if "proxy" not in k.lower()} | {"CLOT_SECRET": "a secret for the test"}
WORKER = """
import sys; sys.path.insert(0, %r)
import clot
@clot.step
def double(n: int) -> int: return n * 2
@clot.workflow
def child(n: int) -> int: return double(n)
@clot.workflow
def parent(n: int) -> int: return clot.start(child, f"{clot.id()} child", n).result()
clot.serve([parent, child], url=sys.argv[1].split(","))
""" % os.path.join(HERE, "../sdk/python")
bad = []


@clot.workflow
def parent(n: int) -> int: ...


def check(what, ok, more=""):
    print("ok  " if ok else "BAD ", what, "" if ok else more, flush=True)
    if not ok: bad.append(what)


def ports(n):
    s = [socket.socket() for _ in range(n)]
    for x in s: x.bind(("127.0.0.1", 0))
    got = [x.getsockname()[1] for x in s]
    for x in s: x.close()
    return got


d = tempfile.mkdtemp()
web, peer = ports(3), ports(3)
urls = [f"http://127.0.0.1:{p}" for p in web]
members = ",".join(f"127.0.0.1:{p}={u}" for p, u in zip(peer, urls))
running = {}


def boot(i, *more, engines=3):
    args = [CLOT, "--log", f"{d}/{i}/log", "--listen", f"127.0.0.1:{web[i]}", "--members", members, "--member", str(i + 1), *more]
    if engines: args += ["--engines", str(engines)]
    os.makedirs(f"{d}/{i}", exist_ok=True)
    running[i] = subprocess.Popen(args, env=ENV, stdout=open(f"{d}/{i}.out", "w"), stderr=subprocess.STDOUT)


def stop(*which):
    for i in which or list(running):
        p = running.pop(i, None)
        if p: p.kill(); p.wait()


def refuses(i, *more, engines=3):
    """What it says when it ends by itself, or nothing if it doesn't."""
    boot(i, *more, engines=engines)
    try: code = running[i].wait(5)
    except subprocess.TimeoutExpired: stop(i); return ""
    del running[i]
    said = open(f"{d}/{i}.out").read()
    return said if code else ""


def all_led(among=urls):
    """Every engine has a leader."""
    late = time.time() + 20
    client = clot.Client(among)
    while time.time() < late:
        try: client.versions(); return True
        except Exception: time.sleep(0.1)
    return False


def work(tag, n=60):
    client = clot.Client(urls)
    w = subprocess.Popen([sys.executable, "-c", WORKER, ",".join(urls)], env=ENV, stderr=subprocess.DEVNULL)
    try:
        for i in range(n): client.start(parent, f"{tag}{i}", i)
        got = [client.get(parent, f"{tag}{i}").result(timeout="30s") for i in range(n)]
        return got == [2 * i for i in range(n)] or print("    ", got[:5])
    except Exception as e:
        print("    ", repr(e)); return False
    finally:
        w.terminate(); w.wait()


try:
    for i in range(3): boot(i, "--first-time")
    check("three engines on three machines work", all_led() and work("a"))
    stop()
    before = {f: open(f, "rb").read() for i in range(3) for f in glob.glob(f"{d}/{i}/log*") if os.path.isfile(f)}
    for n in (0, 2, 4):
        said = refuses(0, engines=n)
        check(f"with {n or 1} engines instead, it says no", "engines" in said, repr(said))
    check("and leaves the logs alone", all(open(f, "rb").read() == b for f, b in before.items()))
    for i in range(3): boot(i)
    check("then it goes on with three", all_led() and work("b"))

    stop(1)
    os.rename(f"{d}/1/log.1", f"{d}/aside")
    said = refuses(1)
    check("with a log missing, a machine says which engine's", "engine 1" in said, repr(said))
    os.rename(f"{d}/aside", f"{d}/1/log.1")
    boot(1)
    check("with the log back, it works again", all_led() and work("c"))

    # It broke altogether. Then it gets new disks, and dies in between.
    stop(1); shutil.rmtree(f"{d}/1")
    boot(1, "--replace"); time.sleep(3); stop(1)
    os.remove(f"{d}/1/log")
    boot(1, "--replace")
    late = time.time() + 30  # The old one has to be gone for 10 s.
    said = lambda: open(f"{d}/1.out").read()
    while time.time() < late and said().count("is in the cluster") < 3: time.sleep(0.1)
    check("replacing a machine can be done in two goes", said().count("is in the cluster") == 3, said())
    stop(0)
    check("and then another one can fail", all_led(urls[1:]) and work("d"))
    boot(0); time.sleep(1)

    # The logs of engine 1 go back to what they were, on all machines.
    stop()
    for i in range(3): shutil.copytree(f"{d}/{i}", f"{d}/copy/{i}")
    for i in range(3): boot(i)
    check("everything starts again", all_led() and work("e"))
    stop()
    for i in range(3):
        for f in glob.glob(f"{d}/{i}/log.1*"): shutil.rmtree(f) if os.path.isdir(f) else os.remove(f)
        for f in glob.glob(f"{d}/copy/{i}/log.1*"): (shutil.copytree if os.path.isdir(f) else shutil.copy)(f, f"{d}/{i}/{os.path.basename(f)}")
    for i in range(3): boot(i)
    late = time.time() + 25
    while time.time() < late and all(p.poll() is None for p in running.values()): time.sleep(0.1)
    said = "".join(open(f"{d}/{i}.out").read() for i in range(3))
    check("with old logs of one engine, it stops instead of guessing", "don't belong together" in said, said[-600:])
finally:
    stop()

# A crash while the logs were being made: the first one's is made last.
shutil.rmtree(d); os.makedirs(d)
try:
    for i in range(3): boot(i, "--first-time")
    time.sleep(1.5)
    stop()
    for i in range(3): shutil.rmtree(f"{d}/{i}") if i else os.remove(f"{d}/{i}/log")
    for i in range(3): boot(i, "--first-time")
    check("after a crash during the first start, starting again works", all_led() and work("f"))
finally:
    stop()
    shutil.rmtree(d, ignore_errors=True)
print("starting the wrong way is handled" if not bad else f"{len(bad)} BAD: {bad}")
sys.exit(bool(bad))
