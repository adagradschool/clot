"""Kills the engine, the courier and (with WORKERS=3) the workers with `kill -9` while calls are on their way, then compares how
the workflows ended with what the server really saw.

    calls.py BIN [ROUNDS] [CALLS]        exits with 1 if anything is wrong
"""
import collections, json, os, random, signal, socket, subprocess, sys, tempfile, time, urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
BIN = os.path.abspath(sys.argv[1])
ROUNDS = int(sys.argv[2]) if len(sys.argv) > 2 else 4
CALLS = int(sys.argv[3]) if len(sys.argv) > 3 else 3000
AT_ONCE = 500
no_proxy = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def children(pid):
    try:
        return [int(p) for p in open(f"/proc/{pid}/task/{pid}/children").read().split()]
    except OSError:
        return []


def kill(pid):
    try:
        os.kill(pid, signal.SIGKILL)
        return 1
    except ProcessLookupError:
        return 0


def one_round(n, kind):
    dice = random.Random(n)
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    server = subprocess.Popen([sys.executable, f"{HERE}/slow_server.py", str(port)])
    killed = collections.Counter()
    try:
        time.sleep(0.7)
        with tempfile.TemporaryDirectory() as d:
            end = time.time() + 40
            while True:
                # A pipe would fill up and stop it, because nobody reads until it's done.
                page = open(f"{d}/out.txt", "w+")
                p = subprocess.Popen([BIN, "calls", f"http://127.0.0.1:{port}", str(CALLS), kind, str(AT_ONCE), os.environ.get("WORKERS", "0")], cwd=d, stdout=page)
                engine_dies = time.time() + dice.uniform(0.02, 3) if killed["engine"] < 4 else end
                while p.poll() is None and time.time() < engine_dies:
                    time.sleep(dice.uniform(0.01, 1.5))
                    if killed["helpers"] < 2 * (killed["engine"] + 1) and dice.random() < 0.4:
                        # The courier, a worker, or whichever is there.
                        helpers = children(p.pid)
                        killed["helpers"] += kill(dice.choice(helpers)) if helpers else 0
                if p.poll() is None:
                    killed["engine"] += kill(p.pid)
                    p.wait()
                    if time.time() > end:
                        return [f"round {n}: not done after a minute"], killed, {}
                    continue
                page.seek(0)
                out = page.read()
                break
        saw = json.load(no_proxy.open(f"http://127.0.0.1:{port}/seen"))
    finally:
        server.kill()
        server.wait()
    wrong, ends = [], collections.Counter()
    if p.returncode != 0:
        wrong.append(f"round {n}: exit code {p.returncode}")
    for line in out.splitlines():
        who, rest = line.split(" ", 1)
        how = rest.split("result: ")[1].split(" ")[0] if "result: " in rest else rest
        ends[how] += 1
        times = saw["seen"].get(f"/{kind}/{who}", 0)
        if kind == "never" and times > 1: wrong.append(f"{who} was sent {times} times")
        if how == "got" and times == 0: wrong.append(f"{who} has an answer, but the server never saw it")
        if kind.startswith("busy") and (how == "got") != (saw["did"].get(f"/{kind}/{who}", 0) > 0): wrong.append(f"{who} says {how}, but the server did it {saw['did'].get(f'/{kind}/{who}', 0)} times")
        if how == "busy" and times < 3: wrong.append(f"{who} gave up after {times} attempts")
        if how == "not-sent" and times > 0: wrong.append(f"{who} says it wasn't sent, but it was")
        if how not in ("got", "not-sent", "unsure") + (("busy",) if kind == "busy3" else ()): wrong.append(f"{who} ended as {rest}")
        if saw["keys"].get(f"/{kind}/{who}", 1) != 1: wrong.append(f"{who} used more than one key")
    if kind == "never" and ends["unsure"] > AT_ONCE * sum(killed.values()): wrong.append(f"round {n}: {ends['unsure']} in doubt after {sum(killed.values())} kills")
    if sum(ends.values()) != CALLS: wrong.append(f"round {n}: {sum(ends.values())} of {CALLS} ended")
    ends["asked again"] = sum(v - 1 for v in saw["seen"].values())
    return wrong, killed, ends


bad = False
for n in range(ROUNDS):
    n += int(os.environ.get("SEED", 0))
    kind = ("never", "slow", "busy", "busy3")[n % 4]
    wrong, killed, ends = one_round(n, kind)
    print(f"{kind}: killed {dict(killed)}, ended {dict(ends)}", *wrong[:5], sep="\n    " if wrong else "", flush=True)
    bad |= bool(wrong)
sys.exit(bad)
