"""Clients in one language talk to workflows in another over HTTP, while the server is killed again and again.

    api_check.py CLOT CLIENT WORKER [COUNT] [KILLS]      # each is python, typescript or bun

With FAR=N, two workers connect to the server, with N connections each. They're killed too, or told to stop.
"""
import collections, json, os, random, signal, socket, subprocess, sys, tempfile, time

HERE = os.path.dirname(os.path.abspath(__file__))
CLOT, CLIENT, WORKER = os.path.abspath(sys.argv[1]), sys.argv[2], sys.argv[3]
COUNT, KILLS = int(sys.argv[4]) if len(sys.argv) > 4 else 600, int(sys.argv[5]) if len(sys.argv) > 5 else 12
RUN = {"python": [sys.executable, f"{HERE}/api.py"], "typescript": ["node", f"{HERE}/api.ts"], "bun": ["bun", f"{HERE}/api.ts"]}

FAR = os.environ.get("FAR")
with socket.socket() as s:
    s.bind(("127.0.0.1", 0))
    PORT = s.getsockname()[1]
with tempfile.TemporaryDirectory() as d:
    env = {k: v for k, v in os.environ.items() if "proxy" not in k.lower()} | {"EFFECTS": f"{d}/effects"}
    log = open(f"{d}/server", "w")
    memory = "4000" if WORKER == "bun" else "512"
    server = lambda: subprocess.Popen([CLOT, "--log", f"{d}/log", "--listen", f"127.0.0.1:{PORT}", *([] if FAR else ["--workers", "2", "--memory", memory, "--", *RUN[WORKER], "worker"])], env=env, stdout=log, stderr=log)
    far = lambda: subprocess.Popen([*RUN[WORKER], "far", f"http://127.0.0.1:{PORT}", FAR], env=env, stdout=log, stderr=log)
    began, p, helpers = time.time(), server(), [far(), far()] if FAR else []
    ends = collections.Counter()
    client = subprocess.Popen([*RUN[CLIENT], "client", f"http://127.0.0.1:{PORT}", str(COUNT)], env=env, stdout=open(f"{d}/out", "w"))
    kills = 0
    try:
        while client.poll() is None and time.time() < began + 90:
            time.sleep(random.uniform(0.1, 0.7))
            if p.poll() is not None: sys.exit(f"the server ended by itself: {open(f'{d}/server').read()[-500:]}")
            for i, h in enumerate(helpers):
                if h.poll() is not None: sys.exit(f"a worker ended by itself: {open(f'{d}/server').read()[-500:]}")
                if random.random() < 0.3 and kills < KILLS:
                    kindly = random.random() < 0.5
                    h.send_signal(signal.SIGTERM if kindly else signal.SIGKILL)
                    # -15: it was still starting.
                    if h.wait(5) not in ((0, -15) if kindly else (-9,)): sys.exit(f"a worker didn't stop well: {h.returncode}")
                    helpers[i], ends[kindly] = far(), ends[kindly] + 1
            if kills < KILLS and (not FAR or random.random() < 0.5):
                p.send_signal(signal.SIGKILL)
                p.wait()
                kills, p = kills + 1, server()
        took = time.time() - began
        if client.poll() != 0: sys.exit(f"the client {'failed' if client.poll() else 'hangs'}: {open(f'{d}/server').read()[-500:]}")
    finally:
        for x in [p, client, *helpers]: x.kill()
    did = collections.Counter(open(f"{d}/effects").read().split("\n")[:-1])
    lines = [json.loads(x) for x in open(f"{d}/out")]
    wrong, unsure = [], 0
    for n, sent, out, kept, again in lines:
        unsure += sum(ok is None for _, ok in sent)
        # What was acknowledged arrived once and in order. What wasn't may have.
        left, fine = list(kept), True
        for m, ok in sent:
            if left and left[0] == m: left.pop(0)
            elif ok: fine = False
        if left or not fine or any(ok is False for _, ok in sent): wrong.append(f"{n}: sent {sent}, got {kept}")
        if out != ("seven" if n % 10 == 7 else kept): wrong.append(f"{n}: ended with {out}, not {kept}")
        if again: wrong.append(f"{n}: started twice")
        if did[str(n)] > 1 or did[str(n)] + (did[f"{n} unsure"] > 0) == 0: wrong.append(f"{n}: did it {did[str(n)]} times")
    if sorted(x[0] for x in lines) != list(range(COUNT)): wrong.append(f"{len(lines)} of {COUNT} finished")
    print(f"{CLIENT} -> {WORKER}: {len(lines)} workflows in {took:.0f} s, {kills} kills{f", {ends[False]} workers killed and {ends[True]} stopped" if FAR else ""}, {unsure} signals and {sum(k.endswith('unsure') for k in did)} effects unsure:", "ok" if not wrong else f"{len(wrong)} WRONG {wrong[:4]}")
    sys.exit(bool(wrong))
