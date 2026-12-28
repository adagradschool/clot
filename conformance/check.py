"""Is an SDK as good as clot itself?

    check.py BIN same LANGUAGE [SEED] [PROGRAMS]     the SDK and Blood get the same jobs, and have to give the same bytes
    check.py BIN kill LANGUAGE [SEED] [PROGRAMS]     the engine and the workers get killed, and every effect is counted

LANGUAGE is python, typescript or bun. Exits with 1 if anything is wrong.
"""
import collections, glob, os, random, re, signal, socket, subprocess, sys, tempfile, time

HERE = os.path.dirname(os.path.abspath(__file__))
BIN, MODE, LANGUAGE = os.path.abspath(sys.argv[1]), sys.argv[2], sys.argv[3]
SEED, COUNT = int(sys.argv[4]) if len(sys.argv) > 4 else 1, int(sys.argv[5]) if len(sys.argv) > 5 else 300
WORKER = {"python": [sys.executable, f"{HERE}/program.py"], "typescript": ["node", f"{HERE}/program.ts"], "bun": ["bun", f"{HERE}/program.ts"]}[LANGUAGE]
dice = random.Random(SEED)
# Which key each has, if any. It's part of what it's called.
keys, kids = [dice.choice(["", "", "k1", "k2"]) for _ in range(COUNT)], {}


def full(i): return f"@{keys[i]}/p{i}" if keys[i] else f"p{i}"


def word():
    return dice.choice(["a", "b", "tea", "é☃", "𝄞", "x:y"])


def step(depth, n):
    kinds = ["run"] * 3 + ["patch", "patch", "fails", "again", "giveup", "sleep", "wait", "wait", "send", "send", "put", "put", "get", "get", "remove", "clear", "values", "values", "sorry", "fetch"]
    kinds += ["never"] * 2 if MODE == "same" else ["once"] * 2
    kind = dice.choice(kinds + (["all", "all", "child", "child", "race", "race", "any", "good"] if depth == 0 else ["all"] if depth == 1 and dice.random() < 0.2 else []))
    if kind in ("run", "never", "once"): return f"{kind} {dice.randrange(1000)}"
    if kind in ("fails", "again"): return f"{kind} {dice.randint(1, 4)}"
    if kind == "patch": return f"patch {dice.choice('ab')}{dice.randrange(9)}"
    if kind == "sleep": return f"sleep {dice.choice([0, 1, 5, 30])}"
    if kind == "wait": return f"wait {dice.choice('mn')} {dice.choice([0, 5, 60])}"
    if kind == "send": return f"send {full(dice.randrange(COUNT))} {dice.choice('mn')} {word()} {word()}"
    if kind == "put": return f"put {dice.choice('kl')} {word()} {dice.randrange(9)}"
    if kind == "remove": return f"remove {dice.choice('kl')}"
    if kind == "sorry": return f"sorry {word()}"
    if kind == "get": return f"get {dice.choice('kl')}"
    if kind == "fetch": return f"fetch {dice.choice(['fast', 'error', 'hangup', 'binary'])} {dice.choice(['safe', 'never'])} {dice.randint(1, 3)}"
    if kind == "child":  # With a key of its own, because its parent may be waiting for it.
        inside = ",".join(step(1, n) for _ in range(dice.randint(1, 3))).replace(" ", "_").replace(",", "~")
        first = "child" if dice.random() < 0.6 else f"later {dice.choice([1, 20, 60])}"
        kids[n] = dice.choice(["", "k9"])
        return f"{first} c{n} {kids[n]} {inside}"
    if kind in ("race", "any", "good"):
        # Some of them fail.
        ends = lambda: ",fail x" if dice.random() < 0.3 else ""
        return f"{kind} " + "|".join(",".join(step(2, n) for _ in range(dice.randint(1, 3))) + ends() for _ in range(dice.randint(1, 4)))
    if kind == "all" and depth == 0: return "all " + "|".join(",".join(step(2, n) for _ in range(dice.randint(1, 3))) for _ in range(dice.randint(1, 4)))
    return kind


def program():
    out = []
    for n in range(dice.randint(1, 8)):
        out.append(step(0, n))
        if out[-1].startswith(("child", "later")):
            if dice.random() < 0.3: out.append(f"cancel c{n} {kids[n]}")
            if dice.random() < 0.7: out.append(f"answer c{n} {kids[n]}")
    if dice.random() < 0.1: out.append(dice.choice(["fail on purpose é", "failwith {\"a\":\"☃\"} on purpose: é"]))
    if dice.random() < 0.03: out.insert(0, "answer nobody")
    return ";".join(out)


def children(pid):
    try:
        return [int(p) for p in open(f"/proc/{pid}/task/{pid}/children").read().split()]
    except OSError:
        return []


def main():
    wrong = []
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    server = subprocess.Popen([sys.executable, f"{HERE}/../bench/slow_server.py", str(port)])
    killed, t = collections.Counter(), time.time()
    try:
        with tempfile.TemporaryDirectory() as d:
            env = {**os.environ, "SLOW_SERVER": f"http://127.0.0.1:{port}"}
            programs, cancelled = {f"p{i}": program() for i in range(COUNT)}, set()
            with open(f"{d}/programs", "w") as f:
                for who, what in programs.items(): f.write(f"{who}\t{keys[int(who[1:])]}\t{what}\n")
                for who in programs: f.write(f"{dice.choice(['signal', 'reject'])}\t{full(int(who[1:]))}\t{dice.choice('mn')}\t{word()}\n")
                for who in programs:
                    if dice.random() < 0.25:
                        f.write(f"cancel\t{full(int(who[1:]))}\n")
                        cancelled.add(who)
            command = WORKER
            if MODE == "same": command = [sys.executable, f"{HERE}/shadow.py", f"{d}/report", *WORKER, "--", BIN, "worker"]
            else: env["EFFECTS"] = f"{d}/effects"
            # Each time the engine starts, the workers have the next edition of the code. In the third one the
            # old way is gone, so workflows that went it get stuck.
            editions = ["0", "1", "2"] if MODE == "same" else ["1"]
            env["CLOT_VERSION"] = "v-é"
            end = time.time() + 40
            while True:
                errors = open(f"{d}/errors", "a")
                page = open(f"{d}/out", "w+")
                p = subprocess.Popen([BIN, "run", "programs", "3", *command], cwd=d, env={**env, "EDITION": editions[min(killed["engine"], len(editions) - 1)]}, stdout=page, stderr=errors)
                dies = time.time() + dice.uniform(0.2, 1.5) if MODE == "kill" and killed["engine"] < 6 else time.time() + 0.6 if killed["engine"] < len(editions) - 1 else end + 20
                while p.poll() is None and time.time() < dies:
                    time.sleep(dice.uniform(0.02, 0.3) if MODE == "kill" else 0.1)
                    if MODE == "kill" and killed["helpers"] < 3 * (killed["engine"] + 1) and children(p.pid):
                        os.kill(dice.choice(children(p.pid)), signal.SIGKILL)
                        killed["helpers"] += 1
                if p.poll() is not None: break
                p.kill()
                p.wait()
                killed["engine"] += 1
                if time.time() > end:
                    wrong.append("not done after 40 s")
                    break
            page.seek(0)
            ends = dict(line.split("\t") for line in page.read().splitlines())
            if p.returncode: wrong.append(f"exit code {p.returncode}: {open(f'{d}/errors').read()[-600:]}")
            if len(ends) != COUNT: wrong.append(f"{len(ends)} of {COUNT} ended")
            old = new = 0
            for who, how in ends.items():
                # Those that mustn't be repeated and don't catch it end like this if a kill cut them off.
                cut_off = how.startswith("failed interrupted") and killed["engine"] and re.search("again|never|fetch \\w+ never", programs[who])
                # Cancelled before its turn, so it never began.
                called_off = how == "failed cancelled" and who in cancelled
                old += bool(re.search(r"\bold\b", how))
                new += bool(re.search(r"\bnew\b", how))
                if not how.startswith(("done", "failed on purpose")) and not cut_off and not called_off: wrong.append(f"{who} ended as {how}")
            if MODE == "same":
                # The last ones may still be writing theirs.
                end = time.time() + 10
                while any(not os.path.getsize(f) for f in glob.glob(f"{d}/report.*")) and time.time() < end: time.sleep(0.1)
                jobs = sum(int(open(f).read() or 0) for f in glob.glob(f"{d}/report.*"))
                note = f"{jobs} jobs, the same bytes; {old} went the old way, {new} the new one"
                if os.path.exists(f"{d}/report"): wrong.append(open(f"{d}/report").read()[:3000])
                if jobs < COUNT: wrong.append(f"only {jobs} jobs")
            else:
                did = collections.Counter(open(f"{d}/effects").read().split("\n"))
                twice = [k for k, n in did.items() if k.startswith("never") and n > 1]
                if twice: wrong.append(f"done twice: {twice[:5]}")
                unsure = sum(how.count("unsure") + how.count("interrupted") for how in ends.values())
                again = sum(n - 1 for k, n in did.items() if k.startswith("run"))
                note = f"killed {dict(killed)}; {sum(k.startswith('never') for k in did)} never-steps, none twice, {unsure} unsure; {again} safe steps repeated"
    finally:
        server.kill()
        server.wait()
    print(f"{MODE} {LANGUAGE} {SEED}: {COUNT} programs in {time.time() - t:.0f} s; {note}" if not wrong else f"WRONG {MODE} {LANGUAGE} {SEED}\n" + "\n".join(wrong[:6]), flush=True)
    sys.exit(bool(wrong))


main()
