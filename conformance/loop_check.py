"""Do endless workflows lose nothing, stay quick and keep their old steps, while the servers get killed?

    loop_check.py SERVER python|typescript|bun [CHATS] [MESSAGES] [KILLS] [SEED]

Each chat is one `loop` that gets numbers and adds them up, with a step for each, and now and then two things side by side, a lock or a child. Checkpoints
come all the time, and after each kill the setting for them is another one. In the end every sum has to be right, every step must have had the same key however often it was tried, and what was before each
checkpoint has to be there, with every number once. With CLUSTER=3, that's three machines, and with ENGINES=3 three engines in each."""
import collections, json, os, random, shutil, socket, subprocess, sys, tempfile, threading, time
HERE = os.path.dirname(os.path.abspath(__file__))
SDK = os.path.join(os.path.dirname(HERE), "sdk")
sys.path.insert(0, os.path.join(SDK, "python"))
import clot
from raw import Raw

SERVER, LANG = os.path.abspath(sys.argv[1]), sys.argv[2]
CHATS, MESSAGES, KILLS, SEED = (int(a) for a in sys.argv[3:] + ["24", "150", "6", "1"][len(sys.argv) - 3:])
SIZE, ENGINES, EVERY = int(os.environ.get("CLUSTER", "1")), os.environ.get("ENGINES", "1"), 15
PY = f'''
import dataclasses, os, sys; sys.path.insert(0, {os.path.join(SDK, "python")!r}); import clot
said = clot.signal("said", int)
@dataclasses.dataclass
class Sum:
    last: int = 0
    total: int = 0
@clot.step
def add(n: int) -> int:
    with open(os.environ["DID"], "a") as f: f.write(clot.key().split("#")[0] + " " + str(n) + " " + clot.key() + "\\n")
    return n
@clot.workflow
def kid(n: int) -> int: return n
@clot.workflow
def chat() -> int:
    def hear(s: Sum):
        n = said.wait()
        if n < 0: return clot.done(s.total)
        # It can come twice, if a server died before it could say that it has it.
        if n <= s.last: return s
        if n % 10 == 3:
            got, _ = clot.all(lambda: add(n), lambda: clot.sleep("1ms"))
        elif n % 10 == 6:
            with clot.lock("the lock"): got = add(n)
        elif n % 10 == 9: got = clot.start(kid, f"{{clot.id()}}-{{n}}", add(n)).result()
        else: got = add(n)
        return Sum(n, s.total + got)
    return clot.loop(Sum(), hear)
@clot.step
def big(n: int) -> str: return "x" * 300_000
@clot.workflow
def heavy():
    def hear(n: int):
        said.wait(); big(n)
        return clot.done(n) if n == 5 else n + 1
    clot.progress(clot.loop(1, hear))
    said.wait()
clot.serve([chat, kid, heavy])
'''
TS = f'''
import {{ appendFileSync }} from "node:fs";
import * as clot from {json.dumps(os.path.join(SDK, "typescript", "clot.ts"))};
const said = clot.signal<number>("said");
const add = clot.step("add", async (n: number) => {{ appendFileSync(process.env.DID!, `${{clot.key().split("#")[0]}} ${{n}} ${{clot.key()}}\\n`); return n; }});
const kid = clot.workflow("kid", async (n: number) => n);
const chat = clot.workflow("chat", async () => clot.loop({{ last: 0, total: 0 }}, async s => {{
  const n = await said.wait();
  if (n < 0) return clot.done(s.total);
  // It can come twice, if a server died before it could say that it has it.
  if (n <= s.last) return s;
  let got: number;
  if (n % 10 === 3) [got] = await clot.all([() => add(n), () => clot.sleep("1ms")]);
  else if (n % 10 === 6) got = await clot.lock("the lock", () => add(n));
  else if (n % 10 === 9) got = await (await clot.start(kid, `${{clot.id()}}-${{n}}`, await add(n))).result();
  else got = await add(n);
  return {{ last: n, total: s.total + got }};
}}));
const big = clot.step("big", async (n: number) => "x".repeat(300_000));
const heavy = clot.workflow("heavy", async () => {{
  await clot.progress(await clot.loop(1, async n => {{ await said.wait(); await big(n); return n === 5 ? clot.done(n) : n + 1; }}));
  await said.wait();
}});
clot.serve([chat, kid, heavy]);
'''


@clot.workflow
def chat() -> int: ...
@clot.workflow
def heavy(): ...


dice, folder, wrong, began = random.Random(SEED), tempfile.mkdtemp(prefix="clot-loop-"), [], time.time()
program, did = os.path.join(folder, "w.py" if LANG == "python" else "w.ts"), os.path.join(folder, "did")
with open(program, "w") as f: f.write(PY if LANG == "python" else TS)
open(did, "w").close()


def port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


ports = [port() for _ in range(SIZE)]
urls = [f"http://127.0.0.1:{p}" for p in ports]
members = ",".join(f"127.0.0.1:{port()}={u}" for u in urls)
env = {**os.environ, "CLOT_SECRET": "a secret for the test", "CLOT_TOKEN": "a token for the test", "DID": did}
said = open(os.path.join(folder, "said"), "w")


def boot(i, first=False, every=EVERY):
    return subprocess.Popen([SERVER, "--log", os.path.join(folder, f"{i}.log"), "--listen", f"127.0.0.1:{ports[i]}", "--workers", "2", "--idle", "1s", "--engines", ENGINES,
                             "--checkpoint", str(every), *(["--members", members, "--member", str(i + 1)] if SIZE > 1 else []), *(["--first-time"] if first and SIZE > 1 else []),
                             "--", {"python": sys.executable, "typescript": "node", "bun": "bun"}[LANG], program], stderr=said, env=env)


servers = [boot(i, True) for i in range(SIZE)]


def ask(what):
    while True:
        try: return what()
        except clot.Refused: raise
        except Exception:
            if time.time() > began + 150: raise
            time.sleep(0.02)


ends = {}


def talk(c):
    try:
        client = clot.Client(urls, token=env["CLOT_TOKEN"])
        h = ask(lambda: client.start(chat, f"chat{c}"))
        for n in [*range(1, MESSAGES + 1), -1]: ask(lambda: h.send(clot.signal("said", int), n))
        ends[c] = ask(lambda: h.result(timeout="20s"))
    except Exception as e: ends[c] = f"{type(e).__name__}: {e}"


try:
    chats = [threading.Thread(target=talk, args=(c,)) for c in range(CHATS)]
    for t in chats: t.start()
    for k in range(KILLS):
        time.sleep(dice.uniform(0.3, 1.5))
        i = dice.randrange(SIZE)
        servers[i].kill()
        servers[i].wait()
        time.sleep(dice.uniform(0, 0.5))
        servers[i] = boot(i, every=dice.choice([12, EVERY, 25]))
    for t in chats: t.join()
    for c, got in sorted(ends.items()):
        if got != MESSAGES * (MESSAGES + 1) // 2: wrong.append(f"chat{c} came to {got}")
    # By chat and number.
    keys, tries = collections.defaultdict(set), 0
    for line in open(did):
        who, n, key = line.split()
        keys[who, int(n)].add(key)
        tries += 1
    wrong += [f"{who} added {n} with the keys {sorted(k)}" for (who, n), k in keys.items() if len(k) > 1]
    if len(keys) != CHATS * MESSAGES: wrong.append(f"{len(keys)} numbers were added, not {CHATS * MESSAGES}")
    if len({k for its in keys.values() for k in its}) != len(keys): wrong.append("two steps had the same key")
    raw, checkpoints = Raw(urls, env["CLOT_TOKEN"]), 0
    for c in range(CHATS):
        n, heard = 1, []
        while before := ask(lambda: raw("GET", "workflows", f"chat{c}", "history", str(n))):
            # Those of branches are listed after those of the lane they came from.
            heard += sorted(int(s["answer"]) for s in before["steps"] if s["what"] == "add")
            n += 1
        checkpoints += n - 1
        # What came after the last one isn't kept, because the workflow is over.
        if heard != list(range(1, len(heard) + 1)) or len(heard) < MESSAGES - 25: wrong.append(f"what chat{c} did before its {n - 1} checkpoints: {str(heard)[:200]}")
    # There aren't 12 steps, but after 4 rounds there's more than 1 MiB.
    client = clot.Client(urls, token=env["CLOT_TOKEN"])
    h = ask(lambda: client.start(heavy, "heavy"))
    for n in range(5): ask(lambda: h.send(clot.signal("said", int), n))
    while ask(lambda: h.progress()) != 5 and time.time() < began + 150: time.sleep(0.02)
    has = ask(lambda: client.history("heavy"))
    before = ask(lambda: client.history("heavy", checkpoint=1))
    if has.get("checkpoints") != 1 or not before or sum(s["what"] == "big" for s in before["steps"]) != 4: wrong.append(f"the big one had {has.get('checkpoints')} checkpoints, and {str(before)[:300]}")
finally:
    for s in servers:
        s.kill()
        s.wait()
note = f"loops in {LANG}, {SIZE} machines with {ENGINES} engines, seed {SEED}: {CHATS} chats of {MESSAGES} messages, {KILLS} kills, {checkpoints if not wrong else '?'} checkpoints, {tries if not wrong else '?'} tries, {time.time() - began:.0f} s"
if wrong: print("\n".join(wrong[:8]), "\nsee", folder)
else: shutil.rmtree(folder)
print(note + (": WRONG" if wrong else ": OK"))
sys.exit(bool(wrong))
