"""Pausing, changing values from outside, failures with data and private workflows, on real servers that keep getting killed.

    python3 pause_check.py CLOT_SERVER [python|typescript] [WORKFLOWS] [KILLS] [SEED]

With CLUSTER=3, that's three machines."""
import json, os, random, socket, subprocess, sys, tempfile, time
here = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(here, "..", "sdk", "python"))
import clot

if len(sys.argv) > 1 and sys.argv[1] == "work":
    def adds(ctx, x):
        before = int(ctx.get("n") or 0)
        ctx.sleep(0.01)
        ctx.run("work", lambda key: 1, retry="safe")
        if int(ctx.values().get("n", 0)) != before: raise clot.Failure("someone changed it meanwhile")
        ctx.set("n", str(before + 1))
        return str(before)
    def fails(ctx, x): raise clot.Failure("no ☃", {"code": int(x)})
    def passes(ctx, x): return ctx.answer(ctx.start("kid", "fails", x))
    clot.serve({"adds": adds, "fails": fails, "passes": passes})
    sys.exit()

server, language, total, kills, seed = sys.argv[1], (sys.argv[2:] + ["python"])[0], *(int(a) for a in (sys.argv[3:] + ["400", "8", "1"][max(len(sys.argv) - 3, 0):]))
rng, folder, size, wrong = random.Random(seed), tempfile.mkdtemp(), int(os.environ.get("CLUSTER", "1")), []
def port():
    with socket.socket() as s: s.bind(("127.0.0.1", 0)); return s.getsockname()[1]
ports = [port() for _ in range(size)]
urls = [f"http://127.0.0.1:{p}" for p in ports]
members = ",".join(f"127.0.0.1:{port()}={u}" for u in urls)
env = {k: v for k, v in os.environ.items() if "proxy" not in k.lower()} | {"CLOT_SECRET": "a secret for the test"}
open(os.path.join(folder, "work.ts"), "w").write(f"""import {{ serve, Failure }} from "{here}/../sdk/typescript/clot.ts";
serve({{
  async adds(ctx) {{
    const before = Number(await ctx.get("n") ?? 0);
    await ctx.sleep(10);
    await ctx.run("work", {{ retry: "safe" }}, () => 1);
    if (Number((await ctx.values()).n ?? 0) !== before) throw new Failure("someone changed it meanwhile");
    await ctx.set("n", `${{before + 1}}`);
    return `${{before}}`;
  }},
  async fails(ctx, x) {{ throw new Failure("no ☃", {{ code: Number(x) }}); }},
  async passes(ctx, x) {{ return ctx.answer(await ctx.start("kid", "fails", x)); }},
}});""")
command = [sys.executable, os.path.abspath(__file__), "work"] if language == "python" else ["node", os.path.join(folder, "work.ts")]
said = open(os.path.join(folder, "said"), "w")
def boot(i, first=False):
    return subprocess.Popen([server, "--log", os.path.join(folder, f"{i}.log"), "--listen", f"127.0.0.1:{ports[i]}", "--workers", "4", "--idle", "1s", "--private", "fails", "--private", "other",
                             *(["--members", members, "--member", str(i + 1)] if size > 1 else []), *(["--first-time"] if first and size > 1 else []), "--", *command], stderr=said, env=env)
children = [boot(i, True) for i in range(size)]
c = clot.Client(urls)
def ask(what):
    end = time.time() + 60
    while True:
        try: return what()
        except (clot.Refused, clot.Failure): raise
        except Exception:
            if time.time() > end: raise
            time.sleep(0.02)
def refused(status, what):
    try: ask(what); wrong.append(f"{status} was fine")
    except clot.Refused as e:
        if e.status != status: wrong.append(f"{e.status} and not {status}: {e}")
keys, edits, paused, waited = 5, {}, set(), 0
for n in range(total):
    ask(lambda: c.start(f"w{n}", "adds", key=f"k{n % keys}"))
    if n % 3 == 0:
        k, name = f"k{rng.randrange(keys)}", f"e{rng.randrange(6)}"
        value = None if rng.random() < 0.3 else str(n)
        waited += ask(lambda: c.remove_value(k, name) if value is None else c.set_value(k, name, value)) is not None
        edits[k, name] = value
    if n % 10 == 5:
        i = rng.randrange(n + 1); id = f"@k{i % keys}/w{i}"
        # It may have ended by now.
        ask(lambda: c.pause(id))
        paused.add(id)
    if kills and n % (total // kills or 1) == total // kills // 2:
        i = rng.randrange(size)
        children[i].kill(); children[i].wait(); time.sleep(0.2)
        children[i] = boot(i)
time.sleep(2)
# Those behind a paused one wait too.
still = {w["id"] for w in ask(lambda: list(c.list(status="paused")))}
if not still <= paused or any(ask(lambda: c.status(id))["status"] == "running" and id not in still for id in paused): wrong.append(f"paused: {still ^ paused}")
if still and any(ask(lambda: c.history(id))["doing"] not in ("paused", "in line") for id in still): wrong.append("one that's paused does something")
for id in paused: ask(lambda: c.resume(id))
end, seen = time.time() + 60, {}
for n in range(total):
    try: seen.setdefault(n % keys, []).append(int(ask(lambda: c.result(f"w{n}", timeout=max(1, end - time.time()), key=f"k{n % keys}"))))
    except Exception as e: wrong.append(f"w{n}: {e!r}")
for k, all in seen.items():
    if all != list(range(len(all))): wrong.append(f"k{k} went {all[:20]}")
for k in range(keys):
    want = {name: v for (key, name), v in edits.items() if key == f"k{k}" and v is not None} | {"n": str(len(seen.get(k, [])))}
    if ask(lambda: c.values(f"k{k}")) != want: wrong.append(f"k{k} has {ask(lambda: c.values(f'k{k}'))} and not {want}")
refused(403, lambda: c.start("f", "fails", "1"))
refused(404, lambda: c.pause("nobody"))
ask(lambda: c.start("p", "passes", "7"))
try: ask(lambda: c.result("p")); wrong.append("it didn't fail")
except clot.Failure as e:
    if (e.reason, json.loads(e.data)) != ("no ☃", {"code": 7}): wrong.append(f"{e.reason} {e.data}")
# The same with the other client.
open(os.path.join(folder, "client.ts"), "w").write(f"""import {{ Client, Failure }} from "{here}/../sdk/typescript/clot.ts";
const c = new Client({json.dumps(urls)});
const why = await c.result("p").catch(e => e);
await c.start("q", "adds", "", {{ key: "new" }});
await c.pause("q", {{ key: "new" }});
const paused = []; for await (const w of c.list({{ status: "paused" }})) paused.push(w.id);
const after = [await c.setValue("new", "a/b ☃", {{ x: 1 }}), await c.setValue("empty", "a", "1"), await c.setValue("empty", "b", "2"), await c.removeValue("empty", "a")];
const values = await c.values("empty");
await c.removeValue("empty");
await c.resume("q", {{ key: "new" }});
await c.result("q", {{ key: "new" }});
console.log(JSON.stringify([why instanceof Failure, why.message, why.data, paused, after, values, await c.values("empty"), await c.values("new")]));""")
got = subprocess.run(["node", os.path.join(folder, "client.ts")], capture_output=True, text=True, env=env, timeout=60)
want = [True, "no ☃", '{"code":7}', ["@new/q"], ["@new/q", None, None, None], {"b": "2"}, {}, {"n": "1", "a/b ☃": '{"x":1}'}]
if got.stdout == "" or json.loads(got.stdout) != want: wrong.append(f"the other client: {got.stdout}{got.stderr[-300:]}")
for p in children: p.kill()
said.close()
bad = [l for l in open(said.name) if "clot:" in l and "damag" in l]
print(f"{total} workflows in {language} on {size}, {kills} kills, {len(edits)} values changed ({waited} changes waited), {len(still)} still paused at the end")
print("fine" if not wrong and not bad else f"{len(wrong)} wrong: {wrong[:6]} {bad[:3]}")
sys.exit(bool(wrong or bad))
