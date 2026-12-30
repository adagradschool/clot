"""Runs the examples of the README and docs/run.md as they are, in TypeScript and Python, and looks for broken links.

    python3 conformance/readme_check.py bin/clot [TSC]
"""
import glob, os, re, subprocess, sys, tempfile, textwrap

server = os.path.abspath(sys.argv[1])
tsc = sys.argv[2] if len(sys.argv) > 2 else None
root = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
folder = tempfile.mkdtemp()
wrong, ran = [], 0
with open(os.path.join(folder, "package.json"), "w") as f: f.write('{"type":"module"}')

def blocks(page, language):
    return [m[2] for m in re.finditer(r"```(\w+)\n(.*?)```", open(os.path.join(root, page)).read(), re.S) if m[1] == language]

ts, py, run_ts = blocks("README.md", "ts"), blocks("README.md", "python"), blocks("docs/run.md", "ts")
if (len(ts), len(py)) != (12, 12): sys.exit(f"the README has {len(ts)} examples in TypeScript and {len(py)} in Python now. Tell this check what they need")
intro, begin, wait, handle, money, lock, side, chat, child, patch, testing, inside = range(12)
sdk = os.path.join(root, "sdk/typescript/clot.ts")
ALL = "all, done, get, id, Interrupted, key, lock, loop, now, open, patched, race, serve, signal, sleep, start, step, workflow, Client, Failure, onLambda, onRequest"

# What the examples expect to be there. Everything that happens is in `did`.
TS = """import { appendFileSync } from "node:fs";
type Item = { id: string };
type Receipt = { txn: string };
const did = (what: string) => appendFileSync(process.env.DID!, what + "\\n");
const pay = (item: Item, key: string): Receipt => { if (!key) throw new Error("no key"); did(`pay ${item.id}`); return { txn: `t-${item.id}` }; };
const payBack = (r: Receipt, key: string) => { if (!key) throw new Error("no key"); did(`refund ${r.txn}`); };
const post = (item: Item) => { did(`ship ${item.id}`); };
const sendSms = (item: Item) => { did(`text ${item.id}`); };
"""
PY = """import os, sys
sys.path.insert(0, os.environ["SDK"])
import clot
from dataclasses import dataclass
@dataclass
class Item:
    id: str
@dataclass
class Receipt:
    txn: str
def did(what):
    with open(os.environ["DID"], "a") as f: f.write(what + "\\n")
def pay(item, key):
    assert key
    did(f"pay {item.id}")
    return Receipt(f"t-{item.id}")
def pay_back(receipt, key):
    assert key
    did(f"refund {receipt.txn}")
def post(item): did(f"ship {item.id}")
def send_sms(item): did(f"text {item.id}")
"""
use = lambda code: re.sub(r'import \{[^}]*\} from "useclot";\n', "", code)
head = f'import {{ {ALL} }} from "{sdk}";\n' + TS
into = lambda code, by: textwrap.indent(code, " " * by)
steps_ts = """const reserve = step("reserve", (item: Item) => did(`reserve ${item.id}`));
const check = step("check", (item: Item) => did(`check ${item.id}`));
const charge = step("charge", (item: Item) => pay(item, key()));
"""
steps_py = """@clot.step
def reserve(item: Item): did(f"reserve {item.id}")
@clot.step
def check(item: Item): did(f"check {item.id}")
@clot.step
def charge(item: Item) -> Receipt: return pay(item, clot.key())
"""
flow_ts = lambda body: 'const order = workflow("order", async (item: Item) => {\n' + into(body, 2) + "});\n"
flow_py = lambda body, before="": "@clot.workflow\ndef order(item: Item):\n" + into(before + body, 4)
# Runs `order` in this very program and says how it ended.
play_ts = lambda more="", also="": f"""
const c = await open(process.env.LOG!, [order{also}]);
const running = await c.start(order, "order-1", {{ id: "dune" }});
{more}
try {{ console.log("ended", JSON.stringify(await running.result("20s"))); }} catch (e) {{ console.log((e as Error).name, (e as Error).message); }}
await c.close();
"""
play_py = lambda more="", also="": f"""
import json
with clot.open(os.environ["LOG"], [order{also}]) as c:
    running = c.start(order, "order-1", Item("dune"))
{into(more, 4)}
    try: print("ended", json.dumps(running.result("20s"), default=str))
    except Exception as e: print(type(e).__name__, e)
"""

def go(name, language, code, did, said, args=None):
    """`did` and `said` are what has to come out."""
    global ran
    ran += 1
    path = os.path.join(folder, f"{name}.{'ts' if language == 'node' or language == 'bun' else 'py'}")
    with open(path, "w") as f: f.write(code)
    about = os.path.join(folder, f"{name}-{language}")
    env = {**os.environ, "DID": about + ".did", "LOG": about + ".log", "SDK": os.path.join(root, "sdk/python"), "CLOT_ENGINE": server, "PYTHONDONTWRITEBYTECODE": "1"}
    try: out = subprocess.run([language, path], env=env, capture_output=True, text=True, timeout=60)
    except subprocess.TimeoutExpired: return wrong.append(f"{name} in {language} hangs")
    was = open(about + ".did").read().split("\n")[:-1] if os.path.exists(about + ".did") else []
    if was != did or said not in out.stdout: wrong.append(f"{name} in {language}: did {was}, said {out.stdout!r} {out.stderr[-600:]}")

def both(name, code_ts, code_py, did, said, said_py=None):
    for language in ("node", "bun"): go(name, language, head + code_ts, did, said)
    go(name, "python3", PY + code_py, did, said_py or said)

# Waiting: the three days are cut to a moment, and nothing else.
short = lambda code: code.replace('"3d"', '"20ms"').replace('"1h"', '"20ms"')
both("waiting",
     'const approval = signal<boolean>("approval");\nconst sendMail = step("sendMail", (link: string) => did(link));\n' + flow_ts(short(ts[wait]) + "return `${approved} ${today instanceof Date}`;\n") + play_ts(),
     'approval = clot.signal("approval", bool)\n@clot.step\ndef send_mail(link: str): did(link)\n' + flow_py(short(py[wait]) + "return f'{approved} {today.tzinfo}'\n") + play_py(),
     ["https://shop.example.com/orders/order-1"], 'ended "undefined true"', 'ended "None UTC"')

# The whole order, with money. `ship` works, fails, or is cut off.
for how, did, said in [("works", ["pay dune", "ship dune", "text dune"], 'ended {"txn":"t-dune"}'), ("fails", ["pay dune", "refund t-dune"], "Failure out of stock")]:
    both(f"money-{how}",
         f'const refund = step("refund", (receipt: Receipt) => payBack(receipt, key()));\nconst ship = step("ship", (item: Item) => {{ {"throw new Failure(`out of stock`)" if how == "fails" else "post(item)"}; }});\n' + ts[money] + play_ts(),
         f'@clot.step\ndef refund(receipt: Receipt): pay_back(receipt, clot.key())\n@clot.step\ndef ship(item: Item):\n    {"raise clot.Failure(`out of stock`)".replace("`", chr(34)) if how == "fails" else "post(item)"}\n' + py[money] + play_py(),
         did, said, said.replace('{"txn":"t-dune"}', chr(34) + "Receipt(txn='t-dune')" + chr(34)))

both("lock", steps_ts + flow_ts(ts[lock]) + play_ts(), steps_py + flow_py(py[lock]) + play_py(), ["reserve dune", "pay dune"], "ended")
both("side",
     'const approval = signal<boolean>("approval");\nconst getUser = step("getUser", (id: string) => `user of ${id}`);\nconst getStock = step("getStock", (id: string) => 7);\n' + flow_ts("{ const id = item.id;\n" + short(ts[side]) + "return [user, stock, first ?? null]; }\n") + play_ts(),
     'approval = clot.signal("approval", bool)\n@clot.step\ndef get_user(id: str) -> str: return f"user of {id}"\n@clot.step\ndef get_stock(id: str) -> int: return 7\n@clot.step\ndef charge(item: Item): return None\n' + flow_py(short(py[side]) + "return [user, stock, first]\n", "id, items = item.id, [item, Item('b')]\n") + play_py(),
     [], 'ended ["user of dune",7,null]', 'ended ["user of dune", 7, null]')
both("chat",
     """type Chat = { user: string; messages: string[] };
const message = signal<string>("message");
const reply = step("reply", ({ user, messages }: Chat, text: string): Chat => ({ user, messages: [...messages, text] }));
const sendSummary = step("sendSummary", (c: Chat) => did(`${c.user}: ${c.messages.join(" ")}`));
""" + ts[chat] + flow_ts('return "";\n') + """
for (const often of ["1", "500"]) {
  const c = await open(`${process.env.LOG!}${often}`, [chat], { args: ["--checkpoint", often] });
  const h = await c.start(chat, "c", "Ada");
  for (const text of ["hello", "again", "bye"]) await h.send(message, text);
  await h.result("20s");
  console.log(JSON.stringify((await c.history("c", { checkpoint: 1 }))?.steps.map(s => s.what)));
  await c.close();
}
""",
     """@dataclass
class Chat:
    user: str
    messages: list[str]
message = clot.signal("message", str)
@clot.step
def reply(c: Chat, text: str) -> Chat: return Chat(c.user, [*c.messages, text])
@clot.step
def send_summary(c: Chat): did(f"{c.user}: {' '.join(c.messages)}")
""" + py[chat] + """
for often in ("1", "500"):
    with clot.open(os.environ["LOG"] + often, [chat], args=["--checkpoint", often]) as c:
        h = c.start(chat, "c", "Ada")
        for text in ("hello", "again", "bye"): h.send(message, text)
        h.result("20s")
        was = c.history("c", checkpoint=1)
        print(was and [s["what"] for s in was["steps"]])
""",
     ["Ada: hello again", "Ada: hello again"], '["loop","wait message","reply"]\nundefined', "['loop', 'wait message', 'reply']\nNone")
both("child",
     'const mail = step("mail", (item: Item) => did(`mail ${item.id}`));\nconst sendReceipt = workflow("receipt", async (item: Item) => { await mail(item); });\n' + flow_ts(ts[child]) + play_ts("", ", sendReceipt"),
     '@clot.step\ndef mail(item: Item): did(f"mail {item.id}")\n@clot.workflow\ndef send_receipt(item: Item): mail(item)\n' + flow_py(py[child]) + play_py("", ", send_receipt"),
     ["mail dune"], "ended")
both("patch", steps_ts + flow_ts(ts[patch]) + play_ts(), steps_py + flow_py(py[patch]) + play_py(), ["check dune", "pay dune"], "ended")
# These two are for outside of a workflow.
both("handle",
     'const approval = signal<boolean>("approval");\n' + flow_ts('return (await approval.wait()) ? "yes" : "no";\n') + play_ts("{\n" + ts[handle].replace("get(order", "c.get(order") + "}"),
     'approval = clot.signal("approval", bool)\n' + flow_py("return 'yes' if approval.wait() else 'no'\n") + play_py(py[handle].replace("clot.get(", "c.get(")),
     [], 'ended "yes"')
both("inside",
     'const item = { id: "dune" };\n' + flow_ts('return "fine";\n') + ts[inside].replace('"app.log"', "process.env.LOG!"),
     'item = Item("dune")\n' + flow_py("return 'fine'\n") + py[inside].replace('"app.log"', 'os.environ["LOG"]'),
     [], "fine")

# The test runs three days, and a crash at each of 4 places. The first example has the workflow.
order_ts, order_py = use(ts[intro]).replace("serve([order]);", ""), py[intro].replace("import clot\n", "").replace("clot.serve([order])", "")
imports = 'import { test } from "node:test";\nimport assert from "node:assert/strict";\nimport { simulate } from "%s";\nconst item = { id: "dune" };\n' % sdk
for bad in (False, True):
    def put(code, a, b):
        if a not in code: wrong.append(f"the testing example has no {a}")
        return code.replace(a, b) if bad else code
    go(f"testing-{bad}", "node", head + imports + order_ts + put(use(ts[testing]), "paid.add(key())", "paid.add(`${Math.random()}`)"), [], 'if it crashes right after "charge" in order-1' if bad else "pass 1")
    go(f"testing-{bad}", "python3", PY + 'item = Item("dune")\n' + order_py + put(py[testing], "paid.add(clot.key())", "paid.add(object())") +
       "\ntry: test_no_answer_in_three_days_gives_the_money_back(); print('fine')\nexcept AssertionError as e: print(*e.__notes__)\n", [], 'This happens if it crashes right after "charge" in order-1' if bad else "fine")

# The first example, with a real server and a program of its own that starts the order.
def first(language, answer, port):
    global ran
    ran += 1
    name = f"first-{language}-{answer}"
    is_py = language == "python3"
    ending = ".py" if is_py else ".ts"
    about, program, other = (os.path.join(folder, name + x) for x in ("", ending, "-other" + ending))
    body = (PY + py[intro].replace("import clot\n", "")) if is_py else head + use(ts[intro])
    with open(program, "w") as f: f.write(body)
    served = "clot.serve([order])" if is_py else "serve([order]);"
    if served not in body: wrong.append(f"the first example doesn't have {served}")
    say = f'\nh.send(approval, {answer == "yes"})\n' if is_py else f'\nawait h.send(approval, {"true" if answer == "yes" else "false"});\n'
    lines = (py if is_py else ts)[begin].rstrip().split("\n")
    with open(other, "w") as f: f.write(body.replace(served, "") + use("\n".join(lines[:-1]) + "\n") + say + lines[-1] + "\n")
    env = {**os.environ, "DID": about + ".did", "SDK": os.path.join(root, "sdk/python"), "CLOT_URL": f"http://127.0.0.1:{port}", "PYTHONDONTWRITEBYTECODE": "1"}
    engine = subprocess.Popen([server, "--log", about + ".log", "--listen", f"127.0.0.1:{port}", "--workers", "1", "--", language, program], env=env, stderr=open(about + ".err", "w"))
    try: out = subprocess.run([language, other], env=env, capture_output=True, text=True, timeout=40)
    finally: engine.terminate(); engine.wait()
    was = open(about + ".did").read().split("\n")[:-1] if os.path.exists(about + ".did") else []
    should = ["pay dune", "ship dune"] if answer == "yes" else ["pay dune", "refund t-dune"]
    if was != should or out.stdout.strip() != ("shipped" if answer == "yes" else "cancelled"): wrong.append(f"{name}: did {was}, said {out.stdout!r} {out.stderr[-600:]} and the engine {open(about + '.err').read()[-600:]!r}")
# Below those that the system gives to others.
port = 20000 + os.getpid() % 12000
for i, (language, answer) in enumerate([(l, a) for l in ("node", "bun", "python3") for a in ("yes", "no")]): first(language, answer, port + i)

# Those of docs/run.md have to fit the types at least.
with open(os.path.join(folder, "run.ts"), "w") as f:
    f.write(head + flow_ts("return 1;\n") + "\n".join(use(b) if "export " in b else "{\n" + b + "}" for b in run_ts))
if tsc:
    ran += 1
    out = subprocess.run([tsc, "--noEmit", "--strict", "--target", "esnext", "--module", "nodenext", "--moduleResolution", "nodenext", "--allowImportingTsExtensions", "--skipLibCheck", "--types", "node",
                          "--typeRoots", os.path.join(os.path.dirname(os.path.realpath(tsc)), "..", "..", "@types"), *glob.glob(folder + "/*.ts")], capture_output=True, text=True, cwd=folder)
    if out.returncode: wrong.append("types: " + out.stdout[:3000])

# Links, also those to a heading.
def anchors(page):
    text = re.sub(r"```.*?```", "", open(page).read(), flags=re.S)
    return {re.sub(r"[^\w\- ]", "", re.sub(r"\[([^\]]*)\]\([^)]*\)", r"\1", h).lower()).replace(" ", "-") for h in re.findall(r"^#+ (.*)$", text, re.M)}
pages = [p for p in glob.glob(root + "/*.md") + glob.glob(root + "/[!.]*/**/*.md", recursive=True) if "node_modules" not in p and "/.work/" not in p]
links = 0
for page in pages:
    for to in re.findall(r"\]\(([^)\s]+)\)", re.sub(r"```.*?```", "", open(page).read(), flags=re.S)):
        if re.match(r"\w+:", to): continue
        links += 1
        path, _, part = to.partition("#")
        target = os.path.normpath(os.path.join(os.path.dirname(page), path)) if path else page
        if not os.path.exists(target): wrong.append(f"{os.path.relpath(page, root)}: there's no {to}")
        elif part and target.endswith(".md") and part not in anchors(target): wrong.append(f"{os.path.relpath(page, root)}: {to} has no such heading")

for w in wrong: print(w)
print(f"{ran} examples, {links} links,", "all right" if not wrong else f"{len(wrong)} WRONG, see {folder}")
sys.exit(bool(wrong))
