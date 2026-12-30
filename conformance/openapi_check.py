"""Is /openapi.json right? Calls everything in it on a real server, and every answer has to be what it says, with nothing more.

    python3 openapi_check.py CLOT_SERVER [OPENAPI_GENERATOR_JAR]

Needs `openapi-spec-validator` and `jsonschema`. With the jar, it also makes a client and uses that, like Restate's OpenAPITest."""
import copy, faulthandler, json, os, re, socket, subprocess, sys, tempfile, time, typing, urllib.error, urllib.parse, urllib.request
import jsonschema, openapi_spec_validator
here, folder, wrong = os.path.dirname(os.path.abspath(__file__)), tempfile.mkdtemp(), []
sys.path.insert(0, os.path.join(here, "..", "sdk", "python"))
import clot
faulthandler.dump_traceback_later(80, exit=True)

if sys.argv[1] == "work":
    go, a, _, _, _ = (clot.signal(n, str) for n in ("go", "a", "other", "big", "x"))
    tried = []
    @clot.step
    def one() -> int: return 1
    @clot.step
    def tries():
        if len(tried) < 2: tried.append(1); raise OSError("not yet")
    @clot.step
    def bad(): raise clot.Failure("bad", {"a": 1})
    @clot.workflow
    def waits(x: str) -> str:
        one()
        return go.wait()
    @clot.workflow
    def fails(): raise clot.Failure("no", {"a": 1})
    @clot.workflow
    def stuck(): raise ValueError("a mistake")
    @clot.workflow
    def rich():
        tries()
        try: bad()
        except clot.Failure: pass
        clot.all(a.wait, lambda: clot.sleep("1h"))
    @clot.step(limit=1, timeout="20s")
    def slow(which: str): time.sleep(3)
    @clot.step(tries=100)
    def never(): raise OSError("the shop is closed")
    @clot.workflow
    def fancy(what: str):
        clot.patched("new way")
        clot.progress({"at": what})
        if what == "slow": slow(what)
        if what == "never": never()
        if what == "both": clot.all(a.wait, a.wait)
        with clot.lock("desk"):
            try: go.wait()
            except clot.Cancelled: clot.sleep("1h")
    @clot.workflow
    def echo(x: typing.Any) -> typing.Any: return x
    @clot.workflow
    def rounds(n: int) -> int:
        def once(i: int):
            if i == n: return clot.done(go.wait())
            clot.all(*[one] * n)
            return i + 1
        return clot.loop(0, once)
    @clot.workflow
    def long():
        clot.all(*[one] * 2100)
        go.wait()
    clot.serve([rich, fancy, waits, fails, stuck, echo, rounds, long])
    sys.exit()

with socket.socket() as s: s.bind(("127.0.0.1", 0)); port = s.getsockname()[1]
url, env = f"http://127.0.0.1:{port}", {k: v for k, v in os.environ.items() if "proxy" not in k.lower()} | {"CLOT_TOKEN": "t"}
os.environ["no_proxy"] = "127.0.0.1"
server = subprocess.Popen([sys.argv[1], "--log", f"{folder}/log", "--listen", f"127.0.0.1:{port}", "--private", "hidden", "--history", "all", "--checkpoint", "3", "--workers", "2", "--workflow-memory", "1", "--engines", os.environ.get("ENGINES", "1"), "--", sys.executable, os.path.abspath(__file__), "work"],
                          env=env, stderr=open(f"{folder}/said", "w"))
while server.poll() is None:
    try: socket.create_connection(("127.0.0.1", port)).close(); break
    except OSError: time.sleep(0.05)
else: sys.exit(open(f"{folder}/said").read())
@clot.workflow
def echo(x: str) -> str: ...
clot.Client(url, token="t").start(echo, "first", "x")

def ask(method, target, body=None, headers={}):
    r = urllib.request.Request(url + target, method=method, data=body.encode() if body is not None else None, headers={"Authorization": "Bearer t", **headers})
    try:
        with urllib.request.urlopen(r, timeout=70) as got: return got.status, got.headers["Content-Type"], got.read().decode()
    except urllib.error.HTTPError as e: return e.code, e.headers["Content-Type"], e.read().decode()

try:
    doc = json.loads(ask("GET", "/openapi.json")[2])
    openapi_spec_validator.validate(doc)
    # Nothing that isn't in there.
    strict = copy.deepcopy(doc["components"]["schemas"])
    for s in strict.values(): s["additionalProperties"] = False
    # This version of OpenAPI has a word of its own for that.
    strict["Health"]["properties"]["leader"] = {"type": ["string", "null"]}
    seen, fields, ops = set(), {}, {}
    for path, methods in doc["paths"].items():
        for method, o in methods.items(): ops[o["operationId"]] = (method.upper(), path, o)

    def call(op, want, body=None, **given):
        method, path, o = ops[op]
        names = {(p := doc["components"]["parameters"][q["$ref"].split("/")[-1]] if "$ref" in q else q)["name"]: p for q in o.get("parameters", [])}
        for n in given.keys() - names.keys(): wrong.append(f"{op} doesn't say that there's {n}")
        for n, p in names.items():
            if p["required"] and n not in given and want < 400: wrong.append(f"{op} says that it needs {n}")
        for n, v in given.items():
            if n in names and names[n]["in"] == "path": path = path.replace("{" + n + "}", urllib.parse.quote(str(v), safe=""))
        query = urllib.parse.urlencode({n: v for n, v in given.items() if n in names and names[n]["in"] == "query"})
        status, kind, text = ask(method, path + (f"?{query}" if query else ""), body, {n: v for n, v in given.items() if n in names and names[n]["in"] == "header"})
        if status != want: wrong.append(f"{op} {given}: {status}, not {want}: {text[:200]}"); return None
        if str(status) not in o["responses"]: wrong.append(f"{op} doesn't say that there's {status}: {text[:200]}"); return None
        said = o["responses"][str(status)]["content"]
        kind = kind.split(";")[0]
        if kind not in said: wrong.append(f"{op} {status} is {kind}, not {list(said)}"); return None
        seen.add((op, status))
        if kind != "application/json": return text
        got, schema = json.loads(text), said[kind]["schema"]
        if "$ref" in schema:
            name = schema["$ref"].split("/")[-1]
            try: jsonschema.validate(got, {**strict[name], "components": {"schemas": strict}})
            except jsonschema.ValidationError as e: wrong.append(f"{op} {status}: {e.message} in {text[:300]}")
            note(name, got)
        return got

    def note(name, got):
        """Which fields were there at least once."""
        for k, v in got.items():
            fields.setdefault(name, set()).add(k)
            inner = strict[name]["properties"].get(k, {})
            if "$ref" in inner.get("items", {}):
                for x in v: note(inner["items"]["$ref"].split("/")[-1], x)

    call("setValue", 200, "value", key="a/b", name="name")
    call("startWorkflow", 201, "tea", id="w", kind="waits", key="a/b", traceparent="00-" + "ab" * 16 + "-" + "cd" * 8 + "-01")
    call("startWorkflow", 200, "tea", id="w", kind="waits", key="a/b"); call("startWorkflow", 409, "coffee", id="w", kind="waits", key="a/b")
    call("startWorkflow", 201, "", id="later", kind="echo", after=3000, keep=50, pool="slow"); call("startWorkflow", 201, "", id="behind", kind="waits", key="a/b")
    for doing in ("waiting", "stuck", "no worker"): call("listWorkflows", 200, doing=doing, status="unfinished")
    call("listWorkflows", 400, doing="x"); call("listWorkflows", 200, without_patch="p", before=10**12); call("listWorkflows", 400, without_patch="p")
    call("getProgress", 200, id="w", key="a/b"); call("getProgress", 404, id="nobody"); call("getLock", 200, name="none"); call("getRoom", 200, step="none"); call("listPatches", 200); call("listPatches", 400, engine=9)
    call("startWorkflow", 403, "", id="h", kind="hidden"); call("startWorkflow", 400, "", id="h", kind="x", keep="y")
    call("startWorkflow", 201, "", id="f", kind="fails", wait=20); call("startWorkflow", 201, "", id="s", kind="stuck", wait=20); call("startWorkflow", 201, "hi", id="e", kind="echo", wait=20)
    while call("getHistory", 200, id="w", key="a/b").get("doing") != "waiting": time.sleep(0.05)
    call("startWorkflow", 400, "", id="typo", kind="wiats")
    for i in "wfse": call("getHistory", 200, id=i, **({"key": "a/b"} if i == "w" else {}))
    call("getHistory", 200, id="@a%2Fb/behind"); call("getHistory", 200, id="later"); call("getHistory", 404, id="nobody")
    for i in ("f", "s", "e", "later", "@a%2Fb/w"): call("getWorkflow", 200, id=i)
    call("getWorkflow", 404, id="nobody"); call("getWorkflow", 200, id="w", key="a/b", wait=1)
    got, start = [], "0"
    while start is not None:
        page = call("listWorkflows", 200, limit=2, **{"from": start}); got += [x["id"] for x in page["workflows"]]; start = page.get("next")
    if sorted(got) != sorted(["first", "later", "f", "s", "e", "@a%2Fb/w", "@a%2Fb/behind"]): wrong.append(f"the list has {got}")
    for f in ({"status": "stuck"}, {"kind": "waits"}, {"key": "a/b"}, {"version": "v"}, {"prefix": "la"}): call("listWorkflows", 200, **f)
    call("listWorkflows", 400, limit=5000)
    call("rejectSignal", 202, "why", id="w", key="a/b", name="other"); call("getHistory", 200, id="w", key="a/b"); call("rejectSignal", 404, "", id="nobody", name="x"); call("rejectSignal", 409, "", id="e", name="x")
    call("signalWorkflow", 202, "x" * 900000, id="w", key="a/b", name="big"); call("signalWorkflow", 413, "x" * 900000, id="w", key="a/b", name="big"); call("rejectSignal", 413, "x" * 900000, id="w", key="a/b", name="big")
    call("getValues", 200, key="a/b"); call("getValue", 200, key="a/b", name="name"); call("getValue", 404, key="a/b", name="none")
    call("setValue", 202, "2", key="a/b", name="more"); call("removeValue", 202, key="a/b", name="more"); call("clearValues", 202, key="a/b")
    call("setValue", 200, "x" * 900000, key="free", name="more"); call("setValue", 413, "x" * 900000, key="free", name="other"); call("removeValue", 200, key="free", name="more"); call("clearValues", 200, key="free")
    call("pauseWorkflow", 200, id="w", key="a/b", wait=0); call("getHistory", 200, id="w", key="a/b"); call("resumeWorkflow", 200, id="w", key="a/b"); call("retryWorkflow", 200, id="s")
    for o in ("pauseWorkflow", "resumeWorkflow", "retryWorkflow", "cancelWorkflow", "killWorkflow"): call(o, 404, id="nobody")
    call("signalWorkflow", 202, "yes", id="w", key="a/b", name="go"); call("signalWorkflow", 404, "", id="nobody", name="go")
    call("getWorkflow", 200, id="w", key="a/b", wait=20); call("signalWorkflow", 409, "", id="w", key="a/b", name="go")
    # Locks, limits, progress and patches: one has the lock, one waits for it, one has the only room, and one waits for that.
    def until(id, yes):
        end = time.time() + 15
        while not yes(h := call("getHistory", 200, id=id)):
            if time.time() > end: sys.exit(f"{id} is {h}")
            time.sleep(0.05)
    call("startWorkflow", 201, '"1"', id="has", kind="fancy"); until("has", lambda h: h.get("doing") == "waiting")
    call("startWorkflow", 201, '"2"', id="wants", kind="fancy"); until("wants", lambda h: h.get("lock") == "desk")
    call("startWorkflow", 201, '"slow"', id="slow1", kind="fancy"); call("startWorkflow", 201, '"slow"', id="slow2", kind="fancy"); until("slow2", lambda h: h.get("room") == "slow")
    call("startWorkflow", 201, '"never"', id="never", kind="fancy"); until("never", lambda h: h.get("tries", 0) > 1); call("startWorkflow", 201, '"both"', id="both", kind="fancy"); until("both", lambda h: "more" in h)
    call("listWorkflows", 200, status="unfinished"); call("getLock", 200, name="desk"); call("getRoom", 200, step="slow"); [call("listPatches", 200, engine=n) for n in range(int(os.environ.get("ENGINES", "1")))]; call("getProgress", 200, id="has"); call("getHistory", 200, id="slow1")
    call("cancelWorkflow", 200, id="has"); until("has", lambda h: h.get("cancelled"))
    call("signalWorkflow", 400, "", id="has", name="typo"); call("rejectSignal", 400, "", id="has", name="typo")
    # Checkpoints, and one that would be faster with them.
    call("startWorkflow", 201, "3", id="rounds", kind="rounds", key="k"); call("startWorkflow", 201, "", id="long", kind="long")
    end = time.time() + 15
    while (h := call("getHistory", 200, id="rounds", key="k")).get("checkpoints") != 3 or h["doing"] != "waiting":
        if time.time() > end: sys.exit(f"rounds is {h}")
        time.sleep(0.05)
    for n in (1, 2, 3):
        before = call("getHistoryBefore", 200, id="rounds", key="k", checkpoint=n)
        if [s["what"] for s in before["steps"]] != ["loop", "split 3", "one", "one", "one"]: wrong.append(f"before checkpoint {n} it did {before}")
    call("getHistoryBefore", 404, id="rounds", key="k", checkpoint=4); call("getHistoryBefore", 404, id="nobody", checkpoint=1)
    until("long", lambda h: h.get("long", 0) > 2000); call("listWorkflows", 200, kind="long")
    call("startWorkflow", 400, "", id="\1x", kind="echo")
    call("startWorkflow", 201, "", id="rich", kind="rich")
    while len((h := call("getHistory", 200, id="rich")).get("waits_for", [])) < 2:
        if h["status"] != "running": sys.exit(f"rich is {h}")
        time.sleep(0.05)
    call("cancelWorkflow", 200, id="behind", key="a/b", wait=20); call("getHistory", 200, id="behind", key="a/b"); call("killWorkflow", 200, id="s")
    call("restartWorkflow", 200, id="w", key="a/b", steps=1, wait=0, **{"as": "w2"}); call("restartWorkflow", 409, id="later", **{"as": "l2"}); call("restartWorkflow", 404, id="nobody", **{"as": "x"}); call("restartWorkflow", 400, id="w", key="a/b", steps="x", **{"as": "x"})
    call("setLimit", 200, pool="slow", most=0); call("setLimit", 400, pool="slow", most="x"); call("getLimits", 200)
    call("startWorkflow", 201, "", id="limited", kind="echo", pool="slow"); time.sleep(0.3); call("getHistory", 200, id="limited"); call("removeLimit", 200, pool="slow"); call("removeLimit", 400, pool="/")
    call("promoteVersion", 409, version="v9"); call("listVersions", 200); call("moveVersion", 400, version="v1"); call("moveVersion", 409, version="v9", to="v8"); call("moveWorkflow", 404, id="nobody", to="v1")
    if len(sys.argv) > 2:
        open(f"{folder}/openapi.json", "w").write(json.dumps(doc))
        for language, more in (("java", []), ("python", ["--package-name", "made"])):
            r = subprocess.run(["java", "-jar", sys.argv[2], "generate", "-i", f"{folder}/openapi.json", "-g", language, "-o", f"{folder}/{language}", *more], capture_output=True, text=True)
            if r.returncode or "[error]" in r.stdout.lower(): wrong.append(f"no client in {language}: {r.stdout[-600:]} {r.stderr[-600:]}")
        sys.path.insert(0, f"{folder}/python")
        import made
        with made.ApiClient(made.Configuration(host=url, access_token="t")) as a:
            w = made.WorkflowsApi(a)
            got = w.start_workflow("made/it", "echo", wait=20, key="k", body="hello")
            if (got.status, got.result, got.id) != ("done", '"hello"', "@k/made/it"): wrong.append(f"the client got {got}")
            h = w.get_history(got.id)
            if h.kind != "echo" or h.input != "hello": wrong.append(f"the client got {h}")
            try: w.get_workflow("nobody"); wrong.append("the client found nobody")
            except made.exceptions.NotFoundException: pass
            if made.LimitsApi(a).get_limits().limits != []: wrong.append("the client got limits")

    # With workers that have versions.
    workers = [subprocess.Popen([sys.executable, "-c", f"import sys; sys.path.insert(0, {os.path.join(here, '..', 'sdk', 'python')!r}); import clot; versioned = lambda: clot.signal('go').wait(); versioned.__name__ = 'versioned'; clot.serve([clot.workflow(versioned)], url={url!r}, token='t', version={v!r})"], env=env) for v in ("v1", "v2")]
    try:
        while not {x["version"] for x in call("listVersions", 200)["versions"]} >= {"v1", "v2"}: time.sleep(0.1)
        call("promoteVersion", 200, version="v1"); call("startWorkflow", 201, "", id="v", kind="versioned"); time.sleep(0.5)
        call("getHistory", 200, id="v"); call("listWorkflows", 200, version="v1"); call("moveWorkflow", 200, id="v", to="v2"); call("moveWorkflow", 409, id="e", to="v2"); call("promoteVersion", 200, version="v2"); call("moveVersion", 200, version="v1", to="v2"); call("listVersions", 200)
    finally:
        for w in workers: w.kill(); w.wait()
    call("getMetrics", 200); call("getHealth", 200, engine=0); call("getOpenapi", 200)

    # Whatever nobody could be brought to do here.
    rare = {("startWorkflow", 503)}
    promised = {(o, int(c)) for o, (_, _, about) in ops.items() for c in about["responses"] if c != "default"}
    for x in sorted(promised - seen - rare): wrong.append(f"nobody has seen {x}")
    # `later_ms` needs a crowd, and the rest of Health a cluster.
    unseen = {f"{n}.{k}" for n, s in strict.items() for k in s["properties"] if k not in fields.get(n, set())} - {"Status.later_ms", "Error.again", "Error.busy", "Health.role", "Health.leader", "Health.engine", "Health.engines", "Version.runs_on", "Before.version", "Listed.paused", "History.version"}
    if unseen: wrong.append(f"nobody has seen {sorted(unseen)}")
    # The docs have the same ones.
    readme = open(os.path.join(here, "..", "docs", "http.md")).read()
    table = {(m, re.sub(r"\b[A-Z]+\b", "{}", p.split("?")[0].replace("NEWID", "ID"))) for line in readme.split("\n") if line.startswith("| `") for m, p in re.findall(r"`(PUT|GET|POST|DELETE) (/[^`]*)`", line)}
    here_too = {(m, re.sub(r"{\w+}", "{}", p)) for m, p, _ in ops.values()}
    for x in sorted(table - here_too): wrong.append(f"only docs/http.md has {x}")
    for x in sorted(here_too - table): wrong.append(f"docs/http.md doesn't have {x}") if x[1] not in ("/health", "/workflows/{}/resume") else None

finally:
    server.kill(); server.wait()
print(f"{len(ops)} operations, {len(seen)} kinds of answers,", "all right" if not wrong else f"{len(wrong)} WRONG, see {folder}")
for w in wrong: print("  ", w[:500])
sys.exit(bool(wrong))
