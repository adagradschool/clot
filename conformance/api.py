"""Both ends of the API check: `worker` runs the workflows, `client URL COUNT` starts them and talks to them.
Prints a JSON line for each workflow: what it sent, and what came of it. COUNT can be a time, like 30s: then it says on stderr
how many it began. RUN goes in front of all ids, for several runs on the same engine."""
import itertools, json, os, random, sys, threading, time

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "../sdk/python"))
import clot


def effect(name):
    with open(os.environ["EFFECTS"], "a") as f:
        f.write(name + "\n")
    time.sleep(0.002)


def collect(ctx, name):
    try:
        ctx.run("once", lambda key: effect(name), retry="never")
    except clot.Interrupted:
        ctx.run("noted", lambda key: effect(name + " unsure"), retry="safe")
    got = []
    while (m := ctx.wait("m")) != "end":
        got.append(m)
    ctx.set("got", json.dumps(got))
    # With several engines, this one is often at another, so what they tell each other has to arrive.
    if ctx.answer(ctx.start("echo", "echo", name, key=f"e{name}")) != name:
        raise clot.Failure("the echo is wrong")
    if name.endswith("7"):
        raise clot.Failure("seven")
    return got


def echo(ctx, name):
    return name


def spin(ctx, _):
    while True:
        pass


def nap(ctx, _):
    return ctx.run("nap", lambda key: effect(f"nap {ctx.id}") or time.sleep(0.5) or "ok", retry="safe")


def once(ctx, _):
    return ctx.run("once", lambda key: time.sleep(0.3) or "ok", retry="never")


def big(ctx, two):
    return two * 150000


def client(url, count):
    c = clot.Client(url.split(","), token=os.environ.get("CLOT_TOKEN", ""), patience=int(os.environ.get("PATIENCE", 30)))
    say, run, began = threading.Lock(), os.environ.get("RUN", ""), []
    end = time.monotonic() + int(count[:-1]) if count.endswith("s") else None
    names = itertools.takewhile(lambda _: time.monotonic() < end, itertools.count()) if end else iter(range(int(count)))

    def one(n):
        id, key, sent = f"{run}w/{n} é", f"{run}k{n}", []
        c.start(id, "collect", str(n), key=key)
        for i in range(random.randrange(4)):
            time.sleep(random.random() / 20)
            try:
                sent.append([f"{i} ☃", c.signal(id, "m", f"{i} ☃", key=key)])
            except clot.Unsure:
                sent.append([f"{i} ☃", None])
        while c.status(id, key=key)["status"] == "running":
            try:
                c.signal(id, "m", "end", key=key)
                break
            except clot.Unsure:
                pass
        try:
            out = json.loads(c.result(id, key=key))
        except clot.Failure as e:
            out = e.reason
        again = c.start(id, "collect", str(n), key=key)
        with say:
            print(json.dumps([n, sent, out, json.loads(c.value(key, "got")), again]), flush=True)

    def work():
        for n in names_safely():
            one(n)

    def names_safely():
        while True:
            with say:
                n = next(names, None)
                if n is not None: began.append(n)
            if n is None:
                return
            yield n

    threads = [threading.Thread(target=work) for _ in range(16)]
    for t in threads: t.start()
    for t in threads: t.join()
    if end: print(f"began {len(began)}", file=sys.stderr)


if sys.argv[1] == "worker":
    clot.serve({"collect": collect, "echo": echo})
elif sys.argv[1] == "far":
    clot.connect({"collect": collect, "echo": echo, "spin": spin, "nap": nap, "once": once, "big": big}, sys.argv[2].split(","), at_once=int(sys.argv[3]))
else:
    client(sys.argv[2], sys.argv[3])
