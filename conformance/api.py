"""Both ends of the API check: `worker` runs the workflows, `client URL COUNT` starts them and talks to them.
Prints a JSON line for each workflow: what it sent, and what came of it."""
import json, os, random, sys, threading, time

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
    if name.endswith("7"):
        raise clot.Failure("seven")
    return got


def spin(ctx, _):
    while True:
        pass


def nap(ctx, _):
    return ctx.run("nap", lambda key: time.sleep(0.5) or "ok", retry="safe")


def once(ctx, _):
    return ctx.run("once", lambda key: time.sleep(0.3) or "ok", retry="never")


def big(ctx, two):
    return two * 150000


def client(url, count):
    c, say, names = clot.Client(url.split(","), token=os.environ.get("CLOT_TOKEN", "")), threading.Lock(), iter(range(count))

    def one(n):
        id, sent = f"w/{n} é", []
        c.start(id, "collect", str(n), key=f"k{n}")
        for i in range(random.randrange(4)):
            time.sleep(random.random() / 20)
            try:
                sent.append([f"{i} ☃", c.signal(id, "m", f"{i} ☃")])
            except clot.Unsure:
                sent.append([f"{i} ☃", None])
        while c.status(id)["status"] == "running":
            try:
                c.signal(id, "m", "end")
                break
            except clot.Unsure:
                pass
        try:
            out = json.loads(c.result(id))
        except clot.Failure as e:
            out = e.reason
        again = c.start(id, "collect", str(n), key=f"k{n}")
        with say:
            print(json.dumps([n, sent, out, json.loads(c.value(f"k{n}", "got")), again]), flush=True)

    def work():
        for n in names_safely():
            one(n)

    def names_safely():
        while True:
            with say:
                n = next(names, None)
            if n is None:
                return
            yield n

    threads = [threading.Thread(target=work) for _ in range(16)]
    for t in threads: t.start()
    for t in threads: t.join()


if sys.argv[1] == "worker":
    clot.serve({"collect": collect})
elif sys.argv[1] == "far":
    clot.connect({"collect": collect, "spin": spin, "nap": nap, "once": once, "big": big}, sys.argv[2].split(","), at_once=int(sys.argv[3]))
else:
    client(sys.argv[2], int(sys.argv[3]))
