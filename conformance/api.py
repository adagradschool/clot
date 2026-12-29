"""Both ends of the API check: `worker` runs the workflows, `client URL COUNT` starts them and talks to them.
Prints a JSON line for each workflow: what it sent, and what came of it. COUNT can be a time, like 30s: then it says on stderr
how many it began. RUN goes in front of all ids, for several runs on the same engine."""
import itertools, json, os, random, sys, threading, time

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "../sdk/python"))
import clot


def effect(name: str) -> None:
    with open(os.environ["EFFECTS"], "a") as f:
        f.write(name + "\n")
    time.sleep(0.002)


m = clot.signal("m", str)
noted = clot.step(effect)


@clot.step(once=True)
def once(name: str) -> None:
    effect(name)


@clot.workflow
def echo(name: str) -> str:
    return name


@clot.workflow
def collect(n: int) -> list[str]:
    try:
        once(f"{n}")
    except clot.Interrupted:
        noted(f"{n} unsure")
    got = []
    while (next := m.wait()) != "end":
        got.append(next)
    # With several engines, this one is often at another, so what they tell each other has to arrive.
    if clot.start(echo, f"{clot.id()}/echo", f"{n}").result() != f"{n}":
        raise clot.Failure("the echo is wrong")
    if n % 10 == 7:
        raise clot.Failure("seven", got)
    return got


# For other checks.
@clot.workflow
def spin():
    while True:
        pass


@clot.step
def rest(name: str) -> str:
    effect(f"nap {name}")
    time.sleep(0.5)
    return "ok"


@clot.workflow
def nap() -> str:
    return rest(clot.id())


@clot.step(once=True)
def rest_once() -> str:
    time.sleep(0.3)
    return "ok"


@clot.workflow
def only_once() -> str:
    return rest_once()


only_once.name = "once"  # The other one is the step.


@clot.workflow
def big(two: str) -> str:
    return two * 150000


def client(url, count):
    c = clot.Client(url.split(","), patience=f"{os.environ.get('PATIENCE', 30)}s")
    say, run, began = threading.Lock(), os.environ.get("RUN", ""), []
    end = time.monotonic() + int(count[:-1]) if count.endswith("s") else None
    names = itertools.takewhile(lambda _: time.monotonic() < end, itertools.count()) if end else iter(range(int(count)))

    def one(n):
        id, sent = f"{run}w/{n} é", []
        h = c.start(collect, id, n)
        for i in range(random.randrange(4)):
            time.sleep(random.random() / 20)
            try:
                sent.append([f"{i} ☃", h.send(m, f"{i} ☃")])
            except clot.Unsure:
                sent.append([f"{i} ☃", None])
        while c.status(id)["status"] == "running":
            try:
                h.send(m, "end")
                break
            except clot.Unsure:
                pass
        try:
            out = kept = h.result()
        except clot.Failure as e:
            out, kept = e.reason, e.data
        # It has ended, so another one with the same id and input is this one.
        c.start(collect, id, n)
        with say:
            print(json.dumps([n, sent, out, kept, c.status(id)["status"] == "running"]), flush=True)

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


flows = [collect, echo, spin, nap, only_once, big]
if sys.argv[1] == "worker":
    clot.serve(flows)
elif sys.argv[1] == "far":
    clot.serve(flows, url=sys.argv[2].split(","), at_once=int(sys.argv[3]))
else:
    client(sys.argv[2], sys.argv[3])
