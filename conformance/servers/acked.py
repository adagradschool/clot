"""Is everything that was acknowledged still there?   acked.py put URLS FILE SECONDS, and then acked.py check URLS FILE"""
import os, sys, threading, time
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "../../sdk/python"))
import clot
how, urls, file = sys.argv[1], sys.argv[2].split(","), sys.argv[3]
token, lock, run = os.environ["CLOT_TOKEN"], threading.Lock(), os.environ.get("RUN", "")
if how == "put":
    end, out, times = time.time() + float(sys.argv[4]), open(file, "a", 1), [time.time()]
    def work(k):
        c, n = clot.Client(urls, token=token, patience="1s"), 0
        while time.time() < end:
            n += 1
            try: c._engine.call("PUT", ["workflows", f"{run}acked-{k}-{n}"], {"kind": "seq", "after": "2592000"}, "1")
            except Exception: time.sleep(0.05); continue      # not acknowledged, so nothing is promised
            with lock: times.append(time.time()); out.write(f"{run}acked-{k}-{n}\n")           # only after the answer
            time.sleep(0.05)                                   # they begin in a month, so not too many
    ts = [threading.Thread(target=work, args=(k,)) for k in range(16)]
    [t.start() for t in ts]; [t.join() for t in ts]
    at, longest = max(((a, b - a) for a, b in zip(times, times[1:])), key=lambda x: x[1], default=(0, 0))
    print(f"{len(times) - 1} acknowledged, longest gap {1000 * longest:.0f} ms, {at - times[0]:.1f} s in")
else:
    ids, lost = open(file).read().split(), []
    def look(k):
        mine = clot.Client(urls, token=token, patience="300s")
        for i in ids[k::32]:
            if mine.status(i) is None: lost.append(i)          # None means: no such workflow
        ends.append(k)
    ends = []
    ts = [threading.Thread(target=look, args=(k,)) for k in range(32)]
    [t.start() for t in ts]; [t.join() for t in ts]
    if len(ends) < 32: sys.exit("couldn't ask for all of them")
    print(f"{len(ids)} acknowledged, {len(lost)} lost", lost[:5])
    sys.exit(bool(lost))
