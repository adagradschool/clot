"""How much memory do so many waiting workflows take, and how quickly do they come back?

    waiting.py CLOT_SERVER [COUNT] [IDLE]
"""
import os, random, shutil, subprocess, sys, tempfile, threading, time
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "sdk", "python"))
import clot

go = clot.signal("go", str)
@clot.step
def charge(who: str) -> str: return "txn-" + who
@clot.workflow
def order(x: str) -> str:
    charge(x)
    go.wait("30d")
    return "ok"
if sys.argv[1] == "work":
    clot.serve([order])
    sys.exit()

server, n, idle = sys.argv[1], *(sys.argv[2:] + ["100000", "1s"][len(sys.argv) - 2:])
n = int(n)
folder = tempfile.mkdtemp()
log, address = os.path.join(folder, "x.log"), "127.0.0.1:7991"
def boot():
    return subprocess.Popen([server, "--log", log, "--listen", address, "--workers", "2", "--idle", idle, "--", sys.executable, os.path.abspath(__file__), "work"], stderr=subprocess.DEVNULL)
def memory(): return int(open(f"/proc/{p.pid}/statm").read().split()[1]) >> 8
def disk(): return sum(os.path.getsize(os.path.join(d, f)) for d, _, fs in os.walk(folder) for f in fs) >> 20
def begin(k):
    c = clot.Client("http://" + address)
    for i in range(k, n, 8): c.start(order, f"order-{i}", f"customer {i}, 3 books, 12 Long Street")

p = boot()
time.sleep(1)
t = time.time()
threads = [threading.Thread(target=begin, args=(k,)) for k in range(8)]
for x in threads: x.start()
for x in threads: x.join()
print(f"started {n} in {time.time() - t:.0f} s")
time.sleep(20)
print(f"{memory()} MB of memory, {disk()} MB on disk")
p.kill(); p.wait()
t, p = time.time(), boot()
c = clot.Client("http://" + address)
while True:
    try:
        assert c.status("order-7")
        break
    except OSError: time.sleep(0.01)
print(f"restarted in {time.time() - t:.2f} s")
time.sleep(3)
print(f"{memory()} MB of memory")
took = []
for i in random.sample(range(n), min(n, 300)):
    t = time.time()
    c.get(order, f"order-{i}").send(go, "yes")
    assert c.get(order, f"order-{i}").result("10s") == "ok"
    took.append(time.time() - t)
took.sort()
print(f"woken by a signal, run and answered: p50 {took[len(took) // 2] * 1000:.2f} ms, p99 {took[len(took) * 99 // 100] * 1000:.2f} ms")
p.kill(); p.wait()
shutil.rmtree(folder)
