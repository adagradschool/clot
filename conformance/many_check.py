"""Do many slow steps side by side in one worker all get done, also when there isn't room for a thread for each?

    many_check.py SERVER [python|typescript|bun]

With 512 MB, a Python worker has room for about 50 threads. Before, it stopped for good at the first one that didn't fit."""
import os, signal, socket, subprocess, sys, tempfile, time
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(os.environ.get("SDK", os.path.join(ROOT, "sdk")), "python"))
import clot


@clot.step
def one(i: int) -> int:
    time.sleep(0.7)
    return i


@clot.workflow
def many(n: int) -> int:
    return sum(clot.all(*[lambda i=i: one(i) for i in range(n)]))


TYPESCRIPT = """import { step, workflow, all, serve } from "%s/sdk/typescript/clot.ts";
const one = step("one", async (i: number) => { await new Promise(r => setTimeout(r, 700)); return i; });
const many = workflow("many", async (n: number) => (await all(Array.from({ length: n }, (_, i) => () => one(i)))).reduce((a, b) => a + b, 0));
serve([many]);
""" % ROOT


def main():
    server, lang = os.path.abspath(sys.argv[1]), (sys.argv[2:] or ["python"])[0]
    with tempfile.TemporaryDirectory() as d:
        with socket.socket() as s: s.bind(("127.0.0.1", 0)); port = s.getsockname()[1]
        open(d + "/w.ts", "w").write(TYPESCRIPT)
        worker = [sys.executable, os.path.abspath(__file__), "work"] if lang == "python" else [{"typescript": "node", "bun": "bun"}[lang], d + "/w.ts"]
        p = subprocess.Popen([server, "--log", d + "/log", "--listen", f"127.0.0.1:{port}", "--workers", "1", "--", *worker], stderr=open(d + "/said", "w"), start_new_session=True)
        try:
            c, began = clot.Client(f"http://127.0.0.1:{port}"), time.time()
            # One workflow with many, and many with a few.
            all = [(c.start(many, f"m-{i}", n), n) for i, n in enumerate([200] + [4] * 20)]
            for h, n in all:
                got = h.result("40s")
                assert got == n * (n - 1) // 2, (n, got)
            print(f"many_check {lang}: 280 slow steps in {time.time() - began:.1f} s")
        except clot.TimedOut as e:
            sys.exit(f"WRONG {e}\n{open(d + '/said').read()[-600:]}")
        finally:
            os.killpg(p.pid, signal.SIGKILL); p.wait()


if __name__ == "__main__":
    clot.serve([many]) if sys.argv[1] == "work" else main()
