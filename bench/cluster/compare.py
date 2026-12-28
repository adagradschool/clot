"""Clot, Restate and Temporal as clusters on the same three machines, with the same workflows in TypeScript and Restate's load generator.

    compare.py max SYSTEM WORKLOAD [RATE]             the highest rate that it holds, beginning at RATE
    compare.py at SYSTEM WORKLOAD RATE SECONDS        one rate
    compare.py tune WORKLOAD RATE SYSTEM...           a quick estimate for each of these settings
    compare.py smoke SYSTEM [RATE]                    a bit of every workload, to see that they work
    compare.py fault SYSTEM WORKLOAD RATE             kills everything on one machine under load, and starts it again

SYSTEM is clot, restate or temporal, or clot:1, restate:24 and so on for other numbers of engines, partitions or shards. systems.py
has the setup of each. A rate is held if 99% of the workflows are done, none failed, and the slowest 1% took no more than a second, or ten
times what one takes on an idle system if that's more: the rules of the benchmark. It holds for HOLD seconds, not for ten minutes as there.
"""
import csv, json, os, resource, shutil, subprocess, sys, tempfile, time
from systems import *

OUT = os.environ['OUT']
LOADGEN = os.environ.get('LOADGEN', f'{OPT}/loadgen')
HOLD = number('HOLD', 60)
ENTITIES = number('ENTITIES', 100000)


def say(*a):
    line = ' '.join(map(str, a))
    print(line, flush=True)
    with open(f'{OUT}/results.txt', 'a') as f: f.write(time.strftime('%H:%M:%S ', time.gmtime()) + line + '\n')


def cpu(s):
    """Seconds that the cores of each machine were busy, and those of the workers here."""
    def busy(i):
        n = [int(x) for x in on(i, 'head -1 /proc/stat').split()[1:]]
        return (sum(n[:8]) - n[3] - n[4]) / 100
    mine, total = {p.pid for p in s.workers}, 0
    for stat in glob.glob('/proc/[0-9]*/stat'):
        try: f = open(stat).read().rsplit(')', 1)[1].split()
        except OSError: continue
        if int(f[3]) in mine: total += int(f[11]) + int(f[12])
    return each(busy), total / os.sysconf('SC_CLK_TCK')


def loadgen(*args, check=True):
    env = {**ENV, 'CLOT_TOKEN': TOKEN, 'GOGC': '400'}
    r = subprocess.run(pin(LOADGEN_CORES, [LOADGEN, *args]), env=env, capture_output=True, text=True)
    if check and r.returncode: raise SystemExit(f'load generator: {r.stdout[-800:]}{r.stderr[-800:]}')
    return r


def extra(workload): return ['--entities', str(ENTITIES)] if workload == 'a1' else []


def load(s, workload, rate, seconds, warmup=3, *more):
    out = tempfile.mkdtemp(dir=f'{OUT}/raw', prefix=f'{s.name}-{workload}-')
    before, t0, mine = cpu(s), time.time(), resource.getrusage(resource.RUSAGE_CHILDREN)
    loadgen('run', *s.flags(), '--workload', workload, '--rate', f'{rate}', '--run-id', os.path.basename(out), '--warmup', f'{warmup}s', '--duration', f'{seconds}s',
            '--request-deadline', '20s', '--drain', '30s', '--out', out, *extra(workload), *more)
    took, used, after = time.time() - t0, resource.getrusage(resource.RUSAGE_CHILDREN), cpu(s)
    s.check()
    p = json.load(open(f'{out}/summary.json'))['phases'][-1]
    return {'rate': rate, **{k: p[k] for k in ('scheduled', 'ok', 'failed', 'dropped', 'throughput')}, **{k: p['latency'].get(k + '_ms', 0) for k in ('p50', 'p99', 'max')},
            'late': p['send_lag'].get('p99_ms', 0), 'cores': [round((after[0][i] - before[0][i]) / took, 1) for i in ALL], 'workers': (after[1] - before[1]) / took,
            'loadgen': (used.ru_utime + used.ru_stime - mine.ru_utime - mine.ru_stime) / took, 'out': out}


def fine(r, limit): return r['ok'] >= 0.99 * r['scheduled'] and not r['failed'] and not r['dropped'] and r['p99'] <= limit


def show(what, r, ok=None):
    say(f"{what:5} {r['rate']:>7.0f}/s  done {r['throughput']:>7.0f}/s  p50 {r['p50']:8.2f}  p99 {r['p99']:9.2f}  max {r['max']:9.2f} ms  cores {'+'.join(map(str, r['cores']))}, "
        f"workers {r['workers']:.1f}, loadgen {r['loadgen']:.1f}{' LATE ' + str(round(r['late'])) + ' ms' if r['late'] > 100 else ''}  {'' if ok is None else 'pass' if ok else 'FAIL'}"
        + (f" ok {r['ok']} of {r['scheduled']}, failed {r['failed']}, dropped {r['dropped']}" if ok is False else ''))
    with open(f'{OUT}/results.jsonl', 'a') as f: f.write(json.dumps({'what': what, 'pass': ok, **r}) + '\n')


def begin(name, workload):
    s = system(name)
    t = time.time(); s.start(workload)
    say(f'== {name} {workload}, up after {time.time() - t:.0f} s' + (f', leaders {s.leaders()}' if s.name == 'clot' else ''))
    if workload == 'a1': loadgen('preload', *s.flags(), *extra(workload))
    # All of them get faster at first. Cassandra and OpenSearch run on Java, which takes two minutes to compile what's used most.
    warm = load(s, workload, number('WARM_RATE', {'clot': 500, 'restate': 100, 'temporal': 10}[s.name]), number('WARM', 120 if s.name == 'temporal' else 20), 0)
    s.acks = [warm['out']]
    return s


def verify(s, workload):
    if workload != 'a1': return
    r = loadgen('verify', *s.flags(), '--acks', ','.join(f'{o}/a1-acks.csv' for o in s.acks), '--out', OUT, *extra(workload), check=False)
    say('every counter is right' if r.returncode == 0 else 'COUNTERS ARE WRONG: ' + (r.stdout + r.stderr)[-600:])


def measure(s, workload, *a):
    r = load(s, workload, *a)
    s.acks.append(r['out'])
    return r


def highest(name, workload, rate):
    s = begin(name, workload)
    try:
        ref = measure(s, workload, 10, 10); show('idle', ref)
        limit, good, bad = max(1000, 10 * ref['p50']), None, None
        while good is None or bad is None:
            r = measure(s, workload, rate, 10); ok = fine(r, limit); show('ramp', r, ok)
            if ok: good, rate = rate, rate * 1.5
            else: bad, rate = rate, rate / 1.5; time.sleep(8)
            if rate < 1: break
        best, tries = None, 0
        while good and tries < 4 and (best is None or bad / best > 1.12):
            rate = good if tries == 0 else (best + bad) / 2 if best else bad / 1.35
            tries += 1
            r = measure(s, workload, rate, HOLD); ok = fine(r, limit); show('hold', r, ok)
            if ok: best = rate
            else: bad = rate; time.sleep(8)
        say(f'RESULT {name} {workload}: ' + (f'{best:.0f} workflows/s' if best else 'no rate held'))
        verify(s, workload)
    finally: s.stop()


def one_rate(name, workload, rate, seconds):
    s = begin(name, workload)
    try: show('at', measure(s, workload, rate, seconds)); verify(s, workload)
    finally: s.stop()


def smoke(name, rate):
    s = system(name); s.start('all')
    try:
        for w in 'w1a w1b w2a w2b w3a w3b w4 a1'.split():
            s.acks = []
            if w == 'a1': loadgen('preload', *s.flags(), *extra(w))
            show(w, measure(s, w, rate, 5, 2)); verify(s, w)
    finally: s.stop()


def tune(workload, rate, names):
    for name in names:
        s, at_, best = begin(name, workload), rate, None
        try:
            while fine(r := measure(s, workload, at_, 8), 1000): best, at_ = r, at_ * 1.2
            say(f'TUNE {name} {workload}: ' + (f"{best['rate']:.0f}/s, p50 {best['p50']:.1f}, p99 {best['p99']:.0f} ms, cores {best['cores']}, workers {best['workers']:.1f}" if best else 'none')
                + f"; at {at_:.0f}/s p99 {r['p99']:.0f} ms, late {r['late']:.0f}")
        finally: s.stop()


def fault(name, workload, rate, seconds=80, after=20):
    """What the clients notice when a machine is gone."""
    s = begin(name, workload)
    try:
        who = next((i for i in getattr(s, 'leaders', list)() if i), 1)
        times = {}
        def breaks():
            time.sleep(after + 5); times['killed'] = time.time(); kill(who)
            time.sleep(25); times['back'] = time.time(); s.again(who)
        t = threading.Thread(target=breaks); t.start()
        r = measure(s, workload, rate, seconds, 5, '--request-log')
        t.join()
        import gzip
        rows = list(csv.DictReader(gzip.open(f"{r['out']}/requests.csv.gz", 'rt')))
        show('fault', r)
        judge(name, rows, times, r)
    finally: s.stop()


def judge(name, rows, times, r):
    keys = rows[0].keys()
    when = next(k for k in keys if 'sched' in k); took = next(k for k in keys if 'latency' in k)
    ends = sorted((float(x[when]) + float(x[took] or 0)) / 1000 for x in rows if x['result' if 'result' in keys else 'status'] == 'ok')
    kill_at = times['killed']
    near = [b for b in ends if kill_at - 1 <= b <= kill_at + 60]
    gap = max(((b - a, a - kill_at) for a, b in zip(near, near[1:])), default=(0, 0))
    slow = [float(x[took] or 0) / 1000 for x in rows if kill_at - 1 <= float(x[when]) / 1000]
    say(f"FAULT {name}: longest without any result {gap[0]:.1f} s, {gap[1]:.1f} s after the kill; slowest {max(slow, default=0):.1f} s; "
        f"{sum(x > 1 for x in slow)} took over a second; {r['failed']} of {r['scheduled']} failed")


def main():
    os.makedirs(f'{OUT}/raw', exist_ok=True)
    how, a = sys.argv[1], sys.argv[2:]
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(1))  # so that everything gets stopped
    if how == 'max': highest(a[0], a[1], float(a[2]) if len(a) > 2 else 200)
    elif how == 'at': one_rate(a[0], a[1], float(a[2]), int(a[3]))
    elif how == 'smoke': smoke(a[0], float(a[1]) if len(a) > 1 else 5)
    elif how == 'tune': tune(a[0], float(a[1]), a[2:])
    elif how == 'fault': fault(a[0], a[1], float(a[2]))
    else: sys.exit(__doc__)


if __name__ == '__main__': main()
