#!/usr/bin/env python3
"""Runs Restate's load generator against clot, a single Restate node or Temporal, on this machine.

    bench/setup.sh
    bench/run.py max clot w1b          # find the highest rate it holds
    bench/run.py at clot w1b 100       # latency at one rate
    bench/run.py max clot-far w1b      # in TypeScript, on NODE_PROCESSES of Node.js that connect to clot
    bench/run.py max clot-ts w1b       # the same, but clot starts them and talks to them over pipes
    bench/run.py max temporal w1b      # Temporal on PostgreSQL, see temporal.py. NODE_PROCESSES for each task queue that the workload needs
    WORKERS=3 bench/run.py max clot w1b # with every workflow run in one of 3 other processes

The rules for passing are the benchmark's own (WORKLOAD.md 3.3). The steps are much shorter:
10 s for each ramp step, 30 s to confirm, and no 10-minute holds.
"""
import glob, json, os, resource, shutil, signal, subprocess, sys, tempfile, time, urllib.request

import temporal

HERE = os.path.dirname(os.path.abspath(__file__))
WORK = os.path.join(HERE, '.work')
ENV = {k: v for k, v in os.environ.items() if 'proxy' not in k.lower()}
# The load generator is in Go. By default its garbage collector stops it more than once a second, and what should have
# been sent then counts as slow answers. With this, it seldom does.
LOADGEN_ENV = {**ENV, 'GOGC': os.environ.get('GOGC', '1000')}
LOADGEN_CORES = os.environ.get('LOADGEN_CORES')  # taskset lists, to keep the two apart
NODE_PROCESSES = os.environ.get('NODE_PROCESSES', '2')
HOLD = int(os.environ.get('HOLD', '30'))
WARM = int(os.environ.get('WARM', '20'))
SYSTEM_CORES = os.environ.get('SYSTEM_CORES')


def pin(cores, args):
    return ['taskset', '-c', cores, *args] if cores else args


def http(url, body=None):
    req = urllib.request.Request(url, data=body, headers={'content-type': 'application/json'})
    return urllib.request.build_opener(urllib.request.ProxyHandler({})).open(req, timeout=10).read()


def until(what):
    for _ in range(200):
        try:
            return what()
        except Exception:
            time.sleep(0.1)
    sys.exit('the server did not start')


class System:
    """A fresh server with an empty disk."""

    def __init__(self, name, workload):
        self.name, self.dir, self.procs = name.split('-')[0], tempfile.mkdtemp(dir=WORK, prefix=name + '-'), []
        if name == 'clot':
            self.start([f'{WORK}/clot-server', f'{self.dir}/clot.log', '3000', os.environ.get('WORKERS', '0')])
        elif name == 'clot-ts':
            self.start([f'{WORK}/clot-server', f'{self.dir}/clot.log', '3000', NODE_PROCESSES, 'node', f'{HERE}/app.ts'])
        elif name == 'clot-far':
            self.start([f'{WORK}/clot-server', f'{self.dir}/clot.log', '3000', 'far'])
            for _ in range(int(NODE_PROCESSES)):
                self.start(['node', f'{HERE}/app.ts'], ENGINE='http://127.0.0.1:3000')
        if self.name == 'temporal':
            temporal.prepare()
            temporal.start_postgres(self.start, temporal.fresh(self.dir))
            temporal.start_server(self.start)
            temporal.ready()
            for queue in {'a1': ['entities'], 'w4': ['w', 'branch']}.get(workload, ['w']):
                self.start(['node', f'{WORK}/temporal/app/lib/worker.js'], TASK_QUEUE=queue, NODE_PROCESSES=NODE_PROCESSES,
                           TEMPORAL_ADDRESS='127.0.0.1:7233', METRICS_PORT={'w': '9464', 'branch': '9465', 'entities': '9466'}[queue])
            time.sleep(3)
        elif self.name == 'clot':
            until(lambda: http('http://127.0.0.1:3000/Counter/x/get', b''))
        else:
            binary = glob.glob(f'{WORK}/server/node_modules/@restatedev/restate-server-*/bin/restate-server')[0]
            self.start([binary, '--base-dir', f'{self.dir}/data', '--node-name', 'n1', '--bind-ip', '127.0.0.1'], DO_NOT_TRACK='1',
                       RESTATE_DEFAULT_NUM_PARTITIONS=os.environ.get('RESTATE_DEFAULT_NUM_PARTITIONS', '3'))
            self.start(['node', f'{WORK}/upstream/restate/dist/app.js'], RESTATE_SERVICES='W,Branch,Counter',
                       NODE_PROCESSES=NODE_PROCESSES, RESTATE_LOGGING='WARN')
            until(lambda: http('http://127.0.0.1:9070/deployments', b'{"uri":"http://127.0.0.1:9080"}'))

    def start(self, args, user=None, **env):
        log = open(f'{self.dir}/{len(self.procs)}.log', 'w')
        self.procs.append(subprocess.Popen(pin(SYSTEM_CORES, args), env={**ENV, **env}, stdout=log, stderr=log, start_new_session=True,
                                           user=user, group=user, cwd='/' if user else None))
        return self.procs[-1]

    def cpu(self):
        """Seconds of CPU used so far, children included."""
        total = 0
        sessions = {p.pid for p in self.procs}
        for stat in glob.glob('/proc/[0-9]*/stat'):
            try:
                f = open(stat).read().rsplit(')', 1)[1].split()
            except OSError:
                continue
            if int(f[3]) in sessions or int(f[1]) in sessions:  # PostgreSQL's own processes have sessions of their own
                total += int(f[11]) + int(f[12])
        return total / os.sysconf('SC_CLK_TCK')

    def stop(self):
        for p in self.procs:
            postgres = any(a.endswith('/postgres') for a in p.args)
            os.killpg(p.pid, signal.SIGQUIT if postgres else signal.SIGKILL)  # it has to stop its own processes
            p.wait()
        shutil.rmtree(self.dir)


def load(system, workload, rate, seconds, warmup=3, extra=()):
    """One measured phase. The load generator is the same program for both systems."""
    out = tempfile.mkdtemp(dir=WORK, prefix='out-')
    flags = {'clot': ['--system', 'dbos', '--dbos-url', 'http://127.0.0.1:3000'],
             'temporal': ['--system', 'temporal', '--temporal-address', '127.0.0.1:7233'],
             'restate': ['--system', 'restate', '--restate-ingress', 'http://127.0.0.1:8080', '--restate-scope', 'request']}[system.name]
    before, t0 = system.cpu(), time.time()
    mine = resource.getrusage(resource.RUSAGE_CHILDREN)
    subprocess.run(pin(LOADGEN_CORES, [f'{WORK}/loadgen', 'run', *flags, '--workload', workload, '--rate', str(rate),
                   '--run-id', os.path.basename(out), '--warmup', f'{warmup}s', '--duration', f'{seconds}s',
                   '--request-deadline', '20s', '--drain', '30s', '--out', out, *extra]),
                   env=LOADGEN_ENV, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    took = time.time() - t0
    for i, p in enumerate(system.procs):
        if p.poll() is not None:
            sys.exit(f"{' '.join(p.args)[-80:]} ended with {p.returncode} at {rate}/s: {open(f'{system.dir}/{i}.log').read()[-1500:]}")
    after = resource.getrusage(resource.RUSAGE_CHILDREN)
    phase = json.load(open(f'{out}/summary.json'))['phases'][-1]
    return {'rate': rate, 'scheduled': phase['scheduled'], 'ok': phase['ok'], 'failed': phase['failed'], 'dropped': phase['dropped'],
            'throughput': phase['throughput'], **{k: phase['latency'].get(k + '_ms', 0) for k in ('p50', 'p99', 'max')},
            'send_lag_p99': phase['send_lag'].get('p99_ms', 0), 'system_cores': (system.cpu() - before) / took,
            'loadgen_cores': (after.ru_utime + after.ru_stime - mine.ru_utime - mine.ru_stime) / took, 'out': out}


def passes(r, limit):
    return r['ok'] >= 0.99 * r['scheduled'] and r['failed'] == 0 and r['dropped'] == 0 and r['p99'] <= limit


def show(what, r, ok=None):
    note = '' if ok is None else ('pass' if ok else 'FAIL')
    if r['send_lag_p99'] > 100:
        note += ' (load generator too slow)'
    print(f"{what:8} {r['rate']:>7.0f}/s  done {r['throughput']:>7.0f}/s  p50 {r['p50']:8.2f}  p99 {r['p99']:9.2f}  max {r['max']:9.2f} ms  "
          f"cores {r['system_cores']:.1f} + {r['loadgen_cores']:.1f} loadgen  {note}", flush=True)


def counters(system):
    """How the load generator reaches the counters. Clot understands what Restate does."""
    if system.name == 'temporal': return ['--system', 'temporal', '--temporal-address', '127.0.0.1:7233']
    return ['--system', 'restate', '--restate-ingress', {'clot': 'http://127.0.0.1:3000', 'restate': 'http://127.0.0.1:8080'}[system.name]]


def preload(system, entities):
    subprocess.run([f'{WORK}/loadgen', 'preload', *counters(system), '--entities', str(entities)],
                   env=ENV, check=True, stdout=subprocess.DEVNULL)


def main():
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(1))  # so the servers are stopped too
    how, name, workload = sys.argv[1:4]
    entities = int(os.environ.get('ENTITIES', '100000'))
    extra = ['--entities', str(entities)] if workload == 'a1' else []
    system = System(name, workload)
    try:
        if workload == 'a1':
            preload(system, entities)
        warm = None
        if system.name == 'temporal' and WARM:
            warm = load(system, workload, float(os.environ.get('WARM_RATE', '5')), WARM, 0, extra)  # it's about three times slower at first
        if how == 'at':
            acks = [f"{warm['out']}/a1-acks.csv"] if warm else []  # of every run so far: they all add to the same counters
            for rate in sys.argv[4:]:
                r = load(system, workload, float(rate), int(os.environ.get('SECONDS_EACH', '20')), 5, extra)
                show('at', r)
                if workload == 'a1':
                    acks.append(f"{r['out']}/a1-acks.csv")
                    v = subprocess.run([f'{WORK}/loadgen', 'verify', *counters(system), '--acks', ','.join(acks),
                                        '--out', r['out'], *extra], env=ENV, capture_output=True, text=True)
                    print('verify:', 'every counter is right' if v.returncode == 0 else v.stdout + v.stderr)
            return
        if how == 'ramp':
            # Only a quick estimate, to compare settings.
            rate, best = float(sys.argv[4]), 0
            while passes(r := load(system, workload, rate, 8, 3, extra), int(os.environ.get('LIMIT', '1000'))):
                rate, best, last = rate * 1.2, rate, r
            print(f'RAMP {name} {workload}: ' + (f"{best:.0f}/s, {last['system_cores']:.1f} cores" if best else 'none') + f"; at {rate:.0f}/s p99 {r['p99']:.0f} ms, load generator {r['send_lag_p99']:.0f} ms late", flush=True)
            return
        ref = load(system, workload, float(os.environ.get('IDLE_RATE', '10')), 10, 3, extra)  # it has to be idle at this rate
        limit = max(1000, 10 * ref['p50'])
        show('idle', ref)
        rate, good, bad = float(sys.argv[4]) if len(sys.argv) > 4 else 500, None, None
        while bad is None or good is None:
            r = load(system, workload, rate, 10, 3, extra)
            ok = passes(r, limit)
            show('ramp', r, ok)
            if ok:
                good, rate = rate, rate * 1.5
            else:
                bad, rate = rate, rate / 1.5
                time.sleep(5)
            if good and bad:
                break
        best = None
        for rate in (good, None, None):
            if rate is None:
                rate = (best + bad) / 2 if best else bad / 1.5
            r = load(system, workload, rate, HOLD, 3, extra)
            ok = passes(r, limit)
            show('hold', r, ok)
            if ok:
                best = max(best or 0, rate)
            else:
                bad = min(bad, rate)
                time.sleep(5)
        print(f'RESULT {name} {workload}: ' + (f'{best:.0f} workflows/s' if best else 'no rate held'), flush=True)
    finally:
        system.stop()


main()
