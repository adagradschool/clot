"""Three machines that run clot, Restate or Temporal, and one that starts them, runs their workers and measures. See compare.py.

With LOCAL=1 everything runs on this computer, and 127.0.0.11 to 13 stand for the three machines. That only shows that it works.
"""
import glob, os, shlex, signal, subprocess, sys, threading, time

HERE = os.path.dirname(os.path.abspath(__file__))
LOCAL = bool(os.environ.get('LOCAL'))
ALL = (1, 2, 3)
NEAR = LOCAL and os.environ['LOCAL'] != 'real'  # LOCAL=real uses the servers' own addresses, if this computer has them: some programs are stricter then
at = lambda i: f'127.0.0.1{i}' if NEAR else f'10.77.0.1{i}'
OPT = os.environ.get('OPT', '/opt/cb')                              # the programs, on every machine
home = lambda i: f"{os.environ['HOMES']}/m{i}" if LOCAL else '/var/lib/cb'  # its data
number = lambda name, other: int(os.environ.get(name, other))
WORKERS = number('WORKERS', 10)                                    # Node.js processes
WORKER_CORES, LOADGEN_CORES = os.environ.get('WORKER_CORES', ''), os.environ.get('LOADGEN_CORES', '')
TOKEN, SECRET = os.urandom(16).hex(), os.urandom(32).hex()
SMALL = LOCAL  # little memory for each
ENV = {k: v for k, v in os.environ.items() if 'proxy' not in k.lower() and k != 'JAVA_TOOL_OPTIONS'}
SSH = ['ssh', '-i', '/root/id', '-o', 'StrictHostKeyChecking=no', '-o', 'UserKnownHostsFile=/dev/null', '-o', 'LogLevel=ERROR', '-o', 'ConnectTimeout=5',
       '-o', 'ServerAliveInterval=5', '-o', 'BatchMode=yes']


def on(i, command, input=None, limit=300, fine=False):
    """Runs something on machine i, and gives what it said."""
    p = subprocess.run(['bash', '-c', command] if LOCAL else [*SSH, f'root@{at(i)}', command], input=input, capture_output=True, timeout=limit, text=True, env=ENV)
    if p.returncode and not fine: raise SystemExit(f'machine {i}: {command[:300]}\n{p.stdout[-1500:]}{p.stderr[-1500:]}')
    return p.stdout


def each(do, who=ALL):
    """On all of them at once."""
    got, bad = {}, []
    def one(i):
        try: got[i] = do(i)
        except BaseException as e: bad.append(e)
    ts = [threading.Thread(target=one, args=(i,)) for i in who]
    for t in ts: t.start()
    for t in ts: t.join()
    if bad: raise bad[0]
    return got


def run(i, name, args, env={}, user=''):
    """Starts a program there that goes on. Secrets come over stdin, so that they're in no list of processes."""
    as_user = f'setpriv --reuid {user} --regid {user} --clear-groups ' if user else ''
    on(i, f'mkdir -p {home(i)}; cd {home(i)}; ulimit -n 1000000 2>/dev/null || ulimit -n $(ulimit -Hn); set -a; . /dev/stdin; set +a; '
          f'setsid nohup {as_user}{" ".join(map(shlex.quote, args))} >> {home(i)}/{name}.said 2>&1 < /dev/null & echo $! >> {home(i)}/pids',
       ''.join(f'{k}={shlex.quote(str(v))}\n' for k, v in env.items()))


def kill(i, how='KILL'):
    on(i, f'for p in $(cat {home(i)}/pids 2>/dev/null); do kill -{how} -- -$p 2>/dev/null; done; true')


def gone(i):
    on(i, f'for n in $(seq 600); do up=; for p in $(cat {home(i)}/pids 2>/dev/null); do kill -0 -- -$p 2>/dev/null && up=1; done; [ -z "$up" ] && exit 0; sleep 0.1; done; exit 1')


def put(i, path, text): on(i, f'mkdir -p {os.path.dirname(path)}; cat > {path}', text)


def until(ready, what, limit=180):
    end, why = time.monotonic() + limit, ''
    while True:
        try:
            if ready(): return
        except (OSError, SystemExit, subprocess.SubprocessError) as e: why = e
        if time.monotonic() > end: 
            said = each(lambda i: on(i, f'tail -qn 4 {home(i)}/*.said | cut -c1-400', fine=True))
            raise SystemExit(f'{what}: not after {limit} s. {why} ' + ' '.join(f'[machine {i}] {t}' for i, t in said.items()))
        time.sleep(0.3)


def http(url, body=None, method=None, head={}):
    import urllib.error, urllib.request
    r = urllib.request.Request(url, body, {'content-type': 'application/json', **head}, method=method)
    class Stay(urllib.request.HTTPRedirectHandler):
        def redirect_request(self, *_): return None  # then it's an error, like any other answer that isn't one
    try:
        with urllib.request.build_opener(urllib.request.ProxyHandler({}), Stay).open(r, timeout=20) as f: return f.read()
    except urllib.error.HTTPError as e: raise OSError(f'{e.code} {e.read()[:500]}') from None


def pin(cores, args): return ['taskset', '-c', cores, *args] if cores else args


class System:
    """`start` gives a cluster that has done nothing yet, with workers for this workload."""
    def __init__(self): self.workers = []

    def start(self, workload):
        self.stop()
        each(lambda i: on(i, f'rm -rf "{home(i)}"; mkdir -p {home(i)}'))
        self.engines(workload)
        self.work(workload)

    def node(self, args, env={}):
        log = open(f'{os.environ["OUT"]}/worker-{self.name}.txt', 'a')
        self.workers.append(subprocess.Popen(pin(WORKER_CORES, ['node', *args]), env={**ENV, **env}, stdout=log, stderr=log, start_new_session=True))

    def stop(self):
        for p in self.workers:
            try: os.killpg(p.pid, signal.SIGKILL)
            except ProcessLookupError: pass
            p.wait()
        self.workers = []
        each(lambda i: (kill(i), gone(i)))

    def check(self):
        for p in self.workers:
            if p.poll() is not None: raise SystemExit(f'a worker of {self.name} ended with {p.returncode}')


class Clot(System):
    name = 'clot'
    def __init__(self, engines=3): super().__init__(); self.count = engines
    def env(self): return {'CLOT_TOKEN': TOKEN, 'CLOT_SECRET': SECRET}
    def engine(self, i, *flags):
        members = ','.join(f'{at(k)}:7900=http://{at(k)}:7878' for k in ALL)
        run(i, 'clot', [f'{OPT}/clot-server', '--log', f'{home(i)}/log', '--listen', f'{at(i)}:7878', '--member', f'{i}', '--members', members,
                        '--engines', f'{self.count}', *flags], self.env())
    def engines(self, _):
        each(lambda i: self.engine(i, '--first-time'))
        self.spread()
    def leaders(self):
        """For each engine, which machine leads it."""
        def leads(i, k):
            try: return b'"role":"leader"' in http(f'http://{at(i)}:7878/health?engine={k}', head={'Authorization': f'Bearer {TOKEN}'})
            except OSError: return False
        return [next((i for i in ALL if leads(i, k)), None) for k in range(self.count)]
    def spread(self): time.sleep(3 if self.count == 1 else 12)  # each engine goes to its own machine, once those have settled
    def work(self, _):
        app = f'{HERE}/../app.ts'
        for _ in range(WORKERS): self.node([app], {'ENGINE': ','.join(f'http://{at(i)}:7878' for i in ALL), 'CLOT_TOKEN': TOKEN})
    def flags(self): return ['--system', 'clot', '--clot', ','.join(f'http://{at(i)}:7878' for i in ALL)]
    def again(self, i): self.engine(i)


class Restate(System):
    name = 'restate'
    def __init__(self, partitions=12): super().__init__(); self.partitions = partitions
    def engine(self, i):
        put(i, f'{home(i)}/restate.toml', f'''
node-name = "n{i}"
cluster-name = "bench"
bind-ip = "{at(i)}"
advertised-host = "{at(i)}"
listen-mode = "tcp"
base-dir = "{home(i)}/data"
auto-provision = false
default-replication = 2
default-num-partitions = {self.partitions}
rocksdb-total-memory-size = "{'512 MiB' if SMALL else '6.5 GiB'}"

[metadata-client]
type = "replicated"
addresses = [{", ".join(f'"http://{at(k)}:5122/"' for k in ALL)}]

[log-server]
rocksdb-disable-wal-fsync = true

[worker]
use-multi-db-layout = true
''')
        run(i, 'restate', [f'{OPT}/restate-server', '--config-file', f'{home(i)}/restate.toml'], {'DO_NOT_TRACK': '1'})
    def ctl(self, *args): return on(1, f'{OPT}/restatectl --address http://{at(1)}:5122/ {" ".join(args)}')
    def engines(self, _):
        each(self.engine)
        until(lambda: 'rovision' in on(1, f'{OPT}/restatectl --address http://{at(1)}:5122/ provision --yes --num-partitions {self.partitions} --replication 2 2>&1; true') and self.settled(), 'Restate')
    def settled(self):
        nodes, parts = self.ctl('nodes', 'list'), self.ctl('partitions', 'list')
        return all(f'n{i}' in nodes for i in ALL) and parts.count('Leader') >= self.partitions
    def work(self, _):
        self.node([f'{OPT}/restate-app/dist/app.js'], {'RESTATE_SERVICES': 'W,Branch,Counter', 'NODE_PROCESSES': f'{WORKERS}', 'RESTATE_LOGGING': 'WARN'})
        me = '127.0.0.1' if NEAR else '10.77.0.14'
        until(lambda: http(f'http://{at(1)}:9070/deployments', f'{{"uri":"http://{me}:9080"}}'.encode()), 'Restate finds its services')
        time.sleep(3)
    def flags(self): return ['--system', 'restate', '--restate-ingress', f'http://{at(1)}:8080', '--restate-hosts', ','.join(f'{at(i)}:8080' for i in ALL), '--restate-scope', 'request']
    def again(self, i): self.engine(i)


UNLIMITED = ['frontend.rps', 'frontend.namespaceRPS', 'history.rps', 'matching.rps', 'frontend.persistenceMaxQPS', 'history.persistenceMaxQPS',
             'matching.persistenceMaxQPS', 'system.visibilityPersistenceMaxWriteQPS', 'admin.matchingNamespaceTaskqueueToPartitionDispatchRate',
             'admin.matchingNamespaceToPartitionDispatchRate']


class Temporal(System):
    """With Cassandra and OpenSearch, one of each on every machine, set up like in Restate's benchmark (its temporal/TEMPORAL.md)."""
    name = 'temporal'
    def __init__(self, shards=512): super().__init__(); self.shards = shards
    kept = lambda self, i: f'{home(i)}-temporal-{self.shards}'  # databases that are set up and empty

    def cassandra(self, i):
        heap, writes = ('900M', 16) if SMALL else ('4G', 32)
        conf = f'{home(i)}/cassandra-conf'
        put(i, f'{home(i)}/cassandra.sh', f'''set -e
cp -r {OPT}/cassandra/conf {conf}; cd {conf}
key() {{ if grep -qE "^#? *$1:" cassandra.yaml; then sed -i -E "s|^#? *$1:.*|$1: $2|" cassandra.yaml; else echo "$1: $2" >> cassandra.yaml; fi; }}
key cluster_name temporal; key listen_address {at(i)}; key rpc_address {at(i)}; key endpoint_snitch GossipingPropertyFileSnitch
key concurrent_writes {writes}; key paxos_variant v2
sed -i -E 's|^( *- seeds:).*|\\1 "{at(1)}:7000,{at(2)}:7000"|' cassandra.yaml
sed -i 's|^JMX_PORT=.*|JMX_PORT="{7199 + (i if LOCAL else 0)}"|' cassandra-env.sh
D={home(i)}/cassandra-data
key commitlog_directory $D/commitlog; key saved_caches_directory $D/saved_caches; key hints_directory $D/hints; key cdc_raw_directory $D/cdc_raw
printf '%s\n' "data_file_directories:" "    - $D/data" >> cassandra.yaml
printf 'dc=dc1\\nrack=rack{i}\\n' > cassandra-rackdc.properties; rm -f cassandra-topology.properties
''')
        on(i, f'bash {home(i)}/cassandra.sh')
        run(i, 'cassandra', [f'{OPT}/cassandra/bin/cassandra', '-R', '-f'], {'CASSANDRA_CONF': conf, 'JAVA_HOME': f'{OPT}/jre', 'MAX_HEAP_SIZE': heap,
            'CASSANDRA_HOME': f'{OPT}/cassandra', 'CASSANDRA_LOG_DIR': f'{home(i)}/cassandra-logs'})

    def opensearch(self, i):
        conf, heap = f'{home(i)}/os-conf', '512m' if SMALL else '1g'
        on(i, f"cp -r {OPT}/opensearch/config {conf}; mkdir -p {home(i)}/os-data {home(i)}/os-logs; sed -i -E 's#([=:])(logs|data)(/|$)#\\1{home(i)}/os-\\2\\3#' {conf}/jvm.options")
        put(i, f'{conf}/opensearch.yml', f'''cluster.name: temporal
node.name: n{i}
network.host: {at(i)}
http.port: 9200
transport.port: 9300
discovery.seed_hosts: [{", ".join(f'"{at(k)}:9300"' for k in ALL)}]
cluster.initial_cluster_manager_nodes: [n1, n2, n3]
path.data: {home(i)}/os-data
path.logs: {home(i)}/os-logs
bootstrap.memory_lock: false
''')
        on(i, f'chown -R cb:cb {conf} {home(i)}/os-data {home(i)}/os-logs')
        run(i, 'opensearch', [f'{OPT}/opensearch/bin/opensearch'], {'OPENSEARCH_PATH_CONF': conf, 'OPENSEARCH_JAVA_OPTS': f'-Xms{heap} -Xmx{heap}', 'HOME': home(i)}, user='cb')

    def config(self, i):
        service = lambda name, grpc, member: f'  {name}: {{rpc: {{grpcPort: {grpc}, membershipPort: {member}, bindOnIP: {at(i)}}}}}\n'
        return f'''log: {{stdout: true, level: warn}}
persistence:
  defaultStore: main
  visibilityStore: visibility
  numHistoryShards: {self.shards}
  datastores:
    main:
      cassandra: {{hosts: "{",".join(at(k) for k in ALL)}", port: 9042, keyspace: temporal, datacenter: dc1, maxConns: 20}}
    visibility:
      elasticsearch:
        version: v7
        url: {{scheme: http, host: "{at(i)}:9200"}}
        indices: {{visibility: temporal_visibility_v1}}
global:
  membership: {{maxJoinDuration: 30s, broadcastAddress: {at(i)}}}
services:
{service("frontend", 7233, 6933)}{service("history", 7234, 6934)}{service("matching", 7235, 6935)}{service("worker", 7239, 6939)}clusterMetadata:
  enableGlobalNamespace: false
  failoverVersionIncrement: 10
  masterClusterName: active
  currentClusterName: active
  clusterInformation: {{active: {{enabled: true, initialFailoverVersion: 1, rpcName: frontend, rpcAddress: "dns:///temporal-machines:7233"}}}}
dcRedirectionPolicy: {{policy: noop}}
archival: {{history: {{state: disabled}}, visibility: {{state: disabled}}}}
namespaceDefaults: {{archival: {{history: {{state: disabled}}, visibility: {{state: disabled}}}}}}
publicClient: {{hostPort: "{at(i)}:7233"}}
dynamicConfigClient: {{filepath: {home(i)}/dynamic.yaml, pollInterval: 60s}}
'''

    def server(self, i):
        put(i, f'{home(i)}/dynamic.yaml', ''.join(f'{k}: [{{value: 1000000, constraints: {{}}}}]\n' for k in UNLIMITED) + 'frontend.namespaceCount: [{value: 4000, constraints: {}}]\n')
        put(i, f'{home(i)}/config.yaml', self.config(i))
        run(i, 'temporal', [f'{OPT}/temporal/temporal-server', '--config-file', f'{home(i)}/config.yaml', '--allow-no-auth', 'start'])

    def listens(self, i, port): return on(i, f'timeout 1 bash -c "exec 3<>/dev/tcp/{at(i)}/{port}" 2>/dev/null && echo yes; true').strip() == 'yes'

    def stores(self, one_by_one):
        """A database that joins has to do so alone."""
        each(self.opensearch)
        if one_by_one:
            for i in ALL:
                self.cassandra(i)
                until(lambda: self.listens(i, 9042), f'Cassandra {i}')
        else:
            each(self.cassandra)
        until(lambda: all(each(lambda i: self.listens(i, 9042)).values()), 'Cassandra')
        until(lambda: b'"number_of_nodes":3' in http(f'http://{at(1)}:9200/_cluster/health'), 'OpenSearch')

    def prepare(self):
        """Once: the databases with Temporal's tables and nothing in them."""
        if all('yes' in on(i, f'[ -d {self.kept(i)} ] && echo yes; true') for i in ALL): return
        self.stop()
        each(lambda i: on(i, f'rm -rf "{home(i)}" "{self.kept(i)}"; mkdir -p {home(i)}'))
        self.stores(True)
        cql, es = f'{OPT}/temporal/temporal-cassandra-tool --ep {at(1)} --quiet', f'{OPT}/temporal/temporal-elasticsearch-tool --ep http://{at(1)}:9200'
        for tool in (f'{cql} create -k temporal --replication-factor 3 --datacenter dc1', f'{cql} -k temporal setup-schema -v 0.0', f'{cql} -k temporal update-schema --schema-name cassandra/temporal',
                     f'{es} setup-schema', f'{es} create-index --index temporal_visibility_v1'): on(1, tool)
        http(f'http://{at(1)}:9200/temporal_visibility_v1/_settings', b'{"index":{"translog":{"durability":"async"}}}', 'PUT')
        self.servers()
        time.sleep(5)
        each(lambda i: (kill(i, 'TERM'), gone(i)))
        each(lambda i: on(i, f'mkdir {self.kept(i)}; mv {home(i)}/cassandra-data {home(i)}/os-data {self.kept(i)}/'))

    def servers(self):
        self.server(1)  # the first one ever writes down what the cluster is called, and others at the same moment would fail
        until(lambda: self.listens(1, 7233), 'the first Temporal')
        each(self.server, ALL[1:])
        until(lambda: all(each(lambda i: self.listens(i, 7233)).values()), 'Temporal')
        r = subprocess.run(['node', f'{HERE}/../temporal_ready.cjs', f'{OPT}/temporal-app', f'{at(1)}:7233'], env=ENV, capture_output=True, text=True)
        if r.returncode: raise SystemExit('Temporal: ' + r.stderr[-1500:])

    def start(self, workload): self.prepare(); super().start(workload)

    def engines(self, _):
        each(lambda i: on(i, f'cp -a {self.kept(i)}/. {home(i)}/'))
        self.stores(False)
        self.servers()

    def work(self, workload):
        queues = {'all': ['w', 'branch', 'entities'], 'a1': ['entities'], 'w4': ['w', 'branch'], 'w2a': ['w', 'branch'], 'w2b': ['w', 'branch']}.get(workload, ['w'])
        for k in range(WORKERS):
            self.node([f'{OPT}/temporal-app/lib/worker.js'], {'TASK_QUEUE': queues[k % len(queues)], 'TEMPORAL_ADDRESS': f'{at(k // len(queues) % 3 + 1)}:7233', 'METRICS_PORT': f'{9500 + k}'})
        time.sleep(10)
    def flags(self): return ['--system', 'temporal', '--temporal-address', 'dns:///temporal-machines:7233']  # which /etc/hosts has three times
    def again(self, i): self.cassandra(i); self.opensearch(i); until(lambda: self.listens(i, 9042), f'Cassandra {i}'); self.server(i)


def system(name):
    """clot, clot:1, restate:24 and so on: the number is how many engines, partitions or shards."""
    kind, _, n = name.partition(':')
    return {'clot': Clot, 'restate': Restate, 'temporal': Temporal}[kind](*([int(n)] if n else []))
