"""Temporal's official server on PostgreSQL, set up once by bench/setup.sh and copied for each run.

Temporal's own benchmark setup here is Cassandra and OpenSearch on three machines or more. On one small machine, PostgreSQL is lighter.
The settings are the benchmark's (its temporal/TEMPORAL.md), with what PostgreSQL needs in place of those two.
"""
import os, shutil, signal, subprocess, sys, tempfile, time

HERE = os.path.dirname(os.path.abspath(__file__))
WORK = os.path.join(HERE, '.work')
HOME = f'{WORK}/temporal'
PG = os.environ.get('PG_BIN', '/usr/lib/postgresql/16/bin')
SHARDS = os.environ.get('TEMPORAL_SHARDS', '512')
CONNS = os.environ.get('TEMPORAL_CONNS', '40')
# 'off' acknowledges before the disk has it, like Cassandra does in the published benchmark. Clot and Restate wait for the disk.
COMMIT = os.environ.get('PG_COMMIT', 'on')

POSTGRES = f"""
listen_addresses = '127.0.0.1'
port = 5433
max_connections = 400
shared_buffers = 2GB
effective_cache_size = 6GB
work_mem = 8MB
maintenance_work_mem = 256MB
wal_buffers = 64MB
max_wal_size = 16GB
min_wal_size = 2GB
checkpoint_timeout = 15min
checkpoint_completion_target = 0.9
wal_compression = lz4
random_page_cost = 1.1
effective_io_concurrency = 200
autovacuum_vacuum_cost_limit = 2000
synchronous_commit = {COMMIT}
"""


PPROF = '\n  pprof:\n    port: 7936' if os.environ.get('TEMPORAL_PPROF') else ''


def config():
    def store(db, conns):
        return f"""
      sql:
        pluginName: postgres12
        databaseName: {db}
        connectAddr: 127.0.0.1:5433
        connectProtocol: tcp
        user: postgres
        password: x
        maxConns: {conns}
        maxIdleConns: {conns}
        maxConnLifetime: 1h"""
    def service(name, grpc, member, more=''):
        return f"""
  {name}:
    rpc:
      grpcPort: {grpc}
      membershipPort: {member}
      bindOnLocalHost: true{more}"""
    return f"""log:
  stdout: true
  level: warn
persistence:
  defaultStore: main
  visibilityStore: visibility
  numHistoryShards: {SHARDS}
  datastores:
    main:{store('temporal', CONNS)}
    visibility:{store('temporal_visibility', 10)}
global:
  membership:
    maxJoinDuration: 30s
    broadcastAddress: 127.0.0.1{PPROF}
services:{service('frontend', 7233, 6933)}{service('history', 7234, 6934)}{service('matching', 7235, 6935)}{service('worker', 7239, 6939)}
clusterMetadata:
  enableGlobalNamespace: false
  failoverVersionIncrement: 10
  masterClusterName: active
  currentClusterName: active
  clusterInformation:
    active:
      enabled: true
      initialFailoverVersion: 1
      rpcName: frontend
      rpcAddress: 127.0.0.1:7233
dcRedirectionPolicy:
  policy: noop
archival:
  history:
    state: disabled
  visibility:
    state: disabled
namespaceDefaults:
  archival:
    history:
      state: disabled
    visibility:
      state: disabled
dynamicConfigClient:
  filepath: {HOME}/dynamic.yaml
  pollInterval: 60s
"""


NO_LIMIT = ['frontend.rps', 'frontend.namespaceRPS', 'history.rps', 'matching.rps', 'frontend.persistenceMaxQPS', 'history.persistenceMaxQPS',
            'matching.persistenceMaxQPS', 'system.visibilityPersistenceMaxWriteQPS',
            'admin.matchingNamespaceTaskqueueToPartitionDispatchRate', 'admin.matchingNamespaceToPartitionDispatchRate']


def start_postgres(start, data):
    """`start` runs a program and gives its process."""
    with open(f'{data}/postgresql.conf', 'w') as f: f.write(POSTGRES)
    p = start([f'{PG}/postgres', '-D', data, '-k', data], user='postgres')
    for _ in range(300):
        if subprocess.run([f'{PG}/pg_isready', '-q', '-h', '127.0.0.1', '-p', '5433']).returncode == 0: return p
        if p.poll() is not None: break
        time.sleep(0.1)
    sys.exit('PostgreSQL did not start')


def start_server(start):
    for name, text in ('config.yaml', config()), ('dynamic.yaml', ''.join(f'{k}: [{{value: 1000000, constraints: {{}}}}]\n' for k in NO_LIMIT) +
                                                  'frontend.namespaceCount: [{value: 4000, constraints: {}}]\n'):
        with open(f'{HOME}/{name}', 'w') as f: f.write(text)
    start([f'{HOME}/bin/server', '--config-file', f'{HOME}/config.yaml', '--allow-no-auth', 'start'])


def ready():
    """Makes the namespace if it isn't there, and waits until it can be used."""
    r = subprocess.run(['node', f'{HERE}/temporal_ready.cjs', f'{HOME}/app'], capture_output=True, text=True,
                       env={k: v for k, v in os.environ.items() if 'proxy' not in k.lower()})
    if r.returncode: sys.exit('Temporal did not start: ' + r.stderr[-1500:])


def fresh(folder):
    """A copy of the prepared database."""
    data = f'{folder}/pg'
    subprocess.run(['cp', '-a', f'{HOME}/template-{SHARDS}', data], check=True)
    os.chmod(folder, 0o755)
    return data


def prepare():
    """Makes the database that every run starts from."""
    template = f'{HOME}/template-{SHARDS}'
    if os.path.exists(template): return
    build = tempfile.mkdtemp(dir=HOME); os.chmod(build, 0o755)
    data, procs = f'{build}/pg', []
    os.mkdir(data, 0o700); shutil.chown(data, 'postgres', 'postgres')
    def start(args, user=None):
        log = open(f'{build}/{len(procs)}.log', 'w')
        procs.append(subprocess.Popen(args, user=user, group=user, stdout=log, stderr=log, cwd='/', start_new_session=True))
        return procs[-1]
    try:
        subprocess.run([f'{PG}/initdb', '-D', data, '-U', 'postgres', '-A', 'trust', '-E', 'UTF8', '--locale=C'], user='postgres', group='postgres',
                       cwd='/', check=True, stdout=subprocess.DEVNULL)
        start_postgres(start, data)
        for db, folder in ('temporal', 'temporal'), ('temporal_visibility', 'visibility'):
            tool = [f'{HOME}/bin/sql', '--plugin', 'postgres12', '--ep', '127.0.0.1', '-p', '5433', '-u', 'postgres', '--pw', 'x', '--db', db]
            for more in ['create'], ['setup-schema', '-v', '0.0'], ['update-schema', '--schema-name', f'postgresql/v12/{folder}']:
                subprocess.run([*tool, *more], check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        start_server(start)
        ready()
        time.sleep(3)
    finally:
        for p in reversed(procs):
            p.send_signal(signal.SIGINT); p.wait(60)
    os.rename(data, template)
    shutil.rmtree(build)


if __name__ == '__main__': prepare()
