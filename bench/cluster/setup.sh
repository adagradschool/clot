#!/bin/bash
# Prepares four servers and runs the whole comparison: this one, which has the workers and the load generator, and 10.77.0.11 to 13.
# cloud-init starts it. Its results can be read at https://ITS-ADDRESS.sslip.io/$PAGE/results.txt, and nothing else gets in.
#     setup.sh PAGE [NAME=VALUE...] [STEP...]     # what plan.py should do
set -x; exec > /root/setup.log 2>&1; export HOME=/root DEBIAN_FRONTEND=noninteractive
PAGE=$1; shift; while [[ ${1:-} == *=* ]]; do export "$1"; shift; done; R=/root/www/$PAGE; mkdir -p $R /opt/cb /root/dl; chmod 755 /root; C=$(cd "$(dirname "$0")/../.." && pwd); O=/opt/cb
tell() { echo "$(date -u +%T) setup: $*" >> $R/results.txt; }
fail() { tell "FAILED at $1"; tail -c 4000 /root/setup.log > $R/setup.txt; chmod 644 $R/*; exit 1; }
chmod 600 /root/id
apt-get update -q && apt-get install -yq caddy clang lld || fail packages
IP=$(curl -s http://169.254.169.254/hetzner/v1/metadata/public-ipv4)
printf '%s.sslip.io {\n  root * /root/www\n  file_server\n}\n' "${IP//./-}" > /etc/caddy/Caddyfile; systemctl restart caddy

cd /root/dl; get() { curl -fsSL --retry 3 -o "$1" "$2" && echo "$3  $1" | sha256sum -c || fail "$1"; }
get blood.tgz https://github.com/anomalyco/blood/releases/download/v0.0.27/blood-0.0.27-linux-x86_64.tar.gz cf8ed8424b7a6bf28425c3464ba9f4d4c005bd0a3c424a14df612ece0e28878a &
get go.tgz https://go.dev/dl/go1.27.5.linux-amd64.tar.gz 174b28eaedab04ef98bf14ee72d24122d14f66fcde618c76028b61d9f88fff91 &
get temporal.tgz https://github.com/temporalio/temporal/releases/download/v1.32.2/temporal_1.32.2_linux_amd64.tar.gz 6260f110b6853d2d7f8daa31793d1fac44096077e3b058dc3482de6ac50bc543 &
get cassandra.tgz https://archive.apache.org/dist/cassandra/5.0.9/apache-cassandra-5.0.9-bin.tar.gz eee1460b47ebe188a29521207230617f22aad7f9e1674f5ea454f10c8f344d61 &
get opensearch.tgz https://artifacts.opensearch.org/releases/core/opensearch/2.19.4/opensearch-min-2.19.4-linux-x64.tar.gz 5294154ab95c1de08b2d1fa97248fda4284c122ee5c504c71a68ad32d49757bf &
get jre.tgz https://github.com/adoptium/temurin17-binaries/releases/download/jdk-17.0.21.1%2B2/OpenJDK17U-jre_x64_linux_hotspot_17.0.21.1_2.tar.gz 5a092a0bc21de4c3d855480edd7945be9cfe157b38cdb84dac280511893bb009 &
N=node-v22.24.0-linux-x64; (curl -fsSLO https://nodejs.org/dist/v22.24.0/$N.tar.xz && curl -fsSL https://nodejs.org/dist/v22.24.0/SHASUMS256.txt | grep " $N.tar.xz" | sha256sum -c && touch node.ok) &
wait; [ -f node.ok ] || fail node; grep -q FAILED $R/results.txt 2>/dev/null && exit 1
mkdir -p /root/tc $O/temporal $O/cassandra $O/opensearch $O/jre
tar xzf blood.tgz -C /root/tc; tar xzf go.tgz -C /root; tar xJf $N.tar.xz -C /root; tar xzf temporal.tgz -C $O/temporal
for x in cassandra opensearch jre; do tar xzf $x.tgz -C $O/$x --strip-components=1 || fail $x; done
chmod -R a+rX $O/opensearch  # its Java is closed to the user it has to run as
export PATH=/root/tc:/root/$N/bin:/root/go/bin:$PATH
tell "downloads done"
for i in 1 2 3; do echo "10.77.0.1$i temporal-machines" >> /etc/hosts; done

cd $C && blood pkg fetch && blood build program.main --release -o $O/clot-server || fail "building clot"
U=$C/bench/.work/upstream; git clone -q --depth 1 https://github.com/restatedev/durable-execution-benchmark $U || fail "the benchmark"
(cd $U/restate && npm ci --silent && npx tsc --noEmitOnError) || fail "Restate's workflows"
cp -r $U/temporal $O/temporal-app; (cd $O/temporal-app && npm ci --silent && npm run build) || fail "Temporal's workflows"
ln -s $U/restate $O/restate-app
python3 $C/bench/cluster/patch.py $U/loadgen && (cd $U/loadgen && go build -mod=mod -o $O/loadgen .) || fail "the load generator"
mkdir -p /root/npm && cd /root/npm && npm init -y > /dev/null && npm i --silent @restatedev/restate-server@1.8.2 @restatedev/restatectl@1.8.2 || fail "Restate"
cp node_modules/@restatedev/restate-server-linux-x64*/bin/restate-server node_modules/@restatedev/restatectl-linux-x64/bin/restatectl $O/ || fail "Restate's programs"

SSH="ssh -i /root/id -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o LogLevel=ERROR -o ConnectTimeout=5 -o BatchMode=yes"
for i in 1 2 3; do
  for n in $(seq 60); do $SSH root@10.77.0.1$i true && break; sleep 3; done
  (tar cz --exclude=cb/temporal-app --exclude=cb/restate-app --exclude=cb/loadgen -C /opt cb | $SSH root@10.77.0.1$i 'pkill -KILL -x "clot-server|restate-server|java|temporal-server"; rm -rf /opt/cb /var/lib/cb* && tar xz -C /opt && (id cb || useradd -r -M cb) > /dev/null && sysctl -qw vm.max_map_count=1048575 vm.swappiness=1 net.ipv4.tcp_tw_reuse=1 net.ipv4.ip_local_port_range="10240 65535" net.core.somaxconn=4096 && sed -i /temporal-machines/d /etc/hosts && for k in 1 2 3; do echo "10.77.0.1$k temporal-machines" >> /etc/hosts; done && touch /opt/cb/ready') &
done; wait
for i in 1 2 3; do $SSH root@10.77.0.1$i '[ -f /opt/cb/ready ]' || fail "machine $i"; done
# Outgoing connections stay away from the ports that something here listens on.
sysctl -w net.ipv4.tcp_tw_reuse=1 net.ipv4.ip_local_port_range="10240 65535" net.core.somaxconn=4096
tell "ready: $(nproc) cores here, $($SSH root@10.77.0.11 'echo $(nproc) cores, $(free -g | sed -n 2p | cut -c1-20) GB, $(lscpu | grep "Model name" | cut -c22-80), $(uname -r)') there, clot $(sha256sum $O/clot-server | cut -c1-12), ping $(ping -c 20 -i 0.1 -q 10.77.0.11 | tail -1)"
chmod 644 $R/*; ulimit -n 1000000
OUT=$R LOADGEN_CORES=0-5 WORKER_CORES=6-15 WORKERS=10 python3 $C/bench/cluster/plan.py "$@" > /root/plan.log 2>&1
tail -c 5000 /root/plan.log > $R/plan.txt; (cd $R && tar czf raw.tgz raw --exclude='*.hlog' --exclude='a1-acks.csv'); chmod -R a+rX $R; tell END
