#!/bin/bash
# Prepares the fourth server and runs the whole test there. cloud-init starts it. Its results can be read at
# https://ITS-ADDRESS.sslip.io/$PAGE/results.txt, and nothing else gets in.
#     setup.sh PAGE PHASE...               # ENGINES=3 as a phase sets that for all of them
set -x; exec > /root/setup.log 2>&1; export HOME=/root DEBIAN_FRONTEND=noninteractive
PAGE=$1; shift; export ENGINES=1; case ${1:-} in ENGINES=*) export "$1"; shift;; esac
R=/root/www/$PAGE; mkdir -p $R; chmod 755 /root; C=$(cd "$(dirname "$0")/../.." && pwd)
tell() { echo "$(date -u +%T) setup: $*" >> $R/results.txt; }
fail() { tell "FAILED at $1"; tail -c 3000 /root/setup.log > $R/setup.txt; chmod 644 $R/*; exit 1; }
chmod 600 /root/id
apt-get update -q && apt-get install -yq caddy clang lld || fail packages
IP=$(curl -s http://169.254.169.254/hetzner/v1/metadata/public-ipv4)
printf '%s.sslip.io {\n  root * /root/www\n  file_server\n}\n' "${IP//./-}" > /etc/caddy/Caddyfile; systemctl restart caddy
curl -fsSLo /root/blood.tgz https://github.com/anomalyco/blood/releases/download/v0.0.27/blood-0.0.27-linux-x86_64.tar.gz || fail "the compiler's download"
echo "cf8ed8424b7a6bf28425c3464ba9f4d4c005bd0a3c424a14df612ece0e28878a  /root/blood.tgz" | sha256sum -c || fail "the compiler's checksum"
mkdir -p /root/tc && tar xzf /root/blood.tgz -C /root/tc
N=node-v22.24.0-linux-x64; cd /root && curl -fsSLO https://nodejs.org/dist/v22.24.0/$N.tar.xz && curl -fsSL https://nodejs.org/dist/v22.24.0/SHASUMS256.txt | grep " $N.tar.xz" | sha256sum -c && tar xJf $N.tar.xz || fail node
export PATH=/root/tc:/root/$N/bin:$PATH
cd $C && blood pkg fetch && blood build program.main --release -o /root/clot-server || fail "building clot"
git clone -q --depth 1 https://github.com/restatedev/durable-execution-benchmark bench/.work/upstream && (cd bench/.work/upstream/restate && npm ci --silent && npx tsc --noEmitOnError) || fail "the benchmark's steps"
# The checks open thousands of connections a second, and each keeps its port for a minute.
sysctl -w net.ipv4.tcp_tw_reuse=1 net.ipv4.ip_local_port_range="1024 65535"
tell "ready, $(nproc) cores, clot $(sha256sum /root/clot-server | cut -c1-12)"; chmod 644 $R/*
# Each phase starts where the one before ended.
ulimit -n 65536
python3 conformance/servers/drive.py /root/clot-server $R "$@" > /root/drive.log 2>&1
chmod -R a+rX $R; tail -c 5000 /root/drive.log > $R/drive.txt; tell END
