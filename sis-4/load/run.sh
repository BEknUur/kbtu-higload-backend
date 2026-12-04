#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
K="kubectl -n catalog"
export APP=${APP:-api}
PROTO=$([[ $APP == grpc ]] && echo grpc || echo rest)
k6() {
    docker run --rm -i --network kind --user "$(id -u)" -v "$PWD/..:/work" -w /work/load \
        -e PROTO="$PROTO" -e URL=http://sis4-control-plane:30080 -e GRPC=sis4-control-plane:30051 \
        -e SCALE="${SCALE:-1}" grafana/k6:1.0.0 "$@"
}

$K scale deployment api grpc --replicas=2
$K rollout status deployment "$APP"
$K exec deploy/redis -- redis-cli FLUSHALL > /dev/null
$K exec deploy/redis -- redis-cli CONFIG RESETSTAT > /dev/null

bash watch.sh > results/timeline.csv &
watcher=$!
trap 'kill $watcher' EXIT

k6 run --summary-export results/k6-summary.json k6.js 2>&1 | tee results/k6.txt || true
sleep 10
$K get events --field-selector involvedObject.name=$APP,reason=SuccessfulRescale \
    -o custom-columns=TIME:.lastTimestamp,MESSAGE:.message > results/hpa-events.txt
python3 report.py
