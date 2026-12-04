#!/usr/bin/env bash
K="kubectl -n catalog"
APP=${APP:-api}
echo "time,app_pods,hpa_cpu_pct,app_cpu_m,pod_cpu_min_m,pod_cpu_max_m,postgres_cpu_m,redis_cpu_m,node_cpu_m,redis_hits,redis_misses,kafka_lag,pg_connections"
while true; do
    hpa=$($K get hpa $APP -o jsonpath='{.status.currentReplicas},{.status.currentMetrics[0].resource.current.averageUtilization}')
    top=$($K top pods --no-headers 2>/dev/null)
    cpu() { echo "$top" | awk -v p="^$1" '$1 ~ p {gsub("m","",$2); s+=$2} END {print s+0}'; }
    spread=$(echo "$top" | awk -v p="^$APP-" '$1 ~ p {gsub("m","",$2); v=$2+0; if (n==0||v<lo) lo=v; if (v>hi) hi=v; n++} END {print lo+0","hi+0}')
    node=$(kubectl top node --no-headers 2>/dev/null | awk '{gsub("m","",$2); print $2}')
    stats=$($K exec deploy/redis -- redis-cli INFO stats | tr -d '\r' | awk -F: '/^keyspace_(hits|misses)/ {printf "%s,", $2}')
    lag=$($K exec kafka-0 -- /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
        --describe --group catalog-cache-search 2>/dev/null | awk 'NR>1 && $6 ~ /^[0-9]+$/ {s+=$6} END {print s+0}')
    conns=$($K exec postgres-0 -- psql -U catalog -d catalog -Atc \
        "SELECT count(*) FROM pg_stat_activity WHERE backend_type = 'client backend'")
    echo "$(date +%T),$hpa,$(cpu $APP-),$spread,$(cpu postgres),$(cpu redis),$node,${stats}$lag,$conns"
    sleep 5
done
