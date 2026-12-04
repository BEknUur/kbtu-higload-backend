"""Turns load/results/{k6-summary.json,timeline.csv} into load/results/summary.md."""
import csv
import json
from pathlib import Path

RESULTS = Path(__file__).parent / "results"
metrics = json.loads((RESULTS / "k6-summary.json").read_text())["metrics"]
DURATION = "grpc_req_duration" if "grpc_req_duration" in metrics else "http_req_duration"


def latency(tag: str) -> dict:
    return metrics.get(f"{DURATION}{{{tag}}}", {})


def failed(tag: str) -> float:
    return metrics.get(f"req_failed{{{tag}}}", {}).get("value", 0) * 100


steps = sorted(k.split(":")[1].rstrip("}") for k in metrics if k.startswith(f"{DURATION}{{scenario:"))
lines = [f"Protocol: {'gRPC' if DURATION.startswith('grpc') else 'REST'}", "",
         "| step | requests/s | p50 ms | p95 ms | p99 ms | max ms | errors % |", "|---|---|---|---|---|---|---|"]
for name in steps:
    d = latency(f"scenario:{name}")
    lines.append(f"| {name} | {int(name[1:])} | {d['p(50)']:.1f} | {d['p(95)']:.1f} | {d['p(99)']:.1f} "
                 f"| {d['max']:.0f} | {failed(f'scenario:{name}'):.2f} |")

lines += ["", "| request | p50 ms | p95 ms | p99 ms | max ms | errors % |", "|---|---|---|---|---|---|"]
for name in ("card", "list", "filter", "write"):
    d = latency(f"name:{name}")
    lines.append(f"| {name} | {d['p(50)']:.1f} | {d['p(95)']:.1f} | {d['p(99)']:.1f} | {d['max']:.0f} "
                 f"| {failed(f'name:{name}'):.2f} |")

requests = metrics[DURATION]["count"]
received, sent = metrics["data_received"]["count"], metrics["data_sent"]["count"]
lines += ["", f"Requests: {requests}, unavailable (503 / UNAVAILABLE): {metrics.get('unavailable', {}).get('count', 0)}",
          f"Bytes per request on the wire: {received / requests:.0f} received, {sent / requests:.0f} sent"]

rows = list(csv.DictReader((RESULTS / "timeline.csv").open()))
lines += ["", "| time | pods | HPA CPU % | pods CPU m | min/max pod CPU m | Postgres CPU m | node CPU m "
              "| hit ratio (5 s) | Kafka lag | PG conns |",
          "|---|---|---|---|---|---|---|---|---|---|"]
prev = None
for row in rows:
    hits, misses = int(row["redis_hits"] or 0), int(row["redis_misses"] or 0)
    ratio = "-"
    if prev:
        dh, dm = hits - prev[0], misses - prev[1]
        ratio = f"{100 * dh / (dh + dm):.0f}%" if dh + dm else "-"
    prev = (hits, misses)
    lines.append(f"| {row['time']} | {row['app_pods']} | {row['hpa_cpu_pct']} | {row['app_cpu_m']} "
                 f"| {row['pod_cpu_min_m']}/{row['pod_cpu_max_m']} | {row['postgres_cpu_m']} | {row['node_cpu_m']} "
                 f"| {ratio} | {row['kafka_lag']} | {row['pg_connections']} |")
total_hits, total_misses = prev or (0, 0)
lines += ["", f"Cache hit ratio over the whole run: {100 * total_hits / max(1, total_hits + total_misses):.1f}% "
              f"({total_hits} hits, {total_misses} misses)"]

(RESULTS / "summary.md").write_text("\n".join(lines) + "\n")
print("\n".join(lines))
