# SIS #4 — Product Catalog: scale-out and resilience

**Task:** extend the service with caching, asynchronous processing (Kafka) and resilience patterns, deploy it to Kubernetes with horizontal pod autoscaling, run a load test and submit a bottleneck analysis.

**Implementation:** the SIS-2 catalog service (Python 3.12, FastAPI + Hypercorn, grpc.aio, SQLAlchemy/asyncpg, PostgreSQL 17, Redis 7.4) with the SIS-3 index, extended with Kafka 3.9 (KRaft), circuit breakers and stale-on-error reads, deployed to a kind cluster (Kubernetes 1.33) with an HPA for the REST and the gRPC API. The load test is k6 1.0 with an open-loop step load. Code: [README.md](README.md). Raw results: [load/results/](load/results/).

## Key results

The load test runs six steps (100 → 2,000 requests/s, ~634,000 requests per run) against the API in Kubernetes. Each run changes one thing. At the top step, **2,000 RPS**:

| Run | Change | p99 | Errors | Bottleneck it revealed |
|---|---|---|---|---|
| 1 | REST, as built | 362.3 ms | **44.07%** | PostgreSQL: the SIS-3 `(category_id, price)` index was missing |
| 2 | + the SIS-3 index | 219.3 ms | 3.09% | Redis circuit breaker: a busy pod timed out on a healthy Redis and switched the cache off |
| 3 | + `REDIS_TIMEOUT` 10 → 50 ms | 121.9 ms | **0.06%** | CPU of the REST pods (8 of 8 pods, ~2 ms CPU per request) |
| 4 | gRPC, same code and load | 196.8 ms | 0% | load balancing: long HTTP/2 connections never moved to new pods (1m vs 1000m CPU per pod) |
| 5 | + gRPC `max_connection_age` 30 s | **12.7 ms** | **0%** | none at 2,000 RPS; next limit: CPU of the laptop |

- **The SIS-1 target (p99 < 80 ms) holds on every step up to 1,500 RPS from run 2 on, and at 2,000 RPS over gRPC in run 5.**
- **The HPA works:** 2 → 8 pods as the load grows, the first new pod 23–46 s after a step starts, and back to 2 pods ~110 s after the load drops.
- **Caching:** 83.8% of Redis reads are hits. Concurrent misses of one key make 1 database read instead of 50.
- **Kafka is never the bottleneck:** consumer lag stays at 0–7 messages for the whole run. When Kafka is down, the API keeps answering `201`/`200` and the events wait in the outbox.
- **Resilience:** with PostgreSQL stopped, the API answers `503` in ~4 ms (circuit open) instead of waiting for timeouts, serves cards from the stale copy, and closes the circuit by itself when the database is back.
- **REST vs gRPC:** the same CPU per request (~2 ms), but gRPC sends **46% fewer bytes** (1,661 vs 3,060 per request) and needs fewer client connections.

---

## 1. What was added on top of SIS-2

SIS-4 continues the SIS-2 service: the same API, the same idempotency, versions and outbox. The work was done in sprints, one commit each:

| Sprint | What | Main files |
|---|---|---|
| 1 | SIS-2 service copied into `sis-4/` | — |
| 2 | Caching: single-flight, categories cache | `app/services/service.py`, `app/cache/cache.py` |
| 3 | Kafka: outbox relay → topic → consumer group | `app/workers/outbox_relay.py`, `app/workers/event_consumer.py` |
| 4 | Resilience: circuit breakers, stale-on-error, `/healthz` | `app/resilience.py`, `app/database/db.py` |
| 5 | Kubernetes: image, manifests, HPA | `Dockerfile`, `k8s/` |
| 6 | Load test, the fixes it found, gRPC in Kubernetes | `load/`, `migrations/versions/e1a5c0f3b2d4_*` |

### 1.1 Caching

Reads are 500× more frequent than writes (SIS-1), so a card is read from Redis first (cache-aside from SIS-2: TTL 60 s + jitter, cached 404). SIS-4 adds:

| What | Why | Evidence |
|---|---|---|
| **Single-flight per key.** Concurrent misses for one product share one `asyncio.Task`. `asyncio.shield` keeps the load running when one waiter's deadline ends | A popular card expiring under load would send every request in that moment to PostgreSQL (cache stampede) | `test_concurrent_misses_read_the_database_once`: 50 concurrent misses → **1** SQL query. With single-flight switched off the same test sees **50** |
| **Categories in Redis** (`categories`, TTL 300 s) | The category tree is read on every page and never changes through the API | `test_categories_are_cached` |
| **Stale copy** `stale:product:{id}`, TTL 1 h, written with the fresh copy in one pipeline | Graceful degradation when PostgreSQL is down (see 1.3) | `test_stale_card_is_served_when_database_is_down` |
| **Hit ratio** from Redis's own `keyspace_hits` / `keyspace_misses` (`make cache-stats`) | No own metrics code needed | 83.8% over a load-test run |

Single-flight works per pod. With N pods a key can still be read up to N times at once. That is a small, bounded number, so a distributed lock was not added.

### 1.2 Asynchronous processing: Kafka

```mermaid
flowchart LR
    api["API<br/>REST / gRPC"] -- "one transaction:<br/>product + outbox row" --> pg[("PostgreSQL")]
    relay["outbox-relay<br/>1 replica"] -- "SELECT ... FOR UPDATE SKIP LOCKED<br/>mark processed after ack" --> pg
    relay -- "acks=all, idempotent producer<br/>key = product_id" --> kafka[["Kafka topic<br/>catalog.product-events<br/>3 partitions"]]
    kafka --> c1["event-consumer"] & c2["event-consumer"] & c3["event-consumer"]
    c1 & c2 & c3 -- "DEL product:{id}, stale:product:{id}" --> redis[("Redis")]
    c1 & c2 & c3 -- "index / delete" --> search[("search index<br/>mock")]
```

- **Why Kafka behind an outbox, not straight from the API.** The write and the event are saved in one PostgreSQL transaction, so an event is never lost and never sent for a write that rolled back. The API does not talk to Kafka at all, so a Kafka outage does not fail writes.
- **Ordering.** The message key is the product id, so all events of one product land in one partition and are consumed in order. There is exactly one relay: two relays would lock different batches and could publish events of one product out of order.
- **Delivery: at-least-once.** The relay marks rows processed only after Kafka acks the batch. The consumer commits an offset only after the event is handled, and on an error it seeks back and retries. Both handlers (delete a key, index by id) are idempotent, so a duplicate is harmless.
- **Scaling.** 3 partitions → 3 consumers in one group (`catalog-cache-search`). A 4th consumer would be idle.
- **Timeout.** An idempotent aiokafka producer never times out on its own, so the relay gives every batch a 5 s deadline.

**Kafka outage (checked by hand, sprint 3):**

| Step | Result |
|---|---|
| Normal write | `201`. 2 s later the outbox is empty and the product is in the search index |
| Kafka stopped, 2 writes and 1 read | `201`, `201`, `200`. 2 events wait in the outbox, the relay logs an error and retries |
| Kafka started again | The outbox is empty, both products are indexed, consumer lag is 0 on all 3 partitions |

### 1.3 Resilience patterns

| Pattern | Where | What it does |
|---|---|---|
| **Timeouts** (SIS-2) | `DB_TIMEOUT` 50 ms per query and pool wait, `REDIS_TIMEOUT`, connect timeout 1 s, request deadline from the client | A slow dependency cannot hold a request or a connection longer than its budget |
| **Retries + idempotency** (SIS-2) | `app/clients.py`, `Idempotency-Key` | A client retries `503`/`UNAVAILABLE` with the same key, the server replays the saved result |
| **Bulkhead** | separate read and write pools, 10 connections each, 50 ms wait | Slow reads cannot take the connections that writes need. A full pool answers `503` at once instead of queueing |
| **Circuit breaker** | `app/resilience.py`, one each for the primary, the read pool and Redis | After 20 failures in a row it fails fast for 5 s, then lets one probe through: success closes it, failure keeps it open. A probe cancelled by a deadline does not leave it stuck |
| **One error type for every outage** | `guarded()` in `app/database/db.py` | Refused or lost connection, query timeout, pool timeout → `Unavailable` → `503` / `UNAVAILABLE` in one place. Business errors (`404`, `409`, `412`) do not count as failures |
| **Stale-on-error** | `get_product()` | If the database is unavailable, a card is served from the 1 h stale copy instead of a `503` |
| **Health and graceful shutdown** | `/healthz`, `preStop: sleep 5`, Hypercorn `--graceful-timeout 10`, gRPC `server.stop(grace=10)` on SIGTERM | A pod leaves the Service before it stops and finishes the requests in flight |

`/healthz` deliberately does not check PostgreSQL and Redis. They are shared, so a failing check would take every pod out of the Service at once and kill even the cache hits. Their state is handled by the breakers and shown in the `/healthz` body.

**PostgreSQL outage under the running API (sprint 4):**

| Request | Answer |
|---|---|
| List, first request after the stop | `503` in 4.7 ms. Before the fix it was `500`: a pooled connection died with `InterfaceError`, which no handler mapped. That bug came from SIS-2 |
| List after 20 failures (circuit open) | `503` in 4.3 ms, the database is not touched |
| Card that has only a stale copy | `200` in 4.8 ms |
| Card without any copy | `503` |
| PostgreSQL started, 6 s later | `200`. Log: `postgres-read circuit closed` |

The breaker counts consecutive failures only, so a 50% error rate never opens it. A sliding-window failure rate would catch that. It was not needed in any test.

## 2. Deployment

```mermaid
flowchart TB
    k6(["k6<br/>(docker, kind network)"]) -- "NodePort 30080<br/>HTTP/1.1" --> api
    k6 -- "NodePort 30051<br/>HTTP/2" --> grpc
    subgraph node["kind cluster, 1 node (laptop: i5-11400H, 6 cores / 12 threads, 15 GB)"]
        api["api<br/>Deployment + HPA 2..8<br/>Hypercorn :8000"]
        grpc["grpc<br/>Deployment + HPA 2..8<br/>grpc.aio :50051"]
        relay["outbox-relay ×1"]
        cons["event-consumer ×3"]
        pg[("postgres<br/>StatefulSet + PVC")]
        redis[("redis<br/>LRU 200 MB")]
        kafka[["kafka<br/>KRaft, 3 partitions"]]
        mig["migrate Job<br/>alembic upgrade head"]
    end
    api & grpc --> redis & pg
    relay --> pg & kafka
    cons --> kafka & redis
```

| Setting | Value | Why |
|---|---|---|
| API pod resources | request 500m CPU, limit 1 CPU, 128–256 Mi | One Python process uses at most one core, so the HPA scales pods, not workers |
| HPA | CPU 70% of the request, 2–8 pods; scale up +2 pods per 15 s with no window; scale down after a 60 s window | Fast reaction to load steps, no flapping when the load drops |
| PostgreSQL `max_connections` | 200 | 8 pods × 2 pools × 10 = 160 connections + the relay. PgBouncer from SIS-3 would be the fix for more pods; it was left out to save memory |
| Kafka storage | `emptyDir` | The outbox in PostgreSQL is the source of truth and rows are marked only after Kafka acks, so a restarted broker loses nothing undelivered |
| Kafka pod | `enableServiceLinks: false` | The Service `kafka` injects `KAFKA_PORT=tcp://…`, and the image turns every `KAFKA_*` variable into broker config: the broker would not start |
| Secrets | `Secret` objects, plain values | Lab cluster. A real one would use an external secret store |

Every pod has `/healthz` (REST) or a TCP (gRPC) readiness probe. The image runs as `nobody`.

## 3. Load test method

**Load generator:** k6 1.0 in Docker on the `kind` network, so requests go straight to the NodePort. The snap build of k6 on the host was blocked by AppArmor from reading sockets.

**Open loop.** Every step is a `constant-arrival-rate` scenario: requests start on schedule whether the server keeps up or not, and k6 adds virtual users if needed. A slow server shows up in latency and errors, not as a lower request rate.

| Step | 1 | 2 | 3 | 4 | 5 | 6 |
|---|---|---|---|---|---|---|
| Reads/s | 200 | 500 | 1,000 | 1,500 | 2,000 | 100 |
| Duration | 60 s | 90 s | 120 s | 120 s | 120 s | 120 s |

Plus **20 writes/s** for the whole run (10.5 minutes): read a popular card, then change its price with `If-Match` and a fresh `Idempotency-Key`. Writes invalidate hot cache keys, as in a real shop.

**Read mix** (as in SIS-3): 60% card, 25% category page with a random cursor, 15% category + price filter (a 10-unit price range). Categories are skewed. **90% of card views go to 2,000 popular products** and 10% to any of the 1,000,000. With uniform ids over 1M products a 60 s cache would almost never hit, which is not how a shop behaves.

**Before every run:** API scaled to 2 pods, Redis flushed, Redis counters reset. Every 5–10 s a watcher (`load/watch.sh`) records pods, HPA CPU, CPU of the pods / PostgreSQL / the node, min and max CPU per pod, Redis hits and misses, Kafka lag and PostgreSQL connections.

**Errors** are `5xx`, gRPC `UNAVAILABLE` / `DEADLINE_EXCEEDED` and no answer. `412` (an edit of a stale version) is an expected answer. The thresholds in `k6.js` (p99 < 80 ms, errors < 1%) are the SIS-1 targets. k6 marks them crossed, but every run is still reported in full.

**Data:** 1,000,000 products in 100 categories (`seed.sql`), PostgreSQL 17 in the cluster.

**Run:** `bash load/run.sh` (REST) or `APP=grpc bash load/run.sh` (gRPC), ~11 minutes each.

## 4. Results

p99 per step, ms (errors in brackets when not 0):

| Reads/s | Run 1 REST | Run 2 + index | Run 3 + Redis 50 ms | Run 4 gRPC | Run 5 + conn. age |
|---|---|---|---|---|---|
| 100 | 48.5 (0.34%) | 7.5 | 10.1 | 9.3 | 9.4 |
| 200 | 63.0 (0.82%) | 8.1 | 8.7 | 7.9 | 8.9 |
| 500 | 70.6 (1.14%) | 21.1 | 11.6 | 6.2 | 6.1 |
| 1,000 | 88.7 (1.85%) | 15.0 | 19.6 | 23.6 | 7.3 |
| 1,500 | 238.7 (6.51%) | 13.3 | 24.8 | 15.3 | 12.5 |
| 2,000 | 362.3 (44.07%) | 219.3 (3.09%) | 121.9 (0.06%) | 196.8 | **12.7** |

Whole run, per request type (p50 / p99, ms):

| Request | Run 1 | Run 2 | Run 3 | Run 4 | Run 5 |
|---|---|---|---|---|---|
| card | 18.5 / 320.9 | 2.0 / 183.2 | 1.6 / 55.7 | 1.7 / 179.7 | 1.1 / 9.0 |
| list | 26.2 / 305.5 | 4.5 / 149.1 | 4.1 / 85.4 | 3.9 / 42.7 | 3.6 / 13.2 |
| filter | 65.1 / 340.9 | 4.9 / 150.5 | 4.4 / 87.3 | 4.1 / 43.1 | 3.9 / 13.9 |
| write | 9.7 / 356.2 | 8.0 / 172.9 | 8.1 / 74.5 | 7.8 / 35.3 | 7.5 / 18.7 |

| | Run 1 | Run 2 | Run 3 | Run 4 | Run 5 |
|---|---|---|---|---|---|
| Requests | 631,819 | 633,422 | 633,745 | 634,091 | 634,208 |
| Failed | 19.17% | 1.19% | 0.02% | 0% | 0% |
| Cache hit ratio | 78.8% | 82.9% | 83.8% | 83.8% | 83.8% |
| PostgreSQL CPU, max | **3.9 cores** | 0.6 | 0.5 | 0.4 | 0.5 |
| Kafka lag, max messages | 6 | 62 | 5 | 7 | 4 |

**HPA timeline, run 3 (REST).** Steps start at +60 s (500), +150 s (1,000), +270 s (1,500), +390 s (2,000), +510 s (100):

| Time | Pods | Reaction |
|---|---|---|
| +99 s | 2 → 3 | 39 s after the 500 step |
| +191 s, +205 s | → 4 → 5 | 41 s after the 1,000 step |
| +293 s, +327 s | → 7 → 8 | 23 s after the 1,500 step; 8 is the maximum |
| +623 s | 8 → 2 | 113 s after the load drops: 60 s window + metrics delay |

Run 5 (gRPC) is the same within a few seconds: 2 → 3 → 4 → 6 → 7 → 8, the first new pod 42–46 s after each step, 2 pods again 102 s after the drop. The reaction time is mostly the metrics pipeline (kubelet → metrics-server, ~15 s windows) plus the HPA sync period (15 s) plus pod start (~5 s).

## 5. Bottleneck analysis

The method is the same as in SIS-3: change one thing, run the same load again, and attribute the difference to that change.

### 5.1 Run 1 → 2: PostgreSQL, a missing index

**Symptom.** Errors at every step, even 0.34% at 100 RPS. The filter query has p50 = 65 ms. PostgreSQL uses up to 3.9 cores at 2,000 RPS.

**Cause.** SIS-4 started from the SIS-2 code, and the `(category_id, price)` index from SIS-3 was never moved into its models. The filter used the `(category_id, id)` index and threw away ~1,800 rows per query:

```
before: Index Scan using products_category_id … Rows Removed by Filter: 1770   Buffers: shared hit=1809
after:  Bitmap Index Scan on products_category_price …                         Buffers: shared hit=94 read=39
```

Under load such a query crosses the 50 ms `DB_TIMEOUT`, which the API answers with `503`. (Run 1 did not count answers by status yet, that was added in run 2, so the error type in run 1 is inferred from this mechanism, not counted.)

**Fix.** Alembic migration `e1a5c0f3b2d4`, built `CONCURRENTLY` so the table stays writable.

**Gain.** Errors from 100 to 1,500 RPS dropped to 0, p99 at 1,000 RPS went from 88.7 to 15.0 ms, and PostgreSQL CPU at the top step from 3.9 to 0.6 cores.

### 5.2 Run 2 → 3: a resilience pattern that made the overload worse

**Symptom.** At 2,000 RPS: 3.09% errors, all of them `503`. The cache hit ratio falls in waves, and for some 5 s intervals Redis gets no requests at all. The API logs show `redis circuit opened after 20 failures, last: TimeoutError` 26 times. PostgreSQL and Redis themselves are almost idle.

**Cause.** The pods are near their 1 CPU limit, so the asyncio event loop reads a ready Redis answer more than 10 ms late. The 10 ms timeout measures the pod's own overload, not Redis. 20 such timeouts open the Redis breaker, the pod stops using the cache for 5 s, its reads go to PostgreSQL, the pool wait crosses 50 ms → `503`. That adds load on a pod that is already overloaded. The breaker turned a slow pod into a failing pod.

**Fix.** `REDIS_TIMEOUT` 10 → 50 ms (`k8s/app.yaml`). The cost: when Redis really is down, the first 20 requests per pod wait up to 50 ms until the breaker opens; after that, nothing.

**Gain.** At 2,000 RPS errors went from 3.09% to 0.06% (7,514 → 148 `503`s), p99 from 219 to 122 ms, breaker openings from 26 to 0.

To find this, the breaker was changed to log the error that opened it. Before that the log only said that it opened.

### 5.3 Run 3: CPU of the API pods

**Symptom.** At 2,000 RPS the HPA is at its maximum (8 pods) with CPU at 100–127% of the request. p99 is 122 ms with 0.06% errors. Below 1,500 RPS everything is under 25 ms.

**Cause.** Every request costs about **2 ms of CPU** in the Python process (average over the step, see the table in §6). 2,000 RPS × 2 ms = 4 cores spread over 8 pods = ~500m per pod. That is ~40% above the HPA target (70% of 500m = 350m), with no pods left to add. On top of that a pod near its 1 CPU limit is throttled by CFS for the rest of each 100 ms period, which shows up directly in the tail.

**What would move it.** More pods (`maxReplicas`, but this laptop has 12 threads for k6, the cluster and PostgreSQL together); cheaper requests (for a cache hit, return the cached JSON bytes as they are instead of parsing and serialising them again with Pydantic); or uvloop. None of these was applied: on this machine the next limit is the host CPU (node CPU up to 6.4 cores plus k6 outside it).

### 5.4 Run 4 → 5: gRPC and connection-level load balancing

**Symptom.** gRPC with the same code: 0 errors, but at 2,000 RPS p99 = 197 ms, card p99 = 180 ms. The watcher shows **min/max CPU per pod 1m / 1000m**: one pod is at its limit while another does nothing, even though the HPA has scaled to 8.

**Cause.** A gRPC client keeps one HTTP/2 connection for its whole life and multiplexes all calls over it. A Kubernetes Service (kube-proxy) balances **connections**, not calls. k6 opened its ~260 connections while there were 2–4 pods, so pods added later by the HPA got almost no traffic. The HPA averages CPU over all pods, so the idle pods also hide the hot ones.

**Fix.** Server options `grpc.max_connection_age_ms = 30000` and `grpc.max_connection_age_grace_ms = 5000`. Every 30 s the server sends GOAWAY, the client reconnects, and the new connection can land on any pod. Other options are a client-side balancer over a headless Service (`round_robin`) or an L7 proxy or mesh (Envoy, Linkerd). They balance per call, but need more parts.

**Gain.**

| gRPC, 2,000 RPS | Run 4 | Run 5 |
|---|---|---|
| p99 | 196.8 ms | **12.7 ms** |
| card p99 | 179.7 ms | **9.0 ms** |
| min / max CPU per pod | **1m / 1000m** | **417m / 621m** |
| errors | 0% | 0% |

REST over HTTP/1.1 suffers much less from this. k6 uses one connection per virtual user and opens new ones as it adds users, and Hypercorn closes a keep-alive connection after 1,000 requests by default, so connections keep spreading over new pods.

### 5.5 What is not a bottleneck

- **PostgreSQL** after the index: ≤ 0.6 cores at 2,000 RPS. ~84% of cache reads are hits, and the queries that do reach it are index lookups.
- **Kafka and the async path:** consumer lag ≤ 7 messages (one burst of 62 in run 2) at 20 writes/s. The relay sends up to 100 events per batch.
- **Redis:** ≤ 72m CPU in every run. The Redis problem in run 2 was the client's timeout, not the server.
- **Connections:** ≤ 96 PostgreSQL connections with 8 pods, under the 200 limit.

## 6. REST vs gRPC

Runs 3 and 5: the same cluster, load, data and service code.

| | REST (HTTP/1.1, JSON) | gRPC (HTTP/2, protobuf) |
|---|---|---|
| p99 at 1,000 / 1,500 / 2,000 RPS | 19.6 / 24.8 / 121.9 ms | 7.3 / 12.5 / 12.7 ms |
| Errors | 0.02% | 0% |
| Bytes received per request | 3,060 | **1,661 (−46%)** |
| Bytes sent per request | 117 | 79 |
| Client virtual users needed (max) | 425 | 220 |
| CPU of the pods at 1,000 / 1,500 / 2,000 RPS | 1.67 / 2.97 / 4.06 cores | 1.73 / 3.08 / 3.93 cores |
| CPU per request | ~2.0 ms | ~2.0 ms |
| Load balancing in Kubernetes | works with a plain Service | needs `max_connection_age` (or an L7 balancer) |

- **CPU is the same.** In this service the CPU goes to business logic, Pydantic models, SQLAlchemy and Redis calls, not to JSON vs protobuf encoding.
- **Payload is ~half.** Protobuf has no field names and binary numbers, and HTTP/2 compresses headers (HPACK).
- **The tail at 2,000 RPS is lower over gRPC.** A likely reason is multiplexing: gRPC needed 220 client connections, REST 425, and every new HTTP/1.1 connection opened during a step is extra work for a busy pod. This is not proven: the REST run did not record CPU per pod (the min/max columns were added to the watcher for run 4).
- **The price of gRPC** is the balancing problem from §5.4, which a plain REST deployment does not have.

## 7. Limitations

- **One machine.** k6, the kind node, PostgreSQL, Kafka and all pods share 12 threads. 2,000 RPS is the limit of this laptop, not of the design. Absolute numbers will differ on real nodes; the comparisons between runs hold because each run changed one thing.
- **One PostgreSQL, no replica, no PgBouncer.** SIS-3 showed both. Here they were left out to fit in memory: `READ_DATABASE_URL` and a PgBouncer address are the only changes needed.
- **Single-node Kafka on `emptyDir`.** Safe for delivery because of the outbox, but not highly available.
- **The search index is an in-memory mock** in each consumer, as in SIS-2.
- **Kubernetes events** (`run*-hpa-events.txt`) include events of earlier runs within the last hour. The HPA timeline above comes from the watcher CSV.

## 8. Reproduce

```bash
cd sis-4
make k8s-up                    
make k8s-seed COUNT=1000000    
make k8s-status               

bash load/run.sh               
APP=grpc bash load/run.sh      

make k8s-down
```

| File | What |
|---|---|
| `load/results/run1-no-price-index.md` | run 1, REST |
| `load/results/run2-price-index.md` | run 2, + SIS-3 index |
| `load/results/run3-redis-timeout-50ms.md` | run 3, + `REDIS_TIMEOUT` 50 ms |
| `load/results/run4-grpc.md` | run 4, gRPC |
| `load/results/run5-grpc-max-connection-age.md` | run 5, + `max_connection_age` |
| `load/results/run*-timeline.csv` | the watcher samples |
| `load/results/run*-k6-summary.json` | the raw k6 summaries |
