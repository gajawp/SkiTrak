# SkiTrak - Distributed Systems

**Author:** Preethi Gajawada
**Course:** CS6650 - Distributed Systems
**Repository:** https://github.com/gajawp/SkiTrak

SkiTrak accepts skier lift-ride events, publishes them to RabbitMQ, keeps a live top-ten leaderboard in memory, and persists every ride to PostgreSQL 17 behind that leaderboard. It serves per-skier history and analytics from the persisted data.

**Assignment 3** adds the persistence layer: a write-behind consumer that commits rides in batches, a schema and index set chosen for four specific read patterns, the deferred per-skier stats API, and the failure handling that lets the write path survive a database outage without losing or duplicating a ride. The Assignment 2 in-memory leaderboard stays in front of all of it.

**Measured status (Assignment 3):** the 1,000,000-swipe stress run sustained **4,847.64 persisted swipes/s** with zero failed swipes, zero database retries and zero dead letters, finishing with both queues drained to zero. A 31-minute endurance run stored 6,980,400 rides at 95.28% of its pacing target with no memory leak and no pool exhaustion. One read target was missed: the endurance active-skier query took 2,020.901 ms against a 500 ms budget.

All Assignment 3 measurements come from a single Docker host on a Mac, where the client, Tomcat, RabbitMQ, PostgreSQL and the live consumer share one machine. That is the limit on absolute throughput; see [Bottleneck analysis](docs/Part4_Bottleneck_Analysis.md).

## Repository layout

| Path | Purpose |
| --- | --- |
| `database/` | Assignment 3 schema, indexes, rollup triggers, monitoring SQL and Compose definition |
| `consumer-v3/` | Assignment 3 write-behind consumer, stats and metrics API, connection pools |
| `monitoring/` | Queue depth, container CPU/memory and database counter sampler |
| `load-tests/` | Baseline, stress and endurance runners, batch trials, and the integrity check scripts |
| `server-v2/` | Tomcat ingest servlet, confirmed queue publishing, stats and metrics routes, WebSocket |
| `consumer/` | Assignment 2 live leaderboard: ordered per-resort consumers, deduplication, outbox |
| `client-part2/` | Load client, HTTP measurements, CSV export, snapshot verifier and latency probe |
| `deployment/` | RabbitMQ Compose definition, environment example and EC2 fleet scripts |
| `docs/` | Per-part reports and the Part 4 bottleneck analysis |
| `results/` | Saved run logs, verification JSON, monitoring data and reports |
| `server/`, `client-part1/` | Earlier assignment components |
| `AI_USAGE.md` | AI assistance, accepted suggestions, corrections and validation |
| `DEPLOYMENT_MONITORING.md` | AWS deployment settings and reproduction runbook |

The active detailed client is `client-part2/`. Local backup directories and old client copies are not the paths used by the commands below.

## Reports

**Assignment 3**

- [Combined Assignment 3 report](SkiTrak_Assignment3_Final.pdf) — database design, batch tuning, indexes and pools, load tests, AI usage, and the consistent-hashing appendix
- [Part 1 database design](docs/SkiTrak_Assignment3_Part1.pdf) · [Part 2 consumer and recovery](docs/SkiTrak_Assignment3_Part2.pdf) · [Part 3 performance optimization](docs/SkiTrak_Assignment3_Part3.pdf) · [Part 4 load testing](docs/SkiTrak_Assignment3_Part4.pdf)
- [Part 2 batch tuning notes](docs/Part2_Batch_Tuning.md) · [Part 4 bottleneck analysis](docs/Part4_Bottleneck_Analysis.md)

**Assignment 2**

The [combined Assignment 2 report](SkiTrak_Assignment2_Submission.pdf) compares one, two and four ingest hosts on page 4. Page 9 graphs the 500k and 1M backlogs and gives broker-host measurements for the single-ingest run.

- [Two-page architecture document](results/SkiTrak_Assignment2_Architecture.pdf)
- [Measured results and limitations](results/SkiTrak_Assignment2_Results.pdf)
- [Deployment and monitoring runbook](DEPLOYMENT_MONITORING.md)
- [AI usage reflection](AI_USAGE.md)
- [Consumer notes](consumer/README.md)
- [Consumer scaling notes](consumer/SCALING.md)
- [WebSocket setup](server-v2/WEBSOCKET_SETUP.md)
- [Monitoring notes](monitoring/README.md)

## Architecture

```mermaid
flowchart TD
    C["Load client and subscribers"] --> A["Application Load Balancer"]
    A --> I["Four Tomcat ingest servers"]
    I -->|"Persistent swipe publications"| Q["Topic exchange and resort queues"]
    Q --> W["Live consumer: ten ordered resort coordinators"]
    W --> D["Ten H2 databases: totals, IDs and outbox"]
    W --> F["Leaderboard fanout exchange"]
    F --> B["One backplane queue per ingest host"]
    B --> I
    I -->|"Push to locally held WebSocket sessions"| C
    Q --> AQ["Analytics queue"]
    AQ --> R["Write-behind readers"]
    R --> WR["Database writer pool"]
    WR --> PG[("PostgreSQL 17: swipe, skier_day, swipe_second")]
    WR -.->|"retries exhausted or breaker open"| DL["Dead-letter queue"]
    I -->|"stats and metrics GETs"| API["Analytics API"]
    API --> PG
```

The live leaderboard and the database are fed from the same exchange but are independent. A slow commit cannot delay a leaderboard update, and a leaderboard restart cannot lose persisted history.

### Swipe acceptance and routing

The servlet validates URL fields and the JSON body, looks up lift vertical, and attaches a UUID event ID, ingest timestamp and server identity. It publishes a persistent message to durable topic exchange `skitrak.exchange`, using routing key `resort.N`. Durable queues `resort.1` through `resort.10` separate resort workloads.

Each ingest process reuses a publishing connection with bounded channels and sender ownership. An HTTP request waits for its own publish confirmation. `201 Created` means publication was confirmed; it does not mean the consumer or WebSocket subscriber has finished processing the event.

When publication is unconfirmed, the request can return `503`. Retrying an uncertain request must reuse the **same event UUID**. Generating another UUID for the same logical retry defeats deduplication.

The queue topology includes configurable TTL and maximum length, reject-publish overflow and dead-letter routing to `skitrak.dead`. Finite retention and capacity still impose limits; persistence is not a guarantee against arbitrary overload or disk loss.

### Consumer ordering and durability

Each resort has an exclusive input consumer, one coordinator and one H2 database. A coordinator collects a bounded batch and submits one task at a time to a shared FIFO processing executor. It waits for the task to finish before reusing its channels, preserving per-resort queue delivery order.

Processed event IDs and fingerprints, vertical totals, changed snapshots and outbox entries commit atomically. Identical event IDs and swipe fields are deduplicated; the same ID with different fields is rejected. Top-ten ranking sorts by total vertical descending and numeric skier ID ascending for ties.

Input deliveries are manually acknowledged after the durable transaction and confirmed outbox publication. Failure between publication and recording its completion can cause replay. The design provides idempotent aggregation with at-least-once delivery, not exactly-once transport.

### WebSocket connection locality

A WebSocket session belongs to the ingest server that accepted it. The consumer publishes snapshots to `leaderboard.fanout`; each ingest identity receives them through its own `leaderboard.ws.ingest-N` queue and pushes to its local subscribers. This lets swipes accepted on one ingest host update subscribers attached to another.

Co-locating each resort’s aggregator and subscribers would save the fanout hop and per-host broker copies. It would require resort-aware socket routing, ownership transfer and client reconnection on failure. The backplane lets any ingest host accept a subscription, at the cost of a queue and a delivered snapshot copy per ingest host. A failed WebSocket host requires client reconnection. Snapshot versions change when the top list changes, so one accepted swipe does not necessarily produce one leaderboard update.

## Prerequisites and builds

- Java and Maven; the consumer targets Java 11 bytecode/API compatibility.
- Tomcat 9 for the servlet's `javax.servlet` and `javax.websocket` APIs.
- RabbitMQ; the recorded deployment used `rabbitmq:4.1-management`.
- PostgreSQL 17; the recorded deployment used the `postgres:17` image via `database/compose.yaml`.
- Python 3 for the Assignment 3 writer, the sampler and the load-test runners.
- Python with `websockets` for Assignment 2 verification; the recorded Mac environment used `websockets` 16.0.
- SSH access to the lab hosts for deployment checks and diagnostics.

From the repository root:

```bash
mvn -f server-v2/pom.xml clean package
mvn -f consumer/pom.xml clean package
mvn -f client-part2/pom.xml compile

python3 -m venv .venv-skitrak
.venv-skitrak/bin/pip install -r consumer-v3/requirements.txt
.venv-skitrak/bin/pip install psycopg[binary,pool] pika matplotlib
```

`consumer-v3/requirements.txt` pins `pika==1.3.2` and `psycopg[binary,pool]`. The load-test runners additionally use `matplotlib` for the queue-depth and write-performance charts; without it a run still completes and reports `Chart pending`.

The consumer produces `consumer/target/consumer-1.0-SNAPSHOT.jar`. The recorded metrics build passed **22 consumer tests** with zero failures or errors. Build outputs under `target/` and `output/` are generated files, not submission source.

For the Python tools, from `client-part2`:

```bash
python3 -m venv .venv-verify
.venv-verify/bin/python -m pip install 'websockets==16.0'
```

## API paths

In the lab, the WAR context is `/ski-servlet`.

| Interface | Path |
| --- | --- |
| Ingest health | `GET /ski-servlet/health` |
| Submit lift ride | `POST /ski-servlet/skiers/{resort}/seasons/{season}/days/{day}/skiers/{skier}` |
| WebSocket leaderboard | `/ski-servlet/leaderboard/{resort}?dayID={day}` |
| Consumer health | `GET /health` on its diagnostic HTTP port |
| Consumer statistics | `GET /stats` |
| Consumer snapshot | `GET /leaderboard/{resort}/{day}` |
| Skier stats (Assignment 3) | `GET /ski-servlet/skiers/{skierID}/stats` |
| Metrics (Assignment 3) | `GET /ski-servlet/metrics` |
| Writer status (Assignment 3) | `GET /status` on the analytics API port |

Tomcat forwards the stats and metrics routes to the analytics API named by `ANALYTICS_BASE_URL`. The metrics response answers all four core queries and all four analytics queries inside one read-only repeatable-read transaction, so every figure in it describes the same snapshot. The analytics API rate-limits to 30 requests/s per process and returns `429` with `Retry-After: 1` beyond that.

Example against the recorded ALB:

```bash
curl -sS --max-time 15 -i \
  -H 'Content-Type: application/json' \
  -H "X-Event-ID: $(uuidgen)" \
  -d '{"time":1,"liftID":1}' \
  'http://skitrak-alb-1256428710.us-west-2.elb.amazonaws.com/ski-servlet/skiers/2/seasons/2026/days/1/skiers/85585'
```

`X-Event-ID` must be a plain UUID. The example creates a new event; it is not a retry. Successful responses include `X-Event-ID` and `X-Server-ID`. Body constraints include `time` 1-360 and `liftID` 1-40; the consumer deployment handles resorts 1-10.

## Assignment 3: persistence and the stats API

### Schema

Three tables. `swipe` holds one row per unique ride, keyed on the `event_id` UUID. `skier_day` holds one row per skier, resort, season and day, keyed on all four. `swipe_second` holds one row per occupied second.

Both summary tables are maintained by an `AFTER INSERT ... FOR EACH STATEMENT` trigger on `swipe`, so the writer issues one insert and the engine keeps the rollups consistent inside the same transaction. Because a statement transition table contains only rows actually inserted, a redelivered batch whose rows are skipped by `ON CONFLICT DO NOTHING` contributes nothing to the totals — the summaries cannot drift on replay.

| Index | Kind | Query it serves | Measured |
| --- | --- | --- | --- |
| `swipe_skier_lift` on `(skier_id, lift_id)` | B-tree | Favourite lift | 0.042 ms |
| `resort_day_rank` on `(resort_id, season_id, day_id, vertical DESC, skier_id)` | B-tree | Top-N leaderboard | 0.065 ms, index-only scan |
| `swipe_time` on `(occurred_at)` | BRIN, 16-page ranges | Active skiers in a window | 1.127 ms |
| `skier_day_pkey` | B-tree | Skier stats, resorts visited | 0.048 ms |

The three secondary indexes cost 14.47% more insert time and roughly double the index bytes. Each serves a measured query, so all three are kept.

### Read-your-own-writes

Stats are served **from the database, not from the in-memory aggregate**. A skier who posts a ride and immediately calls `/stats` can see the previous total.

The in-memory aggregate is per-resort and lives on the live consumer, so it is not a view any ingest instance can serve consistently. Reading from PostgreSQL gives every ingest instance the same answer for the same skier at the same moment, and it is the only option whose answer survives a consumer restart.

The cost is staleness with no fixed bound. A `201` means RabbitMQ holds the ride, not that PostgreSQL does. Under normal load the gap is roughly the flush interval plus the batch write; under backlog it grows with queue depth. This is monotonic read staleness, not lost data: every `201` eventually appears exactly once, because the write is keyed on `event_id`.

### Write-behind

Queue consumption and database writing use separate thread pools, so a slow commit never blocks a delivery. A reader fills a batch until it reaches `BATCH_SIZE` rows or `FLUSH_MS` elapses, then hands it to a writer and continues consuming. Deliveries are acknowledged **after** the transaction commits, so a crash causes redelivery rather than loss.

Batch tuning measured five configurations; **500 rides with a 100 ms flush** was chosen, giving up 4.8% of peak throughput for a 35.3% better p95 batch write. See [the tuning notes](docs/Part2_Batch_Tuning.md).

### Integrity and failure handling

| Mechanism | Setting | Tested outcome |
| --- | --- | --- |
| Idempotent writes | `ON CONFLICT (event_id) DO NOTHING` | Replayed ride changed neither rows nor totals |
| Poison-message rejection | `swipe_immutable` trigger raises `23514` | Reused UUID with different fields went to the dead-letter queue; originals intact |
| Retries | `0.1 × 2^(attempt-1)` s, capped at 5 s | 3 retries during a PostgreSQL outage |
| Circuit breaker | 3 failures, 5 s cooldown | Opened during the outage, closed after restart |
| Dead-letter queue | `skitrak.analytics.v3.dead` | Zero new dead letters in all three load runs |

During a PostgreSQL stop/start, ingest kept returning `201` because acceptance depends on the broker confirm, not the database. Both rides persisted after recovery with correct summaries.

## Assignment 3 measured results

Single Docker host on a Mac. Writer at 500 rides / 100 ms, two AMQP readers, two database writers; client at 32 threads across 10 resorts.

| Measure | Baseline | Stress | Endurance |
| --- | ---: | ---: | ---: |
| Swipes | 500,000 | 1,000,000 | 6,980,400 |
| Duration (s) | 106.7 | 206.2 | 1,889.1 |
| Persisted swipes/s | 4,684.85 | **4,847.64** | 3,695.08 |
| Write p50 / p95 / p99 (ms) | 9.6 / 14.6 / 59.3 | 13.4 / 29.3 / 128.0 | 18.8 / 178.8 / 342.3 |
| Peak resort queue depth | 107 | 1,251 | 40,923 |
| Final queue depths | 0 / 0 | 0 / 0 | 0 / 0 |
| Peak DB CPU | 12.4% | 27.0% | 123.7% |
| Retries / dead letters | 0 / 0 | 0 / 0 | 0 / 0 |

Read targets, measured from `/metrics` after each run:

| Query | Target | Baseline | Stress | Endurance |
| --- | ---: | ---: | ---: | ---: |
| Skier stats | < 200 ms | 25.727 | 44.984 | 28.009 |
| Daily top 100 | < 100 ms | 2.004 | 4.148 | 3.813 |
| Resorts visited | < 50 ms | 8.010 | 3.232 | 3.379 |
| Active skiers in window | < 500 ms | 108.050 | 264.308 | **2,020.901** |

The endurance active-skier query missed its target. It is the only required query that counts distinct skiers across a raw time range rather than reading a maintained summary, so its cost scales with the rides in the window. A per-bucket distinct-skier summary would move that cost to write time; it was not implemented.

Throughput is bounded by the single host rather than by offered load. Raising the client from 32 to 256 threads held throughput between 4,819 and 5,408 swipes/s while implied service time rose from 6.2 to 47.3 ms, and container sampling puts RabbitMQ at 288–313% CPU against PostgreSQL at 8–16%. Run-to-run variation on this host is about ±6%, so differences smaller than that are not treated as results. Full reasoning in [the bottleneck analysis](docs/Part4_Bottleneck_Analysis.md).

## Run the Assignment 3 load tests

With the stack up, from the repository root:

```bash
python load-tests/run_baseline.py                  # baseline, 500,000 swipes
python load-tests/run_baseline.py --stress         # stress, 1,000,000 swipes
python load-tests/run_baseline.py --endurance 3878 # paced, 30 minutes
```

The runner accepts `--threads`, `--batch`, `--flush-ms`, `--amqp-readers` and `--db-writers`, and records whatever it was given in `config.json`, so every result directory is self-describing. Each run writes `config.json`, `summary.json`, `batches.jsonl`, `monitor.jsonl`, `client.log` and `writer.log` to a timestamped directory under `results/assignment3/part4/`.

Endpoints default to a single host. To drive tiers running on separate instances, set `SKITRAK_BASE_URL`, `SKITRAK_HOT_URL`, `SKITRAK_API_URL`, `SKITRAK_RABBIT_MGMT_URL` and `SKITRAK_PG_HOST`; `SKITRAK_MANAGED_WRITER=0` adopts an already-running writer, and `SKITRAK_CPU_MODE=ssh` with `SKITRAK_SSH_HOSTS` samples CPU across hosts. See [deployment/ec2/README.md](deployment/ec2/README.md).

Integrity and performance checks live alongside the runners:

```bash
python load-tests/check_replay.py <event-id>    # replayed ride changes nothing
python load-tests/check_conflict.py <event-id>  # reused UUID is dead-lettered
python load-tests/check_recovery.py             # database outage and recovery
python load-tests/check_indexes.py --out <path> # secondary index write cost
python load-tests/check_pools.py <trial-dir>    # connection pool behaviour
```

## Assignment 2: AWS deployment and configuration

The measured deployment used four t3.micro ingest hosts, a t3.small consumer host and a t3.small broker host. Public IPs are session-specific; confirm them in EC2 before using the runbook.

| ALB setting | Measured configuration |
| --- | --- |
| Target group | `skitrak-ingest-tg`, HTTP port 8080 |
| Health check | `/ski-servlet/health`, success code 200 |
| Interval / timeout | 30 / 5 seconds |
| Healthy / unhealthy threshold | 2 / 3 |
| Routing | Round robin |
| Cookie stickiness | Load-balancer generated, 300 seconds |
| Connection idle timeout | 300 seconds |
| HTTP client keepalive | 3,600 seconds |
| Deregistration delay | 300 seconds |

The consumer runs as systemd service `skitrak-consumer`, with `Restart=on-failure` and a five-second delay. RabbitMQ container `skitrak-rabbitmq` uses Docker restart policy `unless-stopped`. Tomcat was manually started after VM restart in the recorded experiments.

Set unique `SERVER_ID` values for ingest hosts. Supply broker host, port, user, password and vhost through environment configuration. Do not commit credentials, private keys, local environment files or H2 databases.

Current consumer experiment settings:

| Variable | Value |
| --- | --- |
| `CONSUMER_THREADS` | 2 |
| `CONSUMER_MIN_THREADS` | 2 |
| `CONSUMER_MAX_THREADS` | 10 |
| `CONSUMER_DYNAMIC_SCALING` | true |
| `CONSUMER_BATCH_SIZE` | 200 |
| `CONSUMER_BATCH_WAIT_MS` | 20 |
| `TOP_N` | 10 |

The shared executor cannot process more than ten resort tasks concurrently. Fixed capacities 20, 40 and 80 are configuration experiments, not evidence of 80 active aggregation workers. Pool `queuedBatches=0` does not establish that RabbitMQ queues are empty.

See [the runbook](DEPLOYMENT_MONITORING.md) for addresses, SSH forwarding, health checks and monitoring commands. `deployment/compose.yaml` and `deployment/env.example` describe the broker setup; inspect and configure the example before starting a fresh environment.

## Assignment 2: run the load client

Keep the consumer diagnostic tunnel open as described in the runbook. From `client-part2`:

```bash
java -Dskitrak.totalSwipes=500000 \
  -Dskitrak.warmupSwipes=32000 \
  -Dskitrak.drainTimeoutSeconds=600 \
  -cp target/classes LoadClient \
  'http://skitrak-alb-1256428710.us-west-2.elb.amazonaws.com/ski-servlet' \
  512 10 2026 1 \
  2>&1 | tee "../results/assignment2-500k-$(date +%Y%m%d-%H%M%S).log"
```

The positional arguments after the base URL are main threads, resorts/subscribers, season and day. The recorded run used 32 warmup threads. Inspect the client output for `RUN COMPLETE` and expected consumer-count accounting; successful `tee` output alone does not establish client success.

Each run exports `swipes.csv` and `throughput.csv` to a directory named `results/part2-<threads>threads-<timestamp>/`. The client reports HTTP attempt latency separately from ingest throughput and throughput including setup/consumer drain. Initial WebSocket handshake time is not live update latency.

## Assignment 2: verify current leaderboards

With the tunnel serving `127.0.0.1:19090`, from `client-part2`:

```bash
.venv-verify/bin/python src/main/java/verify_leaderboards.py \
  --base 'http://skitrak-alb-1256428710.us-west-2.elb.amazonaws.com/ski-servlet' \
  --consumer 'http://127.0.0.1:19090'
```

The verifier compares resort, day, version, ranks, skier IDs and totals against consumer snapshots. A pass establishes current snapshot agreement, not delivery of every historical update.

## Assignment 2: measure isolated POST-to-WebSocket latency

Stop other producers before running:

```bash
.venv-verify/bin/python src/main/java/measure_websocket_latency.py \
  --base 'http://skitrak-alb-1256428710.us-west-2.elb.amazonaws.com/ski-servlet' \
  --consumer 'http://127.0.0.1:19090' \
  --resort 2 --samples 20
```

The probe sends real events one at a time and checks the exact next leaderboard version, selected skier's increased total and one unique-event count increment per sample. It measures Mac monotonic time from POST dispatch to matching WebSocket receipt. This includes scheduling, HTTP, queueing, aggregation and delivery; it is not WebSocket-only latency or a concurrent-load measurement.

Commit metrics on `/stats` have a different scope: ingest timestamp to successful database commit for fresh events, plus batch processing time. They are process-local and cumulative since restart. Historical persisted events are excluded. Cross-host lag needs synchronized clocks; batch processing time excludes queue/pool wait, ACK and outbox publication.

## Assignment 2 measured results

### Latest monitored 500k run

Four ingest hosts; 512 main client threads; dynamic consumer pool 2-10.

| Metric | Result |
| --- | ---: |
| Successful swipes / failures / retries | 500,000 / 0 / 0 |
| Main ingest throughput | 7,591.63 swipes/sec |
| Ingest duration | 76.389 sec |
| Additional consumer drain wait | 217.480 sec |
| Wall time including setup and drain | 294.214 sec |
| Throughput including setup and drain | 1,699.44 swipes/sec |
| HTTP mean / p95 / p99 | 63.002 / 130.511 / 214.992 ms |
| WebSocket updates / connections | 126 / 10 |
| WebSocket reconnections / invalid messages | 0 / 0 |
| Consumer unique count before / after | 9,310,076 / 9,810,076 |
| Final leaderboard verification | All ten resorts passed |

Evidence: `results/assignment2-system-metrics-500k-20261109-163712.log`, `results/part2-512threads-1794271327161/`, `results/system-metrics-20261110-003659/` and `results/leaderboard-verification-20261109-164800.json`.

### Earlier pool-capacity experiments

Each run used four ingest hosts, 512 main client threads and 500,000 swipes.

| Pool setting | Main ingest /sec | Additional drain sec | Overall /sec |
| --- | ---: | ---: | ---: |
| Fixed 10 | 7,990.39 | 183.644 | 1,929.68 |
| Fixed 20 | 7,973.63 | 216.669 | 1,726.03 |
| Fixed 40 | 7,897.18 | 221.095 | 1,696.14 |
| Fixed 80 | 8,097.56 | 264.783 | 1,479.41 |
| Dynamic 2-10 | 7,923.25 | 191.750 | 1,884.34 |

These are individual sequential runs. Database growth and host conditions limit causal comparisons. Increasing configured capacity beyond the ten-resort parallelism limit did not produce an observed completion-throughput improvement.

A separate four-ingest one-million-swipe run completed with zero HTTP failures, main throughput 7,118.89/sec and additional drain wait 328.133 sec. Historical configurations and workload details are discussed in the results report; they are not all matched experimental conditions.

### Latency and resource findings

- Twenty isolated POST-to-WebSocket probes passed: mean 51.20 ms, median 51.34 ms, nearest-rank p95 52.38 ms and maximum 52.54 ms. All twenty were below 100 ms under this isolated workload.
- A separate 100k concurrent-load run measured mean event-to-commit lag **22.425 seconds**, maximum **39.378 seconds**, with only **0.145%** of events below 100 ms.
- Final cumulative metrics cover **600,020** fresh events across the 100k run, twenty probes and latest 500k run. Do not present them as the 500k experiment alone.
- During the estimated ingest window, host CPU execution averaged 23.7-26.9% across ingest servers and 88.5% on RabbitMQ. Consumer CPU execution averaged 63.6%, with 33.7% I/O wait.
- During drain, consumer CPU execution averaged 54.1% and I/O wait 44.5%, supporting a consumer/storage bottleneck. Host-level `sar` alone does not identify the responsible database operation or device.
- Consumer peak `sar` memory used was 70.21%; minimum available memory was approximately 394 MiB. These are host metrics, not Java heap measurements.
- Each uploaded host log contains 202 two-second samples through 00:43:44 UTC, fewer than the requested 300. Phase boundaries in the report are estimates based on recorded client duration and result timestamp.

## Assignment 2 recovery validation

| Test | Observed outcome |
| --- | --- |
| Distribution without cookie reuse | Forty requests reached all four ingest IDs |
| Cookie stickiness | Ten cookie-preserving requests stayed on ingest-2 |
| Ingest shutdown | Immediate request returned 502; after target became unhealthy, a request succeeded on ingest-3 |
| WebSocket host failure | Observed subscribers reconnected and a new swipe produced a subsequent live update |
| Persistent deduplication | Same UUID counted once before and after consumer restart |
| Consumer SIGKILL under load | Client completion polling failed during the outage; later counts accounted for all 100k swipes and leaderboards passed |
| Broker graceful stop/start | Ingest health became 503 during outage, recovered afterward, and a new event was processed without manually restarting applications |

The broker experiment was not a pending-message crash-durability test. The in-flight crash evidence includes a near-crash sample of 2,000 unacknowledged messages, but does not establish an exact redelivery count. Preserve failed and reconciled results separately rather than relabeling failed client checks as clean runs.

## Monitoring and evidence handling

`monitoring/monitor_rabbitmq.py` records queue depth and rates; the runbook describes execution with password prompting. Capture host CPU, memory and interface rates before load begins and continue through consumer drain. Exclude Docker bridge/veth traffic when reporting physical-interface totals to avoid double counting.

Keep raw logs and verification reports with the plots. Distinguish resort queues, intentionally retained `leaderboard.audit` snapshots and the dead-letter queue. Resource measurements from a later run cannot be assigned to earlier runs retrospectively.

## Known limits

**Assignment 3**

- The endurance active-skier query took 2,020.901 ms against a 500 ms target. It counts distinct skiers over a raw time range, so its cost grows with the window; the other three read targets were met in all three runs.
- Stats reads are stale by the write-behind lag, which has no fixed bound and grows with queue depth. A client needing its own write immediately must poll.
- All Assignment 3 measurements come from one Docker host, so tier-level attribution is limited. Throughput is bounded near 5,150 swipes/s by the broker and the shared host, not by the database, which peaks at 27% CPU during stress.
- Run-to-run variation on that host is about ±6%, so no single-run difference smaller than that is reported as an effect. The concurrency and writer-count comparisons are single samples and are reported as inconclusive rather than as optima.
- Sharding by resort was tested end-to-end and did not help at this scale: three shards persisted 4,424.30 rides/s against 4,847.64 for one database. The shards started empty while the single database held 577,007 rides, so that figure describes those two runs.
- One consumer process, one PostgreSQL primary and classic rather than quorum queues remain single points of failure. Stats reads are uncached and share a four-connection pool.

**Assignment 2**

- Queue depth exceeded 1,000 messages under heavy load, and consumer lag exceeded 100 ms. These targets remain unmet despite eventual count reconciliation.
- One broker host and one consumer host are failure domains; local H2 databases do not provide cross-host durability or failover.
- Health-check detection is not instantaneous. Sticky cookies and reconnect logic do not guarantee uninterrupted delivery during failure.
- The snapshots key totals by resort/day/skier; season is present in the ingest URL but is not a separate aggregation key in the current consumer schema.
- The recorded deployment uses HTTP. It does not establish production authentication, TLS configuration or authorization.
- ALB request routing was demonstrated with response server IDs. That evidence is distinct from CloudWatch request-distribution metrics.

## Submission and repository hygiene

The Assignment 3 submission includes the Git repository URL, the database design document, the performance report with measured results and configuration files, the monitoring and load-test scripts, and `AI_USAGE.md`. The required directories are `database/`, `consumer-v3/`, `monitoring/` and `load-tests/`. Consult the assignment specification for the complete submission requirements.

Keep generated artifacts and local state out of commits: virtual environments, build directories, private keys, populated environment files, H2 databases, packet captures, JFR captures, Tomcat copies and backup directories. Keep reproducible source, configuration examples and selected evidence. Review staged changes before committing; do not add the entire working tree without inspection.
