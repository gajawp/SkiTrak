# SkiTrak Assignment 3 | Part 4 bottleneck analysis

Supplementary measurements taken on 1 December 2026, after the report's primary runs. The
headline figures in the report are unchanged: the 1,000,000-swipe stress run still stands at
**4,847.64 persisted swipes/s**. These runs isolate *where* that ceiling comes from, and record
one measurement-validity problem found while doing it.

## Method

Each run sent 500,000 swipes through Tomcat, RabbitMQ and the write-behind writer on the local
stack, with 10 resorts on ski day 31. PostgreSQL was truncated and vacuumed before every run, so
all three started from an empty database.

The writer kept the Part 2 operating choice throughout: a 500-ride cap, a 100 ms flush interval,
two AMQP readers and two PostgreSQL writers. The two knobs varied are the Java client's
main-phase thread count and `CONSUMER_BATCH_SIZE` on the live leaderboard consumer. That consumer
is a separate component from the PostgreSQL writer, so varying it does not revisit the Part 2
decision.

| Client threads | Consumer batch | Ingest swipes/s | Implied service time | Write p50 / p95 / p99 (ms) | Peak resort depth | Peak DB CPU |
|---:|---:|---:|---:|---:|---:|---:|
| 32 | 200 | 4,953 | 6.5 ms | 11.4 / 15.5 / 68.2 | 126 | 9.9% |
| 32 | 1,000 | 5,163 | 6.2 ms | 12.1 / 15.5 / 24.7 | 426 | 12.7% |
| 128 | 1,000 | 5,220 | 24.5 ms | 10.3 / 16.0 / 61.9 | 510 | 28.2% |

Implied service time is the client thread count divided by ingest throughput. Every run finished
with both the analytics and resort queues at zero, zero database retries and zero dead letters.

## Finding 1: ingest is saturated near 5,200 swipes/s

Raising the client from 32 to 128 threads — a 4× increase in offered concurrency — moved
throughput from 5,163 to 5,220 swipes/s, about 1.1%, which is inside the run-to-run variation
seen on this host. Implied service time rose from 6.2 ms to 24.5 ms, almost exactly 4×.

By Little's Law, throughput equals concurrency divided by residence time. With throughput fixed,
every additional in-flight request becomes queueing delay rather than work completed. The single
host is therefore the constraint, not the client's offered load. Earlier monitoring of the same
stack recorded the RabbitMQ container at 288–313% CPU while PostgreSQL stayed at 8–16%, which
places the constraint in the broker and the shared host rather than in the database.

This bounds what client tuning can achieve. Throughput beyond roughly 5,200 swipes/s on this
deployment requires separating the tiers onto their own hosts, not more threads.

## Finding 2: the consumer batch size is a latency control, not a throughput control

Raising `CONSUMER_BATCH_SIZE` from 200 to 1,000 at 32 threads changed throughput by 4.2%
(4,953 to 5,163 swipes/s) but reduced the p99 batch write from 68.2 ms to 24.7 ms, a 2.8×
improvement, with p50 and p95 essentially unchanged. The effect is reproducible: a separate
1,000,000-swipe stress run at the larger batch recorded p99 55.20 ms against 127.95 ms for the
reported run, while throughput moved from 4,847.64 to 4,653.21 swipes/s — a 4.0% reduction that
is within the variation of this host.

The shape matches the Part 2 result for the PostgreSQL writer, where a 500-ride cap gave up 4.8%
of peak throughput for a 35.3% better p95. In both components, a larger batch amortizes
per-transaction cost across more rows and shortens the tail, while the mean rate stays governed
by whatever is saturated upstream.

The structural reason is visible in the queue counters. Each resort coordinator holds at most one
batch in flight and waits for its transaction to commit before taking another, so the total
unacknowledged message count across ten resorts is capped at ten times the batch size. At the
default of 200 that cap is 2,000 messages.

## Finding 3: host disk exhaustion invalidated an intermediate set of runs

A set of runs taken earlier the same day recorded 4,213 swipes/s with a p99 batch write of 768 ms
and a peak resort depth of 134,358. The cause was not the application: the host filesystem had
reached 100% capacity, with 42 MB free of 460 GB. After reclaiming space, the same configuration
on the same code recorded 4,953 swipes/s, a p99 of 68.2 ms and a peak resort depth of 126.

The degraded figures are not reported as results. They are recorded here because the failure mode
was quiet — no errors, no retries, no dead letters, and a load test that still reported PASS. The
only symptoms were an 11× worse write tail and a growing queue backlog, both of which are easy to
misread as an application bottleneck. Checking host disk headroom is now part of the pre-run
checklist alongside queue drain and service health.

## Multi-instance observations

An EC2 deployment of the same system was exercised on 1 December; the instances have since been
terminated. The runs are recorded in `results/ec2-scaling/` and are not part of the reported
results, but two observations bear on the analysis above.

Doubling the ingest tier from one Tomcat target to two moved throughput from 2,717 to 2,743
swipes/s. The ingest tier was therefore not the constraint there either, which is consistent with
Finding 1.

Resizing the broker host removed the first ceiling: broker CPU fell from a 97% peak to a 14% mean
and available memory rose from 1.4 GB to 7.2 GB. Throughput rose to 7,549 swipes/s, but that
figure is **not sustained**. The broker's own counters show a publish rate peaking at 9,448/s
against a delivery rate that never exceeded 3,416/s, with the resort backlog growing to 286,862
ready messages. The unacknowledged count sat at exactly 2,000 throughout, which is the ten-resort
cap described in Finding 2 at the default batch size of 200. The sustained rate for that
deployment is the 3,416/s delivery rate, not the 7,549/s ingest rate.

Raising the consumer batch size is therefore the first change that deployment needs. That was not
re-measured on EC2 before the instances were released, so it is stated as the indicated next step
rather than a result.

## Summary

| Step | Limit | Evidence |
|---|---|---|
| Single host, 32 threads | Broker and shared host CPU | 128 threads adds 1.1% throughput and 4× service time; RabbitMQ at 288–313% CPU while PostgreSQL is at 8–16% |
| Single host, write tail | Consumer batch size | p99 68.2 ms at batch 200 against 24.7 ms at batch 1,000 |
| Any host, briefly | Filesystem capacity | p99 768 ms and a 134,358 backlog at 100% disk; 68.2 ms and 126 after reclaiming space |
| EC2, one broker | Broker CPU | 97% peak before resize; 14% mean after |
| EC2, after resize | Consumer delivery rate | Publish 9,448/s against delivery 3,416/s, `unacked` pinned at 2,000 |

Raw evidence for the runs in the first table is under `results/assignment3/part4/`, in the
timestamped directories from 1 December. Each holds `config.json`, `summary.json`,
`batches.jsonl`, `monitor.jsonl`, `client.log` and `writer.log`.
