# AI usage reflection — SkiTrak Assignment 3

Author: Preethi Gajawada

I used ChatGPT and Codex to help draft the PostgreSQL schema and write-behind consumer, connect the stats and metrics routes to Tomcat, and write scripts for replay, recovery, and load testing. AI also helped analyze the logs and draft the reports. I ran the experiments on my Mac and used the client output, PostgreSQL counts, and live leaderboard to check the results.

## Two suggestions I used

1. **Use the event UUID to make a replay safe.** The writer inserts the ride and updates the summaries in one transaction. I replayed the same ride and saw one stored row and 74 vertical. I then reused that UUID with a different ride minute. The writer sent the conflicting message to the dead-letter queue and kept the original totals. [Replay and conflict results](results/assignment3/part2/)
2. **Maintain daily skier totals for the leaderboard.** I compared a query that groups the raw rides with one that reads the daily totals. They returned the same top 100 in all ten timed pairs. Median query-and-fetch time fell from 3.083 ms to 0.316 ms, which justified maintaining the summary on each write. [Leaderboard query comparison](results/assignment3/part3/leaderboard-query-20261125T005035-219479Z.json)

## Two corrections I made during testing

1. **I corrected the initial Tomcat setup.** Tomcat returned skier stats, but its health endpoint returned 503, port 9090 had no live consumer, and the resort queues showed zero consumers. A successful GET had only tested the read path. I started an ingest container on the broker’s Docker network, started the leaderboard consumer, then posted one ride and matched its UUID in PostgreSQL before running the load client.
2. **I changed how I evaluated the sharding result.** The direct database benchmark made three shards look promising for writes. I asked to repeat the million-ride Part 4 workload through Tomcat, RabbitMQ, and both consumers before deciding whether sharding helped SkiTrak. On my Mac, one database persisted 4,847.64 rides/s and three shards persisted 4,424.30 rides/s. I kept sharding as an additional experiment. The original database already held 577,007 rides and the shards started empty, so the 8.73% difference describes those two runs. [End-to-end comparison](results/assignment3/sharded-stress/3-shard-20261125T030105-215711Z/comparison.md)

## A tradeoff I had to decide

The fastest short batch trial used a 1,000-ride cap and a 100 ms flush interval. It reached 4,328.44 persisted rides/s with a 14.010 ms p95 batch write. At the same flush interval, a 500-ride cap reached 4,119.84 rides/s with a 9.061 ms p95. I used 500 for the longer runs because giving up about 4.8% of peak trial throughput reduced p95 batch write time by about 35%. A skier who reads stats immediately after a successful POST can still see the previous total while the analytics writer catches up. [Batch trials](results/assignment3/part2/)

## What the AI got wrong

On 1 December I asked an assistant why my throughput was far below a classmate's. It diagnosed the problem confidently and was wrong twice, in two different ways.

**The wrong bottleneck.** My run showed a peak resort-queue depth of 134,358 and a p99 batch write of 768 ms. The assistant attributed this to `CONSUMER_BATCH_SIZE=200`, reasoning that ten resort coordinators each holding one batch caps unacknowledged messages at 2,000. The arithmetic was right and the mechanism is real, but it was not what I was looking at. The actual cause was that my Mac's filesystem had reached 100%, with 42 MB free of 460 GB. Reclaiming space and changing nothing else moved the same configuration to a p99 of 68.2 ms and a peak depth of 126. The batch size did matter, but it was worth 4.2% of throughput and a 2.8× better p99, not two orders of magnitude of backlog. What made this hard to catch is that the failure was silent: zero errors, zero retries, zero dead letters, and the load test still reported PASS. I now check host disk headroom before a run alongside queue drain and service health.

**An experiment that could not support its conclusion.** The assistant then told me that raising the client from 32 to 128 threads *reduced* throughput, and offered it as evidence of saturation. That run was taken while the disk was full, and it had changed the writer batch size and pool sizes at the same time as the thread count, so it could not separate the two. I had it re-run with the database truncated and only the thread count varied. Throughput went from 5,163 to 5,220 swipes/s — flat, within run-to-run variation — while implied service time went from 6.2 ms to 24.5 ms, almost exactly 4×. That is the better result and the correct form of the Little's Law argument: throughput is pinned, so added concurrency converts entirely into queueing delay. The original claim that more threads made things slower was an artifact of the full disk.

The general lesson I took is that a confident mechanical explanation is not evidence. Both of the assistant's claims were internally coherent and both named real mechanisms; they were still wrong about my system, and only controlled re-runs settled it. [Bottleneck analysis](docs/Part4_Bottleneck_Analysis.md)

---

# AI usage reflection - SkiTrak Assignment 2

Author: Preethi Gajawada

## Scope of assistance

I used ChatGPT for design discussion, code drafts, debugging and experiment interpretation. Specific areas included RabbitMQ publisher confirms and channel ownership, per-resort consumer batching, H2 aggregation and persistent event deduplication, a durable outbox, the leaderboard fanout backplane, dynamic processing-pool sizing, ALB configuration checks, recovery-test commands, monitoring, snapshot verification and latency probes. AI also helped draft the architecture and results documents.

The deployed commands and experiments were run from my Mac against my AWS lab instances. Maven reported 22 passing consumer tests after the metrics changes. I provided terminal output and monitoring files for analysis. AI-generated code and explanations required validation; a successful build alone did not establish distributed correctness or performance.

## Suggestions accepted

### 1. Persist event deduplication with aggregation

I used an event UUID and a fingerprint of the swipe fields, storing the processed ID in the same H2 transaction as totals, changed snapshots and the outbox. This matters when a client retries after an uncertain publish or the broker redelivers after a consumer crash. An in-memory set would lose its history on restart.

Validation: submitting one UUID twice increased the unique count once. After a SIGKILL and automatic consumer restart, submitting the same UUID again left the count unchanged. This supports persistent idempotent aggregation, not exactly-once message delivery.

### 2. Use a fanout backplane for connection locality

The consumer publishes snapshots to leaderboard.fanout, and each ingest server receives them through its own queue and pushes to local WebSocket sessions. This supports a subscriber connected to a different ingest server from the one that accepted the swipe. Sticky sessions alone do not deliver consumer updates to the correct server.

Validation included real swipe-driven leaderboard changes, subscriber reconnection observations, and final comparison of WebSocket and consumer snapshots for all ten resorts.

## Suggestions rejected, corrected or limited after testing

### 1. Full JSON equality in the first latency probe

The first AI-generated probe compared the entire initial WebSocket JSON with the consumer JSON. It failed before sending any test swipe even though the existing verifier passed all ten leaderboards. The old failure report did not save the two snapshots, so the exact differing field was not established.

The corrected probe compares resort, day, version, ranks, skier IDs and totals, and saves the initial snapshots for diagnostics. It retains exact next-version and consumer-count checks. Twenty subsequent isolated probes passed, averaging 51.20 ms from POST dispatch to matching WebSocket receipt. I do not interpret this as concurrent-load or WebSocket-only latency.

### 2. HTTP smoke-test commands needed corrections

An early suggested POST omitted the servlet mapping /skiers and returned 404. A corrected route still returned 400 because the suggested X-Event-ID had an alb-check- prefix instead of being a plain UUID. Source inspection showed @WebServlet("/skiers/*") and strict UUID validation. The working request used /ski-servlet/skiers/2/seasons/2026/days/1/skiers/85585 and an unmodified uuidgen value.

### 3. More configured threads did not imply more parallel aggregation

I tested fixed capacities of 10, 20, 40 and 80 plus dynamic 2-10. Each resort coordinator submits only one batch at a time and there are ten resorts, so the implementation cannot execute 80 independent resort tasks concurrently. I therefore report configured capacity separately from actual active work. The observed runs did not show a completion-throughput improvement above ten; database growth and changing host conditions also limit causal comparisons.

## A decision that required reasoning beyond AI output

I had to distinguish acceptance, processing and live delivery. HTTP 201 means publisher confirmation, not completion of aggregation or delivery to every subscriber. A consumer count reaching the expected delta verifies unique-event accounting but does not prove every WebSocket update arrived. Snapshot equality establishes current state, while a live isolated probe measures a different property.

This distinction mattered in the in-flight consumer crash test: all 100,000 HTTP requests succeeded, but completion polling failed when the consumer connection closed. I retained that failure rather than labeling the client run clean. Later consumer counts and leaderboard verification reconciled the workload separately.

## Limitations retained in the submission

- Heavy-load queue depth exceeded 1,000 messages and event-to-commit lag exceeded 100 ms. Those performance targets were not met.
- Final process-local commit metrics combine the 100k load run, 20 isolated probes and the latest 500k run; they are not a standalone measurement of the final run.
- Consumer and broker are single-host services. These tests do not establish high availability or survival of disk loss.
- Broker recovery evidence is from a graceful container stop/start, not a crash with pending messages.
- Host resource monitoring covers a later run and cannot be retroactively assigned to earlier experiments.

## Transcript evidence

My AI Chat link - https://chatgpt.com/share/6af28966-74e8-83e8-a59c-6f90455f6e67

This reflection refers to the actual project conversation, terminal outputs, source corrections and saved results. No transcript link has been inserted because no share link was supplied. If a transcript is included, export the real exchange and remove credentials before publishing; do not fabricate a transcript.
