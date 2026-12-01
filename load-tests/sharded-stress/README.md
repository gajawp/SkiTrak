# Million-ride end-to-end sharding comparison

From the SkiTrak project root on the Mac used for Part 4:

```bash
bash load-tests/sharded-stress/run.sh
```

The harness creates a fresh Docker Compose project with three writable PostgreSQL 17 databases, RabbitMQ, Tomcat and the Java H2 leaderboard consumer. The Python analytics consumer and Java load client run on the Mac, as in Part 4. Each service uses a dynamically assigned port and the run uses private credentials. The launcher removes only its temporary project's containers and volumes when it finishes. Raw logs, per-shard SQL samples, queue depths, Docker resource samples and client output stay under `results/assignment3/sharded-stress/`.

## Workload and measurement

The default runs the Assignment 3 Java `LoadClient` with 1,000,000 HTTP swipes, including a 32,000-swipe warmup, 32 main threads, ten resorts with live WebSocket subscribers, season 2026 and day 32. Tomcat publishes to RabbitMQ. The H2 live leaderboard and PostgreSQL analytics consumer process independent deliveries. The analytics consumer has two AMQP reader threads and two writer threads. Each input batch holds up to 500 events or waits up to 100 ms.

Each writer groups its input batch by the consistent-hash owner of the event UUID (256 virtual nodes per database) and commits the groups in sequence. Two batches can write concurrently. Keeping the original writer count controls for concurrency. An input batch is acknowledged only after all of its shard writes complete and rejected events, if any, have been handled. A connection loss can replay a previously committed portion. The owner's UUID constraint handles duplicates. The elapsed time for one recorded batch covers routing and all its shard commits.

The client waits for both consumers, calls the real Tomcat metrics endpoint and logs its response. The read API runs its ordinary SQL over global views on shard A using PostgreSQL foreign data wrappers. It sums per-shard totals by the original keys. The benchmark checks metrics after drain, when independent shard snapshots agree on the completed workload.

The summary uses exactly the Part 4 denominator: the client ingest-start timestamp through the last successful writer-batch completion. Successful completion requires the requested count in both consumers, the metrics window and the physical tables, reconciled rollup run and vertical totals, correct ownership of every UUID, and drained analytics and resort queues. Database CPU and memory peaks on Docker are maxima of simultaneous sums across participating databases.

## Comparisons

The default reference is the original Mac stress summary at `results/assignment3/part4/stress-20261125T010915-024552Z/summary.json`. Use `--reference path/to/summary.json` for a relocated copy. The previous test began with 577,007 PostgreSQL rides and 577,003 live leaderboard rides. The new test starts with empty stores. Other host activity, cache state and generated swipes can also vary.

For a fresh one-shard control with the same application stack and empty stores:

```bash
bash load-tests/sharded-stress/run.sh --shards 1
```

For a short functional check append `--events 5000`. Only full million-ride runs receive a historical throughput comparison. If startup fails, inspect the printed run folder and service logs. The runner uses the existing WAR, consumer JAR, Java client classes and analytics virtual environment from the completed Part 4 setup.

Each full run writes `comparison.md` alongside `summary.json`, with the original and new throughput, batch latency, queue, and available resource measurements.
