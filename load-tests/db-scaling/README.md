# Optional experiment · PostgreSQL sharding by event ID

Run from the SkiTrak project root on a Mac with Docker Compose and the existing consumer virtual environment.

```bash
bash load-tests/db-scaling/run.sh
```

The launcher provisions three PostgreSQL 17 instances under a random Compose project name on dynamically assigned loopback ports. Each instance has its own data directory. Each trial uses a new schema for the active shards. At exit the launcher removes its experiment containers and volumes. It writes a timestamped JSON file under `results/assignment3/db-scaling/`. The assignment database on port 5432 and the live service routes are independent. To run a smaller functional check first, append `--rides 2000 --seed 2000 --repeats 1`.

## Which database owns a ride?

The router hashes the 16 canonical UUID bytes of each event with 64-bit BLAKE2b. It finds the first virtual-node position clockwise from that hash, wrapping at the end of the ring. Each stable shard name owns 256 virtual positions. Keep the names, hash format and virtual-node count stable when adding a shard.

All retry attempts for the same event ID use the same database for a given ring. Each shard uses the assignment's `database/schema.sql` and `database/insert.sql`, including duplicate handling, conflict rejection and transactional rollups. Each fact has one owner. These writable shards each need their own backup or replica for availability. The benchmark issues SQL directly and measures the database path separately from RabbitMQ, HTTP and the Java leaderboard.

## Writes and reads

Each trial starts with 20,000 deterministic day-one rides, then inserts the same 100,000 day-two rides under six writer sessions. The one-shard control compares a single ride per commit with up to 500 rides per commit. Two- and three-shard trials keep the 500-ride cap and six total sessions. A writer owns one connection and batches only rides routed to its shard. The harness starts two concurrent logical readers with the writers. It records reads completed before the last write.

A point read for an event UUID goes to its owner. A skier may have rides on several shards, so the historical skier read sends an indexed rollup query to each active shard and adds the returned runs and vertical. It reads a completed ski day so answers can be verified during concurrent writes. The benchmark reuses connections and checks each answer against the input. Reads of a changing ski day would need an explicit consistency decision because databases commit independently.

For the three-shard resort leaderboard, the benchmark compares raw aggregation, reads of rollups in sequence, and parallel reads of rollups. It merges every skier's partial vertical across shards before applying the global top-100 limit, breaking ties by skier ID. Taking just the first 100 from each shard could omit a skier whose vertical is spread across all three. All three methods must match the expected ranking for each of ten resorts.

## Rebalancing

On the final two-shard run, the benchmark pauses workload traffic and adds shard C to the ring. It copies the reassigned rides in batches, verifies every copied field, and then removes the old copies. Source deletions and rebuilding that shard's two rollups share one local transaction. The harness verifies the full set of event IDs, fields, owners, daily aggregates and per-second counts, then replays a moved event and checks that a conflicting payload is rejected. It measures an offline cutover. A live migration would need coordinated ring versions and a handoff for concurrent writes. The exercise holds its fixtures in memory.

## Interpreting results

Each configuration runs three times in shuffled order on a shared host. SQL connections are opened and the read path is warmed before timed ingestion. Write timing includes batch encoding, database use and commit, and begins after event generation and routing. There is no artificial arrival-rate cap or batch flush timer. The reported QPS for skier reads counts complete logical requests across all participating shards. The six writer sessions stay fixed. The two readers use one connection per shard, and parallel queries and result merging add work on the client. Results reflect this workload, connection strategy, shared CPU and storage.

The output records each trial, p50 and p95 batch and read latencies, row distribution, leaderboard timings, and actual movement on expansion. The included `reference-linux.json` records the separate Linux run. Use your Mac's own timestamped output for machine-specific comparisons.

## Linux reference measurements

Three independent PostgreSQL 17.12 clusters shared one Linux host. Table entries are medians across three repeated trials, each with 100,000 timed writes. A p95 entry is the median of the three trial p95 values.

| Writable shards | Batch cap | Writes/s | Logical skier reads/s | Skier read p95 (ms) | Batch write p95 (ms) |
|---:|---:|---:|---:|---:|---:|
| 1 | 1 | 4,038 | 4,392 | 1.276 | 2.694 |
| 1 | 500 | 72,143 | 13,632 | 0.266 | 95.069 |
| 2 | 500 | 129,548 | 2,473 | 2.392 | 68.617 |
| 3 | 500 | 163,425 | 1,417 | 4.238 | 24.958 |

Batching increased single-shard write throughput 17.9×. At the same batch cap, three shards reached 2.27× the one-shard write rate. Historical skier queries paid for fan-out, with a three-shard p95 of 4.238 ms. The timed three-shard write phases lasted 0.58 to 0.68 seconds. These are short, database-level trials with co-located services. The endurance figures in Part 4 measure a different workload.

For top-100 leaderboards on three shards, median query-plus-merge latency was 13.747 ms for serial raw aggregation, 6.247 ms for serial rollups and 4.191 ms for parallel rollups. Each repeat timed one query per resort for each strategy. The figures summarize the three repeat medians. All returned identical rankings. This read-only phase followed the mixed workload.

Expansion from two to three shards physically moved 37,596 of 120,000 seeded and measured rides (31.33%). The final owner counts were 42,721 on A, 39,683 on B and 37,596 on C. The test verified every event and aggregate, plus replay and conflict handling on a moved ride.
