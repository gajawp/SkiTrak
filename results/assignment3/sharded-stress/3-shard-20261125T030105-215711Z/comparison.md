# SkiTrak million-ride end-to-end comparison

New run environment: Docker Compose. The observed persisted-rate difference from the original Mac stress run was -8.73%.

| Measure | Original Part 4 (1 shard) | New run (3 shards) |
|---|---:|---:|
| Persisted rides/s | 4,847.64 | 4,424.30 |
| Ingest start to last write (s) | 206.286 | 226.025 |
| Initial PostgreSQL rides | 577,007 | 0 |
| New persisted rides | 1,000,000 | 1,000,000 |
| p50 input-batch write (ms) | 13.366 | 14.932 |
| p95 input-batch write (ms) | 29.252 | 24.866 |
| p99 input-batch write (ms) | 127.955 | 130.051 |
| Peak sampled analytics backlog | 1,144 | 865 |
| Peak sampled resort backlog | 1,251 | 1,025 |
| Final analytics backlog | 0 | 0 |
| Final resort backlog | 0 | 0 |
| Database retries | 0 | 0 |
| New dead letters | 0 | 0 |
| Peak sampled DB CPU (%) | 26.97 | 31.55 |
| Peak sampled DB memory (MiB) | 439.90 | 438.70 |

Both workloads used the Java HTTP client, ten WebSocket subscriptions, Tomcat, RabbitMQ, the live leaderboard, two analytics readers, and two writer threads. Each run submitted 1,000,000 rides including 32,000 warmup rides. Throughput ends at the last successful analytics batch write.

On the three-shard path, input-batch timing covers routing and all shard subcommits. Queue peaks are sampled ready plus unacknowledged messages. The new run starts with empty PostgreSQL and leaderboard stores. The historical run had existing data. Platform, cache state and generated inputs also affect the comparison.

Verified physical rides by database:

- shard-a: 356,172
- shard-b: 330,909
- shard-c: 312,919

Live leaderboard increase: 1,000,000. Rides in the post-load metrics window: 1,000,000.
