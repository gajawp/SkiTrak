# SkiTrak Assignment 3 | Part 2 batch tuning

## Writer configuration

Use a maximum of 500 rides per batch and a 100 ms flush interval, with two AMQP readers and two PostgreSQL writers. This configuration persisted 4,119.84 swipes/s with the lowest measured p95 and p99 batch-write times. The 1,000-ride, 100 ms configuration had the highest throughput at 4,328.44 swipes/s. Choosing 500 rides gave up 4.8% of that rate and reduced p95 write time by 35.3%.

## Measurements

The Java client submitted 15,000 swipes in each trial, including 1,500 warmup swipes, with 32 main-phase threads and 10 resorts. Each configuration ran once on the local stack with a different ski day. PostgreSQL rose from 2,005 to 77,005 rides across five trials. Each trial added exactly 15,000 and recorded zero database retries.

| Ski day | Batch limit | Flush (ms) | Committed batches | Mean rides/batch | Persisted swipes/s | Write p50 (ms) | Write p95 (ms) | Write p99 (ms) |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 22 | 100 | 100 | 150 | 100.00 | 3,770.38 | 5.420 | 11.290 | 32.081 |
| 23 | 500 | 100 | 70 | 214.29 | 4,119.84 | 6.526 | 9.061 | 21.483 |
| 24 | 1,000 | 100 | 66 | 227.27 | 4,328.44 | 7.278 | 14.010 | 37.419 |
| 25 | 1,000 | 500 | 16 | 937.50 | 3,757.29 | 22.087 | 170.468 | 170.468 |
| 26 | 5,000 | 1,000 | 8 | 1,875.00 | 3,659.89 | 52.279 | 73.749 | 73.749 |

Throughput divides newly persisted rides by the time from the start of client ingest to the last logged database write. The latency percentiles measure successful batch writes. They exclude time a ride spends waiting in RabbitMQ or in a buffer before the write starts.

At the 1,000-ride limit, increasing the flush interval from 100 to 500 ms raised the average batch from 227.27 to 937.50 rides and reduced throughput from 4,328.44 to 3,757.29 swipes/s. The largest configuration averaged 1,875 rides per commit and recorded the lowest throughput. With only 16 and 8 commits in the two longest-window trials, the nearest-rank p95 and p99 in each trial both select its slowest commit. These short trials support a local operating choice. Sustained-load behavior is evaluated separately.

Raw evidence is in each timestamped trial directory under `results/assignment3/part2/`. The runner saved `config.json`, `summary.json`, `batches.jsonl`, `before.json`, `after.json`, `client.log`, `writer.log`, and `metrics.json`.
