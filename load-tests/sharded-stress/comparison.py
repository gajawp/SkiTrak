"""Write a side-by-side comparison from two completed million-ride runs."""
from pathlib import Path

def write_comparison(out, previous, current):
    delta_rate = 100 * (current['persistedSwipesPerSecond'] / previous['persistedSwipesPerSecond'] - 1)
    rows = []
    def row(label, old, new, decimals=0):
        rows.append(f'| {label} | {old:,.{decimals}f} | {new:,.{decimals}f} |')
    for label, key, places in [
        ('Persisted rides/s', 'persistedSwipesPerSecond', 2),
        ('Ingest start to last write (s)', 'ingestToLastWriteSeconds', 3),
        ('Initial PostgreSQL rides', 'persistedBefore', 0),
        ('New persisted rides', 'events', 0),
    ]:
        row(label, previous[key], current[key], places)
    for percentile in ('p50', 'p95', 'p99'):
        row(f'{percentile} input-batch write (ms)', previous['successfulBatchWriteMs'][percentile],
            current['successfulBatchWriteMs'][percentile], 3)
    for label, key in [
        ('Peak sampled analytics backlog', 'peakSampledAnalyticsDepth'),
        ('Peak sampled resort backlog', 'peakSampledResortDepth'),
        ('Final analytics backlog', 'analytics'),
        ('Final resort backlog', 'resorts'),
        ('Database retries', 'databaseRetries'),
        ('New dead letters', 'newDeadLetters'),
    ]:
        if key in ('analytics', 'resorts'):
            row(label, previous['finalQueueDepths'][key], current['finalQueueDepths'][key])
        else:
            row(label, previous[key], current[key])
    for label, key in [('Peak sampled DB CPU (%)', 'peakSampledDbCpuPercent'),
                       ('Peak sampled DB memory (MiB)', 'peakSampledDbMemoryMiB')]:
        if key in previous and key in current:
            row(label, previous[key], current[key], 2)
    n = current['shards']
    report = [
        '# SkiTrak million-ride end-to-end comparison', '',
        f"New run environment: {current['platform']}. The observed persisted-rate difference from the original Mac stress run was {delta_rate:+.2f}%.", '',
        f'| Measure | Original Part 4 (1 shard) | New run ({n} shard' + ('s' if n>1 else '') + ') |',
        '|---|---:|---:|', *rows, '',
        'Both workloads used the Java HTTP client, ten WebSocket subscriptions, Tomcat, RabbitMQ, the live leaderboard, two analytics readers, and two writer threads. Each run submitted 1,000,000 rides including 32,000 warmup rides. Throughput ends at the last successful analytics batch write.', '',
        'On the three-shard path, input-batch timing covers routing and all shard subcommits. Queue peaks are sampled ready plus unacknowledged messages. The new run starts with empty PostgreSQL and leaderboard stores. The historical run had existing data. Platform, cache state and generated inputs also affect the comparison.', '',
        'Verified physical rides by database:', '',
    ]
    report.extend(f'- {name}: {count:,}' for name, count in current['perShardRows'].items())
    report.extend(['', f"Live leaderboard increase: {current['hotAfter']-current['hotBefore']:,}. "
                       f"Rides in the post-load metrics window: {current['swipesInMetricsWindow']:,}."])
    Path(out).write_text('\n'.join(report)+'\n')
