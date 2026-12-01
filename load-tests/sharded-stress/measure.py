"""Run the same Java stress client using its full HTTP/broker/consumer path."""
import argparse
import base64
import json
import math
import os
import subprocess
import sys
import time
from contextlib import ExitStack
from datetime import UTC, datetime
from pathlib import Path
from urllib.request import Request, urlopen

import psycopg
from psycopg.rows import dict_row
from comparison import write_comparison
from sharded import HERE, ROOT, NODES, Ring, dsn, initialize
sys.path.insert(0, str(ROOT / 'load-tests'))
from run_baseline import depths, memory_bytes, process, write_intervals
from sample_part4 import SQL as MONITOR_SQL

EVENTS = 1_000_000
DEFAULT_REFERENCE = ROOT / 'results/assignment3/part4/stress-20261125T010915-024552Z/summary.json'


def get(url, auth=None):
    headers = {'Authorization': 'Basic ' + auth} if auth else {}
    with urlopen(Request(url, headers=headers), timeout=8) as response:
        return json.load(response)


def save(path, obj):
    path.write_text(json.dumps(obj, indent=2) + '\n')


def broker_queues(url, auth):
    wanted = ['skitrak.analytics.v3', 'skitrak.analytics.v3.dead'] + [f'resort.{i}' for i in range(1, 11)]
    data = {r['name']:r for r in get(url + '/api/queues/%2F', auth)}
    return {n: {k: data[n][k] for k in ('messages_ready', 'messages_unacknowledged', 'consumers')} for n in wanted}


def wait_ready(proc, base, hot, api, mgmt, auth):
    last = ''
    for _ in range(100):
        if proc.poll() is not None:
            raise RuntimeError('Writer stopped during startup. See writer.log.')
        try:
            queues = broker_queues(mgmt, auth)
            if (queues['skitrak.analytics.v3']['consumers'] == 2
                and all(queues[f'resort.{i}']['consumers'] == 1 for i in range(1, 11))
                and get(base + '/health')['status'] == get(hot + '/health')['status'] == 'UP'
                and get(api + '/status')['circuit'] == 'closed'):
                return
        except (OSError, KeyError, ValueError) as exc:
            last = str(exc)
        time.sleep(1)
    raise RuntimeError('Pipeline did not become ready. ' + last)


def monitor(out, dbs, api, mgmt, auth):
    stamp = time.time()
    sample = {'at': stamp, 'queues': broker_queues(mgmt, auth), 'writer': get(api + '/status'),
              'databases': {n: db.execute(MONITOR_SQL).fetchone() for n, db in dbs.items()}}
    ids = os.getenv('E2E_CONTAINER_IDS', '').split()
    if ids:
        res = subprocess.run(['docker', 'stats', '--no-stream', '--format', '{{json .}}', *ids],
                           check=True, capture_output=True, text=True, timeout=16)
        sample['containers'] = [json.loads(r) for r in res.stdout.splitlines()]
    out.write(json.dumps(sample) + '\n')
    a, h = depths(sample)
    print(f"PG {sample['writer']['persistedTotal']:,} | analytics queue {a:,} | resort queues {h:,}", flush=True)
    return sample


def reconcile(nodes, expected):
    ring = Ring(nodes)
    details = {}
    for n in nodes:
        with psycopg.connect(dsn(n)) as db:
            facts, vertical = db.execute('SELECT count(*),coalesce(sum(vertical),0) FROM swipe').fetchone()
            days, day_vertical = db.execute('SELECT coalesce(sum(runs),0),coalesce(sum(vertical),0) FROM skier_day').fetchone()
            seconds = db.execute('SELECT coalesce(sum(runs),0) FROM swipe_second').fetchone()[0]
            if not (0 < facts == days == seconds and vertical == day_vertical):
                raise RuntimeError(f'Fact and aggregate counts disagree on {n}')
            if len(nodes) > 1:
                with db.cursor(name='check_ownership') as cur:
                    cur.execute('SELECT event_id FROM swipe')
                    if any(ring.owner(uid) != n for uid, in cur):
                        raise RuntimeError('Incorrect shard ownership on ' + n)
            details[n] = facts
    if sum(details.values()) != expected:
        raise RuntimeError('Physical ride count differs from submitted count')
    return details


def main(args):
    nodes = NODES[:args.shards]
    ref = json.loads(args.reference.read_text())
    if ref['events'] != EVENTS or ref['persistedAfter'] - ref['persistedBefore'] != EVENTS:
        raise ValueError('The historical comparison requires a verified 1M summary.')
    env = dict(os.environ, E2E_SHARDS=str(args.shards), AMQP_READERS='2', DB_WRITERS='2', BATCH_SIZE='500', FLUSH_MS='100')
    base, hot, mgmt = [env[k] for k in ('E2E_BASE', 'E2E_HOT', 'E2E_MGMT')]
    auth = base64.b64encode((env['RABBITMQ_USER'] + ':' + env['RABBITMQ_PASSWORD']).encode()).decode()
    api = 'http://127.0.0.1:' + env['API_PORT']
    out = ROOT / 'results/assignment3/sharded-stress' / f"{args.shards}-shard-{datetime.now(UTC):%Y%m%dT%H%M%S-%fZ}"
    out.mkdir(parents=True)
    print('Evidence:', out, flush=True)
    env['BATCH_LOG'] = str(out / 'batches.jsonl')
    initialize(nodes)
    warmup = min(32000, args.events // 10)
    save(out / 'config.json', dict(events=args.events, warmup=warmup, mainThreads=32, resorts=10, season=2026, day=32,
        inputBatchCap=500, flushMs=100, readerThreads=2, writerThreads=2, shards=list(nodes), sampleSeconds=5,
        platform=env.get('E2E_PLATFORM', 'Docker Compose'), initialState='new PostgreSQL and H2 stores'))
    samples = []
    missed = 0
    with ExitStack() as stack:
        dbs = {n: stack.enter_context(psycopg.connect(dsn(n), autocommit=True, row_factory=dict_row)) for n in nodes}
        writer = stack.enter_context(process([sys.executable, str(HERE / 'sharded.py')], out / 'writer.log', env=env))
        wait_ready(writer, base, hot, api, mgmt, auth)
        if env.get('E2E_CONTAINER_IDS'):
            # Check the Tomcat-to-host route before a million HTTP requests.
            if get(base + '/skiers/101/stats').get('totalRuns') != 0:
                raise RuntimeError('Unexpected skier total on the fresh analytics endpoint')
        log = stack.enter_context((out / 'monitor.jsonl').open('x', buffering=1))
        first = monitor(log, dbs, api, mgmt, auth)
        samples.append(first)
        hot_before = get(hot + '/stats')['uniqueSwipesProcessed']
        if any(depths(first)) or first['writer']['persistedTotal'] or hot_before:
            raise RuntimeError('Isolated stores and queues must begin empty.')
        # Let the Java client place its normal CSV exports alongside this run.
        client_dir = out / 'java-client'
        client_dir.mkdir()
        cmd = ['java', f'-Dskitrak.totalSwipes={args.events}', f'-Dskitrak.warmupSwipes={warmup}',
             '-Dskitrak.drainTimeoutSeconds=3600', f'-Dskitrak.consumerStatsUrl={hot}/stats',
             f'-Dskitrak.analyticsStatusUrl={api}/status', '-cp', str(ROOT / 'client-part2/target/classes'),
             'LoadClient', base, '32', '10', '2026', '32']
        print(f'Sending {args.events:,} rides through Tomcat and RabbitMQ ({warmup:,} warmup).', flush=True)
        with process(cmd, out / 'client.log', cwd=client_dir, env=env) as client:
            deadline = time.monotonic() + 4500
            while client.poll() is None:
                start = time.monotonic()
                if writer.poll() is not None or start > deadline:
                    raise RuntimeError('Writer exited or run timed out. Inspect the run logs.')
                try:
                    samples.append(monitor(log, dbs, api, mgmt, auth))
                except (OSError, KeyError, subprocess.SubprocessError, psycopg.OperationalError) as e:
                    missed += 1
                    log.write(json.dumps({'at': time.time(), 'sampleError': str(e)}) + '\n')
                time.sleep(max(0, 5 - (time.monotonic() - start)))
            if client.returncode:
                raise RuntimeError('Java client failed. ' + '\n'.join((out / 'client.log').read_text().splitlines()[-7:]))
        deadline = time.monotonic() + 90
        while True:
            last = monitor(log, dbs, api, mgmt, auth)
            samples.append(last)
            if not any(depths(last)): break
            if time.monotonic() > deadline: raise RuntimeError('Queues failed to drain')
            time.sleep(5)
        hot_after = get(hot + '/stats')['uniqueSwipesProcessed']
    lines = (out / 'client.log').read_text().splitlines()
    metrics = json.loads(lines[lines.index('GET /metrics -> 200') + 1])
    save(out / 'metrics.json', metrics)
    batches = [json.loads(r) for r in (out / 'batches.jsonl').read_text().splitlines()]
    fresh = sum(b['fresh'] for b in batches)
    total = last['writer']['persistedTotal']
    window = sum(r['runs'] for r in metrics['swipesPerSecond'])
    if not (fresh == total == metrics['persistedTotal'] == window == hot_after - hot_before == args.events
            and all(b['rejected'] == 0 and b['rows'] <= 500 for b in batches)
            and last['writer']['deadLetters'] == first['writer']['deadLetters']
            and any(l.startswith('RUN COMPLETE:') for l in lines)):
        raise RuntimeError('HTTP, writer, DB, hot consumer or metrics counts did not reconcile.')
    counts = reconcile(nodes, args.events)
    start = datetime.fromisoformat(metrics['window']['startTime']).timestamp()
    last_ts = max(b['at'] for b in batches)
    seconds = last_ts - start
    lat = sorted(b['writeMs'] for b in batches)
    result = dict(shards=len(nodes), platform=env.get('E2E_PLATFORM', 'Docker Compose'), events=args.events,
        perShardRows=counts, hotBefore=hot_before, hotAfter=hot_after, persistedBefore=0, persistedAfter=total,
        swipesInMetricsWindow=window, ingestToLastWriteSeconds=round(seconds, 3),
        ingestSeconds=float(next(l.split(':')[1].split()[0] for l in lines if l.startswith('Ingest runtime:'))),
        persistedSwipesPerSecond=round(args.events / seconds, 2), committedBatches=len(batches),
        successfulBatchWriteMs={f'p{p}':lat[math.ceil(len(lat) * p / 100) - 1] for p in (50, 95, 99)},
        databaseRetries=last['writer']['retries'], newDeadLetters=last['writer']['deadLetters'],
        peakSampledAnalyticsDepth=max(depths(s)[0] for s in samples), peakSampledResortDepth=max(depths(s)[1] for s in samples),
        finalQueueDepths=dict(zip(('analytics', 'resorts'), depths(last))), samples=len(samples), missedSamples=missed,
        writeIntervals=write_intervals(batches, start, seconds))
    if env.get('E2E_CONTAINER_IDS'):
        cpu_samples = []
        memory_samples = []
        for sample in samples:
            by_name = {c['Name']: c for c in sample['containers']}
            pg_names = {name for name in by_name if any(name.endswith('-' + n + '-1') for n in nodes)}
            if len(pg_names) != len(nodes):
                raise RuntimeError('Missing PostgreSQL container stats')
            cpu_samples.append(sum(float(by_name[n]['CPUPerc'].rstrip('%')) for n in pg_names))
            mem = {'containers': {n: {'memory': by_name[n]['MemUsage']} for n in pg_names}}
            memory_samples.append(sum(memory_bytes(mem, n) for n in pg_names) / 2**20)
        result['peakSampledDbCpuPercent'] = round(max(cpu_samples), 2)
        result['peakSampledDbMemoryMiB'] = round(max(memory_samples), 2)
    if args.events == EVENTS:
        result['historicalPart4'] = {k: ref[k] for k in ('events', 'persistedBefore', 'persistedSwipesPerSecond', 'ingestToLastWriteSeconds', 'successfulBatchWriteMs', 'peakSampledAnalyticsDepth', 'peakSampledResortDepth')}
        result['rateChangeVsHistoricalPercent'] = round(100 * (result['persistedSwipesPerSecond'] / ref['persistedSwipesPerSecond'] - 1), 2)
    save(out / 'summary.json', result)
    print(f"PASS | {total:,} rides | {result['persistedSwipesPerSecond']:,.2f} persisted/s | ownership and aggregates verified | {out / 'summary.json'}", flush=True)
    if args.events == EVENTS:
        write_comparison(out / 'comparison.md', ref, result)
        print(f"Historical Mac Part 4: {ref['persistedSwipesPerSecond']:,.2f}/s | observed difference {result['rateChangeVsHistoricalPercent']:+.2f}%", flush=True)

if __name__ == '__main__':
    p = argparse.ArgumentParser()
    p.add_argument('--events', type=int, default=EVENTS)
    p.add_argument('--shards', type=int, choices=(1, 3), default=3)
    p.add_argument('--reference', type=Path, default=DEFAULT_REFERENCE)
    args = p.parse_args()
    if args.events <= 0: p.error('--events must be positive')
    main(args)
