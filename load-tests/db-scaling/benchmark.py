"""Mixed read/write benchmark on three disposable PostgreSQL 17 clusters."""
import argparse
import json
import math
import os
import random
import statistics
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from datetime import datetime, timedelta, timezone
from pathlib import Path
from threading import Barrier, Event
from time import perf_counter
from uuid import UUID, uuid4

import psycopg
from psycopg import sql
from ring import Ring

ROOT = Path(__file__).resolve().parents[2]
SCHEMA = (ROOT / 'database/schema.sql').read_text()
INSERT = (ROOT / 'database/insert.sql').read_text()
NODES = ('shard-a', 'shard-b', 'shard-c')
SEASON = 2026
START = datetime(2026, 1, 1, tzinfo=timezone.utc)
COLS = 'event_id, skier_id, resort_id, season_id, day_id, lift_id, vertical, minute, occurred_at'
SKIER = 'SELECT coalesce(sum(runs),0), coalesce(sum(vertical),0) FROM skier_day WHERE skier_id=%s AND season_id=%s AND day_id=1'
ROLLUP = 'SELECT skier_id,vertical FROM skier_day WHERE resort_id=%s AND season_id=%s AND day_id=2'
RAW = 'SELECT skier_id,sum(vertical) FROM swipe WHERE resort_id=%s AND season_id=%s AND day_id=2 GROUP BY skier_id'
WRITERS = 6
READERS = 2


def connect(node, schema=None):
    port = int(os.environ['SCALING_PORT_' + node[-1].upper()])
    con = psycopg.connect(host='127.0.0.1', port=port, dbname='postgres', user='postgres',
                          password=os.environ['SCALING_PASSWORD'], autocommit=True,
                          options='-c timezone=UTC -c statement_timeout=60000', connect_timeout=5)
    if schema:
        con.execute(sql.SQL('SET search_path TO {}').format(sql.Identifier(schema)))
    return con


def make_rides(count, day):
    rng = random.Random(700 + day)
    rides = []
    for i in range(count):
        lift = rng.randrange(1, 41)
        timestamp = START + timedelta(days=day - 1, seconds=i // 100)
        rides.append(dict(event_id=str(UUID(int=rng.getrandbits(128), version=4)),
                          skier_id=rng.randrange(1, 2001), resort_id=rng.randrange(1, 11),
                          season_id=SEASON, day_id=day, lift_id=lift, vertical=60 + 7 * lift,
                          minute=i % 360 + 1, occurred_at=timestamp.isoformat()))
    return rides


def insert(con, rows):
    con.execute(INSERT, (json.dumps(rows, separators=(',', ':')),))


def chunks(rows, cap):
    for i in range(0, len(rows), cap):
        yield rows[i:i + cap]


def distribute(ring, rows):
    parts = {n: [] for n in ring.nodes}
    for row in rows:
        parts[ring.owner(row['event_id'])].append(row)
    return parts


def setup(nodes, schema):
    for n in nodes:
        with connect(n) as con:
            con.execute(sql.SQL('CREATE SCHEMA {}').format(sql.Identifier(schema)))
            con.execute(sql.SQL('SET search_path TO {}').format(sql.Identifier(schema)))
            con.execute(SCHEMA)


def stats(values):
    ordered = sorted(values)
    if not ordered:
        return {'count': 0, 'p50Ms': None, 'p95Ms': None}
    cutoff = math.ceil(len(ordered) * .95) - 1
    return {
        'count': len(ordered),
        'p50Ms': round(statistics.median(ordered), 3),
        'p95Ms': round(ordered[cutoff], 3),
    }


def skier_totals(seed):
    totals = defaultdict(lambda: [0, 0])
    for ride in seed:
        skier = totals[ride['skier_id']]
        skier[0] += 1
        skier[1] += ride['vertical']
    return totals


def mixed_trial(ring, schema, seed, writes, batch):
    expected = skier_totals(seed)
    for node, rows in distribute(ring, seed).items():
        with connect(node, schema) as con:
            for group in chunks(rows, 500):
                insert(con, group)
            con.execute('ANALYZE swipe')
            con.execute('ANALYZE skier_day')
    # Pre-route all events so client-side hash timing is outside every DB trial.
    lanes = []
    per_node = WRITERS // len(ring.nodes)
    for node, rows in distribute(ring, writes).items():
        lanes.extend((node, rows[i::per_node]) for i in range(per_node))

    stop = Event()
    started = []
    gate = Barrier(WRITERS + READERS, action=lambda: started.append(perf_counter()), timeout=35)

    def writer(lane):
        node, rows = lane
        with connect(node, schema) as con:
            gate.wait()
            elapsed = []
            for group in chunks(rows, batch):
                then = perf_counter()
                insert(con, group)
                elapsed.append(1000 * (perf_counter() - then))
            return perf_counter(), elapsed

    def reader(index):
        with ExitStack() as stack:
            conns = [stack.enter_context(connect(n, schema)) for n in ring.nodes]
            threads = stack.enter_context(ThreadPoolExecutor(len(conns))) if len(conns) > 1 else None

            def historical(con):
                return con.execute(SKIER, (skier, SEASON)).fetchone()

            def get():
                partials = list(threads.map(historical, conns)) if threads else [historical(conns[0])]
                if [sum(x) for x in zip(*partials)] != expected[skier]:
                    raise RuntimeError('Historical skier read differed from input')
            skier = 1 + index
            get()  # Warm the connections and fan-out threads before timing.
            gate.wait()
            observations = []
            while not stop.is_set():
                skier = 1 + (index * 47 + len(observations) * 31) % 2000
                then = perf_counter()
                get()
                now = perf_counter()
                observations.append((now, 1000 * (now - then)))
            return observations

    with ThreadPoolExecutor(WRITERS + READERS) as executor:
        readers = [executor.submit(reader, i) for i in range(READERS)]
        writers = [executor.submit(writer, lane) for lane in lanes]
        try:
            written = [f.result() for f in writers]
        finally:
            stop.set()
        finished = max(t for t, _ in written)
        read_ms = [v for f in readers for t, v in f.result() if t <= finished]
    duration = finished - started[0]
    if not read_ms:
        raise RuntimeError('No overlapping reads finished. Increase --rides.')
    return dict(shards=len(ring.nodes), batchCap=batch, seconds=round(duration, 4),
                writesPerSecond=round(len(writes) / duration, 2), readsPerSecond=round(len(read_ms) / duration, 2),
                batchWrite=stats([v for _, samples in written for v in samples]),
                skierRead=stats(read_ms))


def canonical(row):
    uid, skier, resort, season, day, lift, vertical, minute, at = row
    return dict(event_id=str(uid), skier_id=skier, resort_id=resort, season_id=season, day_id=day,
                lift_id=lift, vertical=vertical, minute=minute, occurred_at=at.isoformat())


def verify(ring, schema, events):
    expected = distribute(ring, events)
    totals = {}
    for node in ring.nodes:
        day = defaultdict(lambda: [0, 0, ''])
        seconds = Counter()
        facts = {r['event_id']:r for r in expected[node]}
        with connect(node, schema) as con:
            for row in con.execute('SELECT ' + COLS + ' FROM swipe'):
                actual = canonical(row)
                if facts.pop(actual['event_id'], None) != actual:
                    raise RuntimeError(f'Incorrect ownership or ride fields on {node}')
                key = tuple(actual[k] for k in ('skier_id', 'resort_id', 'season_id', 'day_id'))
                d = day[key]
                d[0] += 1
                d[1] += actual['vertical']
                d[2] = max(d[2], actual['occurred_at'])
                seconds[actual['occurred_at']] += 1
            recorded = {tuple(r[:4]): [r[4], r[5], r[6].isoformat()] for r in con.execute('SELECT * FROM skier_day')}
            buckets = {t.isoformat(): n for t, n in con.execute('SELECT bucket,runs FROM swipe_second')}
            if facts or day != recorded or seconds != buckets:
                raise RuntimeError(f'Fact or rollup reconciliation failed on {node}')
            totals[node] = len(expected[node])
    return totals


def replay_test(ring, schema, ride):
    with connect(ring.owner(ride['event_id']), schema) as con:
        insert(con, [ride])
        saved = con.execute('SELECT ' + COLS + ' FROM swipe WHERE event_id=%s', (ride['event_id'],)).fetchone()
        if saved is None or canonical(saved) != ride:
            raise RuntimeError('Direct UUID lookup on the owner failed')
        try:
            insert(con, [dict(ride, skier_id=ride['skier_id'] + 1)])
        except psycopg.errors.CheckViolation as error:
            if 'eventId reused' not in str(error):
                raise
        else:
            raise AssertionError('Expected conflicting replay to be rejected')


def read_trials(ring, schema, rides):
    expected = defaultdict(Counter)
    for row in rides:
        expected[row['resort_id']][row['skier_id']] += row['vertical']

    def top(t):
        return sorted(t.items(), key=lambda kv: (-kv[1], kv[0]))[:100]

    labels = ('rawSerial', 'rollupSerial', 'rollupParallel')
    timings = {k: [] for k in labels}
    with ExitStack() as stack:
        conns = [stack.enter_context(connect(n, schema)) for n in ring.nodes]
        pool = stack.enter_context(ThreadPoolExecutor(len(conns)))

        def query(con):
            return con.execute(stmt, (resort, SEASON)).fetchall()

        for turn in range(11):
            resort = max(1, turn)
            for label in labels[turn % 3:] + labels[:turn % 3]:
                stmt = RAW if label == 'rawSerial' else ROLLUP
                start = perf_counter()
                partials = list(pool.map(query, conns)) if label == 'rollupParallel' else [query(c) for c in conns]
                combined = Counter()
                for partial in partials:
                    for skier, value in partial:
                        combined[skier] += value
                actual = top(combined)
                ms = 1000 * (perf_counter() - start)
                if actual != top(expected[resort]):
                    raise RuntimeError('Global leaderboard differs from fixture')
                if turn:
                    timings[label].append(ms)
    return {k: stats(v) for k, v in timings.items()}


def migrate(old, new, schema, events):
    # Call only while all readers and writers are quiesced. Old shards may be
    # retried after interruption; the immutable copies on the new node are idempotent.
    (target,) = set(new.nodes) - set(old.nodes)
    started = perf_counter()
    with connect(target, schema) as dest:
        for node in old.nodes:
            with connect(node, schema) as source:
                moving = []
                for record in source.execute('SELECT ' + COLS + ' FROM swipe ORDER BY event_id'):
                    row = canonical(record)
                    owner = new.owner(row['event_id'])
                    if owner != node:
                        if owner != target:
                            raise RuntimeError('Expansion reassigned a ride between old shards')
                        moving.append(row)
                for group in chunks(moving, 500):
                    ids = [r['event_id'] for r in group]
                    insert(dest, group)
                    copies = dest.execute('SELECT ' + COLS + ' FROM swipe WHERE event_id=ANY(%s::uuid[]) ORDER BY event_id', (ids,))
                    if [canonical(r) for r in copies] != group:
                        raise RuntimeError('Destination verification failed')
                if moving:
                    with source.transaction():
                        for group in chunks(moving, 500):
                            ids = [r['event_id'] for r in group]
                            cur = source.execute('DELETE FROM swipe WHERE event_id=ANY(%s::uuid[])', (ids,))
                            if cur.rowcount != len(group):
                                raise RuntimeError('Unexpected source row count')
                        # Assignment 3 maintains insert-time rollups. Rebuild surviving
                        # aggregates together with source deletion, including last_activity.
                        source.execute('TRUNCATE skier_day, swipe_second')
                        source.execute("""
                            INSERT INTO skier_day
                            SELECT skier_id, resort_id, season_id, day_id,
                                   count(*), sum(vertical), max(occurred_at)
                            FROM swipe GROUP BY 1,2,3,4
                        """)
                        source.execute("INSERT INTO swipe_second SELECT date_trunc('second',occurred_at),count(*) FROM swipe GROUP BY 1")
    seconds = perf_counter() - started
    counts = verify(new, schema, events)
    predicted = sum(old.owner(r['event_id']) != new.owner(r['event_id']) for r in events)
    moved = counts[target]
    if moved != predicted:
        raise RuntimeError('Observed movement differs from the planned ownership change')
    return dict(moved=moved, total=len(events), percent=round(100 * moved / len(events), 2),
                copyAndCleanupSeconds=round(seconds, 3), perShardAfter=counts,
                changedBetweenOldShards=0)


def main(args):
    ids = []
    version = ''
    for node in NODES:
        with connect(node) as con:
            recovery, identity, version, fsync, sync = con.execute("""
                SELECT pg_is_in_recovery(), system_identifier::text,
                       current_setting('server_version'), current_setting('fsync'),
                       current_setting('synchronous_commit')
                FROM pg_control_system()
            """).fetchone()
            if recovery or identity in ids or fsync != 'on' or sync != 'on':
                raise RuntimeError(f'Unexpected cluster settings on {node}: recovery={recovery}, duplicate cluster={identity in ids}, fsync={fsync}, synchronous_commit={sync}')
            ids.append(identity)
    seed = make_rides(args.seed, 1)
    writes = make_rides(args.rides, 2)
    events = seed + writes
    if len({e['event_id'] for e in events}) != len(events):
        raise ValueError('Fixture IDs must be unique')
    results = dict(postgres=version, platform=args.label, seed=len(seed), rides=len(writes),
                 virtualNodesPerShard=256, writerSessions=WRITERS, logicalReaders=READERS,
                 fsync='on', synchronousCommit='on', trials=[])
    configs = [(1, 1), (1, 500), (2, 500), (3, 500)]
    args.out.parent.mkdir(parents=True, exist_ok=True)
    for rep in range(args.repeats):
        order = configs.copy()
        random.Random(41 + rep).shuffle(order)
        for count, batch in order:
            ring = Ring(NODES[:count])
            schema = 'scale_' + uuid4().hex
            used_nodes = ring.nodes
            setup(used_nodes, schema)
            trial = mixed_trial(ring, schema, seed, writes, batch)
            replay_test(ring, schema, writes[0])
            trial['storedRows'] = verify(ring, schema, events)
            trial['repeat'] = rep + 1
            results['trials'].append(trial)
            print(f"Trial {rep + 1} | {count} shard(s) | batch {batch} | {trial['writesPerSecond']:,.0f} writes/s | {trial['readsPerSecond']:,.0f} reads/s | read p95 {trial['skierRead']['p95Ms']:.2f} ms", flush=True)
            if count == 2 and rep == args.repeats - 1:
                setup([NODES[2]], schema)
                expanded = Ring(NODES)
                used_nodes = expanded.nodes
                results['expansion'] = migrate(ring, expanded, schema, events)
                moved_event = next(r for r in writes if expanded.owner(r['event_id']) == NODES[2])
                replay_test(expanded, schema, moved_event)
                verify(expanded, schema, events)
                results['expansion']['replayVerifiedAfterMove'] = True
            if count == 3 and batch == 500:
                trial['leaderboard'] = read_trials(ring, schema, writes)
            for node in used_nodes:
                # Only this invocation's UUID-named schema on disposable instances.
                with connect(node) as con:
                    con.execute(sql.SQL('DROP SCHEMA {} CASCADE').format(sql.Identifier(schema)))
    results['status'] = 'passed'
    with args.out.open('x') as f:
        json.dump(results, f, indent=2)
        f.write('\n')
    x = results['expansion']
    print(f"PASS | 2 to 3 shards moved {x['moved']:,}/{x['total']:,} rides ({x['percent']}%) | {args.out}")

if __name__ == '__main__':
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--rides', type=int, default=100000)
    p.add_argument('--seed', type=int, default=20000)
    p.add_argument('--repeats', type=int, default=3)
    p.add_argument('--out', type=Path, default=ROOT / 'results/assignment3/db-scaling' / f"run-{datetime.now(timezone.utc):%Y%m%dT%H%M%S%fZ}.json")
    p.add_argument('--label', default='local Docker Compose')
    args = p.parse_args()
    if min(args.rides, args.seed) < 1000 or args.repeats < 1:
        p.error('Use at least 1,000 seed and measured rides and at least one repeat')
    if args.out.exists():
        p.error('Output already exists. Choose a fresh path.')
    main(args)
