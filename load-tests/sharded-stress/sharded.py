"""Analytics writer and global read views for the isolated Part 4 experiment."""
import json
import os
import sys
import time
from collections import defaultdict
from contextlib import ExitStack
from pathlib import Path
from threading import Lock

import psycopg
from psycopg import sql
from psycopg.conninfo import make_conninfo
from psycopg_pool import ConnectionPool

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
sys.path[:0] = [str(ROOT / 'consumer-v3'), str(HERE.parent / 'db-scaling')]
from api import Server
from ring import Ring
from worker import Writer, start

NODES = ('shard-a', 'shard-b', 'shard-c')
TABLES = ('swipe', 'skier_day', 'swipe_second')


def dsn(node):
    return make_conninfo(host='127.0.0.1', dbname='postgres', user='postgres',
                         port=os.environ['SCALING_PORT_' + node[-1].upper()],
                         password=os.environ['SCALING_PASSWORD'], connect_timeout=5)


def initialize(nodes):
    ids = set()
    for node in nodes:
        with psycopg.connect(dsn(node), autocommit=True) as db:
            identifier, used = db.execute(
                "SELECT system_identifier, to_regclass('public.swipe') FROM pg_control_system()"
            ).fetchone()
            if used or identifier in ids:
                raise RuntimeError('Expected distinct, fresh experiment databases')
            ids.add(identifier)
            db.execute((ROOT / 'database/schema.sql').read_text())
            db.execute((ROOT / 'database/monitoring.sql').read_text())
    if len(nodes) == 1:
        return
    with psycopg.connect(dsn(nodes[0])) as db:
        db.execute('CREATE EXTENSION postgres_fdw')
        db.execute('CREATE SCHEMA global_reads')
        schemas = ['public']
        for idx, node in enumerate(nodes[1:], 1):
            schema = 'remote_' + str(idx)
            ident = sql.Identifier(schema)
            db.execute(sql.SQL('CREATE SCHEMA {}').format(ident))
            host = os.environ.get('E2E_FDW_HOST_' + node[-1].upper(), node)
            port = os.environ.get('E2E_FDW_PORT_' + node[-1].upper(), '5432')
            db.execute(sql.SQL("CREATE SERVER {} FOREIGN DATA WRAPPER postgres_fdw OPTIONS "
                               "(host {}, port {}, dbname 'postgres', fetch_size '10000')").format(
                                   ident, sql.Literal(host), sql.Literal(port)))
            db.execute(sql.SQL("CREATE USER MAPPING FOR CURRENT_USER SERVER {} OPTIONS "
                               "(user 'postgres', password {})").format(
                                   ident, sql.Literal(os.environ['SCALING_PASSWORD'])))
            db.execute(sql.SQL("IMPORT FOREIGN SCHEMA public LIMIT TO (swipe,skier_day,swipe_second) "
                               "FROM SERVER {} INTO {}").format(ident, ident))
            schemas.append(schema)
        for table in TABLES:
            union = ' UNION ALL '.join(f'SELECT * FROM {schema}.{table}' for schema in schemas)
            select = union
            if table == 'skier_day':
                select = ('SELECT skier_id,resort_id,season_id,day_id,sum(runs)::bigint AS runs,'
                          'sum(vertical)::bigint AS vertical,max(last_activity) AS last_activity '
                          f'FROM ({union}) AS parts GROUP BY 1,2,3,4')
            if table == 'swipe_second':
                select = f'SELECT bucket,sum(runs)::bigint AS runs FROM ({union}) AS parts GROUP BY bucket'
            db.execute(f'CREATE VIEW global_reads.{table} AS {select}')

class RoutedWriter:
    def __init__(self, writers, logfile):
        self.writers = writers
        self.ring = Ring(tuple(writers))
        self.lock = Lock()
        self.log = logfile
        self.counters = dict(fresh=0, committedBatches=0, deadLetters=0)

    def status(self):
        states = [w.status() for w in self.writers.values()]
        with self.lock:
            return dict(self.counters, retries=sum(s['retries'] for s in states),
                        circuit='open' if any(s['circuit'] == 'open' for s in states) else 'closed',
                        writePool={n: s['writePool'] for n, s in zip(self.writers, states)})

    def write(self, batch):
        then = time.monotonic()
        groups = defaultdict(list)
        for tag, key, body in batch:
            try:
                owner = self.ring.owner(json.loads(body)['eventId'])
            except (KeyError, TypeError, ValueError, UnicodeError, AttributeError):
                # The ordinary worker records the validation reason and dead-letters bad input.
                owner = self.ring.nodes[0]
            groups[owner].append((tag, key, body))
        fresh = 0
        rejected = {}
        # Two logical writers total, as in Part 4. Each commits its shard portions
        # sequentially. Original AMQP deliveries are ACKed after all portions return.
        for node, records in groups.items():
            inserted, bad = self.writers[node].write_result(records)
            fresh += inserted
            rejected.update(bad)
        with self.lock:
            self.counters['fresh'] += fresh
            self.counters['committedBatches'] += 1
            self.log.write(json.dumps(dict(at=time.time(), rows=len(batch), fresh=fresh,
                rejected=len(rejected), writeMs=round((time.monotonic() - then) * 1000, 3))) + '\n')
        return rejected


def serve(nodes):
    with ExitStack() as resources:
        def pool(node, size, path='public'):
            return resources.enter_context(ConnectionPool(dsn(node), min_size=0, max_size=size,
                timeout=5, kwargs={'options': f'-c search_path={path},pg_catalog -c timezone=UTC -c statement_timeout=30000'}))
        if len(nodes) == 1:
            writer = Writer(pool(nodes[0], 2))
            read_path = 'public'
        else:
            workers = {n: Writer(pool(n, 2), log_batches=False) for n in nodes}
            writer = RoutedWriter(workers, resources.enter_context(open(os.environ['BATCH_LOG'], 'x', buffering=1)))
            read_path = 'global_reads'
        start(writer)
        Server(('127.0.0.1', int(os.environ['API_PORT'])), pool(nodes[0], 4, read_path), writer).serve_forever()

if __name__ == '__main__':
    serve(NODES[:int(os.environ['E2E_SHARDS'])])
