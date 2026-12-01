"""Sample the local SkiTrak Docker stack into JSONL for Part 4 load tests."""

import argparse
import base64
import json
import os
import subprocess
import time
from datetime import UTC, datetime
from pathlib import Path
from urllib.request import Request, urlopen

import psycopg
from psycopg.rows import dict_row

PG = "skitrak-a3-postgres-1"
BROKER = "deployment-rabbitmq-1"
CONTAINERS = (PG, BROKER, "skitrak-a3-ingest", "skitrak-a3-leaderboard")
API = "http://127.0.0.1:9091"
SQL = """
SELECT extract(epoch FROM clock_timestamp())::float8 AS at, d.blks_hit, d.blks_read,
       d.blk_read_time AS block_read_ms, d.blk_write_time AS block_write_ms, d.temp_bytes,
       pg_database_size(d.datid) AS db_bytes,
       (SELECT coalesce(sum(calls), 0)::bigint FROM pg_stat_statements
        WHERE dbid=d.datid) AS statement_calls,
       (SELECT count(*) FROM pg_stat_activity WHERE datid=d.datid AND pid<>pg_backend_pid()
        AND backend_type='client backend') AS client_connections,
       (SELECT count(*) FROM pg_stat_activity WHERE datid=d.datid AND pid<>pg_backend_pid()
        AND backend_type='client backend' AND state='active') AS active_clients,
       (SELECT count(*) FROM pg_stat_activity WHERE datid=d.datid AND wait_event_type='Lock')
          AS lock_waiters,
       (SELECT coalesce(max(extract(epoch FROM clock_timestamp()-l.waitstart)*1000),0)::float8
        FROM pg_locks l JOIN pg_stat_activity a USING (pid) WHERE NOT l.granted AND a.datid=d.datid)
          AS oldest_lock_wait_ms
FROM pg_stat_database d WHERE d.datname=current_database()
"""


def docker(*args):
    return subprocess.check_output(["docker", *args], text=True, timeout=15).strip()


def get(url, auth=None):
    headers = {"Authorization": "Basic " + auth} if auth else {}
    with urlopen(Request(url, headers=headers), timeout=6) as response:
        return json.load(response)


def queues(auth):
    items = get("http://127.0.0.1:15672/api/queues/%2F", auth)
    by_name = {q["name"]: q for q in items}
    names = [
        "skitrak.analytics.v3",
        "skitrak.analytics.v3.dead",
        *(f"resort.{i}" for i in range(1, 11)),
    ]
    return {
        name: {
            key: int(by_name[name][key])
            for key in ("messages_ready", "messages_unacknowledged", "consumers")
        }
        for name in names
    }


def container_stats():
    rows = docker("stats", "--no-stream", "--format", "{{json .}}", *CONTAINERS)
    stats = {}
    for line in rows.splitlines():
        d = json.loads(line)
        stats[d["Name"]] = {
            "cpu_percent": float(d["CPUPerc"].removesuffix("%")),
            "memory": d["MemUsage"],
            "block_io": d["BlockIO"],
        }
    if set(CONTAINERS) - stats.keys():
        raise RuntimeError(f"Missing Docker stats for {sorted(set(CONTAINERS) - stats.keys())}")
    return stats


def sample(conn, auth, previous):
    start = time.time()
    sql = conn.execute(SQL).fetchone()
    if previous:
        seconds = sql["at"] - previous["at"]
        calls = sql["statement_calls"] - previous["statement_calls"]
        if seconds > 0 and calls >= 0:
            sql["statements_per_sec"] = round(calls / seconds, 2)
        hits = sql["blks_hit"] - previous["blks_hit"]
        reads = sql["blks_read"] - previous["blks_read"]
        if min(hits, reads) >= 0 and hits + reads:
            sql["interval_buffer_hit_pct"] = round(100 * hits / (hits + reads), 3)
    depths = queues(auth)
    writer = get(API + "/status")
    if "writePool" not in writer:
        raise RuntimeError(
            "Port 9091 is serving reads only. The load test needs the analytics writer."
        )
    containers = container_stats()
    disk = docker("exec", PG, "df", "-Pk", "/var/lib/postgresql/data")
    return {
        "at": start,
        "end": time.time(),
        "db": sql,
        "queues": depths,
        "writer": writer,
        "containers": containers,
        "db_volume_available_bytes": int(disk.splitlines()[-1].split()[3]) * 1024,
    }


def one_line(item):
    q = item["queues"]
    analytics = q["skitrak.analytics.v3"]
    hot = sum(
        q[f"resort.{i}"][k]
        for i in range(1, 11)
        for k in ("messages_ready", "messages_unacknowledged")
    )
    pg = item["containers"][PG]
    qps = item["db"].get("statements_per_sec", "pending")
    return (
        f"PG {item['writer']['persistedTotal']:,} rides | analytics "
        f"{analytics['messages_ready']} ready + {analytics['messages_unacknowledged']} unacked | "
        f"resort queues {hot} | DB CPU {pg['cpu_percent']}% | DB memory {pg['memory']} | "
        f"SQL/s {qps}"
    )


def run(args):
    path = (
        args.out
        or Path("results/assignment3/part4")
        / f"monitor-{datetime.now(UTC):%Y%m%dT%H%M%S-%fZ}.jsonl"
    )
    path.parent.mkdir(parents=True, exist_ok=True)
    print(f"Evidence: {path}", flush=True)
    for url in ("http://127.0.0.1:18081/ski-servlet/health", "http://127.0.0.1:9090/health"):
        if get(url).get("status") != "UP":
            raise RuntimeError(f"Service is starting or unavailable: {url}")
    user = docker("exec", BROKER, "printenv", "RABBITMQ_DEFAULT_USER")
    password = docker("exec", BROKER, "printenv", "RABBITMQ_DEFAULT_PASS")
    auth = base64.b64encode(f"{user}:{password}".encode()).decode()
    with (
        psycopg.connect(
            host="127.0.0.1",
            port=5432,
            dbname="skitrak",
            user="skitrak",
            password=os.getenv("PGPASSWORD") or docker("exec", PG, "printenv", "POSTGRES_PASSWORD"),
            autocommit=True,
            connect_timeout=5,
            application_name="skitrak-part4-monitor",
            row_factory=dict_row,
        ) as conn,
        path.open("x", buffering=1) as output,
    ):
        previous = None
        n = 0
        while args.samples == 0 or n < args.samples:
            started = time.monotonic()
            try:
                item = sample(conn, auth, previous)
            except Exception as exc:
                output.write(json.dumps({"at": time.time(), "sampleError": str(exc)}) + "\n")
                raise
            output.write(json.dumps(item) + "\n")
            n += 1
            print(f"Sample {n} | {one_line(item)}", flush=True)
            previous = item["db"]
            if args.samples == 0 or n < args.samples:
                time.sleep(max(0, args.interval - (time.monotonic() - started)))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--samples", type=int, default=3, help="0 samples continuously until stopped"
    )
    parser.add_argument("--interval", type=float, default=5, help="seconds between sample starts")
    parser.add_argument("--out", type=Path)
    args = parser.parse_args()
    if args.samples < 0 or not 1 <= args.interval <= 3600:
        parser.error("Use a non-negative sample count and an interval from 1 to 3600 seconds.")
    try:
        run(args)
    except KeyboardInterrupt:
        print("Monitor stopped.")
