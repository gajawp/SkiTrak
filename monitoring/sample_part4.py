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

from concurrent.futures import ThreadPoolExecutor

import psycopg
from psycopg.rows import dict_row

# Everything defaults to the single-host Docker stack, so an unconfigured run
# behaves exactly as before. Point these at private EC2 addresses to sample a
# fleet where each tier runs on its own instance.
PG = os.environ.get("SKITRAK_PG_CONTAINER", "skitrak-a3-postgres-1")
BROKER = os.environ.get("SKITRAK_BROKER_CONTAINER", "deployment-rabbitmq-1")
CONTAINERS = tuple(
    name.strip()
    for name in os.environ.get(
        "SKITRAK_CONTAINERS", f"{PG},{BROKER},skitrak-a3-ingest,skitrak-a3-leaderboard"
    ).split(",")
    if name.strip()
)
API = os.environ.get("SKITRAK_API_URL", "http://127.0.0.1:9091")
MGMT = os.environ.get("SKITRAK_RABBIT_MGMT_URL", "http://127.0.0.1:15672")
PG_HOST = os.environ.get("SKITRAK_PG_HOST", "127.0.0.1")
PG_PORT = int(os.environ.get("SKITRAK_PG_PORT", "5432"))
BASE_HEALTH = (
    os.environ.get("SKITRAK_BASE_URL", "http://127.0.0.1:18081/ski-servlet") + "/health"
)
HOT_HEALTH = os.environ.get("SKITRAK_HOT_URL", "http://127.0.0.1:9090") + "/health"
# docker: local `docker stats`. ssh: read /proc on each fleet host. none: skip CPU.
CPU_MODE = os.environ.get("SKITRAK_CPU_MODE", "docker")
SSH_KEY = os.environ.get("SKITRAK_SSH_KEY", "")
# "ingest=ec2-user@10.0.0.1,broker=ec2-user@10.0.0.2,data=ec2-user@10.0.0.3"
SSH_HOSTS = os.environ.get("SKITRAK_SSH_HOSTS", "")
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
    items = get(MGMT + "/api/queues/%2F", auth)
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


def secret(env_name, container, variable):
    """Prefer an explicit environment value; fall back to the local container."""
    value = os.getenv(env_name)
    if value:
        return value
    if CPU_MODE != "docker":
        raise RuntimeError(
            f"Set {env_name} in the environment: it cannot be read from a container "
            f"when SKITRAK_CPU_MODE={CPU_MODE}."
        )
    return docker("exec", container, "printenv", variable)


def ssh_targets():
    targets = {}
    for part in SSH_HOSTS.split(","):
        part = part.strip()
        if not part:
            continue
        label, separator, target = part.partition("=")
        if not separator or not target.strip():
            raise RuntimeError(
                f"SKITRAK_SSH_HOSTS entries look like label=user@host; got {part!r}"
            )
        targets[label.strip()] = target.strip()
    return targets


def ssh_probe(target):
    cmd = [
        "ssh", "-o", "BatchMode=yes", "-o", "StrictHostKeyChecking=accept-new",
        "-o", "ConnectTimeout=5",
    ]
    if SSH_KEY:
        cmd += ["-i", SSH_KEY]
    cmd += [target, "head -1 /proc/stat; grep -E '^Mem(Total|Available):' /proc/meminfo"]
    return subprocess.check_output(cmd, text=True, timeout=20)


def parse_probe(text):
    cpu = total_kb = available_kb = None
    for line in text.splitlines():
        if line.startswith("cpu "):
            fields = [int(v) for v in line.split()[1:]]
            # user nice system idle iowait ...; idle time is idle plus iowait.
            idle = fields[3] + (fields[4] if len(fields) > 4 else 0)
            cpu = (sum(fields), idle)
        elif line.startswith("MemTotal:"):
            total_kb = int(line.split()[1])
        elif line.startswith("MemAvailable:"):
            available_kb = int(line.split()[1])
    if cpu is None or total_kb is None or available_kb is None:
        raise RuntimeError("A fleet host returned unexpected /proc output")
    return cpu, total_kb, available_kb


# /proc/stat counters are cumulative, so CPU percent is the delta between samples.
PREVIOUS_CPU = {}


def ssh_stats():
    targets = ssh_targets()
    if not targets:
        raise RuntimeError("SKITRAK_CPU_MODE=ssh requires SKITRAK_SSH_HOSTS.")
    stats = {}
    with ThreadPoolExecutor(max_workers=len(targets)) as pool:
        probes = {label: pool.submit(ssh_probe, t) for label, t in targets.items()}
        for label, future in probes.items():
            cpu, total_kb, available_kb = parse_probe(future.result())
            previous = PREVIOUS_CPU.get(label)
            PREVIOUS_CPU[label] = cpu
            span = cpu[0] - previous[0] if previous else 0
            busy = (span - (cpu[1] - previous[1])) if previous else 0
            stats[label] = {
                "cpu_percent": round(100 * busy / span, 2) if span > 0 else 0.0,
                # Same shape as `docker stats` so the summary's parser is unchanged.
                "memory": f"{(total_kb - available_kb) / 1024:.1f}MiB"
                f" / {total_kb / 1048576:.3f}GiB",
                "block_io": "n/a",
            }
    return stats


def host_stats():
    if CPU_MODE == "none":
        return {}
    if CPU_MODE == "ssh":
        return ssh_stats()
    if CPU_MODE != "docker":
        raise RuntimeError(f"Unknown SKITRAK_CPU_MODE: {CPU_MODE!r}")
    return container_stats()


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
    containers = host_stats()
    if CPU_MODE == "docker":
        disk = docker("exec", PG, "df", "-Pk", "/var/lib/postgresql/data")
        volume_free = int(disk.splitlines()[-1].split()[3]) * 1024
    else:
        # df lives on the database host; sample it there rather than from here.
        volume_free = None
    return {
        "at": start,
        "end": time.time(),
        "db": sql,
        "queues": depths,
        "writer": writer,
        "containers": containers,
        "db_volume_available_bytes": volume_free,
    }


def one_line(item):
    q = item["queues"]
    analytics = q["skitrak.analytics.v3"]
    hot = sum(
        q[f"resort.{i}"][k]
        for i in range(1, 11)
        for k in ("messages_ready", "messages_unacknowledged")
    )
    pg = item["containers"].get(PG, {"cpu_percent": "n/a", "memory": "n/a"})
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
    for url in (BASE_HEALTH, HOT_HEALTH):
        if get(url).get("status") != "UP":
            raise RuntimeError(f"Service is starting or unavailable: {url}")
    user = secret("RABBITMQ_USER", BROKER, "RABBITMQ_DEFAULT_USER")
    password = secret("RABBITMQ_PASSWORD", BROKER, "RABBITMQ_DEFAULT_PASS")
    auth = base64.b64encode(f"{user}:{password}".encode()).decode()
    with (
        psycopg.connect(
            host=PG_HOST,
            port=PG_PORT,
            dbname="skitrak",
            user="skitrak",
            password=secret("PGPASSWORD", PG, "POSTGRES_PASSWORD"),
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
