"""Run one write-behind tuning trial on the local SkiTrak stack."""

import argparse
import json
import math
import os
import socket
import statistics
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path
from urllib.error import URLError
from urllib.request import urlopen

import pika

ROOT = Path(__file__).resolve().parents[1]
# Endpoints default to a single-host stack. Set these to the fleet's private
# addresses to drive tiers that live on separate EC2 instances.
BASE = os.environ.get("SKITRAK_BASE_URL", "http://127.0.0.1:18081/ski-servlet")
HOT = os.environ.get("SKITRAK_HOT_URL", "http://127.0.0.1:9090")
API = os.environ.get("SKITRAK_API_URL", "http://127.0.0.1:9091")
EVENTS = 15_000
READERS = WRITERS = 2


def get(url):
    with urlopen(url, timeout=5) as response:
        return json.load(response)


def save(path, data):
    path.write_text(json.dumps(data, indent=2) + "\n")


def container_value(container, variable):
    return subprocess.check_output(
        ["docker", "exec", container, "printenv", variable], text=True
    ).rstrip("\n")


def run(args):
    if not (ROOT / "client-part2/target/classes/LoadClient.class").is_file():
        raise SystemExit(
            "Build client-part2 and place this script in load-tests/ before running it."
        )
    with socket.socket() as sock:
        if sock.connect_ex(("127.0.0.1", 9091)) == 0:
            raise SystemExit(
                "Port 9091 is in use. Stop the foreground Python writer with Control-C, then retry."
            )
    get(BASE + "/health")
    get(HOT + "/health")
    env = os.environ.copy()
    broker = "deployment-rabbitmq-1"
    if not env.get("RABBITMQ_PASSWORD"):
        env["RABBITMQ_USER"] = container_value(broker, "RABBITMQ_DEFAULT_USER")
        env["RABBITMQ_PASSWORD"] = container_value(broker, "RABBITMQ_DEFAULT_PASS")
    if not env.get("DATABASE_URL"):
        env["DATABASE_URL"] = "host=127.0.0.1 port=5432 dbname=skitrak user=skitrak"
        env["PGPASSWORD"] = container_value("skitrak-a3-postgres-1", "POSTGRES_PASSWORD")

    stamp = datetime.now().strftime("%Y%m%d-%H%M%S-%f")
    out = ROOT / "results/assignment3/part2" / f"batch-{args.batch}-flush-{args.flush_ms}-{stamp}"
    out.mkdir(parents=True)
    print(f"Trial files: {out}", flush=True)
    config = {
        "batchSize": args.batch,
        "flushMs": args.flush_ms,
        "readers": READERS,
        "writers": WRITERS,
        "events": EVENTS,
        "warmupSwipes": 1500,
        "mainThreads": 32,
        "resorts": 10,
        "season": 2026,
        "day": args.day,
    }
    save(out / "config.json", config)
    env.update(
        BATCH_SIZE=str(args.batch),
        FLUSH_MS=str(args.flush_ms),
        AMQP_READERS=str(READERS),
        DB_WRITERS=str(WRITERS),
        API_HOST="127.0.0.1",
        API_PORT="9091",
        BATCH_LOG=str(out / "batches.jsonl"),
    )

    params = pika.ConnectionParameters(
        env.get("RABBITMQ_HOST", "127.0.0.1"),
        int(env.get("RABBITMQ_PORT", 5672)),
        env.get("RABBITMQ_VHOST", "/"),
        pika.PlainCredentials(env.get("RABBITMQ_USER", "skitrak"), env["RABBITMQ_PASSWORD"]),
    )
    with (
        pika.BlockingConnection(params) as connection,
        (out / "writer.log").open("w") as writer_log,
    ):
        channel = connection.channel()
        queue = "skitrak.analytics.v3"
        state = channel.queue_declare(queue, passive=True).method
        if state.consumer_count or state.message_count:
            raise SystemExit(
                "Another consumer or an existing backlog is present on the analytics queue. Check it before measuring."
            )
        process = subprocess.Popen(
            [sys.executable, str(ROOT / "consumer-v3/api.py")],
            env=env,
            stdout=writer_log,
            stderr=subprocess.STDOUT,
        )
        try:
            deadline = time.monotonic() + 30
            while time.monotonic() < deadline:
                if process.poll() is not None:
                    raise RuntimeError(f"Writer exited. See {out / 'writer.log'}")
                if channel.queue_declare(queue, passive=True).method.consumer_count == READERS:
                    try:
                        before = get(API + "/status")
                        break
                    except URLError:
                        pass
                time.sleep(0.2)
            else:
                raise RuntimeError(f"Writer did not become ready. See {out / 'writer.log'}")
            save(out / "before.json", before)
            cmd = [
                "java",
                f"-Dskitrak.totalSwipes={EVENTS}",
                "-Dskitrak.warmupSwipes=1500",
                f"-Dskitrak.consumerStatsUrl={HOT}/stats",
                f"-Dskitrak.analyticsStatusUrl={API}/status",
                "-cp",
                "target/classes",
                "LoadClient",
                BASE,
                "32",
                "10",
                "2026",
                str(args.day),
            ]
            print(
                f"Running {EVENTS:,} swipes with batch size {args.batch} and flush {args.flush_ms} ms.",
                flush=True,
            )
            with (out / "client.log").open("w") as client_log:
                result = subprocess.run(
                    cmd,
                    cwd=ROOT / "client-part2",
                    stdout=client_log,
                    stderr=subprocess.STDOUT,
                    check=False,
                )
            if result.returncode:
                tail = (out / "client.log").read_text().splitlines()[-6:]
                raise RuntimeError("Java client failed.\n" + "\n".join(tail))
            after = get(API + "/status")
            save(out / "after.json", after)
        finally:
            process.terminate()
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()

    lines = (out / "client.log").read_text().splitlines()
    metrics = json.loads(lines[lines.index("GET /metrics -> 200") + 1])
    save(out / "metrics.json", metrics)
    batches = [json.loads(line) for line in (out / "batches.jsonl").read_text().splitlines()]
    rows = [b["rows"] for b in batches]
    fresh = sum(b["fresh"] for b in batches)
    delta = after["persistedTotal"] - before["persistedTotal"]
    if (
        fresh != EVENTS
        or delta != EVENTS
        or metrics["persistedTotal"] != after["persistedTotal"]
        or sum(b["rejected"] for b in batches)
    ):
        raise RuntimeError(
            f"Count check failed: accepted workload {EVENTS}, batch-log fresh {fresh}, database increase {delta}."
        )
    if max(rows) > args.batch:
        raise RuntimeError("A logged batch exceeded the configured limit.")
    # Both clocks are on the Mac. Include HTTP ingest, queueing, and flushing up to the last DB write.
    started = datetime.fromisoformat(metrics["window"]["startTime"]).timestamp()
    seconds = max(b["at"] for b in batches) - started
    if seconds <= 0:
        raise RuntimeError("Check the client and writer clocks before interpreting throughput.")
    times = sorted(b["writeMs"] for b in batches)
    latencies = {f"p{p}": times[math.ceil(len(times) * p / 100) - 1] for p in (50, 95, 99)}
    summary = {
        "persistedBefore": before["persistedTotal"],
        "persistedAfter": after["persistedTotal"],
        "newSwipes": fresh,
        "committedBatches": len(batches),
        "meanRowsPerBatch": round(statistics.mean(rows), 2),
        "ingestStartToLastWriteSeconds": round(seconds, 4),
        "persistedSwipesPerSecond": round(fresh / seconds, 2),
        "successfulBatchWriteMs": latencies,
        "databaseRetries": after["retries"] - before["retries"],
    }
    save(out / "summary.json", summary)
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--batch", required=True, type=int, choices=[100, 500, 1000, 5000])
    parser.add_argument("--flush-ms", required=True, type=int, choices=[100, 500, 1000])
    parser.add_argument("--day", required=True, type=int)
    args = parser.parse_args()
    if args.day <= 0:
        parser.error("--day must be positive")
    run(args)
