"""Run a Part 4 baseline, stress or endurance test with the existing Java client, analytics writer and sampler."""

import argparse
import base64
import json
import math
import os
import socket
import subprocess
import sys
import time
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path
from urllib.error import URLError

import pika
import psycopg
from psycopg.rows import dict_row
from run_batch_trial import API, BASE, HOT, ROOT, get, save

sys.path.insert(0, str(ROOT / "monitoring"))
import sample_part4 as monitor

ANALYTICS = "skitrak.analytics.v3"
INTERVAL = 5


@contextmanager
def process(cmd, log, **kwargs):
    with log.open("x") as stream:
        child = subprocess.Popen(cmd, stdout=stream, stderr=subprocess.STDOUT, **kwargs)
        try:
            yield child
        finally:
            if child.poll() is None:
                child.terminate()
                try:
                    child.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    child.kill()
                    child.wait()


def depths(sample):
    queues = sample["queues"]

    def depth(name):
        return queues[name]["messages_ready"] + queues[name]["messages_unacknowledged"]

    return depth(ANALYTICS), sum(depth(f"resort.{i}") for i in range(1, 11))


def capture(db, auth, stream, samples, writer_pid=None):
    sample = monitor.sample(db, auth, samples[-1]["db"] if samples else None)
    if writer_pid is not None:
        rss = subprocess.check_output(
            ["ps", "-o", "rss=", "-p", str(writer_pid)], text=True, timeout=5
        )
        sample["writerRssMiB"] = round(int(rss.strip()) / 1024, 2)
    stream.write(json.dumps(sample) + "\n")
    samples.append(sample)
    print(monitor.one_line(sample), flush=True)
    return sample


def boundary_sample(db, auth, stream, samples, writer_pid=None):
    # The management API can list a freshly bound queue one refresh before its counters.
    deadline = time.monotonic() + 45
    while True:
        try:
            return capture(db, auth, stream, samples, writer_pid)
        except (KeyError, OSError, subprocess.SubprocessError) as exc:
            if time.monotonic() >= deadline:
                raise RuntimeError(f"Unable to read complete monitoring counters: {exc}") from exc
            time.sleep(1)


def wait_for_writer(proc, params):
    until = time.monotonic() + 40
    with pika.BlockingConnection(params) as conn:
        channel = conn.channel()
        while time.monotonic() < until:
            if proc.poll() is not None:
                raise RuntimeError("Writer exited at startup. See writer.log.")
            state = channel.queue_declare(ANALYTICS, passive=True).method
            if state.consumer_count == 2:
                try:
                    if get(API + "/status").get("circuit") == "closed":
                        return
                except URLError:
                    pass
            time.sleep(0.3)
    raise RuntimeError("Writer did not become ready. See writer.log.")


def memory_bytes(sample, container=monitor.PG):
    usage = sample["containers"][container]["memory"].split("/")[0].strip()
    for i, unit in enumerate(("B", "KiB", "MiB", "GiB", "TiB")):
        if usage.endswith(unit) and (i or not usage.endswith("iB")):
            return float(usage[: -len(unit)]) * 1024**i
    raise ValueError(f"Unexpected Docker memory unit: {usage}")


def write_intervals(batches, start, seconds):
    """Ten equal time windows from the start of ingest through the last commit."""
    width = seconds / 10
    groups = [[] for _ in range(10)]
    for batch in batches:
        elapsed = batch["at"] - start
        if elapsed < 0:
            raise ValueError(
                "Batch timestamp precedes the client start. Check the clock and run log."
            )
        index = min(int(elapsed / width), len(groups) - 1)
        groups[index].append(batch)
    intervals = []
    for i, group in enumerate(groups):
        timings = sorted(batch["writeMs"] for batch in group)
        rides = sum(batch["fresh"] for batch in group)
        intervals.append(
            {
                "fromSeconds": round(i * width, 3),
                "toSeconds": round((i + 1) * width, 3),
                "rides": rides,
                "batchCount": len(group),
                "persistedSwipesPerSecond": round(rides / width, 2),
                "p95BatchWriteMs": timings[math.ceil(0.95 * len(timings)) - 1] if timings else None,
            }
        )
    return intervals


def summarize(out, samples, events, hot_before, hot_after, target_rate=0):
    lines = (out / "client.log").read_text().splitlines()
    if "GET /metrics -> 200" in lines:
        metrics = json.loads(lines[lines.index("GET /metrics -> 200") + 1])
        save(out / "metrics.json", metrics)
    elif target_rate and any(s.startswith("Metrics query failed:") for s in lines):
        metrics = None
    else:
        raise RuntimeError("Missing final metrics in client.log")
    batches = [json.loads(s) for s in (out / "batches.jsonl").read_text().splitlines()]
    before, after = (s["writer"] for s in (samples[0], samples[-1]))
    fresh = sum(b["fresh"] for b in batches)
    if not (
        after["persistedTotal"] - before["persistedTotal"]
        == fresh
        == hot_after - hot_before
        == events
        and (metrics is None or metrics["persistedTotal"] == after["persistedTotal"])
        and before["deadLetters"] == after["deadLetters"]
        and all(b["rows"] <= 500 and b["rejected"] == 0 for b in batches)
    ):
        raise RuntimeError(
            "Ride totals, batch sizes or dead letters failed reconciliation. See run files."
        )
    if target_rate:
        start = (
            int(next(s.split(":")[1] for s in lines if s.startswith("Ingest start epoch ms:")))
            / 1000
        )
    else:
        start = datetime.fromisoformat(metrics["window"]["startTime"]).timestamp()
    ingest_seconds = float(
        next(s.split(":")[1].split()[0] for s in lines if s.startswith("Ingest runtime:"))
    )
    last_write = max(b["at"] for b in batches)
    seconds = last_write - start
    if seconds <= 0 or not any(start <= s["at"] <= start + ingest_seconds for s in samples):
        raise RuntimeError(
            "Missing in-load monitoring samples or inconsistent clocks. See run files."
        )
    latencies = sorted(b["writeMs"] for b in batches)
    analytics_peak, resort_peak = map(max, zip(*(depths(s) for s in samples), strict=True))
    summary = {
        "events": events,
        "persistedBefore": before["persistedTotal"],
        "persistedAfter": after["persistedTotal"],
        "hotBefore": hot_before,
        "hotAfter": hot_after,
        "ingestStartEpoch": start,
        "ingestSeconds": ingest_seconds,
        "lastWriteEpoch": last_write,
        "ingestToLastWriteSeconds": round(seconds, 3),
        "persistedSwipesPerSecond": round(events / seconds, 2),
        "committedBatches": len(batches),
        "writeIntervals": write_intervals(batches, start, seconds),
        "successfulBatchWriteMs": {
            f"p{p}": latencies[math.ceil(len(latencies) * p / 100) - 1] for p in (50, 95, 99)
        },
        "databaseRetries": after["retries"] - before["retries"],
        "newDeadLetters": after["deadLetters"] - before["deadLetters"],
        "samples": len(samples),
        "missedSamples": sum(
            '"sampleError"' in line for line in (out / "monitor.jsonl").read_text().splitlines()
        ),
        "peakSampledAnalyticsDepth": analytics_peak,
        "peakSampledResortDepth": resort_peak,
        "finalQueueDepths": dict(zip(("analytics", "resorts"), depths(samples[-1]), strict=True)),
        "peakSampledDbCpuPercent": max(s["containers"][monitor.PG]["cpu_percent"] for s in samples),
        "peakSampledDbMemoryMiB": round(max(map(memory_bytes, samples)) / 2**20, 2),
        "swipesInMetricsWindow": sum(s["runs"] for s in metrics["swipesPerSecond"])
        if metrics
        else None,
    }
    if target_rate:
        total_rate = events / seconds

        def trend(values):
            return {"start": values[0], "min": min(values), "peak": max(values), "end": values[-1]}

        pools = {}
        for pool_name in ("readPool", "writePool"):
            states = [s["writer"][pool_name] for s in samples]
            pools[pool_name] = {
                "limit": states[0]["pool_max"],
                "size": trend([pool["pool_size"] for pool in states]),
                "maxSampledWaiting": max(pool["requests_waiting"] for pool in states),
                "checkoutErrors": states[-1].get("requests_errors", 0)
                - states[0].get("requests_errors", 0),
            }
        summary["endurance"] = {
            "plannedSeconds": events / target_rate,
            "targetSwipesPerSecond": target_rate,
            "acceptedSwipesPerSecond": round(events / ingest_seconds, 2),
            "persistedPercentOfTarget": round(100 * total_rate / target_rate, 2),
            "httpRetries": int(
                next(s.split(":")[1] for s in lines if s.startswith("Retry attempts:"))
            ),
            "writerRssMiB": trend([s["writerRssMiB"] for s in samples]),
            "containerMemoryMiB": {
                c: trend([round(memory_bytes(s, c) / 2**20, 2) for s in samples])
                for c in monitor.CONTAINERS
            },
            "databaseVolumeFreeGiB": trend(
                [round(s["db_volume_available_bytes"] / 2**30, 3) for s in samples]
            ),
            "dbSizeMiB": trend([round(s["db"]["db_bytes"] / 2**20, 2) for s in samples]),
            "pools": pools,
            "metricsHttp200": metrics is not None,
        }
    save(out / "summary.json", summary)
    print(json.dumps(summary, indent=2), flush=True)
    return summary


def plot(out, samples, summary):
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    fig, axes = plt.subplots(2, 1, figsize=(8, 5), sharex=True, layout="constrained")
    times = [s["at"] - summary["ingestStartEpoch"] for s in samples]
    for i, (ax, title, color) in enumerate(
        zip(
            axes,
            ("PostgreSQL writer queue", "Ten resort queues combined"),
            ("#11675F", "#335486"),
            strict=True,
        )
    ):
        ax.plot(times, [depths(s)[i] for s in samples], marker=".", color=color)
        ax.axvline(
            summary["ingestSeconds"], color="#646464", ls="--", lw=1, label="HTTP ingest ended"
        )
        ax.set_title(title, loc="left", fontsize=11)
        ax.set_ylabel("Messages")
        ax.set_ylim(bottom=0, top=max(1, ax.get_ylim()[1]))
        ax.grid(axis="y", alpha=0.2)
    axes[0].legend(loc="upper right", fontsize=8)
    axes[1].set_xlabel("Seconds since first ingest phase began")
    fig.suptitle(
        f"Queue depth during {summary['events']:,} swipes and drain\nReady + unacknowledged messages",
        fontsize=13,
    )
    fig.savefig(out / "queue-depth.png", dpi=175)
    plt.close(fig)
    intervals = summary.get("writeIntervals", [])
    if intervals:
        fig, axes = plt.subplots(2, 1, figsize=(8, 5), sharex=True, layout="constrained")
        edges = [point["fromSeconds"] for point in intervals] + [intervals[-1]["toSeconds"]]
        series = (
            ("persistedSwipesPerSecond", "Persisted swipes/s", "#11675F"),
            ("p95BatchWriteMs", "p95 batch write (ms)", "#335486"),
        )
        for ax, (key, label, color) in zip(axes, series, strict=True):
            values = [point[key] if point[key] is not None else math.nan for point in intervals]
            ax.stairs(values, edges, baseline=None, color=color, linewidth=2)
            ax.set_ylabel(label)
            ax.set_ylim(bottom=0)
            ax.grid(axis="y", alpha=0.2)
        axes[1].set_xlabel("Seconds from start of ingest to last database write")
        fig.suptitle(f"Database writes over {summary['events']:,} swipes")
        fig.savefig(out / "write-performance.png", dpi=175)
        plt.close(fig)


def run(events=500_000, day=31, *, name="baseline", target_rate=0):
    import shutil

    if (
        not shutil.which("java")
        or not (ROOT / "client-part2/target/classes/LoadClient.class").is_file()
    ):
        raise SystemExit("Build the Java client before starting this run.")
    if target_rate and not (ROOT / "client-part2/target/classes/PacedLoadClient.class").is_file():
        raise SystemExit("Compile client-part2 before starting the endurance run.")
    if not (ROOT / "consumer-v3/api.py").is_file():
        raise SystemExit("Place this script in the project's load-tests folder.")
    with socket.socket() as sock:
        if sock.connect_ex(("127.0.0.1", 9091)) == 0:
            raise SystemExit(
                "Port 9091 is in use. Stop the foreground analytics writer with Control-C."
            )
    for base in (HOT, BASE):
        if get(base + "/health").get("status") != "UP":
            raise SystemExit(f"Service unavailable at {base}")
    env = os.environ.copy()
    if not env.get("RABBITMQ_PASSWORD"):
        env["RABBITMQ_USER"] = monitor.docker(
            "exec", monitor.BROKER, "printenv", "RABBITMQ_DEFAULT_USER"
        )
        env["RABBITMQ_PASSWORD"] = monitor.docker(
            "exec", monitor.BROKER, "printenv", "RABBITMQ_DEFAULT_PASS"
        )
    if not env.get("DATABASE_URL"):
        env["DATABASE_URL"] = "host=127.0.0.1 port=5432 dbname=skitrak user=skitrak"
        env["PGPASSWORD"] = monitor.docker("exec", monitor.PG, "printenv", "POSTGRES_PASSWORD")
    user, password = env.get("RABBITMQ_USER", "skitrak"), env["RABBITMQ_PASSWORD"]
    params = pika.ConnectionParameters(
        env.get("RABBITMQ_HOST", "127.0.0.1"),
        int(env.get("RABBITMQ_PORT", 5672)),
        "/",
        pika.PlainCredentials(user, password),
    )
    with pika.BlockingConnection(params) as conn:
        state = conn.channel().queue_declare(ANALYTICS, passive=True).method
        if state.consumer_count or state.message_count:
            raise SystemExit(
                "Analytics queue still has a consumer or ready messages. Check the previous writer before starting."
            )
    auth = base64.b64encode(f"{user}:{password}".encode()).decode()
    out = ROOT / "results/assignment3/part4" / f"{name}-{datetime.now(UTC):%Y%m%dT%H%M%S-%fZ}"
    out.mkdir(parents=True, exist_ok=False)
    print(f"Evidence: {out}", flush=True)
    warmup = 0 if target_rate else min(32000, events // 10)
    save(
        out / "config.json",
        {
            "profile": name,
            "events": events,
            "warmup": warmup,
            "targetRate": target_rate,
            "threads": 32,
            "resorts": 10,
            "season": 2026,
            "day": day,
            "batch": 500,
            "flushMs": 100,
            "amqpReaders": 2,
            "dbWriters": 2,
            "sampleIntervalSeconds": INTERVAL,
        },
    )
    env.update(
        BATCH_SIZE="500",
        FLUSH_MS="100",
        AMQP_READERS="2",
        DB_WRITERS="2",
        API_PORT="9091",
        API_HOST="127.0.0.1",
        BATCH_LOG=str(out / "batches.jsonl"),
    )
    samples = []
    with process(
        [sys.executable, str(ROOT / "consumer-v3/api.py")], out / "writer.log", env=env
    ) as writer:
        wait_for_writer(writer, params)
        writer_pid = writer.pid if target_rate else None
        options = {"password": env["PGPASSWORD"]} if env.get("PGPASSWORD") else {}
        with (
            psycopg.connect(
                env["DATABASE_URL"],
                **options,
                autocommit=True,
                row_factory=dict_row,
                application_name="skitrak-part4-monitor",
                connect_timeout=5,
            ) as db,
            (out / "monitor.jsonl").open("x", buffering=1) as stream,
        ):
            first = boundary_sample(db, auth, stream, samples, writer_pid)
            if any(depths(first)):
                raise RuntimeError("Processing queues are not idle. No swipes were sent.")
            hot_before = get(HOT + "/stats")["uniqueSwipesProcessed"]
            cmd = [
                "java",
                f"-Dskitrak.totalSwipes={events}",
                f"-Dskitrak.targetRate={target_rate}",
                f"-Dskitrak.warmupSwipes={warmup}",
                "-Dskitrak.drainTimeoutSeconds=3600",
                f"-Dskitrak.consumerStatsUrl={HOT}/stats",
                f"-Dskitrak.analyticsStatusUrl={API}/status",
                "-cp",
                "target/classes",
                "PacedLoadClient" if target_rate else "LoadClient",
                BASE,
                "32",
                "10",
                "2026",
                str(day),
            ]
            print(
                f"Sending {events:,} swipes on ski day {day} (including {warmup:,} warmup).",
                flush=True,
            )
            with process(cmd, out / "client.log", cwd=ROOT / "client-part2", env=env) as client:
                while client.poll() is None:
                    at = time.monotonic()
                    if writer.poll() is not None:
                        raise RuntimeError("Writer stopped. See writer.log.")
                    try:
                        capture(db, auth, stream, samples, writer_pid)
                    except (
                        KeyError,
                        OSError,
                        subprocess.SubprocessError,
                        psycopg.OperationalError,
                    ) as exc:
                        stream.write(
                            json.dumps({"at": time.time(), "sampleError": str(exc)}) + "\n"
                        )
                        print(f"Missed monitor sample: {exc}", flush=True)
                    time.sleep(max(0, INTERVAL - (time.monotonic() - at)))
                if client.returncode:
                    tail = (out / "client.log").read_text().splitlines()[-8:]
                    raise RuntimeError("Java client failed. See client.log.\n" + "\n".join(tail))
            # RabbitMQ management publishes its counters periodically. Capture the post-drain value.
            deadline = time.monotonic() + 90
            while True:
                final = boundary_sample(db, auth, stream, samples, writer_pid)
                if not any(depths(final)):
                    break
                if time.monotonic() >= deadline:
                    raise RuntimeError("Queues still report a backlog. Inspect the final samples.")
                time.sleep(INTERVAL)
            hot_after = get(HOT + "/stats")["uniqueSwipesProcessed"]
    summary = summarize(out, samples, events, hot_before, hot_after, target_rate)
    if target_rate and not summary["endurance"]["metricsHttp200"]:
        print("Final metrics query needs a retry. Its URL is saved in client.log.")
    try:
        plot(out, samples, summary)
    except ImportError:
        print("Chart pending: install matplotlib and use --plot-run with this evidence folder.")
    print(
        f"PASS | {events:,} new rides verified in PostgreSQL and the live consumer | {out}",
        flush=True,
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument(
        "--endurance",
        type=int,
        metavar="SWIPES_PER_SECOND",
        help="Pace the client at this rate for a planned 30 minutes on day 33",
    )
    modes.add_argument("--stress", action="store_true", help="Run 1,000,000 swipes on day 32")
    modes.add_argument(
        "--plot-run", type=Path, help="Create the chart from an existing run without sending swipes"
    )
    args = parser.parse_args()
    if args.plot_run:
        folder = args.plot_run
        data = [json.loads(s) for s in (folder / "monitor.jsonl").read_text().splitlines()]
        plot(
            folder,
            [s for s in data if "queues" in s],
            json.loads((folder / "summary.json").read_text()),
        )
    elif args.endurance is not None:
        if not 1 <= args.endurance <= (2**31 - 100) // 1800:
            parser.error("Endurance rate must be positive and fit the Java event counter.")
        run(events=args.endurance * 1800, day=33, name="endurance", target_rate=args.endurance)
    elif args.stress:
        run(events=1_000_000, day=32, name="stress")
    else:
        run()
