"""Measure read-pool reuse and summarize write-pool counters from a completed batch trial."""

import argparse
import json
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from pathlib import Path
from urllib.request import urlopen

API = "http://127.0.0.1:9091"
SKIERS = [101, 102, 17001, 2000000109] * 3


def get(path):
    with urlopen(API + path, timeout=15) as response:
        return json.load(response)


def fetch_skier(skier):
    stats = get(f"/skiers/{skier}/stats")
    if stats["skierID"] != skier:
        raise ValueError(f"Unexpected skier in response for {skier}")
    return skier


def pool_summary(before, after):
    counters = (
        "requests_num",
        "connections_num",
        "connections_errors",
        "requests_errors",
        "requests_queued",
        "requests_wait_ms",
    )
    delta = {key: after.get(key, 0) - before.get(key, 0) for key in counters}
    if min(delta.values()) < 0:
        raise ValueError(
            "Pool counters reset between snapshots. Repeat with one running API process."
        )
    return {"before": before, "after": after, "delta": delta}


def report(label, pool):
    delta = pool["delta"]
    after = pool["after"]
    print(
        f"{label} | {delta['requests_num']} checkout requests | "
        f"{delta['connections_num']} connection attempts | configured max {after['pool_max']} | "
        f"{delta['requests_errors']} checkout errors"
    )


def run(trial):
    def load(name):
        return json.loads((trial / name).read_text())

    config = load("config.json")
    first, last = load("before.json"), load("after.json")
    writes = pool_summary(first["writePool"], last["writePool"])
    new_rides = last["persistedTotal"] - first["persistedTotal"]
    batches = last["committedBatches"] - first["committedBatches"]
    if new_rides != config["events"] or batches <= 0:
        raise ValueError(f"Expected a completed batch trial at {trial}.")

    before = get("/status")
    with ThreadPoolExecutor(max_workers=4) as clients:
        returned = list(clients.map(fetch_skier, SKIERS))
    after = get("/status")
    reads = pool_summary(before["readPool"], after["readPool"])
    # The final /status request also checks out a read connection.
    expected = len(returned) + 1
    checks = {
        "readCheckoutsObserved": reads["delta"]["requests_num"] >= expected,
        "readConnectionsReused": reads["delta"]["connections_num"] < len(returned),
        "writeConnectionsReused": 0
        <= writes["delta"]["connections_num"]
        < writes["delta"]["requests_num"],
        "noReadCheckoutErrors": reads["delta"]["requests_errors"] == 0,
        "noWriteCheckoutErrors": writes["delta"]["requests_errors"] == 0,
    }
    result = {
        "trial": str(trial),
        "batchSize": config["batchSize"],
        "flushMs": config["flushMs"],
        "trialNewRides": new_rides,
        "trialCommittedBatches": batches,
        "trialWritePool": writes,
        "liveStatsRequests": len(returned),
        "maxConcurrentClients": 4,
        "liveReadPool": reads,
        "persistedBeforeLiveReads": before["persistedTotal"],
        "persistedAfterLiveReads": after["persistedTotal"],
        "checks": checks,
        "passed": all(checks.values()),
    }
    out = Path("results/assignment3/part3")
    out.mkdir(parents=True, exist_ok=True)
    path = out / f"connection-pools-{datetime.now(UTC):%Y%m%dT%H%M%S-%fZ}.json"
    with path.open("x") as stream:
        stream.write(json.dumps(result, indent=2) + "\n")
    print(f"Read workload | {len(returned)} successful historical stats GETs | up to 4 concurrent")
    report("Live read pool", reads)
    print(f"Saved write workload | {new_rides:,} rides | {batches} committed batches")
    report("Trial write pool", writes)
    print(f"Evidence: {path}")
    if not result["passed"]:
        raise SystemExit("Check the evidence: " + ", ".join(k for k, v in checks.items() if not v))
    print("PASS | both workloads reused PostgreSQL connections")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("trial", type=Path, help="Part 2 batch trial directory")
    run(parser.parse_args().trial)
