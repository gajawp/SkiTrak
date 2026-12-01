"""Exercise write-behind and circuit recovery on the local SkiTrak Docker stack."""

import json
import subprocess
import time
from datetime import UTC, datetime
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen
from uuid import uuid4

DB = "skitrak-a3-postgres-1"
BASE = "http://127.0.0.1:18081/ski-servlet"
STATUS = "http://127.0.0.1:9091/status"
LIVE = "http://127.0.0.1:9090"
SKIER = 2000000109
DAY = 27
STATS = f"{BASE}/skiers/{SKIER}/stats"
BOARD = f"{LIVE}/leaderboard/1/{DAY}"


def get(url):
    try:
        with urlopen(url, timeout=15) as response:
            return response.status, json.load(response)
    except HTTPError as error:
        with error:
            return error.code, json.loads(error.read() or b"{}")


def require(ok, message):
    if not ok:
        raise RuntimeError(message)


def observe(url, expected_code, matches, label, timeout=0):
    until = time.monotonic() + timeout
    while True:
        code, body = get(url)
        if code == expected_code and matches(body):
            return body
        if time.monotonic() >= until:
            raise RuntimeError(f"{label}: got HTTP {code}, {body}")
        time.sleep(0.4)


def vertical(snapshot):
    return next(
        (row["vertical"] for row in snapshot.get("top", []) if int(row["skierID"]) == SKIER), 0
    )


def post_ride(minute, event_id):
    req = Request(
        f"{BASE}/skiers/1/seasons/2026/days/{DAY}/skiers/{SKIER}",
        data=json.dumps({"time": minute, "liftID": 2}).encode(),
        headers={"X-Event-ID": event_id, "Content-Type": "application/json"},
    )
    with urlopen(req, timeout=15) as response:
        require(
            response.status == 201 and response.headers.get("X-Event-ID") == event_id,
            f"Ingest did not acknowledge event {event_id} as expected (HTTP {response.status})",
        )
        return {"eventId": event_id, "minute": minute, "http": response.status}


def exercise(record, stop_db, start_db):
    observe(f"{BASE}/health", 200, lambda b: b.get("status") == "UP", "Tomcat health")
    observe(f"{LIVE}/health", 200, lambda b: b.get("status") == "UP", "Leaderboard health")
    before = observe(STATUS, 200, lambda b: b.get("circuit") == "closed", "Writer baseline")
    _, prior_stats = get(STATS)
    require(
        "totalRuns" in prior_stats and "totalVertical" in prior_stats, "Skier stats unavailable"
    )
    prior_board = observe(BOARD, 200, lambda b: isinstance(b, dict), "Leaderboard baseline")
    before_vertical = vertical(prior_board)
    record.update(
        skier=SKIER,
        day=DAY,
        before=before,
        statsBefore=prior_stats,
        liveVerticalBefore=before_vertical,
        accepted=[],
    )
    print(f"Database baseline {before['persistedTotal']}. Stopping {DB} temporarily.", flush=True)
    try:
        stop_db()
        for minute in (10, 11):
            record["accepted"].append(post_ride(minute, str(uuid4())))
        snapshot = observe(
            BOARD,
            200,
            lambda b: vertical(b) == before_vertical + 148,
            "Live leaderboard while PostgreSQL is down",
            30,
        )
        record["leaderboardDuringOutage"] = snapshot
        code, body = get(STATS)
        record["statsDuringOutage"] = {"http": code, "body": body}
        require(code == 503, f"Expected the historical stats endpoint to return 503, got {code}")
        during = observe(
            STATUS,
            503,
            lambda b: b.get("circuit") == "open" and b.get("retries", 0) > before["retries"],
            "Circuit opening",
            75,
        )
        record["writerDuringOutage"] = during
        print(
            f"Database offline | 2 POSTs returned 201 | live leaderboard +148 vertical | "
            f"stats HTTP {code} | circuit open | retries +{during['retries'] - before['retries']}",
            flush=True,
        )
    finally:
        print(f"Restarting {DB}.", flush=True)
        start_db()

    after = observe(
        STATUS,
        200,
        lambda b: (
            b.get("circuit") == "closed"
            and b.get("persistedTotal", -1) >= before["persistedTotal"] + 2
        ),
        "Database recovery",
        150,
    )
    record["after"] = after
    stats = observe(
        STATS,
        200,
        lambda b: (
            b.get("totalRuns") == prior_stats["totalRuns"] + 2
            and b.get("totalVertical") == prior_stats["totalVertical"] + 148
        ),
        "Recovered skier totals",
        15,
    )
    record["statsAfter"] = stats
    require(
        after["persistedTotal"] == before["persistedTotal"] + 2,
        "Expected exactly two new rides. Check for other clients writing during the test.",
    )
    require(after["deadLetters"] == before["deadLetters"], "Writer recorded a new dead letter.")
    print(
        f"PASS | circuit closed | persisted {before['persistedTotal']} -> "
        f"{after['persistedTotal']} | skier +2 runs, +148 vertical | 0 new dead letters"
    )


def docker(action):
    subprocess.run(["docker", action, DB], check=True, timeout=75)


def main():
    running = subprocess.check_output(
        ["docker", "inspect", "-f", "{{.State.Running}}", DB], text=True, timeout=15
    ).strip()
    require(running == "true", f"Start {DB} before running this check.")
    directory = Path("results/assignment3/part2")
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / f"recovery-{datetime.now(UTC):%Y%m%dT%H%M%S-%fZ}.json"
    record = {"passed": False}
    try:
        exercise(record, lambda: docker("stop"), lambda: docker("start"))
        record["passed"] = True
    except (Exception, KeyboardInterrupt) as error:
        record["error"] = str(error) or type(error).__name__
        raise
    finally:
        path.write_text(json.dumps(record, indent=2) + "\n")
        print(f"Evidence: {path}", flush=True)


if __name__ == "__main__":
    main()
