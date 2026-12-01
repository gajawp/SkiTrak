"""Replay an existing Tomcat swipe on an otherwise idle local stack."""

import argparse
import json
import os
import time
from datetime import UTC, datetime
from pathlib import Path
from urllib.request import Request, urlopen
from uuid import UUID

import psycopg
from psycopg.rows import dict_row


def status(url):
    with urlopen(url, timeout=5) as response:
        data = json.load(response)
    return {key: data[key] for key in ("persistedTotal", "fresh", "committedBatches")}


def check(event_id):
    base = os.getenv("SKITRAK_BASE_URL", "http://127.0.0.1:18081/ski-servlet").rstrip("/")
    endpoint = os.getenv("SKITRAK_STATUS_URL", "http://127.0.0.1:9091/status")
    dsn = os.getenv("DATABASE_URL", "host=127.0.0.1 dbname=skitrak user=skitrak")
    query = """SELECT s.skier_id, s.resort_id, s.season_id, s.day_id, s.lift_id, s.minute, s.vertical,
                      d.runs AS day_runs, d.vertical AS day_vertical
               FROM swipe s JOIN skier_day d USING (skier_id,resort_id,season_id,day_id)
               WHERE s.event_id = %s"""
    with psycopg.connect(dsn, autocommit=True, connect_timeout=5, row_factory=dict_row) as db:
        original = db.execute(query, (event_id,)).fetchall()
        if len(original) != 1:
            raise SystemExit(
                f"Expected one existing ride and daily summary for {event_id}. No POST was sent."
            )
        ride = original[0]
        if ride["season_id"] == 0:
            raise SystemExit(
                "Choose a ride with a known season so its original POST can be reproduced."
            )
        before = status(endpoint)
        path = "/skiers/{resort_id}/seasons/{season_id}/days/{day_id}/skiers/{skier_id}".format(
            **ride
        )
        request = Request(
            base + path,
            data=json.dumps({"liftID": ride["lift_id"], "time": ride["minute"]}).encode(),
            headers={"X-Event-ID": str(event_id), "Content-Type": "application/json"},
        )
        with urlopen(request, timeout=15) as response:
            if response.status != 201 or response.headers.get("X-Event-ID") != str(event_id):
                raise SystemExit(
                    f"Unexpected POST acknowledgement for {event_id}: HTTP {response.status}"
                )
        print(f"Replay HTTP 201 | original event {event_id}", flush=True)
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            after = status(endpoint)
            if after["committedBatches"] > before["committedBatches"]:
                break
            time.sleep(0.2)
        else:
            raise SystemExit(
                "The POST was accepted, but no writer batch completed within 30 seconds."
            )
        final = db.execute(query, (event_id,)).fetchall()
        passed = (
            final == original
            and after["persistedTotal"] == before["persistedTotal"]
            and after["fresh"] == before["fresh"]
            and after["committedBatches"] == before["committedBatches"] + 1
        )

    out = Path("results/assignment3/part2")
    out.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%S-%fZ")
    evidence = out / f"replay-{stamp}.json"
    evidence.write_text(
        json.dumps(
            {
                "eventId": str(event_id),
                "postStatus": 201,
                "before": before,
                "after": after,
                "rowsBefore": original,
                "rowsAfter": final,
                "passed": passed,
            },
            indent=2,
        )
        + "\n"
    )
    print(f"Writer batches: {before['committedBatches']} -> {after['committedBatches']}")
    print(
        f"Persisted total: {before['persistedTotal']} -> {after['persistedTotal']} | rows for UUID: {len(final)}"
    )
    print(f"Evidence: {evidence}")
    if not passed:
        raise SystemExit(
            "FAIL: the counts, daily summary, or number of completed batches differed from expectation."
        )
    print(
        f"PASS | skier {ride['skier_id']}, resort {ride['resort_id']}, day {ride['day_id']}: "
        f"{ride['day_runs']} run(s), {ride['day_vertical']} vertical"
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("event_id", type=UUID)
    check(parser.parse_args().event_id)
