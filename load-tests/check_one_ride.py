"""Submit one ride, verify its committed fields by UUID, then read the skier's stats."""

import json
import os
import time
from urllib.request import Request, urlopen
from uuid import uuid4

import psycopg


def main():
    base = os.getenv("SKITRAK_BASE_URL", "http://127.0.0.1:18081/ski-servlet").rstrip("/")
    dsn = os.getenv("DATABASE_URL", "host=127.0.0.1 dbname=skitrak user=skitrak")
    ride_id = uuid4()
    skier = 17001
    query = ("SELECT skier_id, resort_id, season_id, day_id, lift_id, minute, vertical "
             "FROM swipe WHERE event_id = %s")
    with psycopg.connect(dsn, autocommit=True, connect_timeout=5) as db:
        request = Request(
            f"{base}/skiers/1/seasons/2026/days/1/skiers/{skier}",
            data=json.dumps({"liftID": 2, "time": 10}).encode(),
            headers={"Content-Type": "application/json", "X-Event-ID": str(ride_id)},
        )
        with urlopen(request, timeout=15) as response:
            if response.status != 201 or response.headers.get("X-Event-ID") != str(ride_id):
                raise SystemExit(f"Unexpected POST response for {ride_id}: HTTP {response.status}")
        print(f"POST HTTP 201 | event {ride_id}", flush=True)
        deadline = time.monotonic() + 30
        while True:
            ride = db.execute(query, (ride_id,)).fetchone()
            if ride is not None:
                break
            if time.monotonic() >= deadline:
                raise SystemExit(f"Timed out waiting for event {ride_id} in PostgreSQL")
            time.sleep(0.25)
        if ride != (skier, 1, 2026, 1, 2, 10, 74):
            raise SystemExit(f"Unexpected database fields for {ride_id}: {ride}")
        print(f"PostgreSQL matched event {ride_id} | skier {skier}, resort 1, season 2026, day 1, 74 vertical")

    with urlopen(f"{base}/skiers/{skier}/stats", timeout=10) as response:
        stats = json.load(response)
    visits = stats["perResortDay"]
    if stats["skierID"] != skier or not any(
        (v["resortID"], v["seasonID"], v["dayID"]) == (1, 2026, 1)
        and v["totalRuns"] >= 1 and v["totalVertical"] >= 74 for v in visits
    ):
        raise SystemExit(f"The committed ride's resort and day are missing from the skier's stats: {stats}")
    print(f"GET HTTP 200 | skier {skier}, {stats['totalRuns']} run(s), {stats['totalVertical']} vertical")


if __name__ == "__main__":
    main()
