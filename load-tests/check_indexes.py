"""Paired database-only index-cost test. Creates and removes its own private schemas."""

import argparse
import json
import os
import random
import sys
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from statistics import median
from uuid import UUID, uuid4

import psycopg
from psycopg_pool import ConnectionPool

repo = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(repo / "consumer-v3"))
from store import persist


def measure(indexed, batches):
    name = "indextrial_" + uuid4().hex
    url = os.getenv("DATABASE_URL", "host=127.0.0.1 port=5432 dbname=skitrak user=skitrak")
    expected_rows = sum(map(len, batches))
    with psycopg.connect(url, autocommit=True) as control:
        control.execute("CREATE SCHEMA " + name)
        try:
            control.execute("SET search_path TO " + name)
            control.execute((repo / "database/schema.sql").read_text())
            if not indexed:
                for index in ("swipe_skier_lift", "swipe_time", "resort_day_rank"):
                    control.execute("DROP INDEX " + index)
            with ConnectionPool(
                url, min_size=1, max_size=1, kwargs={"options": "-c search_path=" + name}
            ) as db:
                db.wait()
                start = time.perf_counter()
                for batch in batches:
                    inserted, rejected = persist(db, batch)
                    if inserted != len(batch) or rejected:
                        raise RuntimeError(
                            f"Unexpected batch result: {inserted} inserted, {len(rejected)} rejected"
                        )
                seconds = time.perf_counter() - start
            counts = control.execute(
                """SELECT (SELECT count(*) FROM swipe),
                          (SELECT sum(runs) FROM skier_day),
                          (SELECT sum(runs) FROM swipe_second)"""
            ).fetchone()
            if counts != (expected_rows,) * 3:
                raise RuntimeError(
                    f"Raw and aggregate counts did not all reach {expected_rows}: {counts}"
                )
            index_bytes = control.execute(
                """SELECT sum(pg_indexes_size(oid)) FROM pg_class
                WHERE relnamespace=%s::regnamespace AND relkind='r'""",
                (name,),
            ).fetchone()[0]
            return {
                "secondaryIndexes": indexed,
                "seconds": round(seconds, 6),
                "indexBytes": int(index_bytes),
                "rowsPerSecond": round(expected_rows / seconds, 2),
            }
        finally:
            control.rollback()
            control.execute("DROP SCHEMA " + name + " CASCADE")


def main(out, batch_size=1000):
    if out.exists():
        raise SystemExit(f"Choose a new output filename: {out} already exists.")
    if not 1 <= batch_size <= 20000:
        raise SystemExit("Choose a batch size from 1 to 20000.")
    out.parent.mkdir(parents=True, exist_ok=True)
    rng = random.Random(6650)
    start = datetime(2026, 1, 1, tzinfo=UTC)
    batches = []
    for i in range(20000):
        resort = rng.randint(1, 10)
        body = {
            "eventId": str(UUID(int=rng.getrandbits(128))),
            "skierID": str(rng.randint(1, 100000)),
            "resortID": str(resort),
            "seasonID": "2026",
            "dayID": "1",
            "liftID": str(rng.randint(1, 40)),
            "time": rng.randint(1, 360),
            "vertical": rng.randint(60, 400),
            "timestamp": (start + timedelta(milliseconds=i)).isoformat(),
        }
        if i % batch_size == 0:
            batches.append([])
        batches[-1].append((i + 1, "resort." + str(resort), json.dumps(body)))
    results = []
    for i, indexed in enumerate((True, False, False, True, True, False)):
        result = measure(indexed, batches)
        result["pair"] = i // 2 + 1
        results.append(result)
        mode = "secondary indexes on" if indexed else "primary keys only"
        print(
            f"Pair {result['pair']} | {mode} | {result['seconds']:.3f} s | "
            f"{result['rowsPerSecond']:,.2f} rides/s",
            flush=True,
        )
    indexed = [r for r in results if r["secondaryIndexes"]]
    primary = [r for r in results if not r["secondaryIndexes"]]
    on_seconds = median(r["seconds"] for r in indexed)
    off_seconds = median(r["seconds"] for r in primary)
    summary = {
        "medianSecondsWithSecondaryIndexes": on_seconds,
        "medianSecondsPrimaryKeysOnly": off_seconds,
        "elapsedTimeChangePercent": round(100 * (on_seconds / off_seconds - 1), 2),
        "medianIndexBytesWithSecondaryIndexes": median(r["indexBytes"] for r in indexed),
        "medianIndexBytesPrimaryKeysOnly": median(r["indexBytes"] for r in primary),
    }
    with out.open("x") as f:
        json.dump(
            {"rows": 20000, "batch": batch_size, "trials": results, "summary": summary}, f, indent=2
        )
        f.write("\n")
    print(
        f"Median elapsed | secondary indexes {on_seconds:.3f} s | primary keys only {off_seconds:.3f} s"
    )
    print(
        f"Elapsed time change with secondary indexes: {summary['elapsedTimeChangePercent']:+.2f}%"
    )
    print(
        f"Median index storage | secondary indexes on "
        f"{summary['medianIndexBytesWithSecondaryIndexes']:,} bytes | "
        f"primary keys only {summary['medianIndexBytesPrimaryKeysOnly']:,} bytes"
    )
    print(f"Evidence: {out}")


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--out", type=Path, required=True)
    p.add_argument("--batch", type=int, default=1000)
    args = p.parse_args()
    main(args.out, args.batch)
