"""Compare two equivalent top-100 queries in one read-only PostgreSQL snapshot."""

import json
import os
from datetime import UTC, datetime
from pathlib import Path
from statistics import median
from time import perf_counter_ns

import psycopg
from psycopg import sql

# Same scope as the Part 3 index-plan capture.
PARAMS = (1, 2026, 23, 100)
QUERIES = {
    "raw": """/* skitrak_board_raw */ SELECT skier_id, sum(vertical)::bigint AS vertical
              FROM swipe WHERE resort_id=%s AND season_id=%s AND day_id=%s
              GROUP BY skier_id ORDER BY vertical DESC, skier_id LIMIT %s""",
    "rollup": """/* skitrak_board_rollup */ SELECT skier_id, vertical FROM skier_day
                 WHERE resort_id=%s AND season_id=%s AND day_id=%s
                 ORDER BY vertical DESC, skier_id LIMIT %s""",
}
PAIRS = 10


def prepared_info(conn, label):
    # Inspect the prepared statement in the same backend that executed the benchmark.
    return conn.execute(
        """SELECT name, generic_plans, custom_plans FROM pg_prepared_statements
           WHERE starts_with(statement, %s)""",
        (f"/* skitrak_board_{label} */",),
        prepare=False,
    ).fetchone()


def measure(conn):
    conn.isolation_level = psycopg.IsolationLevel.REPEATABLE_READ
    conn.read_only = True
    conn.execute("SET LOCAL search_path TO public, pg_catalog")
    duration = {label: [] for label in QUERIES}
    reference = conn.execute(QUERIES["raw"], PARAMS, prepare=True).fetchall()
    if not reference:
        raise ValueError("No rides found for resort 1, season 2026, day 23.")
    if conn.execute(QUERIES["rollup"], PARAMS, prepare=True).fetchall() != reference:
        raise ValueError("Raw and summary rankings differ on warmup.")

    for pair in range(PAIRS):
        order = ("raw", "rollup") if pair % 2 == 0 else ("rollup", "raw")
        for label in order:
            start = perf_counter_ns()
            ranking = conn.execute(QUERIES[label], PARAMS, prepare=True).fetchall()
            elapsed_ms = (perf_counter_ns() - start) / 1_000_000
            if ranking != reference:
                raise ValueError(f"Ranking mismatch for {label} in pair {pair + 1}.")
            duration[label].append(elapsed_ms)

    evidence = {
        "resort": PARAMS[0],
        "season": PARAMS[1],
        "day": PARAMS[2],
        "limit": PARAMS[3],
        "warmupPerQuery": 1,
        "timedPairs": PAIRS,
        "matchedRows": len(reference),
        "ranking": [{"skier_id": skier, "vertical": vertical} for skier, vertical in reference],
        "queries": {},
    }
    for label, query in QUERIES.items():
        info = prepared_info(conn, label)
        if info is None:
            raise RuntimeError(f"No prepared {label} statement found in this session.")
        name, generic, custom = info
        explain = sql.SQL("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) EXECUTE {} ({})").format(
            sql.Identifier(name), sql.SQL(", ").join(map(sql.Literal, PARAMS))
        )
        plan = conn.execute(explain, prepare=False).fetchone()[0][0]
        evidence["queries"][label] = {
            "sql": query.strip(),
            "clientMs": duration[label],
            "medianClientMs": median(duration[label]),
            "genericPlansBeforeExplain": generic,
            "customPlansBeforeExplain": custom,
            "plan": plan,
        }
    evidence["rawToRollupTimeRatio"] = median(duration["raw"]) / median(duration["rollup"])
    return evidence


def main():
    dsn = os.getenv("DATABASE_URL", "host=127.0.0.1 port=5432 dbname=skitrak user=skitrak")
    with psycopg.connect(dsn, connect_timeout=5) as conn:
        result = measure(conn)
    out = Path("results/assignment3/part3")
    out.mkdir(parents=True, exist_ok=True)
    path = out / f"leaderboard-query-{datetime.now(UTC):%Y%m%dT%H%M%S-%fZ}.json"
    with path.open("x") as stream:
        stream.write(json.dumps(result, indent=2) + "\n")
    print(
        f"Leaderboard | resort 1, season 2026, day 23 | {result['matchedRows']} matching ranked rows"
    )
    for label, query in result["queries"].items():
        plan = query["plan"]["Plan"]
        print(
            f"{label} | median query + fetch {query['medianClientMs']:.3f} ms | "
            f"EXPLAIN shared blocks: {plan['Shared Hit Blocks']} hits, {plan['Shared Read Blocks']} reads"
        )
    print(f"Raw / rollup median time: {result['rawToRollupTimeRatio']:.2f}x")
    print(f"PASS | both statements prepared | identical rankings in all {PAIRS} timed pairs")
    print(f"Evidence: {path}")


if __name__ == "__main__":
    main()
