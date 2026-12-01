"""Snapshot-consistent reads over the committed analytics database."""

import argparse
import json
import os
import re
import threading
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, HTTPServer
from urllib.parse import parse_qs, urlsplit

from psycopg.rows import dict_row
from db import pool, positive


def rows(cur, sql, params=()):
    cur.execute(sql, params, prepare=True)
    return cur.fetchall()


def favorite(counts):
    return min(counts, key=lambda k: (-counts[k], k)) if counts else None


def stats(cur, skier):
    parts = rows(
        cur,
        """SELECT resort_id, season_id, day_id, lift_id, count(*) AS runs,
                    sum(vertical)::bigint AS vertical FROM swipe
                    WHERE skier_id=%s GROUP BY 1,2,3,4 ORDER BY 1,2,3,4""",
        (skier,),
    )
    totals = Counter()
    groups = {}
    for p in parts:
        key = (p["resort_id"], p["season_id"], p["day_id"])
        group = groups.setdefault(
            key,
            dict(
                resortID=key[0],
                seasonID=key[1] or None,
                dayID=key[2],
                totalRuns=0,
                totalVertical=0,
                lifts={},
            ),
        )
        group["totalRuns"] += p["runs"]
        group["totalVertical"] += p["vertical"]
        group["lifts"][p["lift_id"]] = p["runs"]
        totals[p["lift_id"]] += p["runs"]
    for group in groups.values():
        group["favoriteLift"] = favorite(group.pop("lifts"))
    return dict(
        skierID=skier,
        totalRuns=sum(totals.values()),
        favoriteLift=favorite(totals),
        totalVertical=sum(g["totalVertical"] for g in groups.values()),
        perResortDay=list(groups.values()),
    )


def metric_args(query):
    def integer(name, default, hi=2147483647):
        n = int(query.get(name, [default])[0])
        if not 1 <= n <= hi:
            raise ValueError(f"invalid {name}")
        return n

    def instant(name, default):
        raw = query.get(name, [None])[0]
        if raw is None:
            return default
        value = datetime.fromisoformat(raw.replace("Z", "+00:00"))
        if value.utcoffset() is None:
            raise ValueError(f"{name} needs UTC offset")
        return value

    end = instant("endTime", datetime.now(timezone.utc))
    begin = instant("startTime", end - timedelta(minutes=1))
    if begin >= end:
        raise ValueError("startTime must precede endTime")
    return (
        integer("skierID", 1),
        integer("resortID", 1, 10),
        integer("seasonID", 2026),
        integer("dayID", 1),
        integer("n", 100, 100),
        begin,
        end,
    )


def metrics(cur, args):
    skier, resort, season, day, n, begin, end = args
    timings = {}

    def measured(key, fn):
        before = time.perf_counter()
        result = fn()
        timings[key] = round((time.perf_counter() - before) * 1000, 3)
        return result

    own = measured("skierStats", lambda: stats(cur, skier))
    board = measured(
        "leaderboard",
        lambda: rows(
            cur,
            """SELECT skier_id, vertical FROM skier_day
        WHERE resort_id=%s AND season_id=%s AND day_id=%s ORDER BY vertical DESC, skier_id LIMIT %s""",
            (resort, season, day, n),
        ),
    )
    visits = measured(
        "visitedResorts",
        lambda: rows(
            cur,
            """SELECT resort_id, max(last_activity) AS last_activity
        FROM skier_day WHERE skier_id=%s GROUP BY resort_id ORDER BY last_activity DESC, resort_id""",
            (skier,),
        ),
    )
    # Each group of 64 numeric IDs has one bit per skier. OR collapses repeated
    # swipes. Counting the occupied bits is exact, including bit 63 and sparse IDs.
    active = measured(
        "activeSkiers",
        lambda: rows(
            cur,
            """SELECT coalesce(sum(bit_count(mask::bit(64))),0)::bigint AS count FROM (
                 SELECT skier_id / 64 AS block,
                        bit_or(1::bigint << mod(skier_id,64)) AS mask
                 FROM swipe WHERE occurred_at >= %s AND occurred_at < %s GROUP BY 1
               ) occupied""",
            (begin, end),
        )[0]["count"],
    )
    # Historical full seconds have materialized counts. Read at most two partial
    # seconds of raw events to preserve arbitrary [begin, end) boundaries.
    first = begin.replace(microsecond=0)
    if first < begin:
        first += timedelta(seconds=1)
    last = end.replace(microsecond=0)
    rates = rows(
        cur,
        """SELECT bucket,runs FROM swipe_second WHERE bucket >= %s AND bucket < %s
        UNION ALL
        SELECT date_trunc('second',occurred_at) AS bucket, count(*) AS runs
        FROM swipe WHERE (occurred_at >= %s AND occurred_at < %s) OR
                         (occurred_at >= %s AND occurred_at < %s)
        GROUP BY 1 ORDER BY 1""",
        (first, last, begin, min(first, end), max(first, last), end),
    )
    minutes = Counter()
    for item in rates:
        minutes[item["bucket"].replace(second=0)] += item["runs"]
    leaders = rows(
        cur,
        """SELECT skier_id, sum(vertical)::bigint AS vertical
        FROM skier_day GROUP BY skier_id ORDER BY vertical DESC, skier_id LIMIT %s""",
        (n,),
    )
    resorts = rows(
        cur,
        """SELECT resort_id, sum(runs)::bigint AS runs
        FROM skier_day GROUP BY resort_id ORDER BY runs DESC, resort_id LIMIT %s""",
        (n,),
    )
    patterns = rows(
        cur,
        """SELECT active_days, count(*) AS skiers FROM
        (SELECT skier_id, count(DISTINCT (season_id,day_id)) AS active_days
        FROM skier_day GROUP BY skier_id) s GROUP BY active_days ORDER BY active_days""",
    )
    return dict(
        skierStats=own,
        leaderboard=board,
        visitedResorts=visits,
        activeSkiers=active,
        window=dict(startTime=begin, endTime=end),
        leaderboardScope=dict(resortID=resort, seasonID=season, dayID=day),
        swipesPerSecond=rates,
        swipesPerMinute=[dict(bucket=k, runs=v) for k, v in minutes.items()],
        mostActiveSkiers=leaders,
        mostActiveResorts=resorts,
        participationByDays=patterns,
        persistedTotal=rows(cur, "SELECT coalesce(sum(runs),0)::bigint AS n FROM swipe_second")[0][
            "n"
        ],
        queryMs=timings,
    )


class Server(HTTPServer):
    request_queue_size = 64

    def __init__(self, addr, read_db, writer):
        self.db, self.writer = read_db, writer
        workers = positive("API_THREADS", 4)
        self.executor = ThreadPoolExecutor(workers, thread_name_prefix="stats")
        self.slots = threading.BoundedSemaphore(workers * 2)
        self.allow_per_second = positive("API_RPS", 30)
        self.second, self.count = 0, 0
        super().__init__(addr, Handler)

    def process_request(self, request, client_address):
        second = int(time.monotonic())
        if self.second != second:
            self.second, self.count = second, 0
        self.count += 1
        if self.count > self.allow_per_second or not self.slots.acquire(blocking=False):
            try:
                request.sendall(
                    b"HTTP/1.0 429 Too Many Requests\r\nRetry-After: 1\r\nContent-Length: 0\r\n\r\n"
                )
            finally:
                self.shutdown_request(request)
            return
        self.executor.submit(self.serve_request, request, client_address)

    def serve_request(self, request, address):
        try:
            self.finish_request(request, address)
        finally:
            self.shutdown_request(request)
            self.slots.release()


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        path = urlsplit(self.path)
        try:
            match = re.fullmatch(r"/skiers/([1-9][0-9]{0,9})/stats", path.path)
            if path.path not in ("/metrics", "/status") and not match:
                self.reply(404, dict(error="unknown endpoint"))
                return
            params = metric_args(parse_qs(path.query)) if path.path == "/metrics" else None
            if match and int(match[1]) > 2147483647:
                raise ValueError("invalid skierID")
            with self.server.db.connection() as db, db.cursor(row_factory=dict_row) as cur:
                cur.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
                if match:
                    result = stats(cur, int(match[1]))
                elif params:
                    result = metrics(cur, params)
                else:
                    result = self.writer_status()
                    result["persistedTotal"] = rows(
                        cur, "SELECT coalesce(sum(runs),0)::bigint AS n FROM swipe_second"
                    )[0]["n"]
                    result["readPool"] = self.server.db.get_stats()
            self.reply(200, result)
        except (ValueError, OverflowError) as exc:
            self.reply(400, dict(error=str(exc)))
        except Exception:
            import logging

            logging.exception("Query failed")
            info = self.writer_status() if path.path == "/status" else {}
            self.reply(503, dict(info, error="analytics database unavailable"))

    def writer_status(self):
        if self.server.writer is None:
            return {"writerEnabled": False}
        return self.server.writer.status()

    def reply(self, status, value):
        body = json.dumps(value, default=lambda d: d.isoformat(), separators=(",", ":")).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        pass


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--read-only",
        action="store_true",
        help="Serve queries without starting the RabbitMQ consumer.",
    )
    args = parser.parse_args()
    writer = None
    if not args.read_only:
        from worker import Writer, start

        writer = Writer(pool("write", positive("DB_WRITERS", 2)))
        start(writer)
    Server(
        (os.getenv("API_HOST", "127.0.0.1"), positive("API_PORT", 9091)),
        pool("read", positive("API_THREADS", 4)),
        writer,
    ).serve_forever()
