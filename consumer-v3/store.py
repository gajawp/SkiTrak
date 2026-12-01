"""Transaction boundary for the analytics consumer. Each batch is safe to replay."""

import json
from datetime import datetime
from pathlib import Path
from uuid import UUID

from psycopg import DataError, IntegrityError
from psycopg.types.json import Jsonb

SQL = (Path(__file__).resolve().parents[1] / "database/insert.sql").read_text()


def parse(body, routing_key):
    obj = json.loads(body)
    if not isinstance(obj, dict):
        raise ValueError("expected an event object")
    id_text = obj["eventId"]
    event_id = str(UUID(id_text))
    if event_id != id_text.lower():
        raise ValueError("noncanonical eventId")

    def number(key, minimum, maximum):
        value = obj[key]
        n = int(value)
        if str(n) != str(value) or not minimum <= n <= maximum:
            raise ValueError("invalid " + key)
        return n

    resort = number("resortID", 1, 10)
    if routing_key != f"resort.{resort}":
        raise ValueError("routing key disagrees with resort")
    when = datetime.fromisoformat(obj["timestamp"].replace("Z", "+00:00"))
    if when.utcoffset() is None:
        raise ValueError("timestamp must include an offset")
    return dict(
        event_id=event_id,
        skier_id=number("skierID", 1, 2147483647),
        resort_id=resort,
        season_id=number("seasonID", 1, 2147483647) if "seasonID" in obj else 0,
        day_id=number("dayID", 1, 2147483647),
        lift_id=number("liftID", 1, 40),
        vertical=number("vertical", 60, 400),
        minute=number("time", 1, 360),
        occurred_at=when.isoformat(),
    )


def persist(db, batch):
    """Returns (fresh rows, rejected delivery tags). The caller owns broker ACKs."""
    bad = {}
    valid = []
    for tag, routing_key, body in batch:
        try:
            valid.append((tag, parse(body, routing_key)))
        except (KeyError, TypeError, ValueError, AttributeError, OverflowError) as exc:
            bad[tag] = str(exc)

    def insert(rows):
        if not rows:
            return 0
        try:
            # Two identical IDs in one INSERT would violate ON CONFLICT cardinality.
            # Split at repeats so the first delivery establishes its fingerprint.
            unique = {}
            for _, row in rows:
                existing = unique.get(row["event_id"])
                if existing is not None:
                    if any(existing[k] != row[k] for k in row if k != "occurred_at"):
                        raise ValueError("conflicting IDs in batch")
                unique[row["event_id"]] = existing or row
            with db.connection() as conn:
                return conn.execute(SQL, (Jsonb(list(unique.values())),), prepare=True).rowcount
        except (IntegrityError, DataError, ValueError) as exc:
            if len(rows) == 1:
                bad[rows[0][0]] = str(exc).splitlines()[0]
                return 0
            mid = len(rows) // 2
            return insert(rows[:mid]) + insert(rows[mid:])

    return insert(valid), bad
