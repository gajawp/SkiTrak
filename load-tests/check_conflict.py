"""Submit an existing UUID with a different ride minute and verify dead-letter handling."""

import argparse
import json
import os
import time
from datetime import UTC, datetime
from pathlib import Path
from urllib.request import Request, urlopen
from uuid import UUID

import pika
import psycopg
from psycopg.rows import dict_row
from run_batch_trial import container_value, get, save

DLQ = "skitrak.analytics.v3.dead"
RIDE = """SELECT s.skier_id, s.resort_id, s.season_id, s.day_id, s.lift_id, s.minute, s.vertical,
                 d.runs AS day_runs, d.vertical AS day_vertical
          FROM swipe s JOIN skier_day d USING (skier_id,resort_id,season_id,day_id)
          WHERE event_id = %s"""


def broker_parameters():
    user = os.getenv("RABBITMQ_USER")
    password = os.getenv("RABBITMQ_PASSWORD")
    if not password:
        user = container_value("deployment-rabbitmq-1", "RABBITMQ_DEFAULT_USER")
        password = container_value("deployment-rabbitmq-1", "RABBITMQ_DEFAULT_PASS")
    return pika.ConnectionParameters(
        os.getenv("RABBITMQ_HOST", "127.0.0.1"),
        int(os.getenv("RABBITMQ_PORT", "5672")),
        os.getenv("RABBITMQ_VHOST", "/"),
        pika.PlainCredentials(user or "skitrak", password),
    )


def check(event_id):
    base = os.getenv("SKITRAK_BASE_URL", "http://127.0.0.1:18081/ski-servlet").rstrip("/")
    endpoint = os.getenv("SKITRAK_STATUS_URL", "http://127.0.0.1:9091/status")
    dsn = os.getenv("DATABASE_URL", "host=127.0.0.1 dbname=skitrak user=skitrak")
    with (
        psycopg.connect(dsn, autocommit=True, connect_timeout=5, row_factory=dict_row) as db,
        pika.BlockingConnection(broker_parameters()) as broker,
    ):
        original = db.execute(RIDE, (event_id,)).fetchone()
        if not original or not original["season_id"]:
            raise SystemExit("Choose a stored ride with a known season. No POST was sent.")
        channel = broker.channel()
        ready_before = channel.queue_declare(DLQ, passive=True).method.message_count
        before = get(endpoint)
        minute = original["minute"] % 360 + 1
        query_path = (
            "/skiers/{resort_id}/seasons/{season_id}/days/{day_id}/skiers/{skier_id}".format(
                **original
            )
        )
        body = {"liftID": original["lift_id"], "time": minute}
        post = Request(
            base + query_path,
            data=json.dumps(body).encode(),
            headers={"Content-Type": "application/json", "X-Event-ID": str(event_id)},
        )
        with urlopen(post, timeout=15) as response:
            if response.status != 201 or response.headers.get("X-Event-ID") != str(event_id):
                raise SystemExit(
                    f"Unexpected acknowledgement for {event_id}: HTTP {response.status}"
                )
        print(f"POST HTTP 201 | same UUID, submitted minute {minute}", flush=True)
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            after = get(endpoint)
            if after["deadLetters"] > before["deadLetters"]:
                break
            time.sleep(0.2)
        else:
            raise SystemExit("Timed out waiting for the analytics writer to confirm a dead letter.")
        ready_after = channel.queue_declare(DLQ, passive=True).method.message_count
        stored = db.execute(RIDE, (event_id,)).fetchone()
        passed = (
            ready_after == ready_before + 1
            and after["deadLetters"] == before["deadLetters"] + 1
            and after["persistedTotal"] == before["persistedTotal"]
            and after["fresh"] == before["fresh"]
            and after["retries"] == before["retries"]
            and stored == original
        )
        reason = None
        if ready_before == 0 and ready_after == 1:
            delivery, props, raw = channel.basic_get(DLQ, auto_ack=False)
            if delivery is None:
                raise SystemExit("The dead letter was taken by another consumer before inspection.")
            try:
                rejected = json.loads(raw)
                reason = (props.headers or {}).get("reason", "")
                passed = (
                    passed
                    and rejected["eventId"] == str(event_id)
                    and rejected["time"] == minute
                    and "eventId reused with different ride fields" in reason
                )
            finally:
                channel.basic_nack(delivery.delivery_tag, requeue=True)
    out = Path("results/assignment3/part2")
    out.mkdir(parents=True, exist_ok=True)
    evidence = out / f"conflict-{datetime.now(UTC).strftime('%Y%m%dT%H%M%S-%fZ')}.json"
    save(
        evidence,
        {
            "eventId": str(event_id),
            "submitted": body,
            "postStatus": 201,
            "queue": DLQ,
            "queueReadyBefore": ready_before,
            "queueReadyAfter": ready_after,
            "before": before,
            "after": after,
            "rowBefore": original,
            "rowAfter": stored,
            "inspectedReason": reason,
            "passed": passed,
        },
    )
    print(f"{DLQ}: {ready_before} -> {ready_after}")
    if reason:
        print("Reason:", reason.splitlines()[0])
    print(f"Persisted total: {before['persistedTotal']} -> {after['persistedTotal']}")
    print("Evidence:", evidence)
    if not passed:
        raise SystemExit(
            "FAIL: check the queue, database and writer measurements in the evidence file."
        )
    print(
        f"PASS | stored minute {stored['minute']}, {stored['day_runs']} run(s), {stored['day_vertical']} vertical"
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("event_id", type=UUID)
    check(parser.parse_args().event_id)
