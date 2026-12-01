import json
import logging
import os
import threading
import time
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pika
from psycopg import OperationalError
from psycopg_pool import PoolTimeout

from db import positive
from store import persist

QUEUE = "skitrak.analytics.v3"
DLQ = QUEUE + ".dead"


class Writer:
    def __init__(self, db, *, log_batches=True):
        self.db = db
        self.lock = threading.Lock()
        self.failures = 0
        self.reopen_at = 0
        self.probing = False
        self.threshold = positive("BREAK_AFTER", 3)
        self.cooldown = positive("BREAK_SECONDS", 5)
        self.counters = dict(fresh=0, committedBatches=0, retries=0, deadLetters=0)
        self.log = (
            Path(os.environ["BATCH_LOG"]).open("a", buffering=1)
            if log_batches and os.getenv("BATCH_LOG")
            else None
        )

    def status(self):
        with self.lock:
            return dict(
                self.counters,
                circuit="open" if self.reopen_at else "closed",
                writePool=self.db.get_stats(),
            )

    def write(self, batch):
        _, bad = self.write_result(batch)
        return bad

    def write_result(self, batch):
        attempt = 0
        while True:
            with self.lock:
                blocked = self.reopen_at > time.monotonic() or self.probing
                probe = bool(self.reopen_at) and not blocked
                if probe:
                    self.probing = True
            if blocked:
                time.sleep(0.1)
                continue
            start = time.monotonic()
            try:
                fresh, bad = persist(self.db, batch)
            except (OperationalError, PoolTimeout) as exc:
                attempt += 1
                with self.lock:
                    self.failures += 1
                    self.counters["retries"] += 1
                    if self.failures >= self.threshold or probe:
                        self.reopen_at = time.monotonic() + self.cooldown
                    if probe:
                        self.probing = False
                logging.warning("DB attempt %d failed (%s)", attempt, type(exc).__name__)
                time.sleep(min(5.0, 0.1 * 2 ** min(6, attempt - 1)))
                continue
            except Exception:
                if probe:
                    with self.lock:
                        self.probing = False
                        self.reopen_at = time.monotonic() + self.cooldown
                raise
            with self.lock:
                if probe or not self.reopen_at:
                    self.failures = 0
                    self.reopen_at = 0
                if probe:
                    self.probing = False
                self.counters["fresh"] += fresh
                self.counters["committedBatches"] += 1
                if self.log:
                    self.log.write(
                        json.dumps(
                            dict(
                                at=time.time(),
                                rows=len(batch),
                                fresh=fresh,
                                rejected=len(bad),
                                writeMs=round((time.monotonic() - start) * 1000, 3),
                            )
                        )
                        + "\n"
                    )
            return fresh, bad


def parameters():
    return pika.ConnectionParameters(
        os.getenv("RABBITMQ_HOST", "127.0.0.1"),
        positive("RABBITMQ_PORT", 5672),
        os.getenv("RABBITMQ_VHOST", "/"),
        pika.PlainCredentials(
            os.getenv("RABBITMQ_USER", "skitrak"), os.environ["RABBITMQ_PASSWORD"]
        ),
        heartbeat=60,
        blocked_connection_timeout=15,
    )


def consume(writer, executor, size, flush):
    # One thread owns its connection and delivery tags, including on reconnect.
    while True:
        conn = None
        pending = deque()
        try:
            conn = pika.BlockingConnection(parameters())
            ch = conn.channel()
            ch.exchange_declare("skitrak.exchange", "topic", durable=True)
            ch.queue_declare(DLQ, durable=True)
            ch.queue_declare(QUEUE, durable=True)
            ch.queue_bind(QUEUE, "skitrak.exchange", "resort.*")
            ch.basic_qos(prefetch_count=min(65535, size * 2))
            ch.confirm_delivery()
            batch = []
            deadline = 0

            def submit():
                nonlocal batch
                pending.append((batch, executor.submit(writer.write, batch)))
                batch = []

            def receive(channel, method, props, body):
                nonlocal deadline
                if not batch:
                    deadline = time.monotonic() + flush
                batch.append((method.delivery_tag, method.routing_key, body))
                if len(batch) >= size:
                    submit()

            ch.basic_consume(QUEUE, receive, auto_ack=False)
            while True:
                conn.process_data_events(time_limit=min(0.02, flush))
                if batch and time.monotonic() >= deadline:
                    submit()
                while pending and pending[0][1].done():
                    items, future = pending.popleft()
                    bad = future.result()
                    for tag, key, body in items:
                        if tag in bad:
                            ch.basic_publish(
                                "",
                                DLQ,
                                body,
                                mandatory=True,
                                properties=pika.BasicProperties(
                                    delivery_mode=2,
                                    headers={"reason": bad[tag][:200], "routingKey": key},
                                ),
                            )
                    # Queue order is channel-local. Only contiguous completed batches reach this point.
                    ch.basic_ack(items[-1][0], multiple=True)
                    with writer.lock:
                        writer.counters["deadLetters"] += len(bad)
        except Exception:
            logging.exception("Analytics subscriber disconnected; unacked deliveries can replay")
        finally:
            if conn and conn.is_open:
                try:
                    conn.close()
                except pika.exceptions.AMQPError:
                    pass
            # Bound the old generation of work before taking new deliveries.
            for _, future in pending:
                future.cancel()
            for _, future in pending:
                if not future.cancelled():
                    try:
                        future.result()
                    except Exception:
                        logging.exception("Unacknowledged batch failed")
        time.sleep(1)


def start(writer):
    count = positive("AMQP_READERS", 2)
    size = positive("BATCH_SIZE", 1000)
    if size > 32767:
        raise ValueError("BATCH_SIZE exceeds AMQP prefetch range")
    flush = positive("FLUSH_MS", 100) / 1000
    executor = ThreadPoolExecutor(positive("DB_WRITERS", 2), thread_name_prefix="db-writer")
    for i in range(count):
        threading.Thread(
            target=consume, args=(writer, executor, size, flush), name=f"amqp-{i}", daemon=True
        ).start()
