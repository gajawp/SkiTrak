"""PostgreSQL connection settings shared by the read API and the writer."""

import os

from psycopg_pool import ConnectionPool


def positive(key, default):
    value = int(os.getenv(key, default))
    if value < 1:
        raise ValueError(f"{key} must be positive")
    return value


def pool(name, size):
    return ConnectionPool(
        os.environ["DATABASE_URL"],
        name=name,
        min_size=0,
        max_size=size,
        timeout=5,
        kwargs={
            "application_name": "skitrak-" + name,
            "connect_timeout": 4,
            "options": "-c statement_timeout=30000 -c timezone=UTC",
        },
    )
