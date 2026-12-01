"""Check the default 30 requests/second limit of the local SkiTrak analytics API."""

import json
import time
from datetime import UTC, datetime
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import urlopen

URL = "http://127.0.0.1:9091/skiers/101/stats"
LIMIT = 30


def get_stats():
    try:
        with urlopen(URL, timeout=6) as response:
            stats = json.load(response)
            if stats.get("skierID") != 101:
                raise ValueError("Expected skier 101 in the stats response.")
            return {"http": response.status}
    except HTTPError as error:
        with error:
            return {"http": error.code, "retryAfter": error.headers.get("Retry-After")}


def measure_window():
    # The native API and this client use the same host monotonic clock.
    start = int(time.monotonic()) + 1
    time.sleep(max(0, start + 0.01 - time.monotonic()))
    responses = []
    while len(responses) <= LIMIT and int(time.monotonic()) == start:
        item = get_stats()
        responses.append(item)
        if item["http"] != 200:
            break
    elapsed = time.monotonic() - start
    return {
        "responses": responses,
        "elapsedFromWindowStartMs": round(elapsed * 1000, 3),
        "endedInSameWindow": elapsed < 1,
    }


def check(record):
    warmup = get_stats()
    record["warmup"] = warmup
    if warmup["http"] != 200:
        raise ValueError(f"Stats warmup returned {warmup}. Check the API on port 9091.")
    for _ in range(2):
        window = measure_window()
        record["windows"].append(window)
        if window["endedInSameWindow"]:
            break
    else:
        raise ValueError("Could not fit the test into one second. Retry with the load client idle.")

    replies = window["responses"]
    codes = [r["http"] for r in replies]
    if codes != [200] * LIMIT + [429]:
        raise ValueError(
            f"Expected 30 successes followed by HTTP 429. Observed {codes}. "
            "Check API_RPS and other traffic on port 9091."
        )
    retry_after = replies[-1].get("retryAfter")
    if retry_after != "1":
        raise ValueError(f"Request 31 returned HTTP 429 with Retry-After={retry_after!r}.")
    print("Requests 1-30 | HTTP 200")
    print("Request 31 | HTTP 429 | Retry-After: 1")
    time.sleep(int(retry_after))
    retry = get_stats()
    record["retry"] = retry
    if retry["http"] != 200:
        raise ValueError(f"Retry after one second returned {retry}.")
    print("Retry after 1 second | HTTP 200")


def main():
    directory = Path("results/assignment3/part3")
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / f"rate-limit-{datetime.now(UTC):%Y%m%dT%H%M%S-%fZ}.json"
    record = {"url": URL, "expectedLimit": LIMIT, "concurrency": 1, "windows": [], "passed": False}
    try:
        check(record)
        record["passed"] = True
    except (OSError, ValueError) as error:
        record["error"] = str(error)
        raise SystemExit(f"FAIL | {error}") from None
    finally:
        with path.open("x") as stream:
            stream.write(json.dumps(record, indent=2) + "\n")
        print(f"Evidence: {path}", flush=True)
    print("PASS | analytics rate limit and recovery verified")


if __name__ == "__main__":
    main()
