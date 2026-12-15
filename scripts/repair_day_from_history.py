"""Rebuild one day the capture missed, from CoinCap's history endpoints (D054).

Run inside the Airflow scheduler container, which has the CoinCap key and the MinIO
connection. It reads the two neighbouring captured days from Bronze for the coin list and
metadata, fetches each coin's price and market cap at the instant halfway between the
neighbours' fetch times, checks
them against the neighbours, and writes one Bronze snapshot in the captured layout.

It spends CoinCap credits (two calls per coin), so:
- every response is cached under --cache-dir, and a re-run never fetches a coin twice;
- --coins limits a run to a few coins, to measure the cost before paying for all 20;
- nothing is written unless --write is given, and an existing Bronze day is never
  overwritten.

Usage (from the repo root on the host):
    docker exec -i data_eng_mvp-airflow-scheduler-1 python - --date 2026-12-03 --coins bitcoin < scripts/repair_day_from_history.py
    docker exec -i data_eng_mvp-airflow-scheduler-1 python - --date 2026-12-03 --write < scripts/repair_day_from_history.py

Then run Silver for the day and Gold for it and its dependents (runbook: "Repair a day the
capture missed").
"""

from __future__ import annotations

import argparse
import io
import json
import os
import sys
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pyarrow.parquet as pq
import requests

sys.path.insert(0, "/opt/airflow/dags")  # the container's DAG folder: utils.*

from utils.bronze_snapshot import FETCHED_AT_COLUMN
from utils.coincap_api import format_coincap_request_error
from utils.history_repair import (
    MARKET_CAP_FIELDS,
    PRICE_FIELDS,
    build_repaired_rows,
    history_params,
    point_nearest,
    rows_to_parquet,
    snapshot_instant,
)
from utils.run_dates import bronze_assets_key

BASE_URL = os.getenv("COINCAP_API_BASE_URL", "https://rest.coincap.io/v3").rstrip("/")
ENDPOINTS = {
    "price": "/assets/{id}/history",
    "market_cap": "/assets/{id}/marketcap-history",
}
BRONZE_BUCKET = "bronze"
MINIO_CONN_ID = "minio_s3"
# Free tier: 5 calls in any 60 s. 13 s spacing still hit a 429 once earlier calls were in
# the window, so space calls 20 s apart and also wait whenever CoinCap says 0 remain.
CALL_INTERVAL_S = 20.0


def bronze_hook():
    from airflow.providers.amazon.aws.hooks.s3 import S3Hook

    return S3Hook(aws_conn_id=MINIO_CONN_ID)


def read_bronze_day(hook, day: date) -> list[dict]:
    key = bronze_assets_key(day)
    if not hook.check_for_key(key, bucket_name=BRONZE_BUCKET):
        raise SystemExit(f"Bronze has no {day} ({key}); pick a day between two captured days.")
    body = hook.get_key(key, bucket_name=BRONZE_BUCKET).get()["Body"].read()
    return pq.read_table(io.BytesIO(body)).to_pylist()


def fetch_cached(coin: str, kind: str, instant: datetime, cache_dir: Path, state: dict) -> dict:
    """One history call, or its cached response. Prints the credit headers it sees."""
    path = cache_dir / f"{coin}.{kind}.json"
    if path.exists():
        return json.loads(path.read_text())

    key = os.getenv("COINCAP_API_KEY", "").strip()
    if not key:
        raise SystemExit("COINCAP_API_KEY is not set in this container.")
    wait = CALL_INTERVAL_S - (time.monotonic() - state.get("last_call", 0.0))
    if wait > 0:
        time.sleep(wait)
    url = BASE_URL + ENDPOINTS[kind].format(id=coin)
    state["last_call"] = time.monotonic()
    try:
        response = requests.get(
            url, headers={"Authorization": f"Bearer {key}"}, params=history_params(instant), timeout=30
        )
        response.raise_for_status()
    except requests.exceptions.RequestException as exc:
        # No retry: each attempt spends credits. Cached coins are kept for the re-run.
        raise SystemExit(format_coincap_request_error(exc, url)) from exc
    state["calls"] = state.get("calls", 0) + 1
    if response.headers.get("x-ratelimit-remaining") == "0":
        reset = response.headers.get("x-ratelimit-reset", "")
        pause = max(int(reset) - time.time(), 0) + 2 if reset.isdigit() else 60
        state["last_call"] = time.monotonic() + pause - CALL_INTERVAL_S
    usage = {k: v for k, v in response.headers.items()
             if any(word in k.lower() for word in ("credit", "limit", "usage", "remaining"))}
    print(f"  fetched {coin} {kind}: {len(response.content)} bytes; headers {usage or 'none about credits'}")
    payload = response.json()
    path.write_text(json.dumps(payload))
    return payload


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--date", required=True, type=date.fromisoformat, help="The missing UTC day")
    parser.add_argument("--coins", help="Comma-separated subset to fetch (cost probe); default all")
    parser.add_argument("--cache-dir", type=Path, help="Default /tmp/history-repair-<date>")
    parser.add_argument("--write", action="store_true", help="Upload to Bronze (default: dry run)")
    args = parser.parse_args(argv)

    target: date = args.date
    cache_dir = args.cache_dir or Path(f"/tmp/history-repair-{target}")
    cache_dir.mkdir(parents=True, exist_ok=True)
    hook = bronze_hook()

    key = bronze_assets_key(target)
    if hook.check_for_key(key, bucket_name=BRONZE_BUCKET):
        raise SystemExit(f"Bronze already has {target} ({key}). This only fills a missing day.")

    before = read_bronze_day(hook, target - timedelta(days=1))
    after = read_bronze_day(hook, target + timedelta(days=1))
    universe = sorted({r["id"] for r in before} & {r["id"] for r in after})
    instant = snapshot_instant(before[0][FETCHED_AT_COLUMN], after[0][FETCHED_AT_COLUMN], target)
    print(f"Neighbours fetched {before[0][FETCHED_AT_COLUMN]:%Y-%m-%d %H:%M} and "
          f"{after[0][FETCHED_AT_COLUMN]:%Y-%m-%d %H:%M} UTC; repairing at {instant:%Y-%m-%d %H:%M} UTC")
    print(f"{len(universe)} coins captured on both {target - timedelta(days=1)} and {target + timedelta(days=1)}")
    metadata = {r["id"]: r for r in after if r["id"] in universe}
    neighbours = {
        coin: [float(r["priceUsd"]) for r in before + after if r["id"] == coin]
        for coin in universe
    }

    selected = universe if not args.coins else [c.strip() for c in args.coins.split(",")]
    unknown = sorted(set(selected) - set(universe))
    if unknown:
        raise SystemExit(f"Not in the neighbouring days' coins: {unknown}")

    state: dict = {}
    prices, caps = {}, {}
    for coin in selected:
        prices[coin] = point_nearest(fetch_cached(coin, "price", instant, cache_dir, state), instant, PRICE_FIELDS)
        caps[coin] = point_nearest(fetch_cached(coin, "market_cap", instant, cache_dir, state), instant, MARKET_CAP_FIELDS)
        around = ", ".join(f"{p:,.6g}" for p in neighbours[coin])
        print(f"  {coin:22} price {prices[coin].value:>14,.6g} (neighbours {around})  mcap {caps[coin].value:,.0f}")
    print(f"{state.get('calls', 0)} CoinCap calls this run; cache: {cache_dir}")

    if set(selected) != set(universe):
        print("Subset run: nothing built or written. Re-run without --coins to finish.")
        return 0

    rows = build_repaired_rows(
        target, prices, caps, metadata, neighbours, fetched_at=datetime.now(timezone.utc)
    )
    body = rows_to_parquet(rows)
    print(f"Built {len(rows)} rows ({len(body)} bytes); {FETCHED_AT_COLUMN}={rows[0][FETCHED_AT_COLUMN].isoformat()}")
    if not args.write:
        print("Dry run: add --write to upload.")
        return 0
    hook.load_bytes(bytes_data=body, key=key, bucket_name=BRONZE_BUCKET, replace=False)
    print(f"Wrote s3://{BRONZE_BUCKET}/{key}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
