"""Freeze two fixed, model-free price examples from a local Gold export."""

import argparse
import json
import math
from datetime import timedelta
from pathlib import Path

from ai_agent.gold_reader import open_gold


def price_example(db, end, days, coins):
    start = end - timedelta(days=days)
    names = ", ".join(f"'{coin}'" for coin in coins)
    sql = f"""SELECT snapshot_date, coin_id, price_usd
FROM gold.crypto_dbt.daily_snapshot
WHERE coin_id IN ({names})
  AND snapshot_date BETWEEN DATE '{start}' AND DATE '{end}'
ORDER BY snapshot_date, coin_id"""
    by_day = {}
    for day, coin, price in db.execute(sql).fetchall():
        prices = by_day.setdefault(day, {})
        if coin in prices or price is None or not math.isfinite(price) or price <= 0:
            raise ValueError(f"Invalid or duplicate price for {coin} on {day}")
        prices[coin] = float(price)
    # The two returns must start and end on the same dates. Leave holes in
    # the middle visible on the chart, even if just one coin missed a day.
    for day in (start, end):
        if set(by_day.get(day, {})) != set(coins):
            raise ValueError(f"Missing exact price endpoint on {day}")
    rows = [
        [day.isoformat(), *(prices.get(coin) for coin in coins)]
        for day, prices in by_day.items()
    ]
    return {"sql": sql, "columns": ["date", *coins], "rows": rows}


def examples(db):
    end = db.execute(
        "SELECT max(snapshot_date) FROM gold.crypto_dbt.daily_snapshot"
    ).fetchone()[0]
    return {
        "compare": price_example(db, end, 60, ("ethereum", "bitcoin")),
        "solana": price_example(db, end, 30, ("solana",)),
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    with open_gold(args.directory) as connection:
        data = examples(connection)
    args.output.write_text(json.dumps(data, indent=2) + "\n", encoding="utf-8")
