"""Freeze model-free price examples from a local Gold export."""

import argparse
import json
import math
from datetime import timedelta
from pathlib import Path

from ai_agent.gold_reader import open_gold


def price_example(db, end, days, coins, *, include_volume=False):
    start = end - timedelta(days=days)
    names = ", ".join(f"'{coin}'" for coin in coins)
    if include_volume and len(coins) != 1:
        raise ValueError("Volume needs one coin")
    extra = ", volume_usd_24hr" if include_volume else ""
    sql = f"""SELECT snapshot_date, coin_id, price_usd{extra}
FROM gold.crypto_dbt.daily_snapshot
WHERE coin_id IN ({names})
  AND snapshot_date BETWEEN DATE '{start}' AND DATE '{end}'
ORDER BY snapshot_date, coin_id"""
    by_day = {}
    for day, coin, price, *metrics in db.execute(sql).fetchall():
        prices = by_day.setdefault(day, {})
        if coin in prices or price is None or not math.isfinite(price) or price <= 0:
            raise ValueError(f"Invalid or duplicate price for {coin} on {day}")
        prices[coin] = float(price)
        if include_volume:
            volume = metrics[0]
            if volume is not None and (not math.isfinite(volume) or volume < 0):
                raise ValueError(f"Invalid volume for {coin} on {day}")
            prices["volume_usd_24hr"] = float(volume) if volume is not None else None
    # The two returns must start and end on the same dates. Leave holes in
    # the middle visible on the chart, even if just one coin missed a day.
    for day in (start, end):
        if not set(coins).issubset(by_day.get(day, {})):
            raise ValueError(f"Missing exact price endpoint on {day}")
    columns = [*coins, "volume_usd_24hr"] if include_volume else list(coins)
    rows = [
        [day.isoformat(), *(prices.get(key) for key in columns)]
        for day, prices in by_day.items()
    ]
    return {"sql": sql, "columns": ["date", *columns], "rows": rows}


def examples(db):
    end = db.execute(
        "SELECT max(snapshot_date) FROM gold.crypto_dbt.daily_snapshot"
    ).fetchone()[0]
    return {
        "compare": price_example(db, end, 60, ("ethereum", "bitcoin")),
        "solana": price_example(db, end, 30, ("solana",)),
        "bitcoin": price_example(db, end, 45, ("bitcoin",), include_volume=True),
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    with open_gold(args.directory) as connection:
        data = examples(connection)
    args.output.write_text(json.dumps(data, indent=2) + "\n", encoding="utf-8")
