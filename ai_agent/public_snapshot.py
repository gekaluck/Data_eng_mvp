"""Save dated copies of the Market and Ask pages for the public demo (D084).

Reads this project's own app on this computer. "market" only reads fixed views and is
free. "ask" sends the four starter questions to the model, so it costs money each time.
"""

import argparse
import json
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from pathlib import Path
from time import perf_counter
from urllib.request import Request, urlopen
from uuid import uuid4

PUBLIC = Path(__file__).resolve().parent / "public"
WINDOWS = (1, 14, 60, 180)

# The starter questions on the local Ask page. A test keeps the two lists the same.
QUESTIONS = {
    "caps": (
        "Largest market caps",
        "Which five coins have the largest market cap in the latest snapshot?",
    ),
    "bitcoin": (
        "Bitcoin over 14 days",
        "How did Bitcoin’s daily price change over the last 14 days of data?",
    ),
    "ranks": (
        "Rank changes",
        "Which coins moved up the most in market cap rank compared with 30 days ago?",
    ),
    "solana": (
        "Solana averages",
        "What are the latest 7-snapshot averages for Solana’s price and volume?",
    ),
}
# Everything the answer shows. Request and model identifiers stay out of the public file.
ANSWER_FIELDS = (
    "answer",
    "sql",
    "result_columns",
    "result_rows",
    "result_view",
    "result_truncated",
    "result_stats",
    "tables_used",
    "caveats",
    "confidence",
    "profile",
)


def call(port, path, body=None):
    request = Request(f"http://127.0.0.1:{port}{path}")
    if body is not None:
        request.data = json.dumps(body).encode()
        request.add_header("Content-Type", "application/json")
    with urlopen(request, timeout=150) as response:
        return json.load(response)


def trim(table):
    """Drop everything but the data, such as query statistics."""
    return table and {"columns": table["columns"], "rows": table["rows"]}


def market_snapshot(read):
    """read(path) returns one view. Coin history is kept once, at the longest window."""
    views = {days: read(f"/v1/views/market?window={days}") for days in WINDOWS}
    latest = views[1]["latest"]
    anchor = views[1]["anchor_date"]
    # The pipeline may finish a new day while this runs.
    if any(v["latest"] != latest or v["anchor_date"] != anchor for v in views.values()):
        raise ValueError("The data changed during the capture. Run it again.")
    fields = ("snapshot_date", "price_usd", "wkly_roll_avg_price")
    ids = [row[latest["columns"].index("coin_id")] for row in latest["rows"]]

    def history(coin):
        trend = read(f"/v1/views/coin?coin={coin}&window={WINDOWS[-1]}")["trend"]
        places = [trend["columns"].index(field) for field in fields]
        return [[row[place] for place in places] for row in trend["rows"]]

    with ThreadPoolExecutor(3) as pool:
        coins = dict(zip(ids, pool.map(history, ids), strict=True))
    if any(not rows or rows[-1][0] > anchor for rows in coins.values()):
        raise ValueError("A coin's price history doesn't match the latest day.")
    return {
        "anchor_date": anchor,
        "latest": trim(latest),
        "windows": {
            str(days): {
                "window_start": view["window_start"],
                "change": trim(view["change"]),
                "market_trend": trim(view["market_trend"]),
            }
            for days, view in views.items()
        },
        "coin_columns": list(fields),
        "coins": coins,
    }


def record_answer(ask, label, question):
    """ask(question) returns one response envelope."""
    started = perf_counter()
    data = ask(question)
    seconds = round(perf_counter() - started, 1)
    if not data.get("answer"):
        raise ValueError(f"No answer to keep: {data.get('refusal_reason')}")
    return {
        "label": label,
        "question": question,
        "recorded": datetime.now(UTC).date().isoformat(),
        "seconds": seconds,
        "data": {field: data[field] for field in ANSWER_FIELDS},
    }


def save(name, data):
    path = PUBLIC / name
    text = json.dumps(data, ensure_ascii=False, separators=(",", ":"))
    path.write_text(text + "\n", encoding="utf-8", newline="\n")
    print(f"Saved {path} ({path.stat().st_size // 1024} KB)")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("page", choices=("market", "ask"))
    parser.add_argument("--port", type=int, default=8010)
    parser.add_argument("--only", choices=QUESTIONS, help="record one question again")
    args = parser.parse_args()
    if args.page == "market":
        save("market-snapshot.json", market_snapshot(lambda p: call(args.port, p)))
        return

    def ask(question):
        body = {
            "question": question,
            "profile": "fast",
            "request_id": f"public-{uuid4().hex[:12]}",
        }
        return call(args.port, "/v1/questions", body)

    path = PUBLIC / "ask-recordings.json"
    saved = json.loads(path.read_text(encoding="utf-8")) if path.exists() else {}
    for key in [args.only] if args.only else QUESTIONS:
        saved[key] = record_answer(ask, *QUESTIONS[key])
        # Save after each one, so a later failure doesn't lose an answer already paid for.
        save(path.name, saved)


if __name__ == "__main__":
    main()
