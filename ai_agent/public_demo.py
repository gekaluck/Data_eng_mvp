"""Package only reviewed, static demo assets. No warehouse or agent required."""

import json
from functools import partial
from pathlib import Path
from zipfile import ZIP_DEFLATED, ZipFile

from ai_agent.public_snapshot import ANSWER_FIELDS, QUESTIONS

ROOT = Path(__file__).resolve().parent
UI = ROOT / "agent_service" / "ui"
PUBLIC = ROOT / "public"
OUTPUT = ROOT / "runtime" / "public-demo"

COINS = (
    "ada",
    "avax",
    "bch",
    "bnb",
    "btc",
    "cc",
    "dai",
    "doge",
    "eth",
    "hype",
    "leo",
    "link",
    "sol",
    "steth",
    "sui",
    "trx",
    "usdc",
    "usde",
    "usds",
    "usdt",
    "wbtc",
    "weeth",
    "weth",
    "wsteth",
    "xlm",
    "xmr",
    "xrp",
    "zec",
)

# Never copy the UI directory wholesale. Its normal entry point starts the live app.
SHARED = (
    "styles.css",
    "demo.css",
    "charts.js",
    "dom.js",
    "format.js",
    "demo-data.js",
    "demo.js",
    "demo-prices.json",
    "demo-recordings.json",
    "tour.js",
    "tour.css",
    "tabs.js",
    "answer.js",
    "results.js",
    "market.js",
    "market-data.js",
    "market.css",
    # styles.css loads the font by this relative path. The licence travels with it.
    "fonts/archivo-latin.woff2",
    "fonts/OFL.txt",
    *(f"coins/{name}.svg" for name in COINS),
    "coins/LICENSE-bgd.txt",
    "coins/LICENSE-web3icons.txt",
)
SHELL = (
    "index.html",
    "public.css",
    "public.js",
    "public-tour.js",
    "public-ask.js",
    "live-ask.js",
    "coverage.js",
    "market-source.js",
    "tour-memory.js",
    "market-snapshot.json",
    "ask-recordings.json",
)


def check_table(table, where):
    """Named columns, and rows of plain values that match them."""
    columns, rows = table["columns"], table["rows"]
    if not rows or not all(isinstance(column, str) for column in columns):
        raise ValueError(f"Review the public columns for {where}")
    for row in rows:
        if len(row) != len(columns) or any(isinstance(v, (dict, list)) for v in row):
            raise ValueError(f"Review the public rows for {where}")


def validate_market(market):
    """The dated copy of the Market page (D084)."""
    fields = {"anchor_date", "latest", "windows", "coin_columns", "coins"}
    if set(market) != fields or set(market["windows"]) != {"1", "14", "60", "180"}:
        raise ValueError("Review the public Market fields")
    if set(market["latest"]) != {"columns", "rows"}:
        raise ValueError("Review the public Market fields for the latest day")
    check_table(market["latest"], "the latest day")
    for days, view in market["windows"].items():
        if set(view) != {"window_start", "change", "market_trend"}:
            raise ValueError(f"Review the public Market fields for {days} days")
        for key in ("change", "market_trend"):
            if view[key] is not None:
                if set(view[key]) != {"columns", "rows"}:
                    raise ValueError(f"Review the public Market fields for {key}")
                check_table(view[key], f"{key}, {days} days")
    if market["coin_columns"] != ["snapshot_date", "price_usd", "wkly_roll_avg_price"]:
        raise ValueError("Review the public coin columns")
    place = market["latest"]["columns"].index("coin_id")
    if set(market["coins"]) != {row[place] for row in market["latest"]["rows"]}:
        raise ValueError("Review the public coin list")
    for coin, rows in market["coins"].items():
        check_table({"columns": market["coin_columns"], "rows": rows}, coin)


def validate_recordings(recordings):
    """The answers the Ask page replays (D084)."""
    if set(recordings) != set(QUESTIONS):
        raise ValueError("Review the recorded question list")
    for key, item in recordings.items():
        if set(item) != {"label", "question", "recorded", "seconds", "data"}:
            raise ValueError(f"Review the recorded fields for {key}")
        if set(item["data"]) != set(ANSWER_FIELDS) or not item["data"]["answer"]:
            raise ValueError(f"Review the recorded answer for {key}")
        if (item["label"], item["question"]) != QUESTIONS[key]:
            raise ValueError(f"Review the recorded question for {key}")
        data = item["data"]
        check_table(
            {"columns": data["result_columns"], "rows": data["result_rows"]}, key
        )


def validate_examples(name, examples):
    """Fail closed on extra recordings or metadata from a private session."""
    if name == "demo-prices.json":
        expected = {"bitcoin", "solana", "compare"}
        fields = {"columns", "rows", "sql"}
    else:
        expected = {"rank", "count21", "count22", "drops", "coverage"}
        fields = {
            "columns",
            "rows",
            "sql",
            "label",
            "source",
            "recorded",
            "question",
            "answer",
            "dates",
            "note",
        }
    if set(examples) != expected:
        raise ValueError(f"Review the public example list in {name}")
    for key, item in examples.items():
        if set(item) != (fields | {"view"} if key == "drops" else fields):
            raise ValueError(f"Review the public fields for {key}")
        if "view" in item and set(item["view"]) != {"kind", "x", "y"}:
            raise ValueError(f"Review the public chart for {key}")
        if not item["rows"] or any(
            not isinstance(row, list)
            or len(row) != len(item["columns"])
            or any(isinstance(value, (dict, list)) for value in row)
            for row in item["rows"]
        ):
            raise ValueError(f"Review the public rows for {key}")
        if not all(isinstance(column, str) for column in item["columns"]) or any(
            not isinstance(item[field], str)
            for field in fields - {"columns", "rows", "dates"}
        ):
            raise ValueError(f"Unexpected metadata for {key}")
        if not all(isinstance(day, str) for day in item.get("dates", [])):
            raise ValueError(f"Review the public dates for {key}")


def unexpected(path, output, assets):
    """Allow only the listed files and the folders that hold them."""
    name = path.relative_to(output).as_posix()
    # Resolving also catches Windows junctions, which is_symlink() misses.
    if path.resolve() != output.resolve() / name:
        return True
    if path.is_dir():
        return not any(asset.startswith(name + "/") for asset in assets)
    return not path.is_file() or name not in assets


def build(output=OUTPUT):
    assets = {}
    for folder, names in ((PUBLIC, SHELL), (UI, SHARED)):
        for name in names:
            path = folder / name
            if path.is_symlink():
                raise ValueError(f"Unexpected link at {path}")
            data = path.read_bytes()
            if name.endswith(".json"):
                check = {
                    "market-snapshot.json": validate_market,
                    "ask-recordings.json": validate_recordings,
                }.get(name, partial(validate_examples, name))
                check(json.loads(data))
            assets[name] = data

    output.mkdir(parents=True, exist_ok=True)
    archive = output.parent / (output.name + ".zip")
    if (
        output.is_symlink()
        or archive.is_symlink()
        or any(unexpected(path, output, assets) for path in output.rglob("*"))
    ):
        raise ValueError(
            f"Unexpected files or links in {output}. Use a fresh directory."
        )
    with ZipFile(archive, "w", ZIP_DEFLATED) as bundle:
        for name, data in assets.items():
            target = output / name
            target.parent.mkdir(exist_ok=True)
            target.write_bytes(data)
            bundle.writestr(name, data)
    return archive


if __name__ == "__main__":
    archive = build()
    print(f"Static site: {OUTPUT}")
    print(f"Archive: {archive}")
