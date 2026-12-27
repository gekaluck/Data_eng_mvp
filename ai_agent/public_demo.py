"""Package the public site for Vercel: reviewed static files and the live service (D090)."""

import json
from pathlib import Path

from ai_agent.public_snapshot import ANSWER_FIELDS, OPTIONAL, QUESTIONS

ROOT = Path(__file__).resolve().parent
UI = ROOT / "agent_service" / "ui"
PUBLIC = ROOT / "public"
OUTPUT = ROOT / "runtime" / "public-site"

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
    "example-cards.js",
    "coverage.js",
    "market-source.js",
    "tour-memory.js",
    "ask-recordings.json",
)

# Every module the hosted service imports, and nothing else. A test starts the packaged copy.
SERVICE = (
    "__init__.py",
    "gold_reader.py",
    "agent_service/__init__.py",
    "agent_service/claims.py",
    "agent_service/contracts.py",
    "agent_service/grounding.py",
    "agent_service/loop.py",
    "agent_service/mcp_tools.py",
    "agent_service/prompts.py",
    "agent_service/provider.py",
    "agent_service/summaries.py",
    "agent_service/tracing.py",
    "agent_service/views.py",
    "hosted/__init__.py",
    "hosted/duckdb_engine.py",
    "hosted/gold_store.py",
    "hosted/service.py",
    "hosted/tools.py",
    "mcp_server/__init__.py",
    "mcp_server/allow_list.py",
    "mcp_server/audit.py",
    "mcp_server/budget.py",
    "mcp_server/dbt_artifacts.py",
    "mcp_server/errors.py",
    "mcp_server/metadata_models.py",
    "mcp_server/metadata_tools.py",
    "mcp_server/query_executor.py",
    "mcp_server/query_explainer.py",
    "mcp_server/query_sampler.py",
    "mcp_server/sql_validator.py",
    "mcp_server/trino_metadata.py",
)


def check_table(table, where):
    """Named columns, and rows of plain values that match them."""
    columns, rows = table["columns"], table["rows"]
    if not rows or not all(isinstance(column, str) for column in columns):
        raise ValueError(f"Review the public columns for {where}")
    for row in rows:
        if len(row) != len(columns) or any(isinstance(v, (dict, list)) for v in row):
            raise ValueError(f"Review the public rows for {where}")


def validate_recordings(recordings):
    """The answers the Ask page replays (D084)."""
    if not set(QUESTIONS) - OPTIONAL <= set(recordings) <= set(QUESTIONS):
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
        expected = {"rank", "drops", "coverage"}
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


def requirements(path):
    """One flat list, because Vercel gets a single requirements file."""
    lines = []
    for line in path.read_text(encoding="utf-8").splitlines():
        if line.startswith("-r "):
            lines += requirements(path.parent / line.removeprefix("-r ").strip())
        elif line and not line.startswith("#"):
            lines.append(line)
    return lines


def unexpected(path, output, assets):
    """Allow only the listed files and the folders that hold them."""
    name = path.relative_to(output).as_posix()
    # Resolving also catches Windows junctions, which is_symlink() misses.
    if path.resolve() != output.resolve() / name:
        return True
    # Vercel's tool links the folder to its project with these two.
    if name in (".vercel", ".gitignore") or name.startswith(".vercel/"):
        return False
    if path.is_dir():
        return not any(asset.startswith(name + "/") for asset in assets)
    return not path.is_file() or name not in assets


def read(path):
    if path.is_symlink():
        raise ValueError(f"Unexpected link at {path}")
    return path.read_bytes()


def build(output=OUTPUT):
    """Write a folder ready to deploy: static files in public/, and the service beside it."""
    assets = {}
    for folder, names in ((PUBLIC, SHELL), (UI, SHARED)):
        for name in names:
            data = read(folder / name)
            if name.endswith(".json"):
                if name == "ask-recordings.json":
                    validate_recordings(json.loads(data))
                else:
                    validate_examples(name, json.loads(data))
            assets[f"public/{name}"] = data
    for name in SERVICE:
        assets[f"ai_agent/{name}"] = read(ROOT / name)
    allow_list = "config/ai-agent/allowed-tables.json"
    assets[allow_list] = read(ROOT.parent / allow_list)
    assets["app.py"] = read(ROOT / "hosted" / "vercel_app.py")
    packages = "\n".join(requirements(ROOT / "requirements-hosted.txt"))
    assets["requirements.txt"] = f"{packages}\n".encode()
    assets[".python-version"] = b"3.12\n"
    # Name the framework: the Vercel project may still be set up for a static site.
    settings = {
        "framework": "fastapi",
        "functions": {"app.py": {"maxDuration": 60}},
    }
    assets["vercel.json"] = json.dumps(settings, indent=2).encode()

    output.mkdir(parents=True, exist_ok=True)
    if output.is_symlink() or any(
        unexpected(path, output, assets) for path in output.rglob("*")
    ):
        raise ValueError(
            f"Unexpected files or links in {output}. Use a fresh directory."
        )
    for name, data in assets.items():
        target = output / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(data)
    return output


if __name__ == "__main__":
    print(f"Ready to deploy: {build()}")
