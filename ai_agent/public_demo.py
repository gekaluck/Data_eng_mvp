"""Package only reviewed, static demo assets. No warehouse or agent required."""

import json
from pathlib import Path
from zipfile import ZIP_DEFLATED, ZipFile

ROOT = Path(__file__).resolve().parent
UI = ROOT / "agent_service" / "ui"
PUBLIC = ROOT / "public"
OUTPUT = ROOT / "runtime" / "public-demo"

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
    # styles.css loads the font by this relative path. The licence travels with it.
    "fonts/archivo-latin.woff2",
    "fonts/OFL.txt",
)
SHELL = (
    "index.html",
    "public.css",
    "public.js",
    "public-tour.js",
    "tour-memory.js",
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
                validate_examples(name, json.loads(data))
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
