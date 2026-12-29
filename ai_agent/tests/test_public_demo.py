"""Check the actual publishable files, independent of the live Ask service."""

import json
import os
import re
import subprocess
import sys

import pytest

from ai_agent.public_demo import (
    PUBLIC,
    SERVICE,
    UI,
    build,
    validate_recordings,
)
from ai_agent.public_snapshot import OPTIONAL, QUESTIONS, record_answer


def files_in(folder):
    return {
        path.relative_to(folder).as_posix()
        for path in folder.rglob("*")
        if path.is_file()
    }


def test_static_site_is_self_contained(tmp_path):
    static = build(tmp_path / "portfolio" / "demo") / "public"
    names = files_in(static)
    coins = {name for name in names if name.startswith("coins/")}
    assert coins == {
        f"coins/{path.name}"
        for path in (UI / "coins").iterdir()
        if path.suffix in (".svg", ".txt")
    }
    assert names - coins == {
        "ask-recordings.json",
        "public-ask.js",
        "live-ask.js",
        "example-cards.js",
        "coverage.js",
        "market-source.js",
        "market.js",
        "market-data.js",
        "market.css",
        "answer.js",
        "results.js",
        "tabs.js",
        "index.html",
        "public.js",
        "public.css",
        "public-tour.js",
        "tour.js",
        "tour.css",
        "tour-memory.js",
        "styles.css",
        "dom.js",
        "charts.js",
        "format.js",
        "fonts/archivo-latin.woff2",
        "fonts/OFL.txt",
    }
    html = (static / "index.html").read_bytes().decode()
    assert 'src="public.js"' in html
    # default-src is 'none', so the bundled font needs its own permission.
    assert "font-src 'self'" in html
    assert set(
        re.findall(r'url\("([^"]+)"\)', (static / "styles.css").read_bytes().decode())
    ) == {"fonts/archivo-latin.woff2"}
    assert (static / "fonts/archivo-latin.woff2").read_bytes().startswith(b"wOF2")
    assert "connect-src 'self'" in html and "form-action 'none'" in html
    # One form, sent by script. form-action stops the browser sending it anywhere itself.
    assert re.findall(r"<form[^>]*>", html) == ['<form class="composer">']
    assert all(
        path in names
        for path in re.findall(r'(?:src|href)="([^"]+\.(?:css|js))"', html)
    )
    scripts = "\n".join(
        (static / n).read_bytes().decode() for n in names if n.endswith(".js")
    )
    assert set(re.findall(r'from "\./([^"]+)"', scripts)) <= names
    # The Market page reads the service, never a packed copy that goes stale.
    source = (static / "market-source.js").read_bytes().decode()
    assert re.findall(r"fetchJson\(`([^?`]+)", source) == [
        "v1/views/market",
        "v1/views/coin",
    ]
    assert set(re.findall(r'fetchJson\("([^"]+)"', scripts)) == {
        "ask-recordings.json",
        "v1/data",
    }
    # One GET helper, and one file that posts to one address.
    live = (static / "live-ask.js").read_bytes().decode()
    assert re.findall(r"fetch\(([^,]+),", live) == ['"v1/questions"']
    assert re.findall(r'method: "(\w+)"', live) == ["POST"]
    rest = scripts.replace(live, "")
    assert not re.search(r"method:|POST|XMLHttpRequest|sendBeacon", rest)
    assert re.findall(r"fetch\(([^,]+),", rest) == ["url"]
    contents = "\n".join(
        (static / n).read_bytes().decode() for n in names if not n.endswith(".woff2")
    )
    # One exception to "no browser storage": this file remembers, under its own key,
    # that the tour invitation was answered (D082).
    memory = (static / "tour-memory.js").read_bytes().decode()
    assert re.findall(r"localStorage\.\w+\([^)]*\)", memory) == [
        "localStorage.getItem(KEY)",
        'localStorage.setItem(KEY, "1")',
    ]
    assert memory.count("localStorage") == 2
    assert re.findall(r'KEY = "([^"]+)"', memory) == ["market-trace.tour.public.v1"]
    contents = contents.replace(memory, memory.replace("localStorage", ""))
    assert not re.search(
        r"localhost|127\.0\.0\.1|localStorage|sessionStorage|WebSocket|"
        r"request_id|trace_id|model_id|access_token|api_key|sk-ant-|s3://|\.parquet",
        contents,
        re.IGNORECASE,
    )


def test_stale_files_do_not_get_published_or_deleted(tmp_path):
    site = tmp_path / "site"
    build(site)
    build(site)
    extra = site / "other.json"
    extra.write_text("private")
    with pytest.raises(ValueError, match="Unexpected files"):
        build(site)
    assert extra.read_text() == "private"


def test_unexpected_files_in_an_allowed_folder_stop_the_build(tmp_path):
    site = tmp_path / "site"
    build(site)
    (site / "public" / "fonts" / "notes.txt").write_text("private")
    with pytest.raises(ValueError, match="Unexpected files"):
        build(site)


def test_a_folder_linked_to_vercel_can_be_rebuilt(tmp_path):
    site = tmp_path / "site"
    build(site)
    (site / ".vercel").mkdir()
    (site / ".vercel" / "project.json").write_text("{}")
    (site / ".gitignore").write_text(".vercel")
    build(site)
    assert (site / ".vercel" / "project.json").read_text() == "{}"
    # Vercel's own tool can write keys here, and they would be deployed.
    (site / ".env.local").write_text("KEY=value")
    with pytest.raises(ValueError, match="Unexpected files"):
        build(site)


def test_the_service_folder_holds_only_what_it_needs(tmp_path):
    site = build(tmp_path / "site")
    names = {name for name in files_in(site) if not name.startswith("public/")}
    code = {name for name in names if name.startswith("ai_agent/")}
    assert names - code == {
        "app.py",
        "vercel.json",
        "requirements.txt",
        ".python-version",
        "config/ai-agent/allowed-tables.json",
    }
    assert code == {f"ai_agent/{name}" for name in SERVICE}
    assert all(name.endswith(".py") for name in code)
    assert not any(re.search(r"/(tests|eval|runtime|ui)/", name) for name in code)
    requirements = (site / "requirements.txt").read_text()
    assert "-r " not in requirements
    for package in ("fastapi", "anthropic", "duckdb==2.0.1", "boto3"):
        assert re.search(rf"^{package}", requirements, re.MULTILINE)
    assert json.loads((site / "vercel.json").read_text()) == {
        "framework": "fastapi",
        "functions": {"app.py": {"maxDuration": 60}},
    }
    assert (site / ".python-version").read_text().strip() == "3.12"


ALONE = """
import asyncio, json, sys
from pathlib import Path
from httpx import ASGITransport, AsyncClient
from app import app
from ai_agent.hosted.gold_store import GoldStore, folder_reader
from ai_agent.hosted.service import create_hosted_app

async def main():
    async def call(target, method, path, **kwargs):
        transport = ASGITransport(app=target)
        async with AsyncClient(transport=transport, base_url="http://site") as client:
            reply = await client.request(method, path, **kwargs)
            return [reply.status_code, reply.json()]
    question = {"json": {"question": "Which coin is largest?"}}
    loaded = create_hosted_app(GoldStore(folder_reader(Path(sys.argv[1]))), None)
    return {
        "question": await call(app, "POST", "/v1/questions", **question),
        "no_data": await call(app, "GET", "/v1/data"),
        "data": await call(loaded, "GET", "/v1/data"),
    }

result = asyncio.run(main())
result["modules"] = [
    module.__file__ for name, module in sys.modules.items()
    if name.split(".")[0] == "ai_agent"
]
print(json.dumps(result))
"""


def test_the_packaged_service_starts_alone(tmp_path, export):
    site = build(tmp_path / "site")
    secrets = ("ANTHROPIC", "GOLD_S3", "ASK_LOG", "AWS_", "PYTHONPATH")
    env = {k: v for k, v in os.environ.items() if not k.startswith(secrets)}
    # No sign-in saved on this computer may stand in for the missing key.
    env |= {"PYTHONDONTWRITEBYTECODE": "1", "APPDATA": str(tmp_path)}
    run = subprocess.run(
        [sys.executable, "-c", ALONE, str(export[0])],
        cwd=site,
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    assert run.returncode == 0, run.stderr
    result = json.loads(run.stdout.splitlines()[-1])
    status, reply = result["question"]
    assert (status, reply["outcome"]) == (200, "unavailable")
    assert result["no_data"][0] == 503
    assert result["data"] == [200, {"data_as_of": "2026-12-24"}]
    # A module missing from SERVICE would be found in this repository instead.
    for path in result["modules"]:
        assert os.path.realpath(path).startswith(os.path.realpath(site)), path


def test_the_question_box_says_that_questions_are_saved(tmp_path):
    page = build(tmp_path / "site") / "public" / "index.html"
    note = re.search(r'id="live-note">(.*?)</p>', page.read_text(encoding="utf-8"))[1]
    assert "saved with their answers" in note
    assert "Don’t include personal information" in note


def test_an_unlisted_folder_stops_the_build(tmp_path):
    site = tmp_path / "site"
    (site / "captures").mkdir(parents=True)
    with pytest.raises(ValueError, match="Unexpected files"):
        build(site)


@pytest.mark.parametrize("part", ["story", "market"])
def test_both_entry_points_share_the_same_markup(part):
    def shared(page):
        html = page.read_text(encoding="utf-8")
        return re.search(rf"<!-- {part}:start.*?<!-- {part}:end -->", html, re.DOTALL)[
            0
        ]

    assert shared(PUBLIC / "index.html") == shared(UI / "index.html")


def test_the_retired_example_is_gone():
    files = [PUBLIC / "index.html", *UI.glob("*.html"), *UI.glob("*.js")]
    for path in [*files, *PUBLIC.glob("*.js"), PUBLIC / "ask-recordings.json"]:
        text = path.read_text(encoding="utf-8")
        assert not re.search(
            r"One day makes a difference|count2[12]|story-example", text
        )


def test_the_public_site_opens_on_ask():
    html = (PUBLIC / "index.html").read_text(encoding="utf-8")
    tabs = ["ask", "market", "health", "about"]
    assert re.findall(r'data-tab="(\w+)"', html) == tabs
    shown = re.findall(r'<section class="view" id="(\w+)"(?![^>]*hidden)', html)
    assert shown == ["ask"]


@pytest.mark.parametrize("folder", [PUBLIC, UI])
def test_explore_is_gone_from_both_apps(folder):
    html = (folder / "index.html").read_text(encoding="utf-8")
    assert 'id="demo"' not in html and "#demo" not in html
    assert "Explore</a>" not in html and "Explore examples" not in html
    assert not list(folder.glob("demo*"))


def test_recorded_questions_are_the_ones_ask_offers():
    html = (UI / "index.html").read_text(encoding="utf-8")
    offered = re.findall(r'data-question="([^"]+)">([^<]+)</button>', html)
    assert [(label, question) for question, label in offered] == [*QUESTIONS.values()]


def test_ask_puts_the_box_first_then_the_examples_then_the_answer():
    html = (PUBLIC / "index.html").read_text(encoding="utf-8")
    parts = ['id="live-question"', 'class="example-cards"', 'class="entry"']
    places = [html.index(part) for part in parts]
    assert places == sorted(places)
    assert "Ask about the crypto market" in html
    assert "Explore recorded answers" in html
    assert 'id="view-mode"' in html
    assert '<a class="repo" href=' in html
    assert "try-invite" not in html


def test_every_card_has_a_question_that_can_be_recorded():
    script = (PUBLIC / "example-cards.js").read_text(encoding="utf-8")
    assert set(re.findall(r'id: "(\w+)"', script)) == set(QUESTIONS)


def test_the_page_can_launch_without_an_optional_example():
    saved = public_file("ask-recordings.json")
    for key in OPTIONAL:
        saved.pop(key, None)
    validate_recordings(saved)
    with pytest.raises(ValueError, match="question list"):
        validate_recordings({**saved, "other": saved["caps"]})
    del saved["caps"]
    with pytest.raises(ValueError, match="question list"):
        validate_recordings(saved)


def public_file(name):
    return json.loads((PUBLIC / name).read_text(encoding="utf-8"))


@pytest.mark.parametrize("change", ["metadata", "question", "nested", "no_answer"])
def test_reject_an_unreviewed_answer(change):
    saved = public_file("ask-recordings.json")
    if change == "metadata":
        saved["caps"]["data"]["model_id"] = "private"
    elif change == "question":
        saved["caps"]["question"] = "Something else?"
    elif change == "nested":
        saved["caps"]["data"]["result_rows"][0][0] = {"trace": "private"}
    else:
        saved["caps"]["data"]["answer"] = None
    with pytest.raises(ValueError, match="Review"):
        validate_recordings(saved)


def test_a_refusal_is_not_recorded_as_an_answer():
    with pytest.raises(ValueError, match="No answer"):
        record_answer(
            lambda q: {"answer": None, "refusal_reason": "No data"}, "Label", "Q?"
        )


def test_about_quotes_the_recorded_hourly_refusal():
    evaluation = PUBLIC.parent / "eval"
    cases = json.loads((evaluation / "cases/dev.json").read_text(encoding="utf-8"))
    report = json.loads(
        (evaluation / "reports/v4-dev-fast.json").read_text(encoding="utf-8")
    )
    key = "refuse-hourly-grain"
    case = next(item for item in cases["cases"] if item["id"] == key)
    trial = next(item for item in report["trials"] if item["case_id"] == key)
    html = (PUBLIC / "index.html").read_text(encoding="utf-8")
    assert trial["outcome"] == "refusal"
    assert trial["refusal_reason"] in html
    assert case["question"].replace("'", "&#x27;") in html
    assert trial["request_id"] not in html
    assert "#about?section=checks" in html
