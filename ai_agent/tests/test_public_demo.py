"""Check the actual publishable files, independent of the live Ask service."""

import json
import re
from zipfile import ZipFile

import pytest

from ai_agent.public_demo import (
    PUBLIC,
    UI,
    build,
    validate_examples,
    validate_recordings,
)
from ai_agent.public_snapshot import QUESTIONS, record_answer


def test_static_archive_is_self_contained(tmp_path):
    site = tmp_path / "portfolio" / "demo"
    with ZipFile(build(site)) as bundle:
        names = set(bundle.namelist())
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
            "demo.css",
            "demo.js",
            "demo-data.js",
            "demo-prices.json",
            "demo-recordings.json",
            "dom.js",
            "charts.js",
            "format.js",
            "fonts/archivo-latin.woff2",
            "fonts/OFL.txt",
        }
        assert names == {
            path.relative_to(site).as_posix()
            for path in site.rglob("*")
            if path.is_file()
        }
        for name in names:
            assert bundle.read(name) == (site / name).read_bytes()
        html = bundle.read("index.html").decode()
        assert 'src="public.js"' in html and 'id="demo"' in html
        # default-src is 'none', so the bundled font needs its own permission.
        assert "font-src 'self'" in html
        assert set(
            re.findall(r'url\("([^"]+)"\)', bundle.read("styles.css").decode())
        ) == {"fonts/archivo-latin.woff2"}
        assert bundle.read("fonts/archivo-latin.woff2").startswith(b"wOF2")
        assert "connect-src 'self'" in html and "form-action 'none'" in html
        # One form, sent by script. form-action stops the browser sending it anywhere itself.
        assert re.findall(r"<form[^>]*>", html) == ['<form class="try-form" hidden>']
        assert all(
            path in names
            for path in re.findall(r'(?:src|href)="([^"]+\.(?:css|js))"', html)
        )
        scripts = "\n".join(bundle.read(n).decode() for n in names if n.endswith(".js"))
        assert set(re.findall(r'from "\./([^"]+)"', scripts)) <= names
        # The Market page reads the service, never a packed copy that goes stale.
        source = bundle.read("market-source.js").decode()
        assert re.findall(r"fetchJson\(`([^?`]+)", source) == [
            "v1/views/market",
            "v1/views/coin",
        ]
        assert set(re.findall(r'fetchJson\("([^"]+)"', scripts)) == {
            "demo-prices.json",
            "demo-recordings.json",
            "ask-recordings.json",
            "v1/data",
        }
        # One GET helper, and one file that posts to one address.
        live = bundle.read("live-ask.js").decode()
        assert re.findall(r"fetch\(([^,]+),", live) == ['"v1/questions"']
        assert re.findall(r'method: "(\w+)"', live) == ["POST"]
        rest = scripts.replace(live, "")
        assert not re.search(r"method:|POST|XMLHttpRequest|sendBeacon", rest)
        assert re.findall(r"fetch\(([^,]+),", rest) == ["url"]
        contents = "\n".join(
            bundle.read(n).decode() for n in names if not n.endswith(".woff2")
        )
        # One exception to "no browser storage": this file remembers, under its own key,
        # that the tour invitation was answered (D082).
        memory = bundle.read("tour-memory.js").decode()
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
    archive = build(site)
    build(site)
    extra = site / "other.json"
    extra.write_text("private")
    with pytest.raises(ValueError, match="Unexpected files"):
        build(site)
    assert extra.read_text() == "private"
    with ZipFile(archive) as bundle:
        assert extra.name not in bundle.namelist()


def test_unexpected_files_in_an_allowed_folder_stop_the_build(tmp_path):
    site = tmp_path / "site"
    build(site)
    (site / "fonts" / "notes.txt").write_text("private")
    with pytest.raises(ValueError, match="Unexpected files"):
        build(site)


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
    for path in [*files, *PUBLIC.glob("*.js"), UI / "demo-recordings.json"]:
        text = path.read_text(encoding="utf-8")
        assert not re.search(
            r"One day makes a difference|count2[12]|story-example", text
        )


def test_the_public_site_opens_on_ask():
    html = (PUBLIC / "index.html").read_text(encoding="utf-8")
    tabs = ["ask", "demo", "market", "health", "about"]
    assert re.findall(r'data-tab="(\w+)"', html) == tabs
    shown = re.findall(r'<section class="view" id="(\w+)"(?![^>]*hidden)', html)
    assert shown == ["ask"]


def test_recorded_questions_are_the_ones_ask_offers():
    html = (UI / "index.html").read_text(encoding="utf-8")
    offered = re.findall(r'data-question="([^"]+)">([^<]+)</button>', html)
    assert [(label, question) for question, label in offered] == [*QUESTIONS.values()]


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


@pytest.mark.parametrize(
    "change", ["new_session", "metadata", "nested_row", "extra_cell"]
)
def test_reject_unreviewed_recordings(change):
    name = "demo-recordings.json"
    data = json.loads((UI / name).read_text(encoding="utf-8"))
    if change == "new_session":
        data["other"] = data["rank"]
    elif change == "metadata":
        data["rank"]["request_id"] = "private"
    elif change == "nested_row":
        data["rank"]["rows"][0][0] = {"trace": "private"}
    else:
        data["rank"]["rows"][0].append("private")
    with pytest.raises(ValueError, match="Review"):
        validate_examples(name, data)
