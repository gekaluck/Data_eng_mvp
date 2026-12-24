"""Check the actual publishable files, independent of the live Ask service."""

import json
import re
from zipfile import ZipFile

import pytest

from ai_agent.public_demo import UI, build, validate_examples


def test_static_archive_is_self_contained(tmp_path):
    site = tmp_path / "portfolio" / "demo"
    with ZipFile(build(site)) as bundle:
        names = set(bundle.namelist())
        assert names == {
            "index.html",
            "public.js",
            "public.css",
            "styles.css",
            "demo.css",
            "demo.js",
            "demo-data.js",
            "demo-prices.json",
            "demo-recordings.json",
            "dom.js",
            "charts.js",
            "format.js",
        }
        assert names == {path.name for path in site.iterdir()}
        for name in names:
            assert bundle.read(name) == (site / name).read_bytes()
        html = bundle.read("index.html").decode()
        assert 'src="public.js"' in html and 'id="demo"' in html
        assert "connect-src 'self'" in html and "form-action 'none'" in html
        assert "<form" not in html and "<input" not in html
        assert all(
            path in names
            for path in re.findall(r'(?:src|href)="([^"]+\.(?:css|js))"', html)
        )
        scripts = "\n".join(bundle.read(n).decode() for n in names if n.endswith(".js"))
        assert set(re.findall(r'from "\./([^"]+)"', scripts)) <= names
        assert set(re.findall(r'fetchJson\("([^"]+)"', scripts)) == {
            "demo-prices.json",
            "demo-recordings.json",
        }
        assert scripts.count("fetch(") == 1
        assert "fetch(url," in scripts
        contents = "\n".join(bundle.read(n).decode() for n in names)
        assert not re.search(
            r"/v1/|localhost|127\.0\.0\.1|localStorage|sessionStorage|WebSocket|"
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
