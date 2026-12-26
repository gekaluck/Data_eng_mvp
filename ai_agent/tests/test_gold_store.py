"""Finding, checking, caching and refreshing the newest Gold upload."""

import json
import shutil
import threading
from concurrent.futures import ThreadPoolExecutor

import pytest

from ai_agent.hosted.gold_store import (
    GoldStore,
    GoldUnavailable,
    folder_reader,
    s3_reader_from_env,
)

FIRST = "20261224T021033Z"
SECOND = "20261225T021033Z"
COUNT = "SELECT count(*) FROM gold.crypto_dbt.daily_snapshot"


class Clock:
    now = 0.0

    def __call__(self):
        return self.now


class CountingReader:
    def __init__(self, folder):
        self._read = folder_reader(folder)
        self.keys = []

    def __call__(self, key):
        self.keys.append(key)
        return self._read(key)


@pytest.fixture
def root(export):
    return export[0]


@pytest.fixture
def clock():
    return Clock()


@pytest.fixture
def reader(root):
    return CountingReader(root)


@pytest.fixture
def store(reader, clock):
    return GoldStore(reader, clock=clock)


def publish_second(root):
    """Upload a second run the way the exporter does, with the pointer last."""
    new = root / "runs" / SECOND
    shutil.copytree(root / "runs" / FIRST, new)
    for path in (new / "export.json", root / "latest.json"):
        path.write_text(path.read_text().replace(FIRST, SECOND))
    return new


def test_the_first_call_loads_and_later_calls_reuse_it(store, reader, clock):
    run = store.current()
    assert run.run == FIRST
    # The pointer, its record, two dbt files and five tables.
    assert len(reader.keys) == 9
    clock.now = 599
    assert store.current() is run
    assert len(reader.keys) == 9


def test_an_unchanged_pointer_costs_one_small_read(store, reader, clock):
    run = store.current()
    reader.keys.clear()
    clock.now = 601
    assert store.current() is run
    assert reader.keys == ["gold-export/latest.json"]
    clock.now = 1200
    store.current()
    assert len(reader.keys) == 1


def test_a_new_upload_replaces_the_run_without_breaking_the_old_one(store, root, clock):
    old = store.current()
    publish_second(root)
    clock.now = 601
    assert store.current().run == SECOND
    assert old.run == FIRST
    assert old.connection.cursor().execute(COUNT).fetchone() == (183,)


@pytest.mark.parametrize("problem", ["missing file", "row count", "pointer"])
def test_a_bad_upload_keeps_the_last_good_run(store, root, reader, clock, problem):
    good = store.current()
    new = publish_second(root)
    if problem == "missing file":
        (new / "weekly_roll_avg.parquet").unlink()
    elif problem == "row count":
        record = json.loads((new / "export.json").read_text())
        record["tables"]["daily_snapshot"]["rows"] = 1
        (new / "export.json").write_text(json.dumps(record))
    else:
        (root / "latest.json").write_text("not json")
    clock.now = 601
    assert store.current() is good

    # Not hammered: the next look is another ten minutes away.
    reader.keys.clear()
    clock.now = 1200
    assert store.current() is good
    assert reader.keys == []
    clock.now = 1202
    assert store.current() is good
    assert reader.keys


def test_a_failed_first_load_is_tried_again(store, root):
    saved = (root / "latest.json").read_text()
    (root / "latest.json").unlink()
    with pytest.raises(GoldUnavailable):
        store.current()
    (root / "latest.json").write_text(saved)
    assert store.current().run == FIRST


def test_visitors_arriving_together_load_the_run_once(store, reader):
    with ThreadPoolExecutor(8) as pool:
        runs = list(pool.map(lambda _: store.current(), range(8)))
    assert all(run is runs[0] for run in runs)
    assert len(reader.keys) == 9


def test_visitors_keep_the_old_run_while_a_new_one_loads(root, clock):
    read = folder_reader(root)
    loading, release = threading.Event(), threading.Event()

    def slow(key):
        if SECOND in key:
            loading.set()
            release.wait(5)
        return read(key)

    store = GoldStore(slow, clock=clock)
    old = store.current()
    publish_second(root)
    clock.now = 601
    with ThreadPoolExecutor(1) as pool:
        refreshed = pool.submit(store.current)
        assert loading.wait(5)
        assert store.current() is old
        release.set()
        assert refreshed.result(5).run == SECOND


def test_a_pointer_cannot_name_another_path(store, root, reader):
    path = root / "latest.json"
    path.write_text(path.read_text().replace(FIRST, "../../x"))
    with pytest.raises(GoldUnavailable):
        store.current()
    assert reader.keys == ["gold-export/latest.json"]


def test_errors_are_logged_without_their_text(root, caplog):
    def broken(key):
        raise RuntimeError("SECRET-MARKER")

    with pytest.raises(GoldUnavailable) as failure:
        GoldStore(broken).current()
    assert "SECRET-MARKER" not in caplog.text + str(failure.value)
    assert "RuntimeError" in caplog.text


def test_s3_settings_are_read_when_first_needed(monkeypatch):
    import boto3

    for name in ("BUCKET", "REGION", "KEY_ID", "SECRET"):
        monkeypatch.delenv(f"GOLD_S3_{name}", raising=False)
    read = s3_reader_from_env()
    with pytest.raises(GoldUnavailable):
        GoldStore(read).current()

    for name in ("BUCKET", "REGION", "KEY_ID", "SECRET"):
        monkeypatch.setenv(f"GOLD_S3_{name}", f" test-{name.lower()}\n")
    asked = {}

    class Body:
        def read(self):
            return b"data"

    class Client:
        def get_object(self, **kwargs):
            asked.update(kwargs)
            return {"Body": Body()}

    def client(service, **kwargs):
        asked.update(service=service, **kwargs)
        return Client()

    monkeypatch.setattr(boto3, "client", client)
    assert read("gold-export/latest.json") == b"data"
    asked.pop("config")
    assert asked == {
        "service": "s3",
        "region_name": "test-region",
        "aws_access_key_id": "test-key_id",
        "aws_secret_access_key": "test-secret",
        "Bucket": "test-bucket",
        "Key": "gold-export/latest.json",
    }
