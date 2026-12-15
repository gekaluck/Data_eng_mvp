"""Tests for the cloud capture's skip-if-captured path (D053, I35).

The capture workflow fires several times per UTC day. These tests pin the rule that
makes that cheap: once today's object is in the bucket, a run exits before it
calls CoinCap, and no run ever overwrites a snapshot that is already there.
"""

import importlib.util
from datetime import date
from pathlib import Path

import pytest
from botocore.exceptions import ClientError

from utils.run_dates import bronze_assets_key

SCRIPT_PATH = Path(__file__).resolve().parent.parent / "scripts" / "capture_daily_snapshot.py"
KEY = bronze_assets_key(date(2026, 12, 3))


@pytest.fixture
def capture(monkeypatch):
    """Load the script as a module, with the bucket env vars it checks set."""
    spec = importlib.util.spec_from_file_location("capture_daily_snapshot", SCRIPT_PATH)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    for name in module.REQUIRED_UPLOAD_ENVVARS:
        monkeypatch.setenv(name, "test-value")
    return module


def _client_error(code: str, operation: str) -> ClientError:
    return ClientError({"Error": {"Code": code, "Message": code}}, operation)


class FakeS3:
    """Just enough of an S3 client: one listing response, records every PUT."""

    def __init__(self, existing_keys=(), list_error=None, put_error=None):
        self.existing_keys = list(existing_keys)
        self.list_error = list_error
        self.put_error = put_error
        self.puts = []

    def list_objects_v2(self, Bucket, Prefix, MaxKeys):
        if self.list_error:
            raise self.list_error
        contents = [{"Key": k} for k in self.existing_keys if k.startswith(Prefix)][:MaxKeys]
        return {"KeyCount": len(contents), "Contents": contents} if contents else {"KeyCount": 0}

    def put_object(self, **kwargs):
        if self.put_error:
            raise self.put_error
        self.puts.append(kwargs)


def _run(capture, monkeypatch, fake, fetch=lambda: b"parquet-bytes"):
    monkeypatch.setattr(capture, "_make_client", lambda: fake)
    monkeypatch.setattr(capture, "_fetch_snapshot_parquet", fetch)
    return capture.main(["--date", "2026-12-03"])


def test_skips_before_calling_coincap_when_today_is_captured(capture, monkeypatch):
    """The point of D053: the extra daily runs spend no API credits."""

    def must_not_fetch():
        raise AssertionError("fetched from CoinCap although the day is already captured")

    fake = FakeS3(existing_keys=[KEY])
    assert _run(capture, monkeypatch, fake, fetch=must_not_fetch) == 0
    assert fake.puts == []


def test_captures_when_today_is_missing_and_never_overwrites(capture, monkeypatch):
    fake = FakeS3()
    assert _run(capture, monkeypatch, fake) == 0
    assert len(fake.puts) == 1
    assert fake.puts[0]["Key"] == KEY
    assert fake.puts[0]["Body"] == b"parquet-bytes"
    assert fake.puts[0]["IfNoneMatch"] == "*"


def test_a_similar_key_does_not_count_as_captured(capture, monkeypatch):
    """The listing is a prefix match; only the exact key means the day is done."""
    fake = FakeS3(existing_keys=[KEY + ".bak"])
    assert _run(capture, monkeypatch, fake) == 0
    assert len(fake.puts) == 1


def test_fails_open_without_list_permission(capture, monkeypatch, caplog):
    """No s3:ListBucket yet: capture anyway, so a missing grant never costs a day."""
    fake = FakeS3(list_error=_client_error("AccessDenied", "ListObjectsV2"))
    assert _run(capture, monkeypatch, fake) == 0
    assert len(fake.puts) == 1
    assert "lacks s3:ListBucket" in caplog.text


def test_keeps_the_first_snapshot_when_the_conditional_put_loses(capture, monkeypatch):
    """Fail-open path: the object exists after all, so S3 answers 412 and we keep it."""
    fake = FakeS3(
        list_error=_client_error("AccessDenied", "ListObjectsV2"),
        put_error=_client_error("PreconditionFailed", "PutObject"),
    )
    assert _run(capture, monkeypatch, fake) == 0


def test_other_bucket_errors_still_fail_the_run(capture, monkeypatch):
    """Only AccessDenied fails open; a wrong bucket name must stay a red run."""
    fake = FakeS3(list_error=_client_error("NoSuchBucket", "ListObjectsV2"))
    with pytest.raises(ClientError):
        _run(capture, monkeypatch, fake)
