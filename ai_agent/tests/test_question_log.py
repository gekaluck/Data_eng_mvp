"""What the public site saves about each question, and how the owner reads it back (D093)."""

import json
import logging
import threading
from datetime import datetime

import pytest

from ai_agent.agent_service.contracts import PROMPT_VERSION
from ai_agent.agent_service.provider import ProviderError
from ai_agent.hosted import service
from ai_agent.hosted.question_log import question_log_from_env, question_saver
from ai_agent.hosted.service import create_hosted_app
from ai_agent.saved_questions import capture_settings, download, listing
from ai_agent.tests.test_agent_loop import FakeProvider
from ai_agent.tests.test_hosted_service import (
    DAILY,
    QUESTION,
    SECRET,
    SQL,
    EmptyStore,
    answering,
    plan,
    send,
    store,  # noqa: F401  (a fixture)
)

WRITER = ("ASK_LOG_S3_KEY_ID", "ASK_LOG_S3_SECRET")
VISITOR = {"x-forwarded-for": "203.0.113.9", "user-agent": "VISITOR-BROWSER"}


def ask(store, provider, save, question=QUESTION):  # noqa: F811
    app = create_hosted_app(store, lambda: provider, save)
    return send(
        app, "POST", "/v1/questions", json={"question": question}, headers=VISITOR
    )


def test_an_answer_is_saved_with_what_is_needed_to_check_it(store):  # noqa: F811
    saved = []
    reply = ask(store, answering(), saved.append).json()
    (record,) = saved
    assert record.pop("processing_ms") == record["duration_ms"] >= 0
    asked = datetime.fromisoformat(record.pop("asked_at"))
    answered = datetime.fromisoformat(record.pop("answered_at"))
    assert asked <= answered
    assert {k: v for k, v in record.items() if k not in ("duration_ms", "model")} == {
        "question": QUESTION,
        "outcome": "answered",
        "data_as_of": "2026-12-24",
        "gold_run": store.run.run,
        "prompt_version": PROMPT_VERSION,
        "sql": SQL,
        "reason": None,
        "answer": reply["answer"],
        "input_tokens": 30,
        "output_tokens": 15,
        "failed": [],
    }
    assert record["model"]


def test_nothing_about_the_visitor_is_saved(store):  # noqa: F811
    saved = []
    ask(store, answering(), saved.append)
    text = json.dumps(saved)
    assert "203.0.113.9" not in text
    assert "VISITOR-BROWSER" not in text


def test_a_declined_question_is_saved_with_its_reason(store):  # noqa: F811
    saved = []
    provider = FakeProvider(plan=[plan("refuse", "The data has no news.")])
    ask(store, provider, saved.append)
    assert saved[0]["outcome"] == "declined"
    assert saved[0]["reason"] == "The data has no news."
    assert saved[0]["answer"] is None


def test_failures_are_saved_without_internal_text(store):  # noqa: F811
    saved = []
    ask(store, FakeProvider(plan=[ProviderError(SECRET)]), saved.append)
    ask(EmptyStore(), answering(), saved.append)
    assert [r["outcome"] for r in saved] == ["failed", "unavailable"]
    assert all(r["question"] == QUESTION and r["failed"] for r in saved)
    assert saved[1]["data_as_of"] is None
    assert SECRET not in json.dumps(saved)


def test_a_failed_attempt_keeps_the_sql_it_tried(store):  # noqa: F811
    saved = []
    bad = f"SELECT no_such_column FROM {DAILY}"
    assert ask(store, answering(bad), saved.append).json()["outcome"] == "failed"
    assert saved[0]["sql"] == bad


def test_a_question_that_is_refused_at_the_door_is_not_saved(store):  # noqa: F811
    saved = []
    assert ask(store, answering(), saved.append, "  ").status_code == 422
    assert saved == []


def test_a_visitor_still_gets_the_answer_when_saving_fails(store, caplog):  # noqa: F811
    caplog.set_level(logging.DEBUG)

    def broken(record):
        raise RuntimeError(SECRET)

    assert ask(store, answering(), broken).json()["outcome"] == "answered"
    ours = "\n".join(
        r.getMessage() for r in caplog.records if r.name.startswith("ai_agent")
    )
    assert "question not saved: RuntimeError" in ours
    assert SECRET not in ours


def test_a_slow_save_does_not_hold_up_the_answer(store, monkeypatch, caplog):  # noqa: F811
    monkeypatch.setattr(service, "SAVE_SECONDS", 0.05)
    release = threading.Event()
    threading.Timer(1, release.set).start()
    reply = ask(store, answering(), lambda record: release.wait(5))
    assert reply.json()["outcome"] == "answered"
    assert "write outcome unknown" in caplog.text


def test_each_question_gets_its_own_dated_file():
    written = {}
    asked = "2026-12-27T23:59:59.101+00:00"
    save = question_saver(written.__setitem__)
    save({"asked_at": asked, "question": "Как дела?"})
    save({"asked_at": asked, "question": "Как дела?"})
    assert len(written) == 2
    for key, body in written.items():
        assert key.startswith("ask-questions/2026-12-27/235959101000-")
        assert key.endswith(".json")
        assert json.loads(body) == {
            "version": 2,
            "asked_at": asked,
            "question": "Как дела?",
        }


@pytest.fixture
def s3(monkeypatch):
    import boto3

    calls = []

    class Client:
        def put_object(self, **kwargs):
            calls.append(kwargs)

    def client(name, **kwargs):
        calls.append({"service": name, **kwargs})
        return Client()

    monkeypatch.setattr(boto3, "client", client)
    monkeypatch.setenv("GOLD_S3_BUCKET", " bucket\n")
    monkeypatch.setenv("GOLD_S3_REGION", "region")
    return calls


def test_saving_uses_its_own_key(monkeypatch, s3):
    for name in WRITER:
        monkeypatch.setenv(name, f" {name}\n")
    question_log_from_env()({"asked_at": "2026-12-27T18:05:09+00:00", "question": "q"})
    connection, put = s3
    config = connection.pop("config")
    assert config.retries["total_max_attempts"] == 1
    assert connection == {
        "service": "s3",
        "region_name": "region",
        "aws_access_key_id": "ASK_LOG_S3_KEY_ID",
        "aws_secret_access_key": "ASK_LOG_S3_SECRET",
    }
    assert put["Bucket"] == "bucket"
    assert put["Key"].startswith("ask-questions/")
    assert json.loads(put["Body"])["question"] == "q"


@pytest.mark.parametrize("missing", WRITER)
def test_saving_is_off_without_its_key(monkeypatch, s3, caplog, missing):
    for name in WRITER:
        monkeypatch.setenv(name, "x")
    monkeypatch.setenv(missing, " ")
    assert question_log_from_env() is None
    assert "Questions are not being saved" in caplog.text
    assert s3 == []


class Bucket:
    """Two pages of keys, listed out of order."""

    def __init__(self, records):
        self.records = records

    def get_paginator(self, name):
        assert name == "list_objects_v2"
        return self

    def paginate(self, *, Bucket, Prefix):
        assert (Bucket, Prefix) == ("bucket", "ask-questions/")
        for key in reversed(self.records):
            yield {"Contents": [{"Key": key}]}
        yield {}

    def get_object(self, *, Bucket, Key):
        import io

        return {"Body": io.BytesIO(json.dumps(self.records[Key]).encode())}


def record(question, outcome="answered"):
    return {
        "asked_at": "2026-12-27T18:05:09Z",
        "question": question,
        "outcome": outcome,
    }


def test_the_download_replaces_the_list_oldest_first(tmp_path):
    target = tmp_path / "local" / "saved.jsonl"
    keys = {
        "ask-questions/2026-12-27/a.json": record("first"),
        "ask-questions/2026-12-28/b.json": record("second", "failed"),
    }
    assert len(download(Bucket(keys), "bucket", target)) == 2
    lines = target.read_text(encoding="utf-8").splitlines()
    assert [json.loads(line)["question"] for line in lines] == ["first", "second"]
    # A question that S3 has deleted leaves this computer on the next download.
    keys.pop("ask-questions/2026-12-27/a.json")
    download(Bucket(keys), "bucket", target)
    assert len(target.read_text(encoding="utf-8").splitlines()) == 1


def test_a_failed_download_keeps_the_last_list(tmp_path):
    target = tmp_path / "saved.jsonl"
    target.write_text("kept", encoding="utf-8")

    class Broken(Bucket):
        def get_object(self, **kwargs):
            raise OSError

    with pytest.raises(OSError):
        download(Broken({"ask-questions/x.json": {}}), "bucket", target)
    assert target.read_text(encoding="utf-8") == "kept"


def test_a_question_cannot_control_the_terminal():
    text = listing([record("\x1b[2Jhello\nworld", "declined")])
    assert "\x1b" not in text
    assert len(text.splitlines()) == 1
    assert "declined" in text and "hello" in text


def test_settings_come_from_the_environment_then_the_env_file(tmp_path, monkeypatch):
    env = tmp_path / ".env"
    env.write_text(
        "# note\nCAPTURE_S3_BUCKET=from-file\nCAPTURE_S3_REGION='us-east-1'\n"
        "CAPTURE_S3_ACCESS_KEY_ID=id\nOTHER=x\n",
        encoding="utf-8",
    )
    for name in ("BUCKET", "REGION", "ACCESS_KEY_ID", "SECRET_ACCESS_KEY"):
        monkeypatch.delenv(f"CAPTURE_S3_{name}", raising=False)
    monkeypatch.setenv("CAPTURE_S3_BUCKET", "from-env")
    with pytest.raises(SystemExit, match="CAPTURE_S3_SECRET_ACCESS_KEY"):
        capture_settings(env)
    monkeypatch.setenv("CAPTURE_S3_SECRET_ACCESS_KEY", "s")
    assert capture_settings(env) == {
        "CAPTURE_S3_BUCKET": "from-env",
        "CAPTURE_S3_REGION": "us-east-1",
        "CAPTURE_S3_ACCESS_KEY_ID": "id",
        "CAPTURE_S3_SECRET_ACCESS_KEY": "s",
    }


def test_processing_and_persistence_are_measured_separately(store, monkeypatch, caplog):  # noqa: F811
    caplog.set_level(logging.INFO, logger="ai_agent.hosted")
    ticks = iter([0, 1, 1, 1.25, 1.25])
    monkeypatch.setattr(service, "perf_counter", lambda: next(ticks))
    saved = []
    ask(store, answering(), saved.append)
    assert saved[0]["processing_ms"] == 1000
    assert "ms=1250 processing_ms=1000 persistence_ms=250 save=saved" in caplog.text
