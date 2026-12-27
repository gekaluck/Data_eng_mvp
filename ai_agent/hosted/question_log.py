"""Save each question asked on the public site to a private S3 folder (D093).

The key used here can only add files to that folder, so the site can't read them back.
"""

import json
import logging
import os
from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any
from uuid import uuid4

logger = logging.getLogger("ai_agent.hosted")

PREFIX = "ask-questions/"

SaveQuestion = Callable[[dict[str, Any]], None]


def question_saver(
    write_object: Callable[[str, bytes], None],
    *,
    clock: Callable[[], datetime] = lambda: datetime.now(UTC),
) -> SaveQuestion:
    """Write one file per question, named by its time so a listing is in order."""

    def save(record: dict[str, Any]) -> None:
        now = clock()
        key = f"{PREFIX}{now:%Y-%m-%d}/{now:%H%M%S}-{uuid4().hex}.json"
        body = {"version": 1, "asked_at": f"{now:%Y-%m-%dT%H:%M:%SZ}", **record}
        write_object(key, json.dumps(body, ensure_ascii=False).encode("utf-8"))

    return save


def question_log_from_env() -> SaveQuestion | None:
    """Return None without a key: the site then works as usual and saves nothing."""
    key_id = os.environ.get("ASK_LOG_S3_KEY_ID", "").strip()
    secret = os.environ.get("ASK_LOG_S3_SECRET", "").strip()
    if not key_id or not secret:
        logger.warning("Questions are not being saved: no ASK_LOG_S3_ key is set.")
        return None
    client = None

    def write(key: str, body: bytes) -> None:
        nonlocal client
        if client is None:
            import boto3
            from botocore.config import Config

            client = boto3.client(
                "s3",
                region_name=os.environ["GOLD_S3_REGION"].strip(),
                aws_access_key_id=key_id,
                aws_secret_access_key=secret,
                # One quick try. A visitor is waiting for the answer.
                config=Config(
                    connect_timeout=1,
                    read_timeout=2,
                    retries={"total_max_attempts": 1},
                ),
            )
        client.put_object(
            Bucket=os.environ["GOLD_S3_BUCKET"].strip(),
            Key=key,
            Body=body,
            ContentType="application/json",
        )

    return question_saver(write)
