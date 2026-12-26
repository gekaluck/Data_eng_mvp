"""Keep the newest complete Gold upload loaded, and the last good one if it breaks."""

import json
import logging
import os
import re
import time
from collections.abc import Callable
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Lock

from ai_agent.gold_reader import ALLOW_LIST
from ai_agent.hosted.tools import GoldRun, open_run

logger = logging.getLogger("ai_agent.hosted")

PREFIX = "gold-export/"
REFRESH_SECONDS = 600
_RUN = re.compile(r"\d{8}T\d{6}Z")

ReadObject = Callable[[str], bytes]


class GoldUnavailable(Exception):
    """No complete Gold upload could be loaded."""


class GoldStore:
    """Hand out the current run, checking for a newer one at most every ten minutes."""

    def __init__(
        self,
        read_object: ReadObject,
        *,
        clock: Callable[[], float] = time.monotonic,
        refresh_seconds: float = REFRESH_SECONDS,
    ) -> None:
        self._read = read_object
        self._clock = clock
        self._refresh_seconds = refresh_seconds
        self._lock = Lock()
        self._run: GoldRun | None = None
        self._checked_at = 0.0

    def current(self) -> GoldRun:
        """Return one run to use for a whole request."""
        run = self._run
        if run is not None:
            if self._clock() - self._checked_at < self._refresh_seconds:
                return run
            # Someone else is already checking, so this visitor need not wait.
            if not self._lock.acquire(blocking=False):
                return run
        else:
            self._lock.acquire()
        try:
            return self._refresh()
        finally:
            self._lock.release()

    def _refresh(self) -> GoldRun:
        fresh = self._clock() - self._checked_at < self._refresh_seconds
        if self._run is not None and fresh:
            return self._run  # loaded while this request waited for the lock
        try:
            pointer = self._read(f"{PREFIX}latest.json")
            stamp = json.loads(pointer)["run"]
            if not isinstance(stamp, str) or not _RUN.fullmatch(stamp):
                raise ValueError("Invalid run stamp")
            if self._run is None or self._run.run != stamp:
                # The old run is not closed here: a question may still be using it.
                self._run = self._load(stamp, pointer)
        except Exception as exc:
            # The type only. Messages can hold bucket names or request details.
            logger.warning("gold refresh failed: %s", type(exc).__name__)
            if self._run is None:
                raise GoldUnavailable("No Gold upload could be loaded.") from exc
        self._checked_at = self._clock()
        return self._run

    def _load(self, stamp: str, pointer: bytes) -> GoldRun:
        """Copy one run into a temporary folder and open it with the usual checks."""
        tables = json.loads(ALLOW_LIST.read_text(encoding="utf-8"))["tables"]
        names = ["export.json", "manifest.json", "catalog.json"] + [
            f"{table.rsplit('.', 1)[-1]}.parquet" for table in tables
        ]
        with TemporaryDirectory() as temporary:
            root = Path(temporary)
            folder = root / "runs" / stamp
            folder.mkdir(parents=True)
            (root / "latest.json").write_bytes(pointer)
            for name in names:
                body = self._read(f"{PREFIX}runs/{stamp}/{name}")
                (folder / name).write_bytes(body)
            return open_run(root)


def folder_reader(directory: Path) -> ReadObject:
    """Read a local copy of `gold-export/` as if it were the bucket."""
    root = Path(directory).resolve(strict=True)
    return lambda key: (root / key.removeprefix(PREFIX)).read_bytes()


def s3_reader_from_env() -> ReadObject:
    """Read from S3. Settings are looked up on first use, so the site starts without them."""
    client = None

    def read(key: str) -> bytes:
        nonlocal client
        if client is None:
            import boto3
            from botocore.config import Config

            client = boto3.client(
                "s3",
                region_name=os.environ["GOLD_S3_REGION"].strip(),
                aws_access_key_id=os.environ["GOLD_S3_KEY_ID"].strip(),
                aws_secret_access_key=os.environ["GOLD_S3_SECRET"].strip(),
                config=Config(
                    connect_timeout=3, read_timeout=5, retries={"max_attempts": 2}
                ),
            )
        bucket = os.environ["GOLD_S3_BUCKET"].strip()
        return client.get_object(Bucket=bucket, Key=key)["Body"].read()

    return read
