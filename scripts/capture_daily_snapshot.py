"""Capture one daily CoinCap /assets snapshot into an S3-compatible bucket.

This is the cloud-side, laptop-independent daily capture. It runs in GitHub
Actions on a schedule and writes a raw Parquet snapshot to a durable bucket
(Cloudflare R2 or AWS S3), using the *same* Pydantic validation, Parquet shape,
and object-key layout as the local Bronze DAG (`dags/bronze_coincap.py`), so the
local pipeline can later ingest it unchanged.

The workflow fires several times per UTC day (D053), because GitHub's scheduled
runs drift by many hours and a single daily slot can skip a whole UTC day (I35).
Only the first run of a day captures. Every later run sees today's object already
in the bucket and exits *before* calling CoinCap, so the extra runs cost no credits.

Config is read entirely from environment variables (set as GitHub Actions
secrets); nothing sensitive is hardcoded. See `.env.example` for the full list.

Usage:
    python scripts/capture_daily_snapshot.py            # capture today (UTC)
    python scripts/capture_daily_snapshot.py --date 2026-07-12   # relabel only; see docs
    python scripts/capture_daily_snapshot.py --dry-run  # fetch+build, no upload
"""

from __future__ import annotations

import argparse
import logging
import os
import sys
from datetime import date, datetime, timezone
from pathlib import Path

import requests

# Reuse the local pipeline's data contract, Parquet builder, and key layout so the
# cloud capture stays compatible with what Bronze writes. `dags/` holds all three.
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "dags"))
from utils.bronze_snapshot import build_snapshot_parquet  # noqa: E402
from utils.coincap_api import format_coincap_request_error  # noqa: E402
from utils.run_dates import bronze_assets_key  # noqa: E402

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger("capture_daily_snapshot")

COINCAP_API_BASE_URL = os.getenv("COINCAP_API_BASE_URL", "https://rest.coincap.io/v3").rstrip("/")
COINCAP_ASSETS_PATH = os.getenv("COINCAP_ASSETS_PATH", "/assets")
COINCAP_URL = f"{COINCAP_API_BASE_URL}{COINCAP_ASSETS_PATH}"
COINCAP_API_KEY = os.getenv("COINCAP_API_KEY", "").strip()
COINCAP_LIMIT = int(os.getenv("COINCAP_LIMIT", "20"))

# Env vars that must be present for the upload to succeed. We check these (and
# boto3) BEFORE fetching, so a misconfigured run fails fast instead of wasting a
# CoinCap call/credit on data it can't store.
REQUIRED_UPLOAD_ENVVARS = (
    "CAPTURE_S3_ENDPOINT_URL",
    "CAPTURE_S3_ACCESS_KEY_ID",
    "CAPTURE_S3_SECRET_ACCESS_KEY",
    "CAPTURE_S3_BUCKET",
)


def _resolve_capture_date(date_arg: str | None) -> date:
    """The snapshot's partition date: an explicit override, else today (UTC)."""
    if date_arg:
        return datetime.strptime(date_arg, "%Y-%m-%d").date()
    return datetime.now(timezone.utc).date()


def _fetch_snapshot_parquet() -> bytes:
    """Fetch, validate, and serialize the /assets snapshot exactly like Bronze."""
    headers = {}
    if COINCAP_API_KEY:
        headers["Authorization"] = f"Bearer {COINCAP_API_KEY}"
    elif "rest.coincap.io" in COINCAP_API_BASE_URL:
        raise RuntimeError("COINCAP_API_KEY is required. Set it as a GitHub Actions secret.")

    logger.info("Fetching top %d assets from %s", COINCAP_LIMIT, COINCAP_URL)
    try:
        response = requests.get(
            COINCAP_URL,
            params={"limit": COINCAP_LIMIT},
            headers=headers,
            timeout=30,
        )
        response.raise_for_status()
        raw_json = response.json()
    except requests.exceptions.RequestException as exc:
        raise RuntimeError(format_coincap_request_error(exc, COINCAP_URL)) from exc

    # Same builder the Bronze DAG uses, so the snapshot this uploads can be copied
    # into Bronze unchanged — including the provenance columns (H5).
    return build_snapshot_parquet(raw_json)


class AlreadyCaptured(Exception):
    """The bucket already holds a snapshot for this date; nothing to do."""


def _make_client():
    """An S3 client for the capture bucket (AWS S3, R2 or MinIO)."""
    import boto3  # imported here so --dry-run needs no AWS deps

    return boto3.client(
        "s3",
        endpoint_url=os.environ["CAPTURE_S3_ENDPOINT_URL"],
        aws_access_key_id=os.environ["CAPTURE_S3_ACCESS_KEY_ID"],
        aws_secret_access_key=os.environ["CAPTURE_S3_SECRET_ACCESS_KEY"],
        region_name=os.getenv("CAPTURE_S3_REGION", "auto"),
    )


def _error_code(exc: Exception) -> str:
    """The S3 error code of a botocore ClientError ("" for anything else)."""
    return str(getattr(exc, "response", {}).get("Error", {}).get("Code", ""))


def _already_captured(client, bucket: str, key: str) -> bool:
    """True if `key` is already in the bucket. Called before any CoinCap request.

    Uses ListObjectsV2 on the exact key, which needs only `s3:ListBucket`: the
    writer key still cannot read object contents. Without that permission the
    check gets AccessDenied, and we *fail open* — warn and capture anyway — so a
    missing grant costs credits but never costs a day. The conditional upload in
    `_upload_to_bucket` still stops that capture from overwriting the first one.
    """
    try:
        response = client.list_objects_v2(Bucket=bucket, Prefix=key, MaxKeys=1)
    except Exception as exc:
        if _error_code(exc) == "AccessDenied":
            logger.warning(
                "Cannot check whether s3://%s/%s exists (AccessDenied: the writer key lacks "
                "s3:ListBucket). Capturing anyway; every scheduled run will spend CoinCap "
                "credits until the grant is added. See docs/autonomous-daily-capture.md.",
                bucket,
                key,
            )
            return False
        raise
    return any(obj.get("Key") == key for obj in response.get("Contents", []))


def _check_upload_prerequisites() -> None:
    """Fail fast (before spending a CoinCap call) if the upload can't succeed.

    Verifies the bucket env vars are set and boto3 is importable, so a
    misconfigured run never wastes an API request on data it cannot store.
    """
    missing = [name for name in REQUIRED_UPLOAD_ENVVARS if not os.getenv(name)]
    if missing:
        raise RuntimeError(
            "Cannot upload: missing env var(s): "
            + ", ".join(missing)
            + ". Set them (as GitHub Actions secrets) before running."
        )
    try:
        import boto3  # noqa: F401
    except ImportError as exc:
        raise RuntimeError(
            "Cannot upload: boto3 is not installed (pip install boto3)."
        ) from exc


def _upload_to_bucket(client, bucket: str, parquet_bytes: bytes, key: str) -> None:
    """Write the snapshot to the capture bucket, never replacing an existing one.

    `IfNoneMatch="*"` is an S3 conditional write: it fails with 412 if the key
    already exists, and needs only `s3:PutObject`. It is the backstop for the
    fail-open path in `_already_captured`, so a day's first snapshot is the one
    that stays, whichever later run also got as far as fetching.
    """
    try:
        client.put_object(Bucket=bucket, Key=key, Body=parquet_bytes, IfNoneMatch="*")
    except Exception as exc:
        if _error_code(exc) == "PreconditionFailed":
            raise AlreadyCaptured(key) from exc
        raise
    logger.info("Uploaded %d bytes to s3://%s/%s", len(parquet_bytes), bucket, key)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Capture a daily CoinCap snapshot to a bucket.")
    parser.add_argument("--date", help="Override the capture date (YYYY-MM-DD, UTC). Default: today.")
    parser.add_argument("--dry-run", action="store_true", help="Fetch and build parquet but skip the upload.")
    args = parser.parse_args(argv)

    capture_date = _resolve_capture_date(args.date)
    key = bronze_assets_key(capture_date)
    logger.info("Capture date %s -> key %s", capture_date.isoformat(), key)

    if args.dry_run:
        parquet_bytes = _fetch_snapshot_parquet()
        logger.info("--dry-run: built %d parquet bytes, skipping upload.", len(parquet_bytes))
        return 0

    # Validate we can store the result, and that we still need to, before spending
    # a CoinCap call on it. Most scheduled runs end here (D053).
    _check_upload_prerequisites()
    client = _make_client()
    bucket = os.environ["CAPTURE_S3_BUCKET"]
    if _already_captured(client, bucket, key):
        logger.info("s3://%s/%s already exists; %s is captured. Skipping.", bucket, key, capture_date)
        return 0

    parquet_bytes = _fetch_snapshot_parquet()

    try:
        _upload_to_bucket(client, bucket, parquet_bytes, key)
    except AlreadyCaptured:
        # Only reachable when the existence check failed open (no s3:ListBucket).
        logger.info("s3://%s/%s appeared before this upload; kept the existing snapshot.", bucket, key)
        return 0
    logger.info("Daily capture complete for %s.", capture_date.isoformat())
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
