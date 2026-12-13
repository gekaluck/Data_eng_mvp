"""Helpers for aligning DAG runs to the target dates they process."""

from __future__ import annotations

from datetime import date, datetime, timedelta
from typing import Any

# Safety cap on how many dates one Gold range run will rebuild, so a fat-fingered
# start_date can't spin up hundreds of Spark jobs by accident.
MAX_GOLD_RANGE_DAYS = 366


def resolve_target_date(context: dict[str, Any]) -> date:
    """Return the partition date for this run.

    Scheduled runs default to the DAG's logical date. Manual runs can override the
    target date via `dag_run.conf.target_date` in YYYY-MM-DD format.
    """
    dag_run = context.get("dag_run")
    conf = getattr(dag_run, "conf", None) or {}
    target_date = conf.get("target_date")

    if not target_date:
        return context["logical_date"].date()

    if isinstance(target_date, date):
        return target_date

    try:
        return datetime.strptime(str(target_date), "%Y-%m-%d").date()
    except ValueError as exc:
        raise ValueError(
            "Invalid target_date. Use YYYY-MM-DD when triggering the DAG manually."
        ) from exc


def resolve_optional_date_param(
    context: dict[str, Any],
    param_name: str,
) -> date | None:
    """Return an optional YYYY-MM-DD date from dag_run.conf, or None when absent."""
    dag_run = context.get("dag_run")
    conf = getattr(dag_run, "conf", None) or {}
    raw_value = conf.get(param_name)

    if raw_value in (None, ""):
        return None

    if isinstance(raw_value, date):
        return raw_value

    try:
        return datetime.strptime(str(raw_value), "%Y-%m-%d").date()
    except ValueError as exc:
        raise ValueError(
            f"Invalid {param_name}. Use YYYY-MM-DD when triggering the DAG manually."
        ) from exc


def resolve_explicit_dates(context: dict[str, Any]) -> list[date] | None:
    """Return the exact dates listed in ``dag_run.conf.dates``, or None when absent.

    Accepts a list or a comma-separated string (a templated conf value renders to a
    string). The result is sorted and de-duplicated. Unlike a start/end range, the
    list may have holes, which is the point: a catch-up over a window where the
    capture missed a day must not ask for that day (I29).
    """
    dag_run = context.get("dag_run")
    conf = getattr(dag_run, "conf", None) or {}
    raw_value = conf.get("dates")

    if raw_value in (None, "", []):
        return None

    items = raw_value.split(",") if isinstance(raw_value, str) else list(raw_value)
    parsed: set[date] = set()
    for item in items:
        if isinstance(item, date):
            parsed.add(item)
            continue
        try:
            parsed.add(datetime.strptime(str(item).strip(), "%Y-%m-%d").date())
        except ValueError as exc:
            raise ValueError(
                f"Invalid date {item!r} in dates. Use a comma-separated YYYY-MM-DD list."
            ) from exc

    if len(parsed) > MAX_GOLD_RANGE_DAYS:
        raise ValueError(
            f"Requested {len(parsed)} dates exceeds the "
            f"{MAX_GOLD_RANGE_DAYS}-day safety cap for a single Gold range run."
        )

    return sorted(parsed)


def resolve_target_dates(context: dict[str, Any]) -> list[date]:
    """Return the list of partition dates to process for this run.

    - If ``dates`` is provided in ``dag_run.conf``, returns exactly those dates. This is
      what the orchestrator sends: the dates its sync actually landed, gaps included.
    - If both ``start_date`` and ``end_date`` are provided, returns the inclusive date
      range (used to rebuild Gold across a backfilled window by hand).
    - Otherwise falls back to a single date via ``resolve_target_date`` (the scheduled
      logical date, or a manual ``target_date`` override).
    """
    start_date = resolve_optional_date_param(context, "start_date")
    end_date = resolve_optional_date_param(context, "end_date")
    explicit_dates = resolve_explicit_dates(context)

    if explicit_dates is not None:
        # Two ways to say which dates to run would leave one of them silently ignored.
        if start_date is not None or end_date is not None:
            raise ValueError("Provide either dates or start_date/end_date, not both.")
        return explicit_dates

    if start_date is None and end_date is None:
        return [resolve_target_date(context)]

    if start_date is None or end_date is None:
        raise ValueError(
            "Provide both start_date and end_date (YYYY-MM-DD) to rebuild a range, "
            "or neither to run a single date."
        )

    if end_date < start_date:
        raise ValueError("end_date must be on or after start_date.")

    span_days = (end_date - start_date).days + 1
    if span_days > MAX_GOLD_RANGE_DAYS:
        raise ValueError(
            f"Requested range of {span_days} days exceeds the "
            f"{MAX_GOLD_RANGE_DAYS}-day safety cap for a single Gold range run."
        )

    return [start_date + timedelta(days=offset) for offset in range(span_days)]


def bronze_assets_key(target_date: date) -> str:
    """Build the Bronze S3 object key for a given partition date."""
    return (
        "crypto/assets/"
        f"year={target_date.year}/"
        f"month={target_date.month:02d}/"
        f"day={target_date.day:02d}/"
        "assets.parquet"
    )
