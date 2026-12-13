"""Which dates each layer actually holds, and which captured dates are still unfinished.

The orchestrator used to process only the dates its sync had just copied into Bronze.
Anything that failed further down (a Silver run that collided, a Gold run that timed out)
was stranded: Bronze already had the date, so no later sync offered it again, and
nothing ever retried it (I29). Getting the layers current then took a hand-written
catch-up run with the right window.

So each run now also asks the warehouse which captured dates are missing from Silver or
any Gold table, and processes those too (D051). A failure stops being a hole that
someone has to notice and becomes a date the next hourly run picks up. When that rewrites
a Silver date, the Gold dates that read it are rebuilt as well (`gold_dependents`).

Only dates in the **capture bucket** are candidates. Bronze also holds files from the
old local fetch (2026-03-15 → 03-18) that were deliberately never promoted (D028, D032);
scoping the heal to the capture leaves them alone without a list of exceptions.

The planning function is pure. The Trino query imports its client lazily, so this module
stays importable without Trino, like `capture_sync`.
"""

from __future__ import annotations

import logging
import os
from datetime import date, timedelta

logger = logging.getLogger(__name__)

# Every per-date table each layer writes. A date counts as done for a layer only when
# **all** of its tables hold it: a Gold build commits its tables one after another, so a
# failure halfway leaves the first one written and the rest missing. dbt's
# `data_availability_daily` and `latest_market_snapshot` are full rebuilds, not per-date,
# and the dbt test DAG writes no table, so neither counts.
LAYER_TABLES = {
    "silver": ("silver.crypto.price_snapshots",),
    "spark_gold": (
        "gold.crypto.daily_snapshot",
        "gold.crypto.market_cap_rank_change",
        "gold.crypto.weekly_rolling_average",
    ),
    "dbt_gold": (
        "gold.crypto_dbt.daily_snapshot",
        "gold.crypto_dbt.mc_rank_change",
        "gold.crypto_dbt.weekly_roll_avg",
    ),
}

# How far back any Gold output reads Silver: the day-over-day change reads 1 day back,
# the rolling average 7, and the rank comparison exactly 14 and 30. A Silver date that
# changes therefore makes the Gold rows of the next 30 days stale (I12, I32).
GOLD_LOOKBACK_DAYS = 30

# Trino error names meaning "this table does not exist yet". On a fresh stack the Gold
# tables appear only after their first build, so a missing table holds no dates. It is
# not an error.
_MISSING_TABLE_ERRORS = {"TABLE_NOT_FOUND", "SCHEMA_NOT_FOUND", "CATALOG_NOT_FOUND"}


def unfinished_dates(
    captured_dates: set[date],
    layer_dates: dict[str, set[date]],
    start_date: date | None = None,
    end_date: date | None = None,
) -> list[date]:
    """Return the sorted captured dates that at least one layer is missing.

    `start_date` / `end_date` narrow the candidates the same way they narrow the sync,
    so a manual run over a window does not also rebuild dates outside it.
    """
    candidates = set(captured_dates)
    if start_date is not None:
        candidates = {d for d in candidates if d >= start_date}
    if end_date is not None:
        candidates = {d for d in candidates if d <= end_date}

    missing: set[date] = set()
    for layer, dates in layer_dates.items():
        layer_missing = candidates - dates
        if layer_missing:
            logger.info(
                "%s is missing %d captured date(s): %s",
                layer,
                len(layer_missing),
                ", ".join(d.isoformat() for d in sorted(layer_missing)),
            )
        missing |= layer_missing
    return sorted(missing)


def gold_dependents(silver_rewrites: set[date], captured_dates: set[date]) -> set[date]:
    """Return the captured dates whose Gold reads one of `silver_rewrites`.

    Gold computes changes against earlier Silver dates when it runs, and nothing
    recomputes them later. Repairing Silver for 12-10 leaves 12-11's change null, and
    the 14- and 30-day comparisons of the following weeks too, until those Gold dates
    are rebuilt (I12, I32). So every captured date up to `GOLD_LOOKBACK_DAYS` after a
    rewritten Silver date is rebuilt with it. For the newest date, the everyday case,
    there are none.
    """
    dependents: set[date] = set()
    for rewritten in silver_rewrites:
        horizon = rewritten + timedelta(days=GOLD_LOOKBACK_DAYS)
        dependents |= {d for d in captured_dates if rewritten < d <= horizon}
    return dependents - silver_rewrites


def query_layer_dates() -> dict[str, set[date]]:
    """Ask Trino which snapshot dates every one of each layer's tables holds.

    Uses the same Trino host and port as dbt (`DBT_TRINO_*`, set in docker-compose.yml).
    A Trino outage fails the calling task on purpose: guessing that nothing is missing
    would quietly turn the heal off.
    """
    import trino  # installed with dbt-trino; imported here so tests need no Trino

    conn = trino.dbapi.connect(
        host=os.getenv("DBT_TRINO_HOST", "trino"),
        port=int(os.getenv("DBT_TRINO_PORT", "8080")),
        user="airflow-coverage",
    )
    try:
        cursor = conn.cursor()
        found: dict[str, set[date]] = {}
        for layer, tables in LAYER_TABLES.items():
            per_table = []
            for table in tables:
                try:
                    cursor.execute(f"SELECT DISTINCT snapshot_date FROM {table}")
                    per_table.append({row[0] for row in cursor.fetchall()})
                except trino.exceptions.TrinoUserError as exc:
                    if exc.error_name not in _MISSING_TABLE_ERRORS:
                        raise
                    logger.info("%s does not exist yet (%s); counting it as empty.", table, exc.error_name)
                    per_table.append(set())
            found[layer] = set.intersection(*per_table)
        return found
    finally:
        conn.close()
