"""Which dates each layer actually holds, and which captured dates are still unfinished.

The orchestrator used to process only the dates its sync had just copied into Bronze.
Anything that failed further down (a Silver run that collided, a Gold run that timed out)
was stranded: Bronze already had the date, so no later sync offered it again, and
nothing ever retried it (I29). Getting the layers current then took a hand-written
catch-up run with the right window.

So each run now also asks the warehouse which captured dates are missing from Silver or
either Gold table, and processes those too (D051). A failure stops being a hole that
someone has to notice and becomes a date the next hourly run picks up.

Only dates in the **capture bucket** are candidates. Bronze also holds files from the
old local fetch (2026-03-15 → 03-18) that were deliberately never promoted (D028, D032);
scoping the heal to the capture leaves them alone without a list of exceptions.

The planning function is pure. The Trino query imports its client lazily, so this module
stays importable without Trino, like `capture_sync`.
"""

from __future__ import annotations

import logging
import os
from datetime import date

logger = logging.getLogger(__name__)

# The table each layer writes one row per coin per date to. A date counts as done for a
# layer once it appears here. dbt's test DAG is not a layer: it writes no table.
LAYER_TABLES = {
    "silver": "silver.crypto.price_snapshots",
    "spark_gold": "gold.crypto.daily_snapshot",
    "dbt_gold": "gold.crypto_dbt.daily_snapshot",
}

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


def query_layer_dates() -> dict[str, set[date]]:
    """Ask Trino which snapshot dates each layer's table holds.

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
        for layer, table in LAYER_TABLES.items():
            try:
                cursor.execute(f"SELECT DISTINCT snapshot_date FROM {table}")
                found[layer] = {row[0] for row in cursor.fetchall()}
            except trino.exceptions.TrinoUserError as exc:
                if exc.error_name not in _MISSING_TABLE_ERRORS:
                    raise
                logger.info("%s does not exist yet (%s); counting it as empty.", table, exc.error_name)
                found[layer] = set()
        return found
    finally:
        conn.close()
