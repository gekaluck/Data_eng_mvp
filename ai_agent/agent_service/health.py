"""The fixed queries and rules behind the web UI's Data health page (D055).

Like the Market views (D052), this never involves a model: two constant SQL strings go
through the governed MCP `execute_query`, so they keep the allow-list, the caps and the
query audit. The page reads Gold's `data_availability_daily`, which has one row for
every calendar day, data or not.

That table grows by a row a day and would outgrow the 500-row cap in 2027, so the query
returns *runs* instead: stretches of consecutive days in the same state. There are
about sixteen of them today. The page expands them back into days to draw its calendar.

The table can say a day is missing, but not why. The reasons live in the decision and
incident logs, so the few gaps we know about are listed here with their references. A
missing stretch that matches none of them shows as unexplained, which is the point: a
new hole should stand out on this page, not blend in with the gaps we chose to keep.
"""

from collections.abc import Callable
from datetime import UTC, date, datetime
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict

from ai_agent.agent_service.mcp_tools import ToolGateway
from ai_agent.agent_service.views import (
    MAX_VIEW_ROWS,
    VIEW_PROFILE,
    _caveats,
    _request_id,
)
from ai_agent.mcp_server.query_executor import ExecutedQuery

_AVAILABILITY = "gold.crypto_dbt.data_availability_daily"

RunKind = Literal["complete", "reduced", "partial", "missing", "pending"]
Freshness = Literal["current", "behind", "stale", "empty"]

# Lag is today's UTC date minus the latest date with data. The capture runs once a UTC
# day and GitHub can start it hours late (D053), so being one day behind is normal.
BEHIND_AFTER_DAYS = 2
STALE_AFTER_DAYS = 3

REDUCED_NOTE = "Rebuilt from CoinCap's price history, which has no 24h volume (D024)."
PENDING_NOTE = (
    "Not processed yet when the coverage table was last built. If this stays, check "
    "the capture and the orchestrator."
)
UNEXPLAINED_NOTE = "No recorded reason. Check the capture and the runbook."
# The coverage table's availability_reason codes for a partial day, said plainly.
PARTIAL_NOTES = {
    "silver_below_expected_count": "Silver holds fewer coins than expected.",
    "daily_snapshot_missing": "Silver has the day, but the Gold daily snapshot doesn't.",
    "daily_snapshot_row_count_mismatch": "Gold daily snapshot holds a different number of coins than Silver.",
    "rank_change_missing": "The Gold rank-change table has no rows for the day.",
    "rank_change_row_count_mismatch": "Gold rank change holds a different number of coins than Silver.",
    "weekly_average_missing": "The Gold weekly-average table has no rows for the day.",
    "weekly_average_row_count_mismatch": "Gold weekly average holds a different number of coins than Silver.",
}


class KnownGap(BaseModel):
    """A stretch of missing days whose cause is written down in the docs."""

    model_config = ConfigDict(frozen=True)

    start: date
    end: date
    note: str
    ref: str


# Missing days that are understood and stay missing. Add one only with a decision or
# incident entry that explains it; everything else shows as unexplained.
KNOWN_GAPS: tuple[KnownGap, ...] = (
    KnownGap(
        start=date(2026, 3, 15),
        end=date(2026, 3, 18),
        note="Fetched by the old local job but never promoted to Silver; left unfilled.",
        ref="D032",
    ),
    KnownGap(
        start=date(2026, 4, 8),
        end=date(2026, 7, 3),
        note="The project was paused. Buying this history back isn't worth the credits.",
        ref="D032",
    ),
    KnownGap(
        start=date(2026, 10, 11),
        end=date(2026, 10, 11),
        note="GitHub dropped the scheduled capture run, so there is nothing to process.",
        ref="I29",
    ),
)


class CoverageRun(BaseModel):
    """Consecutive days in one state."""

    model_config = ConfigDict(frozen=True)

    kind: RunKind
    start: str
    end: str
    days: int
    reason: str | None  # the table's own availability_reason, e.g. silver_missing
    note: str | None
    ref: str | None
    explained: bool


class LatestDay(BaseModel):
    """Row counts per layer for the latest date that has data."""

    model_config = ConfigDict(frozen=True)

    snapshot_date: str
    expected_coins: int
    silver: int
    with_volume: int
    daily_snapshot: int
    rank_change: int
    weekly_average: int


class HealthView(BaseModel):
    """Everything the Data health page draws."""

    model_config = ConfigDict(frozen=True)

    today: str
    latest_date: str | None
    lag_days: int | None
    freshness: Freshness
    built_through: str | None
    first_date: str | None
    latest_day: LatestDay | None
    runs: tuple[CoverageRun, ...]
    totals: dict[str, int]
    runs_truncated: bool
    caveats: tuple[str, ...]
    request_id: str


def runs_sql() -> str:
    """Stretches of consecutive days with the same kind and reason.

    The kind folds in the one thing `availability_status` doesn't say: an available
    day without volume was rebuilt from price history. Gaps and islands: within one
    kind, consecutive dates share (day number - row number).
    """
    return f"""WITH d AS (
  SELECT snapshot_date,
         CASE
           WHEN availability_status = 'available' AND volume_row_count < silver_row_count
             THEN 'reduced'
           WHEN availability_status = 'available' THEN 'complete'
           ELSE availability_status
         END AS kind,
         coalesce(availability_reason, '') AS reason
  FROM {_AVAILABILITY}
),
g AS (
  SELECT snapshot_date, kind, reason,
         date_diff('day', DATE '2000-01-01', snapshot_date)
           - row_number() OVER (PARTITION BY kind, reason ORDER BY snapshot_date) AS grp
  FROM d
)
SELECT kind, reason,
       min(snapshot_date) AS start_date,
       max(snapshot_date) AS end_date,
       count(*) AS days
FROM g
GROUP BY kind, reason, grp
ORDER BY start_date"""


def latest_day_sql() -> str:
    """The latest date with any Silver rows, its per-layer counts, and the table's end."""
    return f"""WITH b AS (
  SELECT max(snapshot_date) AS built_through,
         max(CASE WHEN silver_row_count > 0 THEN snapshot_date END) AS latest
  FROM {_AVAILABILITY}
)
SELECT a.snapshot_date, a.expected_asset_count, a.silver_row_count, a.volume_row_count,
       a.daily_snapshot_row_count, a.rank_change_row_count, a.weekly_average_row_count,
       b.built_through
FROM {_AVAILABILITY} a
JOIN b ON a.snapshot_date = b.latest"""


def explain_missing(start: date, end: date) -> KnownGap | None:
    """The known gap that covers this whole stretch, if there is one."""
    for gap in KNOWN_GAPS:
        if gap.start <= start and end <= gap.end:
            return gap
    return None


def build_runs(rows: list[dict[str, Any]], built_through: date | None) -> list[CoverageRun]:
    runs: list[CoverageRun] = []
    for index, row in enumerate(rows):
        start = date.fromisoformat(str(row["start_date"]))
        end = date.fromisoformat(str(row["end_date"]))
        kind: RunKind = row["kind"]
        reason = row["reason"] or None
        note: str | None = None
        ref: str | None = None
        explained = True
        if kind == "missing":
            # The newest stretch, running up to the day the table was built, is data
            # that hasn't arrived yet rather than a hole. Freshness covers how late.
            if index == len(rows) - 1 and built_through is not None and end == built_through:
                kind = "pending"
                note = PENDING_NOTE
            elif gap := explain_missing(start, end):
                note, ref = gap.note, gap.ref
            else:
                note, explained = UNEXPLAINED_NOTE, False
        elif kind == "reduced":
            note = REDUCED_NOTE
        elif kind == "partial":
            # Partial days are always worth a look: a layer is short of rows.
            note = PARTIAL_NOTES.get(reason or "", f"Partial: {reason}.")
            explained = False
        runs.append(
            CoverageRun(
                kind=kind,
                start=start.isoformat(),
                end=end.isoformat(),
                days=int(row["days"]),
                reason=reason,
                note=note,
                ref=ref,
                explained=explained,
            )
        )
    return runs


def freshness(lag_days: int | None) -> Freshness:
    if lag_days is None:
        return "empty"
    if lag_days >= STALE_AFTER_DAYS:
        return "stale"
    if lag_days >= BEHIND_AFTER_DAYS:
        return "behind"
    return "current"


def _records(result: ExecutedQuery) -> list[dict[str, Any]]:
    return [dict(zip(result.columns, row, strict=True)) for row in result.rows]


def _utc_today() -> date:
    return datetime.now(UTC).date()


class HealthViews:
    """Runs the two Data health queries through one MCP session per page load."""

    def __init__(self, gateway: ToolGateway, today: Callable[[], date] = _utc_today) -> None:
        self._gateway = gateway
        self._today = today

    async def health(self) -> HealthView:
        request_id = _request_id("health")
        async with self._gateway.session() as tools:

            async def run(sql: str) -> ExecutedQuery:
                return await tools.execute_query(
                    sql, request_id=request_id, profile=VIEW_PROFILE, max_rows=MAX_VIEW_ROWS
                )

            latest = await run(latest_day_sql())
            runs = await run(runs_sql())

        today = self._today()
        latest_rows = _records(latest)
        latest_day: LatestDay | None = None
        latest_date: date | None = None
        built_through: date | None = None
        if latest_rows:
            row = latest_rows[0]
            latest_date = date.fromisoformat(str(row["snapshot_date"]))
            built_through = date.fromisoformat(str(row["built_through"]))
            latest_day = LatestDay(
                snapshot_date=latest_date.isoformat(),
                expected_coins=row["expected_asset_count"],
                silver=row["silver_row_count"],
                with_volume=row["volume_row_count"],
                daily_snapshot=row["daily_snapshot_row_count"],
                rank_change=row["rank_change_row_count"],
                weekly_average=row["weekly_average_row_count"],
            )

        coverage = build_runs(_records(runs), built_through)
        totals: dict[str, int] = {}
        for run in coverage:
            totals[run.kind] = totals.get(run.kind, 0) + run.days
        lag = (today - latest_date).days if latest_date else None

        return HealthView(
            today=today.isoformat(),
            latest_date=latest_date.isoformat() if latest_date else None,
            lag_days=lag,
            freshness=freshness(lag),
            built_through=built_through.isoformat() if built_through else None,
            first_date=coverage[0].start if coverage else None,
            latest_day=latest_day,
            runs=tuple(coverage),
            totals=totals,
            runs_truncated=runs.truncated,
            caveats=_caveats(latest, runs),
            request_id=request_id,
        )

