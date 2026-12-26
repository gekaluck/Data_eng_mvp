"""The agent's tools over one Gold export, in this process.

The local app reaches the same tools through MCP and Trino. Here the allow-list, SQL
validator, budgets and result checks are the same code; only the engine differs.
"""

import asyncio
import json
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path
from typing import TypeVar

import duckdb
import sqlglot
from pydantic import BaseModel
from sqlglot import exp

from ai_agent.agent_service.mcp_tools import ToolCallError
from ai_agent.gold_reader import ALLOW_LIST, SOURCE, load_gold
from ai_agent.hosted.duckdb_engine import (
    HOSTED_SETTINGS,
    HOSTED_TIMEOUT_SECONDS,
    DuckDbCappedRunner,
    DuckDbRunner,
)
from ai_agent.mcp_server.allow_list import TableAllowList
from ai_agent.mcp_server.audit import AuditSink
from ai_agent.mcp_server.budget import BudgetProfile, RequestBudgetManager
from ai_agent.mcp_server.dbt_artifacts import DbtArtifactAdapter
from ai_agent.mcp_server.errors import ErrorCode, GuardrailError
from ai_agent.mcp_server.metadata_models import (
    ColumnSchema,
    ModelDocs,
    TableSchema,
    TableSnapshots,
    TableStats,
    TableSummary,
)
from ai_agent.mcp_server.metadata_tools import MetadataTools
from ai_agent.mcp_server.query_executor import (
    ExecutedQuery,
    QueryExecutor,
    RunnerFailure,
)
from ai_agent.mcp_server.query_explainer import (
    MAX_PLAN_CHARS,
    QueryDiagnostic,
    QueryExplanation,
)
from ai_agent.mcp_server.query_sampler import QuerySampler, SampleRows
from ai_agent.mcp_server.sql_validator import validate_sql

MAX_RESULT_CHARS = 40_000  # 100 full rows of a Gold table are about 26,000

ResultT = TypeVar("ResultT")
ModelT = TypeVar("ModelT", bound=BaseModel)


@dataclass(frozen=True)
class GoldRun:
    """One checked Gold export, loaded and ready to query."""

    run: str
    latest_date: str
    exported_at: datetime
    record: dict
    sizes: dict[str, int]
    connection: duckdb.DuckDBPyConnection
    docs: DbtArtifactAdapter
    allow_list: TableAllowList


def open_run(directory: Path) -> GoldRun:
    """Load the run that `latest.json` in this folder points at."""
    connection, record = load_gold(directory, HOSTED_SETTINGS)
    try:
        folder = Path(directory) / "runs" / record["run"]
        allow_list = TableAllowList.from_file(ALLOW_LIST)
        return GoldRun(
            run=record["run"],
            latest_date=record["latest_snapshot_date"],
            exported_at=datetime.fromisoformat(record["exported_at"]),
            record=record,
            sizes={
                name: (folder / f"{name}.parquet").stat().st_size
                for name in record["tables"]
            },
            connection=connection,
            docs=DbtArtifactAdapter.from_files(
                allow_list, folder / "manifest.json", folder / "catalog.json"
            ),
            allow_list=allow_list,
        )
    except BaseException:
        connection.close()
        raise


class ExportMetadata:
    """Table facts from `export.json`, where the local app would ask Iceberg."""

    def __init__(self, run: GoldRun) -> None:
        self._run = run

    def get_table_schema(self, table: str) -> TableSchema:
        name = self._name(table)
        meta = self._run.record["tables"][name]
        return TableSchema(
            table=f"{SOURCE}.{name}",
            columns=tuple(
                ColumnSchema(name=column["name"], type=column["trino_type"])
                for column in meta["columns"]
            ),
            stats=TableStats(
                row_count=meta["rows"],
                size_bytes=self._run.sizes[name],
                last_updated=self._run.exported_at,
            ),
        )

    def get_table_snapshots(self, table: str, *, limit: int = 10) -> TableSnapshots:
        # The export has no Iceberg history. An empty list says so.
        return TableSnapshots(table=f"{SOURCE}.{self._name(table)}", snapshots=())

    def _name(self, table: str) -> str:
        if not self._run.allow_list.allows(table):
            raise GuardrailError(
                ErrorCode.TABLE_NOT_ALLOWED,
                f"Table '{table}' is not in the explicit Gold allow-list.",
                hint="Call list_tables and use a fully qualified returned table name.",
            )
        return table.casefold().rsplit(".", 1)[-1]


class HostedTools:
    """`AgentTools` for one session. Blocking work runs in a thread."""

    def __init__(
        self, run: GoldRun, audit: AuditSink, budget: RequestBudgetManager
    ) -> None:
        self._run = run
        self._allow_list = run.allow_list
        self._budget = budget
        self._runner = DuckDbCappedRunner(run.connection)
        self._metadata = MetadataTools(run.docs, ExportMetadata(run))
        self._sampler = QuerySampler(
            DuckDbRunner(run.connection),
            self._allow_list,
            self._budget,
            audit,
            client="hosted",
        )
        self._executor = QueryExecutor(
            self._runner,
            self._allow_list,
            self._budget,
            audit,
            timeout_seconds=HOSTED_TIMEOUT_SECONDS,
            client="hosted",
        )

    async def list_tables(self) -> tuple[TableSummary, ...]:
        return await _call(self._metadata.list_tables)

    async def get_table_schema(self, table: str) -> TableSchema:
        return await _call(lambda: self._metadata.get_table_schema(table))

    async def get_table_snapshots(
        self, table: str, *, limit: int = 2
    ) -> TableSnapshots:
        return await _call(
            lambda: self._metadata.get_table_snapshots(table, limit=limit)
        )

    async def get_model_docs(self, model: str) -> ModelDocs:
        return await _call(lambda: self._metadata.get_model_docs(model))

    async def sample_rows(
        self, table: str, *, n: int, request_id: str, profile: BudgetProfile
    ) -> SampleRows:
        return _as_sent_by_mcp(
            await _call(
                lambda: self._sampler.sample_rows(
                    table, n=n, request_id=request_id, profile=profile
                )
            )
        )

    async def explain_query(
        self, sql: str, *, request_id: str, profile: BudgetProfile
    ) -> QueryExplanation:
        return await _call(lambda: self._explain(sql, request_id, profile))

    async def execute_query(
        self,
        sql: str,
        *,
        request_id: str,
        profile: BudgetProfile,
        max_rows: int = 100,
    ) -> ExecutedQuery:
        return _as_sent_by_mcp(
            await _call(
                lambda: self._execute(sql, request_id, profile, max_rows)
            )
        )

    def _execute(
        self, sql: str, request_id: str, profile: BudgetProfile, max_rows: int
    ) -> ExecutedQuery:
        result = self._executor.execute_query(
            sql, request_id=request_id, profile=profile, max_rows=max_rows
        )
        if all(value is None for row in result.rows for value in row):
            message = self._dates_without_data(sql)
            if message:
                # A second draft could not find the day either, and would cost money.
                raise ToolCallError("NO_DATA", message)
        # The model reads every row and is paid by length, and one cell can hold a table.
        if len(json.dumps(result.rows, default=str)) > MAX_RESULT_CHARS:
            raise GuardrailError(
                ErrorCode.ENGINE_ERROR,
                "The result holds too much text.",
                retryable=True,
                hint="Return fewer rows, or one value per cell instead of a list.",
            )
        return result

    def _dates_without_data(self, sql: str) -> str | None:
        """Explain an empty result when the query names dates Gold has no rows for."""
        days = {
            row[0]
            for row in self._run.connection.cursor()
            .execute(f"SELECT DISTINCT snapshot_date FROM {SOURCE}.daily_snapshot")
            .fetchall()
        }
        missing = sorted(_dates_in(sql) - days)
        if not missing:
            return None
        first, last = missing[0], missing[-1]
        if any(first < day < last for day in days):
            return f"There's no data for {' or '.join(map(_spoken, missing))}."
        period = (
            f"for {_spoken(first)}"
            if first == last
            else f"from {_spoken(first)} to {_spoken(last)}"
        )
        nearest = [
            _spoken(day)
            for day in (
                max((day for day in days if day < first), default=None),
                min((day for day in days if day > last), default=None),
            )
            if day
        ]
        noun = "day with data is" if len(nearest) == 1 else "days with data are"
        return f"There's no data {period}. The nearest {noun} {' and '.join(nearest)}."

    def _explain(
        self, sql: str, request_id: str, profile: BudgetProfile
    ) -> QueryExplanation:
        validated = validate_sql(sql, self._allow_list)
        self._budget.charge(request_id, profile)
        try:
            plan = self._runner.explain(
                validated.sql, timeout_seconds=HOSTED_TIMEOUT_SECONDS
            )
        except RunnerFailure as exc:
            if exc.kind == "timeout":
                raise GuardrailError(ErrorCode.TIMEOUT, exc.message) from exc
            # The agent reads this to correct its SQL, as it does with Trino's errors.
            return QueryExplanation(
                sql=validated.sql,
                tables=validated.tables,
                valid=False,
                diagnostic=QueryDiagnostic(
                    code=type(exc.__cause__).__name__, message=exc.message
                ),
            )
        return QueryExplanation(
            sql=validated.sql,
            tables=validated.tables,
            valid=True,
            plan_summary=plan[:MAX_PLAN_CHARS],
            plan_truncated=len(plan) > MAX_PLAN_CHARS,
        )


class RunGateway:
    """A `ToolGateway` pinned to one run, so a question never mixes two uploads."""

    def __init__(self, run: GoldRun, audit: AuditSink) -> None:
        self._run = run
        self._audit = audit
        # Shared by every session, so reopening one never resets a question's budget.
        self._budget = RequestBudgetManager()

    @asynccontextmanager
    async def session(self) -> AsyncIterator[HostedTools]:
        yield HostedTools(self._run, self._audit, self._budget)


def _dates_in(sql: str) -> set[date]:
    found = set()
    for literal in sqlglot.parse_one(sql, read="trino").find_all(exp.Literal):
        try:
            found.add(date.fromisoformat(literal.name))
        except ValueError:
            continue
    return found


def _spoken(day: date) -> str:
    return f"{day:%B} {day.day}, {day.year}"


async def _call(work: Callable[[], ResultT]) -> ResultT:
    try:
        return await asyncio.to_thread(work)
    except GuardrailError as exc:
        raise ToolCallError(
            exc.code.value, exc.message, retryable=exc.retryable, hint=exc.hint
        ) from exc


def _as_sent_by_mcp(result: ModelT) -> ModelT:
    """Dates and decimals as text: what the agent's checks receive from MCP."""
    return type(result).model_validate(result.model_dump(mode="json"))
