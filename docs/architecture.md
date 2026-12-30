# Architecture

## Overview

This is a **local-first batch data platform** built around crypto market data.
Its purpose is learning, not production deployment.

The system follows a **lakehouse-style** architecture with three layers:
- **Bronze**: raw, untransformed data as received from the source API
- **Silver**: cleaned, typed, deduplicated data in structured tables
- **Gold**: aggregated, business-level datasets ready for analysis

---

## Data Flow

Capture is deliberately split from processing: the daily API call runs in the cloud so
coverage doesn't depend on the laptop being on (D026), while every transform stays local.
The cloud capture is the **only** scheduled CoinCap call; local Airflow consumes what it
lands (D027).

```text
[CoinCap API]
      |
      v
  GitHub Actions cron, every 4h; first run of the UTC day captures
  (scripts/capture_daily_snapshot.py)
      |
      v
  S3 capture bucket (raw Parquet, Bronze's key layout)
      |
      v
  Airflow orchestrator: sync_captured_snapshots
  (copies only the dates Bronze lacks; emits the caught-up range)
      |
      v
  Bronze (Parquet in MinIO, date-partitioned)
      |
      v
  PySpark Silver transforms
      |
      v
  Silver (Iceberg tables in MinIO, JDBC catalog metadata in Postgres)
      |
      v
  Spark Gold path + dbt Gold path
      |                  |
      |                  +--> dbt artifacts (manifest + catalog, refreshed after each build)
      |
      v
  Gold (Iceberg tables in MinIO, JDBC catalog metadata in Postgres)
      |
      v
  Trino SQL serving boundary          dbt artifacts
      |                                    |
      +--> Superset dashboards              |
      |    + SQL Lab / Jupyter              |
      |                                    v
      +--> MCP governed query server <-------+
           (stdio + loopback streamable HTTP)
                    |
                    +--> local MCP clients
                    |
                    v
              owned agent service
              (loopback FastAPI; bounded one-shot loop)
                    |
                    v
              local web UI at /ui/
              (static page served by the same app:
               Ask tab -> agent; Market, Data health and
               About -> fixed view queries via MCP, no model)

  After the dbt Gold tests pass (optional, D062):
  Gold + dbt artifacts --> export_gold --> S3 capture bucket, gold-export/
  (Parquet per table; latest.json points at the newest complete run;
   read by the public site on Vercel)
```

Everything from Bronze down runs over **an explicit list of dates**, not a fixed "today", so a
laptop that was off for a week catches up in one ordinary run. The orchestrator passes the
list itself, not its first and last dates, so a day the capture never produced stays a gap
and doesn't become a partition Silver waits for (D046, I29).

The list is chosen by `plan_target_dates`, between the sync and the paused-DAG guard. It
takes the dates the sync just landed, then asks Trino which captured dates are missing from
Silver or from any per-date Gold table, and adds them (D051, `dags/utils/layer_coverage.py`).
A date a failed run left behind is therefore retried by the next run instead of being
stranded. Gold reads up to 30 days of earlier Silver when it builds a date (the day-over-day
change, the 7-day average, the 14- and 30-day rank comparisons). So for every Silver date the
run writes, it also rebuilds the captured dates up to 30 days later; otherwise those keep
values computed against the gap (I32). Only capture-bucket dates are candidates: the
pre-capture Bronze files that were never promoted (D028, D032) are not. If there is nothing
new and nothing missing, the run skips. Silver and both Gold DAGs also run one at a time (`max_active_runs=1`), so a second
triggered run queues instead of colliding on Iceberg commits (I31).

`.\scripts\stack.ps1 up` starts one orchestrator run as soon as the scheduler has parsed the
current DAG file. Starting the stack is the whole catch-up procedure;
`.\scripts\stack.ps1 coverage` shows how far each layer has got.

The orchestrator runs **hourly** (`15 * * * *`), not once a day at an offset from the capture
cron. GitHub's scheduled runs drift later without bound, and three fixed offsets were outrun
in turn (I14, I20, I30). A run skips cheaply when there is nothing to do, so the hour after the
file lands is the one that processes it. Most runs are a bucket listing, seven `SELECT DISTINCT`
queries and a skip, and
`max_active_runs=1` queues the next poll behind a long catch-up (D047).

Before triggering anything, the orchestrator checks that every downstream DAG is
registered and unpaused, and each trigger task carries an `execution_timeout`. Triggering
a paused DAG otherwise produces a run stuck in `queued` that is waited on forever — the
mechanism behind an 8-day silent Gold outage (I9, D029). The dbt test DAG runs after
*both* Gold branches, since its tests compare them.

Those five DAGs are the whole inventory. The original local fetch
(`bronze_coincap_assets`), the standalone sync, both history backfills and the M1
`hello_world` check were retired once nothing ran them (D050). D027 tells how the daily
call moved from local Airflow to the cloud.

---

## Components

### Data Source - CoinCap API
- REST API currently served from `rest.coincap.io`
- Current access model requires an API key
- Provides price, market cap, volume, and historical data for cryptocurrencies
- We fetch daily snapshots for the 20 largest coins by market cap

### Orchestration - Apache Airflow
- Runs locally via Docker Compose
- Manages scheduling, retries, backfills, DAG dependencies, and the regular orchestrator flow
- Airflow is a first-class learning target, not just glue

### Compute - PySpark
- Local PySpark (Spark 3.5.x)
- Used for bronze-to-silver and one Gold implementation
- Explicit DataFrame API

### Transformation SQL - dbt
- Runs against the local Trino service
- Builds a second Gold implementation for learning and comparison
- Runs tests as SQL assertions in the orchestrated regular flow
- Publishes `manifest.json` and `catalog.json` to `dbt/artifacts/` after every successful
  Airflow-managed Gold build; a failed build leaves the publish task unrun

### Query Layer - Trino
- Single-node Trino runs locally in Docker
- Reads and writes Iceberg tables through the shared JDBC catalog
- Serves as the SQL endpoint for dbt and ad hoc exploration
- Applies a read-only Gold access policy to the Superset identity
- Applies a separate read-only `agent` identity to `gold.crypto_dbt` only
- Routes `agent` queries through a local resource group capped at one concurrent query,
  two queued queries, 128 MB soft memory, and 1 GB of physical scans per hour; all other
  identities retain the fallback resource group

### AI-Agent Platform Boundary
- The MCP server's engine identity is `agent`; Trino is the unbypassable read-only
  backstop, while richer SQL validation remains the MCP tool layer's responsibility
- `config/ai-agent/allowed-tables.json` explicitly enumerates the five canonical dbt Gold
  relations. Adding a dbt model does not expose it automatically
- Live Iceberg metadata remains authoritative for structure. The published dbt artifacts
  supply descriptions and lineage and are treated as potentially stale if they disagree
  with the live catalog
- The first transport-agnostic guardrail slice parses the Trino AST, accepts exactly one
  root `SELECT`, resolves physical tables without mistaking CTE names for tables, requires
  `catalog.schema.table`, and checks every dependency against the explicit allow-list
- One FastMCP registry exposes the five metadata tools, scan-free `explain_query`, and
  capped `sample_rows` through stdio and streamable HTTP. Both transports return the same
  typed success payloads and the same `{code, message, retryable, hint}` tool errors with
  MCP `isError` set
- `explain_query` runs the strict AST/allow-list guardrail before asking Trino for
  `EXPLAIN (TYPE DISTRIBUTED)`. It returns at most 12,000 plan characters and a typed
  semantic verdict; it never constructs `EXPLAIN ANALYZE` or executes caller rows
- `explain_query` and `sample_rows` share a process-local request budget: three engine
  calls for `fast`, ten for `thorough`, and no profile switching for one `request_id`.
  Metadata calls and locally denied requests do not spend a token
- `sample_rows` accepts only an allow-listed table plus `n <= 20`; the server constructs
  the quoted `SELECT * ... LIMIT n`, records every accepted attempt to a local JSONL audit,
  omits raw row values from that record, and fails closed when the audit cannot be written
- `execute_query` accepts one validated allow-listed `SELECT`, returns at most 500 rows,
  detects truncation with one extra fetched row, and exposes the Trino query ID plus
  processed-row/byte and elapsed-time statistics with explicit data-quality caveats
- Analytical execution is monitored across the complete query lifetime: the server
  cancels after 15 seconds or once observed processed bytes exceed 100 MiB. Protocol stats
  can arrive after work is performed, so the Trino resource group remains the scan backstop
- The shared process-local budget remembers at most 1,024 recently used request IDs. It
  evicts the least-recently-used entry rather than growing for the lifetime of an eval server
- HTTP is stateless JSON on `/mcp` and binds to loopback only. Explicit allowed-host and
  allowed-origin checks protect the local endpoint from DNS rebinding. Remote or multi-user
  exposure is not an implicit configuration change; it requires an authentication decision
- AI runtime and test dependencies live under `ai_agent/`; they are installed by an
  isolated CI job and are not part of the Airflow image (D036)
- The owned agent is a separate loopback FastAPI process (`POST /v1/questions`) and uses the
  streamable-HTTP MCP endpoint as its only data/tool boundary; it never imports the Trino or
  metadata adapters directly
- `fast` pins `claude-sonnet-5-5` with low effort, a 30-second deadline, at most two drafts,
  and no critic. `thorough` pins `claude-opus-5` with high effort, a 120-second deadline, at
  most four drafts, and a critic pass. Claude 5 adaptive thinking replaces the obsolete
  temperature-zero setting (D042, D070)
- The same agent process serves a local web UI at `http://127.0.0.1:8010/ui/` (`/`
  redirects there): one static HTML/CSS/JS page, named Market Trace (D081), under `ai_agent/agent_service/ui/`, no
  build step, no extra process, no external requests. It combines Ask with fixed
  Market and Data health views, plus an About page that explains the project. Each Ask
  request is independent. The newest 20 answers are saved in the browser's `localStorage`
  and listed under the question box after a reload; the server keeps none (D073). Cancel
  stops the page waiting, not the agent. The evidence can include checks, SQL, Trino stats, returned rows
  and caveats. Answers with two or
  more rows show them as a formatted table under the answer, plus one line or bar chart
  when the model asks for one and the rows support it (D057). A price line
  can show matching 24h USD volume bars below it on the same dates (D077). A one-row answer
  shows its values as large figures from that row, and SQL is laid out for reading; the one
  font, Archivo, is bundled in `ui/fonts/` (D079). Model and data text
  is inserted as text, never parsed as HTML. Because a browser is now the intended
  client, the app rejects any request whose `Host` header is not loopback, so a page on
  another site cannot reach it by DNS rebinding (D049). A refusal caused by an outage
  carries `service_failure` and is shown as one, with Try again. The masthead stays
  pinned, Market's window picker pins under it within its own section on wide screens
  (D068), Market keeps its window
  and open coin in the hash (`#market?window=60&coin=bitcoin`), and every date is
  formatted by `format.js` (D065)
- The UI's **Market** tab draws fixed views with no model in the loop:
  `GET /v1/views/market` and `/v1/views/coin` on the same app run a small set of reviewed
  SQL (`ai_agent/agent_service/views.py`) through MCP `execute_query`. They keep the
  allow-list, the caps and the query audit, under one `ui-view-…` request id per page
  load. The window (latest day, 14, 60 or 180 days) is anchored on the latest
  `snapshot_date`. SVG trends break at missing dates (D052). The browser builds the
  share ring, volume bars, price moves and stablecoin labels from those same responses
  (`ui/market-data.js` and `ui/market.js`, D058). Picking a coin opens a separate
  drawer and loads only its trend, for a period picked in the drawer itself (D059,
  D069). The drawer plots
  price and its stored moving average on one USD axis. The page keeps figures for the
  latest day apart from a *Change over time* section, which holds the window picker and
  everything it changes. The coin table sorts by any column, with missing values last.
  Market cap change compares the same coins on both dates (D068).
  Each Latest day figure has a bar for context, computed in the browser from the latest
  rows: the day's price move, volume against its average, and the stablecoin split (D088).
- The Market tab's **Commentary** panel is where that tab calls a model (D061).
  `GET /v1/views/overview` returns the saved overview for the current figures (or
  `not_written`) without calling it; `POST` writes one with a single Sonnet call over a
  small set of pre-formatted facts from the same views (`overview.py`). Every figure in
  the text must be one of those facts, or the overview is saved as rejected and not
  shown. Overviews are saved under `ai_agent/runtime/overviews/`, keyed by a hash of the
  facts. Nothing is written until the reader clicks (D068). Saved and newly written
  commentary use the same text and figure formatting as Ask.
- The **Data health** tab reads `GET /v1/views/health` (`health.py`): the coverage table's
  days grouped into runs of one state, the latest day's row count per table, and the lag
  behind today's UTC date. Missing stretches are matched against a short list of known
  gaps with their decision or incident; anything else shows as unexplained (D055)
- The **public site** has its own entry page in `ai_agent/public/`, with the tabs Ask, Market and
  About. Saved answers include collapsible SQL and rows. The **Technical view** button, or
  `?view=technical` in the address, adds live evidence and Data health (D096). The site runs the local app's
  own code (`market.js`, `answer.js`, `tabs.js`). Ask has a question box (`live-ask.js`, D090), example
  cards (`example-cards.js`) and one answer area for both (D092). The examples are recorded answers in
  `ask-recordings.json`, and each card's picture is drawn from its rows. The site stores one value in
  the browser: that the tour invitation was answered (D082).
- The **hosted service** (`ai_agent/hosted/`) answers those questions and feeds Market. It reads the
  Gold export that `export_gold` uploads to S3 (D062), so it works with the PC off and shows the date
  its data runs to.
  - `gold_store.py` reads `gold-export/latest.json` at most every 10 minutes, loads a new run completely
    into an in-memory DuckDB, and keeps the last good one if that fails.
  - `tools.py` gives the unchanged `AgentLoop` and `MarketViews` their tools over that run, in place of
    MCP. `duckdb_engine.py` takes SQL the existing validator has passed, translates it from Trino to
    DuckDB and runs it with time, memory and thread limits.
  - `service.py` exposes four routes: ask, the data date, Market and one coin. It uses the Fast profile
    only, accepts questions from its own pages, never returns raw errors, and never writes SQL or question
    text to its logs.
  - `question_log.py` saves each question and its answer as one private file under `ask-questions/` in the
    S3 bucket, with nothing about the visitor (D093). `ai_agent/saved_questions.py` downloads them.
- [The packager](../ai_agent/public_demo.py) copies fixed lists of static files and service modules into
  one folder for Vercel. [The preview](../ai_agent/hosted/preview.py) runs the same site locally.
- Both pages offer a **guided tour** on the first visit and from the header. `ui/tour.js` is
  shared; the steps are in `ui/local-tour.js` and `ai_agent/public/public-tour.js`. It points at
  the live page and dims the rest, never submits anything and leaves the address unchanged
  (D082, D083). The local tour offers two optional Data health steps after About (D087).
- The **About** tab tells how the project started and how it works. Opening
  **View data coverage** loads three figures from the health endpoint (`ui/about.js`).
  Its story section is copied word for word in `ai_agent/public/index.html`; a test
  compares the two

#### Which Gold tables feed the UI

Ask can query all five tables in the [allow-list](../config/ai-agent/allowed-tables.json).
Expand Evidence for an answer's actual sources. The fixed views read four tables directly.

| Gold table | What the fixed views display |
|---|---|
| `daily_snapshot` | Market's latest rows, cap, volume, shares, breadth, price moves and trends. The newest date anchors all windows. |
| `mc_rank_change` | Market's 14- and 30-day rank changes, joined to the latest rows by coin ID and date. |
| `data_availability_daily` | Data health's freshness, calendar, latest Silver and Gold counts and gaps. The service adds known explanations. |
| `latest_market_snapshot` | No direct read. Market selects the same latest date from `daily_snapshot`. |
| `weekly_roll_avg` | The coin chart and table show `wkly_roll_avg_price`. The drawer and latest rows compare 24h volume with `wkly_roll_avg_volume`. Both joins use coin ID and snapshot date (D060). Data health gets its row count via the coverage table. |

#### Agent responses and traces

- Every one-shot request reaches one typed terminal envelope. Deterministic checks require
  the declared result columns exactly, execution only over planned tables, expected row
  presence, and truncation disclosure; any exhausted budget, deadline, provider failure,
  MCP failure, or failed confidence check becomes a refusal with best-effort SQL shown
- After a successful query, Ask builds a summary and structured evidence from the
  rows. It checks supported numerical paraphrases and caveats against that evidence
  and the executed SQL. If the explanation fails verification, the summary replaces
  it and the user keeps the evidence and any valid chart (D072, D073).
  `summaries.py` writes the replacement for common result shapes, including coins
  that all rose or all fell over the same period (D085, D086).
- The agent writes an ordered local request trace to the gitignored
  `ai_agent/runtime/agent-trace.jsonl` by default (D043). In `full` mode it records the
  question, rendered prompts, structured model decisions and token usage, MCP arguments
  and results, SQL, returned rows, retries, checks, Trino query IDs, and terminal answer.
  `basic` retains event metadata without content; `off` disables the sink
- Full traces are debugging/eval evidence for the current single trusted human, not a
  compliance store. Credentials, process environment, and HTTP/MCP transport headers are
  never trace inputs, but user questions and returned Gold values can still be sensitive.
  Trace writes fail open so an observability-disk problem cannot turn a governed answer
  into a refusal; the separate MCP query audit remains fail-closed at the data boundary

### Serving Layer - Apache Superset
- Runs as an optional Docker Compose profile for end-user exploration. Like JupyterLab
  (profile `tools`), it starts only when asked and does not restart itself (D067)
- Reads canonical dbt Gold relations through Trino; it does not copy lake data
- Provisions the connection, datasets, charts, filters, and dashboard idempotently from code
- Splits into a **Market** tab and a **Pipeline Health** tab: what the data says, and
  whether it can be believed (D031)
- Includes a daily availability view that exposes available, partial, and missing dates,
  plus per-date field completeness — row counts alone pass a day that arrived without
  volume or VWAP

### Storage - MinIO
- S3-compatible object storage, runs as a Docker container
- Acts as the lakehouse backing store for all layers
- One bucket per layer: `s3a://bronze/...`, `s3a://silver/...`, `s3a://gold/...`

### Cloud Capture - GitHub Actions + AWS S3
- Fetches the CoinCap `/assets` snapshot once per UTC day and writes raw Parquet to an
  S3 bucket, independent of the local stack (D026)
- Scheduled every four hours. A run whose day is already in the bucket exits before
  calling CoinCap, so drift can't skip a day and the extra runs cost no credits (D053, I35)
- Reuses the Bronze Pydantic contract and object-key layout, so captured objects are
  byte-compatible with what the local Bronze DAG writes
- Since D027 this is the **only** scheduled CoinCap call in the system
- The only cloud dependency for *input*; every transform stays local. The one thing that
  goes back up is the optional Gold export (below)
- Writes with a scoped IAM key that can put objects and list keys but not read them; the
  local sync reads with a separate one

### Gold Export - the orchestrator's `export_gold` task (optional)
- Runs last, after the dbt Gold tests pass, and copies the five allow-listed Gold tables
  as Parquet plus the dbt manifest and catalog to `gold-export/runs/<UTC stamp>/` in the
  capture bucket. `gold-export/latest.json` is written last and points at that run (D062)
- Feeds the public site, which answers while this PC is off (D090)
- Skips when its write-only key isn't configured; once configured, a failure fails the run
- Logic is pure and unit-tested in `dags/utils/gold_export.py`
- The optional local reader in `ai_agent/gold_reader.py` follows one saved pointer
  and loads the five Parquet files into an in-memory DuckDB catalog. It validates
  paths, column names, row counts and latest dates before yielding a connection
  to trusted offline code. The live MCP service continues to use Trino (D076).
- See `docs/autonomous-daily-capture.md`

### Capture Sync - the orchestrator's `sync_captured_snapshots` task
- Copies captured days the local Bronze doesn't have yet, byte-for-byte (no
  transformation — the capture already applied the Pydantic contract)
- Idempotent by construction: it syncs the set difference, so re-running copies nothing
- Publishes the exact list of caught-up dates (gaps included), which drives Silver and
  both Gold paths
- Planning logic is pure and unit-tested in `dags/utils/capture_sync.py`. The standalone
  sync DAG was retired (D050), so this task is the only path into Bronze.
- Fails when the newest captured date is older than `CAPTURE_MAX_AGE_DAYS` (default 2), so
  a dead cloud capture is distinguishable from a genuinely quiet day (D029). Set it to `0`
  to re-sync an old date deliberately

### Table Format - Apache Iceberg
- Iceberg 1.5.x on top of Spark
- JDBC catalog metadata stored in Postgres
- Data and metadata files stored in MinIO
- Used for silver and gold layers
- Gives us schema evolution, partition management, time travel, and incremental reads

---

## Data Modeling Approach

Data modeling is a cross-cutting concern across the three layers. Each layer has a
different modeling philosophy, and understanding why is as important as the code.

### Modeling by Layer

| Layer  | Modeling style            | Key question                                   |
|--------|---------------------------|------------------------------------------------|
| Bronze | No model (raw storage)    | "What did the source give us?"                 |
| Silver | Entity-centric / 3NF      | "What are the real-world things in this data?" |
| Gold   | Analytical / dimensional  | "What questions do we want to answer?"         |

### Silver: Entity Modeling

In the silver layer we identify **entities** and give each one a clean, typed table.
For crypto data, the core entities are:

- **Coin**: static or slow-changing attributes such as name and symbol
- **Price snapshot**: time-series facts such as price, volume, and market cap

Separating these is deliberate:
- Coin attributes change rarely while price data changes daily
- Keeping them apart avoids redundant storage and makes updates cleaner
- Joins are explicit and cheap at this scale

This is effectively **third normal form (3NF)**.

### Gold: Dimensional / Analytical Modeling

In the gold layer we reshape data around **questions**, not entities.

- **Fact tables**: measurable events and observations
- **Dimension tables**: descriptive context
- **Denormalization**: intentional where it improves readability and query ergonomics
- **Pre-aggregations**: rolling averages, rankings, and period-over-period changes

The gold layer optimizes for the reader, not the writer.

---

## Layer Definitions

### Bronze
- **Format**: Parquet (Snappy compression)
- **Storage**: MinIO (`s3://bronze/crypto/assets/year=YYYY/month=MM/day=DD/assets.parquet`)
- **Schema enforcement**: Pydantic validation at ingestion time, then an explicit PyArrow
  schema declared once in `dags/utils/bronze_snapshot.py` and shared by both writers
- **Modeling**: none; bronze preserves source shape exactly
- **Provenance**: every snapshot also carries `api_timestamp_ms` (CoinCap's response
  timestamp) and `fetched_at_utc` (our wall clock at fetch time), so a mislabelled object is
  detectable instead of inferred from a price coincidence (D033). Snake_case marks the two
  columns we add; every other column is CoinCap's own camelCase name. Audit with
  `scripts/audit_bronze_provenance.py`; dates written before 2026-07-31 have neither column
- **Purpose**: landing zone and source for reprocessing
- **Caveat**: not actually immutable. The local fetch DAG uploads with `replace=True` and
  names objects from `logical_date`, so a late run overwrote a past date with live prices.
  Objects for 2026-07-22..07-28 are affected and Silver holds better values — see D028
  before reprocessing that window. The cloud capture cannot do this (D027).

### Silver
- **Format**: Iceberg tables (Parquet underneath)
- **Schema enforcement**: explicit PySpark schemas
- **Transformations**: type casting, renaming, deduplication, null handling
- **Modeling**: entity-centric with a clear grain per table
- **Purpose**: clean, queryable, structured data

### Gold
- **Format**: Iceberg tables (Parquet underneath)
- **Transformations**: aggregations, window functions, derived metrics
- **Implementations**: Spark Gold and dbt Gold side by side
- **Modeling**: analytical and dimensional
- **Purpose**: analysis-ready datasets
- **Gaps are tolerated, not hidden**: a date whose predecessor is missing keeps its rows
  with null change columns (D025), and dbt tests assert that both implementations cover
  every Silver date, agree on row counts per date, and never leave a null change where
  Silver holds the previous day (D029)
- **Every serving model is asserted, not just the flagship one**: the three dbt serving
  models must agree on per-date row counts. Two of them silently held 9 dates against
  `daily_snapshot`'s 107 until this was checked (I19)

---

## Infrastructure Stack (Local)

| Component      | Implementation      | Runs In        |
|----------------|---------------------|----------------|
| Orchestration  | Apache Airflow 2.x  | Docker         |
| Compute        | PySpark 3.5.x       | Local / Docker |
| Query engine   | Trino 477           | Docker         |
| BI / serving   | Superset 6.0        | Docker         |
| AI tool protocol | MCP Python SDK 1.x | Host / isolated runtime |
| AI agent API    | FastAPI + Uvicorn | Host / isolated runtime |
| AI agent UI     | Static HTML/CSS/JS, served by the agent API | Browser, loopback only |
| Storage        | MinIO               | Docker         |
| Table format   | Iceberg 1.5.x       | Spark plugin   |
| Catalog        | JDBC                | Postgres       |
| OS             | Windows + Docker    | Host           |

---

## Cloud Extension (Optional, Future)

If this later moves to AWS, the rough mapping is:

| Local           | AWS Equivalent      |
|-----------------|---------------------|
| MinIO           | S3                  |
| JDBC catalog    | AWS Glue / REST     |
| PySpark (local) | EMR Serverless      |
| Airflow (local) | MWAA or self-hosted |

This is context only. The pieces already in the cloud are the daily capture (D026), the
optional Gold export (D062) and the public site on Vercel that reads it (D090). The site has its
own model key with a monthly spend limit. The local agent and its evaluation also call the Claude API.
