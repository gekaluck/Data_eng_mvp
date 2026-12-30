# Technical Decisions

## How to Read This

Each entry records a decision we made, why we made it, and what alternatives we considered.
This is a lightweight version of an Architecture Decision Record (ADR).

Entries are numbered and dated. We don't remove old entries — if a decision is reversed,
we add a new entry referencing the old one.

---

## D001 — Data Source: CoinCap API
**Date**: 2026-02-06
**Status**: accepted

**Superseded in part by D021**: this original decision assumed CoinCap's public,
unauthenticated API host.

**Decision**: Use the CoinCap REST API as the primary data source.

**Why**:
- No API key required — zero friction to get started
- Simple REST endpoints for asset listings and historical data
- Sufficient data (price, volume, market cap) for meaningful transformations
- Rate limits are generous enough for daily batch of 10–20 coins

**Alternatives considered**:
- **CoinGecko**: More popular, richer data, but the free tier now requires a demo API key
  and has tighter rate limits. Good fallback if CoinCap proves insufficient.
- **CoinMarketCap**: Requires API key signup. Richer data but more setup friction.

**Revisit if**: CoinCap data quality or availability becomes a problem.

---

## D002 — Local Storage: MinIO
**Date**: 2026-02-06
**Status**: accepted

**Decision**: Use MinIO as the local S3-compatible object store.

**Why**:
- Drop-in S3 replacement — same APIs, same SDKs
- Lightweight Docker container, easy to run
- Industry-standard choice for local lakehouse setups
- Smooth migration path to real S3 if we ever go to cloud

**Alternatives considered**:
- **Local filesystem**: Simpler, but doesn't teach S3 patterns. Would require rewriting
  paths and configs if we ever add cloud support.
- **LocalStack**: Full AWS emulator, overkill for our needs.

---

## D003 — Iceberg Catalog: JDBC with SQLite
**Date**: 2026-02-06
**Status**: accepted

**Decision**: Use the Iceberg JDBC catalog backed by a local SQLite database.

**Why**:
- Simplest possible catalog — no extra services to run
- Good enough for local development and learning
- Lets us focus on Iceberg table operations without catalog complexity

**Alternatives considered**:
- **REST catalog (Nessie, Iceberg REST)**: More realistic for multi-user setups,
  but adds another Docker container and configuration surface. Not worth it for solo learning.
- **Hive Metastore**: Traditional choice, but heavy (requires its own DB, Thrift service).
  Overkill for local use.
- **AWS Glue Catalog**: Cloud-only. Would break the local-first constraint.

**Revisit if**: We need concurrent access or want to simulate a more production-like setup.

---

## D004 — Orchestration: Airflow Official Docker Compose
**Date**: 2026-02-06
**Status**: accepted

**Decision**: Use the official Apache Airflow Docker Compose setup.

**Why**:
- Realistic — mirrors what teams actually run
- Well-documented by the Airflow project
- Includes scheduler, webserver, worker, metadata DB, and supporting services
- 32GB RAM is more than enough to run it comfortably

**Alternatives considered**:
- **Standalone Airflow (pip install)**: Lighter, but loses the multi-container architecture
  that's important to understand.
- **Slimmed-down custom Compose**: Possible, but we'd lose the "this is what real Airflow
  looks like" benefit. We can trim later if needed.

---

## D005 — Compute: Local PySpark
**Date**: 2026-02-06
**Status**: accepted

**Decision**: Run PySpark locally (Spark 3.5.x) for all transformations.

**Why**:
- Direct control over Spark configuration and behavior
- Explicit DataFrame API usage — nothing hidden
- Spark 3.5.x is current stable and has good Iceberg 1.5.x support
- Local mode is sufficient for our data volumes (10–20 coins daily)

**Alternatives considered**:
- **Spark in Docker**: Adds complexity without much benefit at our scale.
  Can revisit if we need Spark to talk to Airflow containers directly.
- **Pandas**: Simpler, but defeats the purpose of learning Spark.

---

## D006 — Python Tooling: Plain pip + requirements.txt
**Date**: 2026-02-06
**Status**: accepted

**Decision**: Use pip and requirements.txt for dependency management. No linting tools.

**Why**:
- Minimal friction
- Universally understood
- Learning focus is on data engineering, not tooling

**Alternatives considered**:
- **Poetry / uv**: Better dependency resolution, but adds a tool to learn.
- **Ruff / Black**: Good practice, but not the focus of this project.

**Revisit if**: Dependency conflicts become painful, or we want to add CI.

---

## D007 — Coin Count: Top 10–20 by Market Cap
**Date**: 2026-02-06
**Status**: accepted

**Decision**: Start with top 10 coins. Expand to 20 if data volume stays manageable.

**Why**:
- 10 is enough for meaningful aggregations, rankings, and window functions
- Keeps API calls, storage, and processing fast during development
- Easy to scale up later — it's just a parameter

---

## D008 — Scheduling Cadence: Daily Batch
**Date**: 2026-02-06
**Status**: accepted

**Decision**: Start with daily batch processing.

**Why**:
- Simplest Airflow scheduling pattern
- Clean backfill behavior (one run per day)
- Matches the granularity we need for learning
- Avoids complexity of sub-daily scheduling (overlapping runs, catchup logic)

**Revisit if**: We want to explore near-real-time patterns or streaming concepts.

---

## D009 — Data Modeling: Entity-Centric Silver, Dimensional Gold
**Date**: 2026-02-06
**Status**: accepted

**Decision**: Use entity-centric (3NF-leaning) modeling in silver and dimensional
(fact/dimension) modeling in gold. Treat data modeling as a learning thread across
milestones, not a separate task.

**Why**:
- Silver and gold layers serve different audiences and purposes — the model should reflect that
- Entity modeling in silver teaches normalization, grain, and why separating concerns matters
- Dimensional modeling in gold teaches how analytical systems differ from transactional ones
- Doing both in one project shows the full spectrum of modeling choices
- Weaving modeling into each milestone makes it practical, not academic

**Alternatives considered**:
- **One Big Table everywhere**: Simple, but teaches bad habits. Redundancy, update anomalies,
  and unclear grain make OBT painful at scale.
- **Full Kimball star schema**: More rigorous, but overkill for a 10-coin dataset.
  We borrow the useful concepts (fact/dim separation, grain clarity) without going full
  conformance or bus matrix.
- **Data Vault**: Interesting for auditability and historical tracking, but too abstract
  for a first project. Better explored after the basics are solid.

**Key concepts we'll practice**:
- Table grain: "what does one row represent?"
- Entity identification: breaking a flat API response into distinct concepts
- Normalization vs. denormalization: when each is appropriate and why
- Fact vs. dimension: what's measurable vs. what's descriptive
- Pre-aggregation: trading compute for query speed in gold

---

## D010 — Airflow Executor: LocalExecutor
**Date**: 2026-02-06
**Status**: accepted

**Decision**: Use LocalExecutor instead of CeleryExecutor for Airflow.

**Why**:
- No need for Redis or a Celery worker — fewer containers, simpler setup
- Sufficient for a single-machine learning project
- Reduces Docker Compose from ~8 services to 6
- Tasks run as subprocesses of the scheduler, which is fine for our volume

**Alternatives considered**:
- **CeleryExecutor**: The official Docker Compose default. Adds Redis + worker containers.
  More realistic for production, but unnecessary overhead for learning.
- **SequentialExecutor**: Even simpler, but can only run one task at a time.
  Too limiting once we have multi-task DAGs.

**Revisit if**: We need parallel task execution across multiple workers.

---

## D011 — MinIO Bucket Layout: Three Separate Buckets
**Date**: 2026-02-06
**Status**: accepted

**Decision**: Create one MinIO bucket per data layer: `bronze`, `silver`, `gold`.

**Why**:
- Clear separation of concerns — each layer is independently visible and manageable
- Mirrors how teams often use separate S3 buckets/prefixes in production
- Simple to set up with `mc mb` commands
- Paths become clean: `s3a://bronze/...`, `s3a://silver/...`, `s3a://gold/...`

**Alternatives considered**:
- **Single bucket with prefixes** (`s3a://lakehouse/bronze/...`): Simpler initial setup,
  but less realistic and harder to apply per-bucket policies later.

---

## D012 — Airflow S3 Connection: Environment Variable
**Date**: 2026-02-06
**Status**: accepted

**Decision**: Configure the MinIO/S3 connection via the `AIRFLOW_CONN_MINIO_S3` environment
variable rather than creating it through the Airflow UI.

**Why**:
- Reproducible — connection exists automatically on every `docker compose up`
- No manual UI steps to forget or misconfigure
- Version-controlled alongside the rest of the infrastructure
- Standard Airflow pattern for connection management in code

**Alternatives considered**:
- **Airflow UI**: Clickable but not reproducible. Easy to forget during fresh setup.
- **Airflow CLI** (`airflow connections add`): Reproducible but requires a running scheduler.
  Env var is simpler and works at container startup.

---

## D013 — Security: Environment Variables for Credentials
**Date**: 2026-02-07
**Status**: accepted

**Decision**: All sensitive credentials (Fernet key, admin passwords, database passwords) 
are managed via environment variables in a `.env` file that is excluded from version control.

**Why**:
- **Security**: Prevents hardcoded credentials from being committed to the repository
- **Fernet key**: Required for encrypting sensitive data in the Airflow metadata database; 
  an empty or weak key exposes stored credentials and connection strings
- **Flexibility**: Allows different credentials for dev, staging, and production environments
- **Standard practice**: Industry-standard approach for secrets management in containerized apps
- **Compliance**: Helps meet security compliance requirements by separating secrets from code

**Implementation**:
- `.env` file contains actual secrets (gitignored)
- `.env.example` provides a template that can be safely committed
- `docker-compose.yml` references environment variables using `${VAR_NAME}` syntax
- All default passwords have been removed from the codebase

**Security Requirements**:
- Fernet key must be a cryptographically secure 32-byte base64-encoded value
- All passwords must be changed from defaults before production use
- `.env` file must never be committed to version control
- Each environment should have unique credentials

**Alternatives considered**:
- **Hardcoded values**: Simple but insecure; credentials in version control is a critical vulnerability
- **Docker secrets**: More secure for production but adds complexity for local development
- **External secrets manager** (HashiCorp Vault, AWS Secrets Manager): Overkill for local dev; 
  good for production but requires additional infrastructure

**Revisit if**: Moving to production deployment where a dedicated secrets management solution
would be more appropriate.

---

## D014 — Bronze Format: Parquet (not JSON)
**Date**: 2026-02-12
**Status**: accepted

**Decision**: Store Bronze layer data as Snappy-compressed Parquet files, not raw JSON.

**Why**:
- Columnar format — efficient for the analytical reads that downstream layers perform
- Snappy compression gives ~5x size reduction with minimal CPU cost
- Self-describing schema embedded in the file (no sidecar schema files needed)
- PyArrow makes conversion trivial (3 lines of code)
- Parquet is the standard interchange format in data lakehouse architectures

**Alternatives considered**:
- **Raw JSON**: Simpler, but larger files, slower reads, no embedded schema.
  Would need separate schema tracking for downstream consumers.
- **CSV**: Even worse than JSON for nested/nullable data. No type info.
- **Avro**: Good for streaming, but Parquet is a better fit for batch analytics.

---

## D015 — Pydantic V2 Data Contracts at Ingestion
**Date**: 2026-02-12
**Status**: accepted

**Decision**: Validate all API responses with Pydantic V2 models before writing to Bronze.

**Why**:
- Catches API schema changes immediately at ingestion, not days later in Silver
- Acts as executable documentation of the expected API shape
- Pydantic V2 is fast (Rust-based core) — negligible overhead for our data volume
- Keeps numeric fields as strings (Bronze = raw), explicit type conversions in Silver

**Alternatives considered**:
- **No validation**: Risk silent data corruption if CoinCap changes their API
- **JSON Schema**: More verbose, harder to maintain, not as natural in Python
- **Pandera / Great Expectations**: Designed for DataFrames, overkill at this stage

---

## D016 — Single-Task Bronze DAG
**Date**: 2026-02-12
**Status**: accepted

**Decision**: Implement the Bronze DAG as a single task (fetch + validate + upload in one function).

**Why**:
- Total payload is <100KB — splitting adds XCom serialization overhead with zero benefit
- Fewer tasks = simpler debugging, fewer failure modes
- If any step fails, the whole task retries cleanly (no partial state)
- Can split later if data volume grows (YAGNI)

**Alternatives considered**:
- **Three separate tasks** (fetch → validate → upload): More "correct" DAG design,
  but the XCom overhead and debugging complexity aren't justified for this data size.

**Revisit if**: Data volume exceeds what XCom handles comfortably (~50MB).

---

## D017 — Pip Packages Inline in docker-compose
**Date**: 2026-02-12
**Status**: accepted

**Superseded by D022**.

**Decision**: Install additional Python packages via `_PIP_ADDITIONAL_REQUIREMENTS` in
docker-compose, not via a custom Dockerfile.

**Why**:
- Simplest approach — no Dockerfile to maintain
- Standard pattern from the official Airflow Docker guide
- `requirements.txt` exists as documentation but is not mounted as a volume
- Keeps the infrastructure configuration in one place

**Alternatives considered**:
- **Custom Dockerfile**: More correct for production, but adds build step complexity
  that isn't needed for local learning
- **Mount requirements.txt + pip install on startup**: Fragile and adds startup latency

**Revisit if**: Package list grows large or we need system-level dependencies.

---

## D018 — Tests Run Inside Docker
**Date**: 2026-02-12
**Status**: accepted

**Decision**: Run pytest inside the Airflow scheduler container, not on the host.

**Why**:
- All dependencies (Airflow, Pydantic, PyArrow) are already installed in the container
- No need for a local virtual environment — reduces "works on my machine" issues
- `./tests` volume is mounted into the container for live editing
- `make test` wraps the command for convenience

**Alternatives considered**:
- **Local venv**: Would require installing Airflow locally (heavy, version mismatch risk)
- **Separate test container**: More isolated, but overkill for a learning project

---

## D019 — Custom Dockerfile for Java (PySpark)
**Date**: 2026-02-17
**Status**: accepted

**Decision**: Add a `Dockerfile` that extends `apache/airflow:2.10.4` with OpenJDK 17 JRE.
The `docker-compose.yml` switches from `image:` to `build: .`.

**Why**:
- PySpark requires a JVM at runtime. The official Airflow image does not include Java.
- Java is a system-level dependency — it must come from the OS package manager, not pip.
- A minimal Dockerfile (5 lines) keeps the change contained and easy to understand.
- We install the JRE (not the full JDK) to keep the image size smaller.

**Alternatives considered**:
- **Pre-built image with Java** (e.g., `bitnami/airflow`): Deviates from the official image
  we've used since M1. Introduces an unknown base with different paths and defaults.
- **Host-level Spark** (run Spark on Windows): Requires Java + Spark installed on the host,
  breaks the "runnable in Docker" contract, and complicates the cross-OS story.
- **Spark in a separate container** (SparkSubmitOperator): Realistic for production, but adds
  another service to configure. Not justified at this project's scale.

**Impact on D017**: D017 said "no custom Dockerfile". This decision supersedes it for
system-level dependencies. D022 later superseded D017 for Python dependency installation too.

---

## D020 — Iceberg Catalog: Hadoop (supersedes D003)
**Date**: 2026-02-17
**Status**: accepted

**Decision**: Use the Iceberg Hadoop catalog instead of JDBC/SQLite (D003).
The Hadoop catalog stores table metadata as JSON files directly in MinIO under
`s3a://silver/iceberg/<namespace>/<table>/metadata/`.

**Why**:
- D003 chose JDBC/SQLite as the "simplest" catalog, but in a Docker environment the
  JDBC catalog adds real friction: a `sqlite-jdbc` JAR must be downloaded and placed on
  the classpath, and the SQLite file needs a stable path across container restarts.
- The Hadoop catalog needs only the `iceberg-spark-runtime` JAR (already required for
  table operations). No extra JARs, no extra config, no extra volume.
- Both catalogs teach the same Iceberg concepts: table creation, partitioning, schema
  evolution, time travel. The catalog choice is an implementation detail, not a
  learning objective.
- The Hadoop catalog stores metadata in the same MinIO bucket as the data, making it
  easy to inspect: browse `s3a://silver/iceberg/` to see exactly what Iceberg writes.

**Tradeoffs vs JDBC**:
- The Hadoop catalog does not support concurrent writes from multiple Spark sessions.
  For a single-machine learning project with sequential daily runs, this doesn't matter.
- If we later add multi-user or concurrent write scenarios, revisit with a REST catalog
  (Nessie, Iceberg REST) or Hive Metastore. Those are better production choices anyway.

**Alternatives considered**:
- **JDBC/SQLite** (D003): Technically correct but harder to wire up. Revisit for M5+.
- **REST catalog (Nessie)**: Best for production concurrent writes, but adds another
  Docker container and configuration surface. Not worth it here.

---

## D021 — CoinCap API Host and Auth Refresh (supersedes part of D001)
**Date**: 2026-03-15
**Status**: accepted

**Decision**: Update the Bronze ingestion configuration to use CoinCap's current API host
(`rest.coincap.io`) and require an API key via environment variable.

**Why**:
- The original public host (`api.coincap.io`) no longer resolves in our environment.
- CoinCap's current official docs and signup flow now point to an authenticated API model.
- Keeping the host and path in environment variables makes future provider changes lower-risk.
- An explicit `COINCAP_API_KEY` requirement fails fast and avoids confusing DNS-style errors.

**Implementation**:
- `COINCAP_API_BASE_URL` defaults to `https://rest.coincap.io/v3`
- `COINCAP_ASSETS_PATH` defaults to `/assets`
- `COINCAP_API_KEY` is passed into the Airflow containers and sent as a bearer token
- Bronze retries transient HTTP failures and raises a clearer infrastructure/config error

**Alternatives considered**:
- **Keep `api.coincap.io` hardcoded**: No longer viable; the host is retired or inaccessible.
- **Switch providers immediately**: Reasonable fallback, but unnecessary while CoinCap still
  offers the required asset endpoint.
- **Hardcode the new host in Python only**: Works short-term, but makes future provider changes
  harder than an env-driven configuration.

---

## D022 — Install Python Dependencies at Image Build Time (supersedes D017)
**Date**: 2026-03-15
**Status**: accepted

**Decision**: Install Python dependencies from `requirements.txt` during the Docker image
build, not via `_PIP_ADDITIONAL_REQUIREMENTS` at container startup.

**Why**:
- We already maintain a custom Dockerfile for Java, so build-time Python deps fit the current model.
- Startup-time installs make container boot slower and less predictable.
- Build-time installation makes test and runtime environments match more closely.
- The current repo already uses `requirements.txt` as the authoritative dependency list.

**Alternatives considered**:
- **Keep `_PIP_ADDITIONAL_REQUIREMENTS`**: Simpler initially, but less reproducible and slower at startup.
- **Install deps manually inside running containers**: Fragile and not reproducible.
- **Separate test image**: More isolation, but unnecessary for a local learning project.

---

## D023 — Iceberg Catalog: JDBC with Postgres (supersedes D020)
**Date**: 2026-04-01
**Status**: accepted

**Decision**: Use Iceberg **JDBC catalogs backed by Postgres**, shared by Spark, Trino,
and dbt (one catalog DB per layer: `iceberg_silver`, `iceberg_gold`). This replaces the
Hadoop catalog chosen in D020.

**Why**:
- Trino cannot read the Hadoop (filesystem) catalog, so once Gold needed to be queried
  from Trino/dbt, D020 stopped working for the multi-engine setup this project now runs.
- A single JDBC catalog in Postgres gives Spark, Trino, and dbt one shared, consistent
  view of table metadata — the whole point of running all three against the same tables.
- Postgres is already in the stack (Airflow metadata DB), so the JDBC catalog adds a
  database and connection config, not a new service. This also sidesteps the earlier
  D003 friction (SQLite JAR + stable file path) that originally motivated D020.

**Tradeoffs**:
- More configuration surface than the Hadoop catalog (catalog DBs, connection settings in
  the Trino catalog `.properties` files and Spark/dbt configs).
- Existing Hadoop-catalog metadata is not reused automatically; Silver/Gold tables must be
  recreated in the JDBC catalog (or their locations registered in Trino). See the
  migration note in [table_browser.md](table_browser.md).

**Alternatives considered**:
- **Stay on the Hadoop catalog (D020)**: Rejected — not queryable from Trino.
- **REST catalog (Nessie / Iceberg REST)**: A stronger production choice for concurrent
  multi-engine writes, but adds another container and config surface not justified here.

---

## D024 — CoinCap Free Tier is Credit-Metered: Build Forward, Don't Backfill Deep (refines D001/D021)
**Date**: 2026-07-11
**Status**: accepted

**Decision**: Treat the daily snapshot as the primary way we accumulate history. Deep
historical backfill on CoinCap is a rare, deliberate, small (~≤5 day) manual operation,
not a routine part of the pipeline.

**Why**:
- CoinCap's free tier is capped at **500 credits/month** and is billed by **data volume**,
  not call count. Empirically, a single 5-day history backfill of our ~20–25 coin universe
  consumed ~498 of 500 credits — effectively the whole month in one run.
- The history endpoints also return a **thinner payload** than the daily `/assets` snapshot
  (only price/marketcap/time; no `vwap24Hr`, no intraday `volumeUsd24Hr`, no rank/symbol/
  supply). Fields we can derive (rank, day-over-day change) we compute; fields we can't are
  left null. So backfilled days are inherently lower-fidelity than forward-collected days.
- The daily DAG makes a single `/assets` call, is full-fidelity, and costs ~1 call/day.
  Left running, it accrues a real, high-quality series for free. In a month you simply *have*
  a month of good data — no backfill economics to fight.

**Consequences**:
- The Gold layer must tolerate coverage gaps (see D025) so a sparse forward-built series
  still produces tables instead of failing.
- The Bronze backfill DAG stays in the repo as a manual tool, but is not auto-scheduled and
  should be run with a small window (≤5 days) and a human deciding it's worth the credits.

**Alternatives considered**:
- **Keep doing deep backfills on CoinCap**: Rejected — unaffordable on the free tier and
  low-fidelity for the historical fields.
- **Switch to CoinGecko for a one-time historical seed**: Viable (more generous free tier,
  has market-cap history) but requires a parallel ingestion path + schema. Deferred until the
  project demonstrably *needs* historical depth; build-forward covers the near term.

**Revisit if**: We need meaningful historical depth soon (then plan a one-time CoinGecko seed),
or we move to a paid CoinCap tier with a larger credit budget.

---

## D025 — Gold Tolerates Coverage Gaps; Bronze Distinguishes Rate-Limit vs Quota 429s
**Date**: 2026-07-11
**Status**: accepted

**Decision**: Make the Gold `daily_snapshot` transform resilient to a missing prior day, and
make the Bronze backfill's 429 handling distinguish a transient per-minute limit from an
exhausted daily/monthly quota.

**Why**:
- **Gold gap-tolerance**: `build_daily_snapshot` computes day-over-day price change via a
  `LAG` over the prior day. It previously dropped every row when the prior day was absent
  (`WHERE prev_price_usd IS NOT NULL`), so an isolated snapshot date produced **zero rows**
  and tripped the count validator (`ValueError`) — failing the whole Gold run. Under the
  build-forward strategy (D024) sparse dates are normal, so this hard requirement is wrong.
  We now keep the day's rows and leave `prev_price_usd` / `price_change_pct` null when the
  prior day is missing. Normal days are unaffected (prev is non-null for every coin). A coin
  with a null change is also excluded from `price_change_rank` (left null via a `WHEN` guard,
  ordering by `desc_nulls_last`) so it never receives an arbitrary rank.
- **Bronze 429 split**: CoinCap returns HTTP 429 for both the transient per-minute burst
  limit (clears on its own) and a hard daily/monthly quota (does not). The retry loop
  previously retried *both* up to 5× with 60s backoffs. Against an exhausted quota that is
  pure waste and — because rejected requests can still count against the quota — actively
  burned credits faster. We now only retry when the body indicates the per-minute limit and
  fail fast otherwise.

**Consequences**:
- Rebuilding Gold for a backfilled date range is currently a manual, idempotent operation
  (per-date, `overwritePartitions` only touches that date's partition). Automating it as a
  range-aware Gold DAG is planned as a separate change.
- Per-call pacing (`COINCAP_MAX_CALLS_PER_MINUTE`, default 5) and retry limits are
  env-configurable for higher tiers.

**Alternatives considered**:
- **Backfill the missing prior day instead of tolerating the gap**: Rejected as the default —
  it spends scarce credits (D024) to satisfy a transform constraint that shouldn't exist.
- **Drop the Gold count validator**: Rejected — zero rows for a date that genuinely has
  Silver data is still a real error worth catching.

---

## D026 — Daily Capture Runs in the Cloud and Lands in S3 (implements D024)
**Date**: 2026-07-28
**Status**: accepted

**Decision**: Split **capture** from **processing**. The single daily CoinCap `/assets`
call runs in GitHub Actions on a cron and writes a raw Parquet snapshot to an **AWS S3**
bucket (`us-east-1`). All heavy transforms (Silver/Gold/dbt) stay local and on-demand.
The capture script reuses the local pipeline's Pydantic contract, Parquet shape, and
object-key layout, so its output is byte-compatible with what the Bronze DAG writes.

**Why**:
- D024 commits us to building history forward from the daily snapshot, which only works
  if the snapshot actually happens every day. Tying that to the laptop being on produced
  a ~3-month hole in Silver — the exact failure the strategy can't absorb.
- Capture and processing have opposite requirements: capture must be **reliable and is
  cheap** (one API call, KBs of output); processing is **heavy but can be batched and
  late**. Only the reliable-and-cheap half needs to leave the laptop.
- GitHub Actions is already present, free at this cadence, and needs no new
  infrastructure to babysit. S3 was chosen over Cloudflare R2 because there's an existing
  AWS account — no new service or vendor relationship (agent rule 5) — and because the
  local→cloud story in `architecture.md` already maps MinIO onto S3.

**Consequences**:
- Bronze now has **two writers**: the local DAG and the cloud capture. They agree by
  construction (shared `schemas.coincap` / `bronze_assets_key`), and both are idempotent
  per date, so a doubly-captured day overwrites rather than duplicates.
- Credentials become a real concern: the workflow's IAM user is write-only into
  `crypto/assets/*`, so a leaked key can't read or delete history.
- Phase 2 (local sync) is now required for the captured data to be *usable* — until it
  lands, snapshots accumulate in S3 but never reach Silver/Gold.
- Capture reliability now depends on GitHub keeping the schedule enabled; it disables
  cron workflows after 60 days of repo inactivity.

**Alternatives considered**:
- **Commit snapshots to a git data branch**: Rejected — data-in-git bloats the repo,
  has no lifecycle policy, and throws away the partition/scan properties the whole
  lakehouse design is about.
- **Cloudflare R2**: Genuinely attractive (free tier, zero egress for the Phase 2 pull),
  but at KB/day the egress saving is theoretical and it means one more account. Reversible
  — swapping back is an endpoint + region change.
- **Run the whole pipeline in the cloud**: Rejected — this is a local-first learning
  project. Moving Spark/Trino/Airflow off the laptop changes what the project *is* and
  costs real money.

**Revisit if**: Capture volume grows enough that egress matters (→ R2), or we want the
snapshot to land somewhere the local stack can read without a sync step.
---

## D030 — Superset serves canonical dbt Gold through read-only Trino

**Date**: 2026-07-18
**Status**: Accepted
**Note**: Filed as a second `D027` by mistake — two PRs in flight picked the same next
number — and renumbered on 2026-07-31. Nothing referenced it under the old number; every
`D027` elsewhere in the repo means the cloud-capture decision below, which is why that one
kept the number. Left here in date order so the log still reads chronologically.

**Decision**:
- Add Apache Superset as an optional local `serving` Compose profile.
- Connect it only to physical relations in `gold.crypto_dbt` through Trino.
- Manage the database, datasets, charts, and dashboard in an idempotent Python bootstrap
  with stable UUIDs.
- Add `latest_market_snapshot` as a dashboard-friendly current-state relation and
  `data_availability_daily` as a complete calendar of available, partial, and missing days.
- Make the rank-change and weekly-average relations incremental so historical dates remain
  queryable, and apply the missing-prior-day tolerance from D025 consistently.
- Restrict the Trino `superset` identity to `SELECT` on the dbt Gold schema.

**Why**:
- Trino remains the single query boundary over Iceberg, and dbt remains the canonical
  place for business logic.
- A complete date spine makes absent data visible instead of silently omitting dates.
- Code-managed assets make the local dashboard reproducible without relying on an
  unversioned Superset metadata volume.

**Security boundary**:
- The file-based Trino policy is a local blast-radius guardrail. Because the MVP still uses
  unauthenticated HTTP, it is not an adversarial identity boundary; TLS and authentication
  are required before exposing the services beyond localhost.

**Alternatives considered**:
- **Streamlit**: flexible, but would require building navigation, filtering, SQL exploration,
  and dashboard state that Superset already provides.
- **Metabase**: simpler onboarding, but less aligned with the SQL-first, code-provisioned
  learning goals for this repository.
- **Superset virtual datasets containing all business SQL**: rejected because it would move
  transformation logic out of dbt and make testing and reuse weaker.


---

## D027 — Cloud Capture Becomes the Only Daily Fetch; Local Airflow Syncs and Processes (completes D026)
**Date**: 2026-07-28
**Status**: accepted

**Decision**: The regular orchestrator no longer calls CoinCap. It starts with a
`sync_captured_snapshots` task that copies captured days from the S3 bucket into Bronze,
then hands the **exact range it just synced** to Silver and both Gold implementations.
`bronze_coincap_assets` remains in the repo as a manual one-off fetch, deliberately
unchained from the daily flow.

**How we got here** (the local → cloud shift, in four steps):

| Step | Decision | Where the daily call lived | What forced the next step |
|------|----------|---------------------------|---------------------------|
| 1 | D001/D016 | Local Airflow, single-task Bronze DAG | Coverage only accrued when the laptop was on |
| 2 | D024 | Same, but now the *primary* history mechanism | Free tier is credit-metered; deep backfill is unaffordable, so forward collection must not miss days |
| 3 | D026 | Added a cloud capture writing to S3 | Two daily writers now existed — a race and a doubled credit spend |
| 4 | **D027** | Cloud only; local Airflow consumes | — |

The through-line: D024 made *never missing a day* the whole strategy, and a laptop
cannot deliver that. Each step after it moves the one part that must be reliable further
from the laptop, while keeping everything expensive and exploratory local.

**Why**:
- **One writer per key.** After D026 both the local DAG and the cloud job wrote
  `crypto/assets/year=.../assets.parquet` daily. Last-writer-wins on identical data is
  harmless right up until it isn't, and nothing recorded which one produced a file
  (Bronze stores no fetch timestamp).
- **Credits.** Two calls a day for one day's data is 60 of 500 monthly credits spent on
  duplication (D024).
- **The sync discovers its own range.** The orchestrator reads `start_date`/`end_date`
  off the sync task's XCom rather than assuming "today", so a laptop that was off for a
  week processes exactly the seven days that arrived — the catch-up is a normal run, not
  a special procedure.
- **Skip when there's nothing new.** An empty sync raises `AirflowSkipException` instead
  of running Spark to rewrite identical partitions.

**Consequences**:
- Silver, dbt Gold, and dbt Gold tests gained `start_date`/`end_date` to match Spark
  Gold (which got it earlier). All four had to move together: if one ignored the range
  it would process a single day of a multi-day catch-up and leave the layers out of
  step. `test_range_capable_dags_accept_start_and_end_date` guards this.
- The local stack now needs read credentials for the capture bucket — a second Airflow
  connection (`capture_s3`) and a **separate read-only IAM key**, not the writer's.
- The daily flow depends on GitHub Actions being healthy. A silently disabled schedule
  now stops the pipeline, not just one snapshot — worth checking when Bronze stops
  advancing.
- Bronze's own idempotency is unchanged: the sync only copies dates Bronze lacks, so
  re-running it is free.
- The orchestrator moved off `@daily` to `30 1 * * *`. The two schedules are now coupled:
  the capture writes at 00:30 UTC, so a midnight orchestrator run would consistently
  process the *previous* day and add a ~24h lag for no reason. If the capture cron ever
  moves, this must move with it.

**Alternatives considered**:
- **Keep both writers for a comparison period**: Rejected. The comparison it would buy
  is weak (both run the same validation on the same endpoint), and the cost is a daily
  race plus doubled credits.
- **Dynamic task mapping over dates in the orchestrator** instead of range params on each
  DAG: Genuinely appealing — per-date tasks visible in the grid, parallel execution, and
  a good Airflow learning target. Rejected for now because Spark Gold already had range
  params, so mapping would have meant two different multi-date idioms in one pipeline.
  Worth revisiting as a deliberate exercise.
- **Have the sync DAG trigger Silver/Gold itself**: Rejected — inverts the orchestrator
  pattern and scatters the pipeline's shape across two files.

**Revisit if**: We want per-date parallelism (→ dynamic task mapping), or the catch-up
window regularly grows large enough that sequential per-date Spark runs get slow.

---

## D028 — Bronze Is Mutable in Practice; Silver May Hold Better Data Than Bronze
**Date**: 2026-07-29
**Status**: accepted

**Decision**: Treat the Bronze `crypto/assets/` objects for 2026-07-22..2026-07-28 as
**less trustworthy than Silver**, and do not rebuild Silver from Bronze for that window.
Record that `architecture.md`'s claim that Bronze is an "immutable landing zone and source
of truth for reprocessing" was not true of the local fetch DAG.

**What we found**: For 07-22..07-28, Bronze and Silver disagree. Bronze holds one
identical Bitcoin price (63799.552250) on 07-22, 07-23, 07-24, 07-25 **and** 07-27, and a
second identical value (63708.900000) on 07-26 and 07-28. Silver holds distinct, plausible
per-day values for the same dates. No history backfill covers this window (anchors are
03-15, 04-01, 07-09), so Silver was not repaired from the history endpoint — it simply
still holds what Bronze contained *at the time Silver ran*, and Bronze was overwritten
afterwards.

**Why it happened**: two properties of the old local fetch DAG combined.
1. It fetched **live** `/assets` but named the object from the run's `logical_date`.
2. It uploaded with `load_bytes(..., replace=True)`.

So any late or repeated run for a past logical date overwrote that date's Bronze object
with whatever the market looked like *at run time*. When the machine came back after being
off, several catch-up runs fired within seconds of each other — `scheduled__2026-07-22`
and `scheduled__2026-07-23` both started at 2026-07-24T02:08, two seconds apart — and each
stored the same response under a different date. Manual triggers and cleared runs do the
same thing; the resulting data is indistinguishable.

**Consequences**:
- **Reprocessing is not safe for that window.** Re-running Silver from Bronze for
  07-22..07-28 would replace good values with the duplicated snapshot and reintroduce
  false zero-change days. Any future "rebuild everything from Bronze" needs to exclude it.
- Bronze is only trustworthy for dates whose object was written by a run that executed on
  the day it was labelling. We have no way to verify that per-object after the fact —
  Bronze stores no fetch timestamp (see the gap noted in D026's consequences).
- One duplicate pair did reach Silver and Gold: 07-22 and 07-23 share 65060.9, producing a
  0.00% change for all 20 coins on 07-23. `daily_snapshot_no_duplicate_fetch_dates` now
  fails on exactly this.

**Why the new design closes it**: the cloud capture resolves its date from the wall clock
at fetch time, never from a logical date, so it can only ever write *today's* object with
today's data — a late or retried run is still correct. The sync copies only dates Bronze
lacks, and `overwrite` is opt-in. Neither can stamp an old date with new prices.

**Alternatives considered**:
- **Rebuild Silver from Bronze for consistency**: Rejected — it would consistently make the
  data worse. Silver is the better record here.
- **Backfill 07-22..07-28 from `/assets/{id}/history` to settle it authoritatively**:
  ~700 credits against a 500/month cap (D024). Not worth it; Silver's values are already
  plausible and distinct.

**Update (2026-07-30)**: the *duplicated* dates are a different case from the merely
suspect ones, and are worth repairing individually. A single-date backfill costs ~50 calls
and merges over the bad row in place (`WHEN MATCHED THEN UPDATE SET *`), so the choice is
per-date rather than all-or-nothing. Both duplicated dates — 07-19 (I17) and 07-23 — have
been repaired this way. Measured cost: ~50 calls and ~20 minutes each, and two in one day
did not exhaust the monthly quota, so "~100 credits per day of data" reads as an upper
bound. The unit of spend is the date.

The rest of the 07-22..07-28 window stays exactly as D028 describes — those dates are
*suspect* but not provably wrong, and there is no signature to repair against. Do not
rebuild Silver from Bronze there.

**Revisit if**: We add a fetch timestamp to Bronze (which would make this diagnosable
rather than inferred), or we need a provable-provenance rebuild.

---

## D029 — Silence Is a Failure Mode: Assert Coverage, Time Out Waits, Fail on a Quiet Upstream
**Date**: 2026-07-30
**Status**: accepted

**Decision**: Treat "nothing happened" as a condition the pipeline must actively rule out,
not a state it may rest in. Concretely, four rules:

1. **No unbounded wait.** Every `TriggerDagRunOperator` with `wait_for_completion=True`
   carries an `execution_timeout`, and the orchestrator refuses to trigger a DAG that is
   paused or unknown to Airflow.
2. **Coverage is asserted, not assumed.** dbt tests fail when a Silver date is missing from
   either Gold implementation, when the two Gold implementations disagree on row counts per
   date, or when a null day-over-day change coexists with a Silver row for the previous day.
3. **A quiet upstream must be distinguishable from a dead one.** The sync fails when the
   newest captured date is older than `CAPTURE_MAX_AGE_DAYS` (default 2), and says whether
   the bucket is empty or merely stale.
4. **Metered operations do not retry.** The credit-spending backfill task runs with
   `retries: 0`, and a coin CoinCap has no history for is skipped rather than fatal.

**Why**: Every incident that cost real time in this project was quiet rather than loud. I9
hid an 8-day Gold outage behind two green layers and 30 queued runs. I12 left a permanent
null that no test looked for. I13's missing Silver date survived a full Gold rebuild. I1's
three-month hole accrued because a skip and a death look identical from inside the sync.
None of these were logic bugs — every individual component did what it was told. What was
missing was any statement of what *should* be true across components.

**Consequences**:
- The dbt test DAG now depends on the Spark Gold branch as well as the dbt one, because the
  cross-implementation test reads both. Left parallel, it would fail on dates Spark simply
  had not built yet — a test that races its own subject.
- Whole-history assertions get slower as coverage grows. At ~107 dates this is under a
  second; if it ever matters, they can take the date range the run is processing.
- `CAPTURE_MAX_AGE_DAYS=0` disables the freshness check, the escape hatch for deliberately
  re-syncing an old date long after the fact.

**Alternatives considered**:
- **Alert instead of fail**: Rejected. There is no alerting channel in a local-first stack,
  and a warning in a log nobody reads is what these incidents already looked like.
- **Assert coverage in Python rather than dbt tests**: Rejected — the assertions are about
  data, the house style for data assertions is a singular dbt test that returns offending
  rows, and returning the rows makes a failure self-diagnosing.

---

## D031 — The Serving Dashboard Separates "What the Data Says" from "Whether to Believe It"
**Date**: 2026-07-31
**Status**: accepted

**Decision**: The Superset dashboard becomes two tabs on one dashboard — **Market** and
**Pipeline Health** — with three supporting rules:

1. **Observability KPIs are recent and denominated.** The all-time "missing days" count is
   retired in favour of days since the last snapshot, coverage over the last 30 completed
   days, and the current unbroken streak. All three are scoped to *completed* days, because
   the calendar spine includes today, which is legitimately empty until the 01:30 UTC
   capture lands.
2. **Coverage is shown on a time axis, not as a proportion.** A per-day status strip and a
   100%-stacked monthly mix replace the all-time pie, which could only say how many days
   were missing, never which ones or whether the trend was improving.
3. **Availability reports field completeness alongside row counts**, as information rather
   than as a status input. `volume_coverage_pct` and `vwap_coverage_pct` are new columns on
   `data_availability_daily`; `availability_status` is deliberately unchanged.

**Why**:
- The single page mixed two readers. Market charts had no filters at all, and the
  observability charts reported all-time totals that could never improve no matter how well
  the pipeline ran — a metric that cannot move is not an instrument.
- Row-count availability overstates trust. 77 of 107 `available` days carry no volume or
  VWAP at all (28% field coverage overall), because backfilled days structurally lack those
  fields. `weekly_roll_avg_volume` is null on most of the history, and nothing said so.
- Field completeness was left out of `availability_status` on purpose: folding it in would
  turn ~72% of history `partial` and destroy the meaning of the status that was just
  repaired in I19. Row-count availability answers "did the pipeline run"; field coverage
  answers "how rich is the day". They are different questions and get different columns.

**Consequences**:
- `data_availability_daily` reads `volume_usd_24hr` and `vwap_24hr` from Silver, so it now
  depends on those columns existing.
- Native filters (date range, symbol, market-cap rank) are scoped: the KPI tiles are
  excluded from the time filter, since "days since last snapshot" is a statement about now
  and windowing it would make it lie.

**Alternatives considered**:
- **Two separate dashboards**: cleaner separation, but two URLs and two filter sets to keep
  in sync for one reader.
- **A calendar heatmap** for coverage: the natural visual, but it is a legacy plugin whose
  availability varies by Superset build. A daily stacked bar on a time axis reads almost the
  same and uses a viz type this stack certainly supports.
- **Folding field coverage into `availability_status`**: rejected above.

---

## D032 — The Coverage Gap Stays; We Do Not Buy History Back
**Date**: 2026-07-31
**Status**: accepted

**Decision**: Leave the two coverage gaps — 87 days (2026-04-08 → 07-03) and 4 days
(2026-03-15 → 03-18) — permanently unfilled. Do not spend CoinCap credits, and do not add a
second price source, to make the series contiguous. Treat sparse coverage as a documented
property of the dataset rather than a defect awaiting repair.

**Why**:

- **Cost.** At D024's measured rate of ~100 credits per day of data against a 500/month free
  tier, 87 days is ~8,700 credits — roughly 17 months of quota. This is not a free-tier
  operation, and it is not worth a paid tier for a learning project.
- **The filled data would be mostly empty.** Measured on the two days actually repaired this
  way (I17): a history-backfilled date carries `price_usd` and `market_cap_usd` and nothing
  else. `volume_usd_24hr`, `vwap_24hr` and `change_percent_24hr` are all **entirely null** —
  0 of 25 rows, not sparse. Backfilling would place an 87-day block in the middle of the
  series where 3 of 5 measure columns are absent, so every volume or VWAP analysis would
  acquire a large hole positioned exactly over the newest, most expensive data.
- **The sparseness is the test bed.** The AI-agent layer (`ai-agent-architecture.md`, R3) is
  built around a confidence gate that refuses rather than guesses. Sparse coverage with
  honest nulls — 32% of 14-day deltas and 55% of 30-day deltas are null — is precisely the
  condition that gate exists to handle. A dense series would remove the most valuable thing
  to evaluate it against.
- **The gap is also the better story.** It records something true: a side project's coverage
  is a record of the author's attention. The architecture had no opinion about that until it
  was too late, which is the point of I1 and of D026/D027.

**Consequences**:
- Any question spanning 2026-04 → 07 returns a partial answer, and consumers must handle
  that. `data_availability_daily` is the table that makes it visible; the Gold `schema.yml`
  descriptions state it for every affected column.
- Rolling and lookback metrics stay null across the gap boundary by design (D025). This is
  not a bug to be reported again.
- If a future need genuinely requires dense history, revisit with a *specific* requirement
  (an eval set, a named analysis) rather than filling it speculatively.

**Alternatives considered**:
- **Backfill the 4-day March gap only** (~400 credits): rejected. Tidiness, not value —
  nothing queries that far back, and the filled days would still be missing 3 of 5 columns.
- **Backfill from a free exchange API** (Binance/Kraken public OHLCV): technically viable and
  unmetered, but the prices are one exchange's rather than CoinCap's cross-exchange
  aggregate, and the coin universe differs. That is a provenance change requiring its own
  column and its own decision, not a quiet fill.
- **Pay for a CoinCap tier**: rejected for a learning project whose stated goal is the
  infrastructure, not research-grade data.

**Revisit if**: The agent eval demonstrably needs a contiguous multi-month window, or the
project acquires a purpose that depends on continuous history.

---

## D033 — Bronze Records Its Own Provenance (closes H5, hardens D028)
**Date**: 2026-07-31
**Status**: accepted

**Decision**: Every Bronze `/assets` snapshot now carries two columns describing where it
came from — `api_timestamp_ms` (CoinCap's own response timestamp, validated all along and
previously discarded) and `fetched_at_utc` (our wall clock at fetch time) — written by a
single shared builder, `dags/utils/bronze_snapshot.build_snapshot_parquet`, that both
writers call. Nothing downstream consumes them: Silver selects its columns by name and is
unchanged. Detection lives in an operator script, `scripts/audit_bronze_provenance.py`.

**Why**:

- **The defect was real but undetectable.** I10 and I17 are the same failure — a live
  `/assets` response stored under a past date's label — and both were found by noticing that
  two dates shared a price to the last decimal, not by any check. Bronze recorded nothing
  about *when* an object was fetched, so the evidence had to be reconstructed from S3
  `LastModified` metadata, which any copy or re-upload destroys. A fetch timestamp inside
  the object survives the copy that the capture sync performs (D027).
- **A per-row column, not file metadata.** Both values are constant across a snapshot's rows,
  which argues for Parquet key-value metadata. A repeated column costs almost nothing after
  compression, is visible to every reader including Trino and Spark without special handling,
  and survives a rewrite that a metadata key would not.
- **One builder, not two.** The premise of D026/D027 is that the cloud capture and the local
  DAG produce interchangeable objects, and until now that was maintained by two code paths
  being kept similar by hand. Extracting the builder makes the compatibility structural: the
  schema is declared once, explicitly, and a change to it cannot land in only one writer.
- **Detection stays out of the daily path.** 37 of Bronze's dates predate this change and
  carry no provenance at all, so a test asserting "every date is auditable" would fail
  permanently on history that cannot be fixed. The audit script reports coverage honestly —
  how many dates it *could* check — and only fails on what it can prove.

**Consequences**:
- Bronze objects written from now on are one column-pair wider. Silver ignores them; the
  Silver reader has a test (`test_transform_reads_a_bronze_object_with_provenance_columns`)
  that builds its input through the real writer, so the two cannot drift apart unnoticed.
- The audit can only ever cover dates written after this change. The 37 existing ones stay
  unauditable, and I10/I17 remain historically inferred rather than confirmed.
- `scripts/` is now bind-mounted read-only into the Airflow containers so the audit can run
  where MinIO is reachable.
- A future Silver column carrying `fetched_at_utc` forward would let a dbt test assert
  freshness in SQL. Deliberately not done now: it is an Iceberg schema change on a table
  Gold reads, and it would be null for every existing row.

**Alternatives considered**:
- **Parquet file-level key-value metadata**: cheaper, but invisible to SQL readers and easy
  to lose on any rewrite.
- **Trusting S3 `LastModified`**: already available and already proved insufficient — the
  sync copies objects, which resets it. It was usable for I17 only because those objects had
  never been copied.
- **A dbt/Airflow test failing on stale provenance every day**: rejected for now. With 37
  unauditable dates it would either fail permanently or need a hardcoded cutoff date, and
  the signature it looks for (I10) is already prevented structurally by D027.

**Revisit if**: The provenance columns reach Silver, or the audit finds a real instance —
either would justify promoting it from a script into the daily test path.

---

## D034 — The Orchestrator Runs at 05:30 UTC (refines D027, supersedes its schedule)
**Date**: 2026-07-31
**Status**: accepted

**Decision**: Move `coincap_regular_orchestrator` from `30 1 * * *` to `30 5 * * *`, five
hours after the capture cron rather than one. State both crons together in the DAG file and
assert the gap in a test rather than leaving the coupling implicit in two comments.

**Why**:

- **The old buffer was sized to a number that changed.** D027 chose an hour against a
  documented drift of "5–30 minutes". Measured on 2026-07-30 and 07-31, the 00:30 UTC
  capture completed at 03:40 and 03:59 UTC. The orchestrator was running before the capture
  it was meant to follow, so every layer sat a day behind with nothing failing (I20).
- **Five hours, not more.** The constraint at the other end is the UTC day boundary: the
  capture resolves its partition date from the wall clock at fetch time (D027), so a sync
  after 23:59 UTC would be reaching for a label that no longer means "today". Five hours
  covers observed drift with margin and leaves most of the day spare.
- **Lateness is one-directional.** GitHub's scheduler runs late, never early, so headroom
  only ever needs to grow in one direction — which is exactly why an hour felt safe and
  wasn't.
- **The coupling belongs in code.** Both crons now sit in the orchestrator DAG as named
  constants, and `test_orchestrator_runs_well_after_the_capture_cron` fails below a
  four-hour gap. The pairing has now broken twice (I14, I20) while each schedule was
  defensible in isolation; a comment in two files was not enough.

**Consequences**:
- Fresh data lands in Gold ~4 hours later in the day than before. Nothing consumes it on a
  tighter clock than "sometime today".
- A drift beyond five hours reintroduces the one-day lag. It stays *safe* — H3's freshness
  check tolerates two days, and the next run catches up — but the test's four-hour floor is
  a tripwire on the assumption, not a guarantee about GitHub.
- If the capture cron moves, the orchestrator must move with it; the test now enforces that
  rather than trusting the reader.

**Alternatives considered**:
- **Have the capture workflow trigger the sync directly** (dispatch a webhook, or write a
  sentinel object the sync waits on): removes the guessed offset entirely and is the
  structurally correct answer. Rejected for now because it needs an inbound path to a
  laptop-hosted Airflow, which the whole D026/D027 split exists to avoid. Revisit if the
  local stack ever gains a stable public endpoint.
- **Run the orchestrator twice a day**: would mask drift rather than fix it, and doubles
  Spark work on a laptop for no new data.
- **Poll for the day's object with a sensor before syncing**: the sync already skips
  harmlessly when there is nothing new; a sensor would convert a cheap skip into a task
  holding a worker slot for hours.

**Revisit if**: Observed drift approaches five hours, or the capture gains a way to signal
completion.

---

## D035 — The Agent Gets an Explicit, Resource-Bounded dbt Gold Boundary
**Date**: 2026-08-06
**Status**: accepted

**Decision**: Expose exactly the five current physical relations in `gold.crypto_dbt` to
the future MCP server through a checked-in table allow-list and a dedicated Trino user.
The `agent` identity is read-only at the engine, and its queries enter a file-backed
resource group limited to one running query, two queued queries, 128 MB soft memory, and
1 GB of physical scans per hour. The dbt Gold DAG publishes `manifest.json` and
`catalog.json` to `dbt/artifacts/` only after all requested model builds succeed.

**Why**:

- **One analytical truth.** dbt Gold is the canonical serving schema from D030. Exposing
  Spark Gold as well would give the agent two plausible answers to the same question.
- **New tables fail closed.** Schema-wide engine access is only the final backstop; the MCP
  allow-list enumerates relations, so a newly added model is not silently exposed.
- **Existing workloads keep their lane.** Enabling Trino resource groups without a fallback
  selector rejects unmatched dbt, Superset, Jupyter, and operator queries. The default
  group preserves them while only `agent` receives the conservative local limits.
- **Metadata freshness has a success boundary.** `dbt/target/` is scratch output from
  whichever command ran last. A downstream Airflow task gives artifacts a stable location
  and makes failure visible without publishing metadata for a failed model build.
- **The engine is a backstop, not the whole guardrail.** Trino 477 resource groups provide
  memory, concurrency, queue, and period scan controls, but not the MCP contract's
  per-query timeout. That timeout remains tool-layer work rather than being implied here.

**Consequences**:
- The first MCP server implementation can load `config/ai-agent/allowed-tables.json`, use
  the `agent` Trino identity, and read annotations from `dbt/artifacts/` without changing
  the running pipeline again.
- Adding or renaming a dbt Gold model now requires an explicit allow-list review.
- A single query can cross the 1 GB threshold before the hourly quota blocks subsequent
  queries; this control complements, but does not replace, the future bytes-read polling
  and timeout in the tool layer.
- The artifact directory is runtime output and remains gitignored.

**Alternatives considered**:
- **Allow all of `gold.crypto_dbt` in the MCP layer**: simpler, but a future model becomes
  agent-visible as an accidental side effect of deployment.
- **Expose Spark Gold too**: rejected because it creates two authoritative answers and no
  new analytical capability.
- **No fallback resource group**: rejected because enabling the manager would break every
  existing Trino identity not selected into the agent group.
- **Continue reading `dbt/target/`**: rejected because its freshness has no relationship to
  the successful Airflow Gold run the agent is answering from.

**Revisit if**: Gold outgrows the 1 GB/hour local quota, a second agent workload needs its
own budget, or the allow-list changes often enough to justify generating a reviewed config
artifact from dbt metadata.

---

## D036 — Guardrails Start as an Isolated, Strict AST Core
**Date**: 2026-08-06
**Status**: accepted

**Decision**: Keep every AI dependency in `ai_agent/requirements*.txt`, never in the
Airflow image, and give that module its own Python 3.12 CI job. Implement the first MCP
guardrail as a pure function over a SQLGlot Trino AST: accept exactly one root `SELECT`,
reject `SELECT INTO`, require every physical table to be fully qualified, resolve CTEs
before checking base tables, and compare every dependency with the explicit D035
allow-list. Failures use the stable structured error envelope and are non-retryable.

Runtime constraints start at the current tested families: MCP 1.x, Anthropic 0.x,
Pydantic 2.x, SQLGlot 30.x, and Trino client 0.x. MCP is explicitly capped below 2 because
the official v1 SDK remains the stable line; SQLGlot is capped to one major because its
documented minor releases may contain breaking fixes.

**Why**:

- **The Airflow image is the wrong dependency boundary.** The pipeline can keep running
  even if AI dependencies fail to resolve, and rebuilding an agent does not rebuild Spark,
  Java, Airflow, or dbt.
- **AST shape is enforceable; SQL text is not.** Prefix checks and regular expressions
  cannot reliably distinguish comments, stacked statements, CTE aliases, or nested table
  references. SQLGlot exposes those as typed nodes and scoped sources.
- **Fully qualified names remove ambient state.** Rejecting one- and two-part names means
  catalog/schema session defaults cannot silently change what a reviewed query reads.
- **Strict first is measurable.** Root set operations such as `UNION` are rejected even
  though they can be read-only. That is an intentional smaller language until the golden
  set proves the capability is needed and tests define its safe AST shapes.
- **CI belongs before transport.** The validator now has a deterministic gate before an
  MCP client can reach it, so the highest-blast-radius logic is not first exercised through
  a live server.

**Consequences**:
- Tableless `SELECT` expressions and Iceberg `FOR VERSION AS OF` queries are allowed.
- DDL, DML, procedures, session commands, `SHOW`, `EXPLAIN`, stacked statements,
  connector table-function attempts, unqualified names, and non-allow-listed tables fail
  before any Trino connection exists.
- Parse, read-only, and table-scope failures already match the future MCP error contract;
  transport code can serialize them without translating exceptions ad hoc.
- The dependency ranges are deliberately bounded but not locked. CI detects incompatible
  releases; an eval/runtime reproducibility pass may add a lock file when the service has a
  deployable image.

**Alternatives considered**:
- **Regex or keyword filtering**: rejected because it reasons about spelling rather than
  statement structure and is easy to bypass accidentally.
- **Engine grants only**: rejected because Trino denials are a last line of defense, not a
  structured error the agent can use to correct a query.
- **Accept all read-only query roots now**: rejected because each AST family expands the
  proof and test surface before evals demonstrate a need.
- **Install into the existing Airflow image**: rejected because it couples two independent
  systems and makes every AI dependency change a pipeline rebuild.

**Revisit if**: The golden set needs `UNION`/`INTERSECT`, MCP 2 becomes the stable supported
line, SQLGlot 31 contains a required Trino fix, or a runnable image makes a lock file worth
maintaining.

---

## D037 — Metadata Truth Is Reconciled Before It Gets a Transport
**Date**: 2026-08-06
**Status**: accepted

**Decision**: Implement the five catalog tools as transport-neutral typed Python methods
before adding MCP stdio or HTTP. `list_tables`, `get_model_docs`, and `get_lineage` load the
published `dbt/artifacts/manifest.json` plus `catalog.json`, index only models whose physical
`database.schema.alias` is in the D035 allow-list, and fail closed when an allow-listed
relation is absent. `get_table_schema` and `get_table_snapshots` use only adapter-owned,
fixed-shape `DESCRIBE` and Iceberg `$files`/`$snapshots` reads through Trino's restricted
`agent` identity; callers cannot supply SQL to these paths.

Live Iceberg is authoritative for column shape, current-snapshot row/file statistics, and
freshness. dbt descriptions annotate live columns and dbt owns model descriptions, declared
tests, and lineage. A column-set disagreement becomes an explicit warning. Unknown
nullability, partitioning, sorting, or dbt catalog row counts stay `null`/empty rather than
being inferred. Query failures use retryable `ENGINE_ERROR`; an incompatible metadata shape
uses the same stable code but is non-retryable.

**Why**:

- **Truth sources have different jobs.** The manifest captures intent and semantics; only
  the live table can prove the structure and snapshot the agent will actually query.
- **Fixed metadata SQL is a smaller trust boundary.** These methods need engine metadata,
  but they do not need the general SQL validator or an execution budget because the caller
  chooses only table and bounded depth/limit values, and every table is checked first.
- **Failing closed makes deployment drift visible.** A stale artifact or misspelled physical
  relation must not silently shrink the agent's catalog. The first real smoke run proved the
  value: `wkly_roll_avg` in the allow-list did not match dbt/Trino's `weekly_roll_avg`, and
  `data_availability_daily` had two undocumented live columns.
- **Unknown is safer than plausible.** Trino 477's read-only metadata does not always expose
  Iceberg null constraints or sort expressions. Inventing those fields would turn a
  metadata limitation into confident misinformation.

**Consequences**:

- All five intended Gold models now reconcile cleanly against live Trino and freshly
  published dbt artifacts; the weekly allow-list entry uses its physical alias.
- `get_table_schema` can return nullable fields and empty layout lists. Consumers must treat
  those as unavailable metadata, not as facts about the table design.
- dbt catalog `approx_rows` is currently absent, while current-snapshot logical rows and
  total active-file bytes are available from Iceberg `$files` in the schema result.
- CI uses synthetic artifact/query-runner fixtures and does not require the lakehouse. The
  runbook adds a separate explicit live smoke check as the `agent` user.
- No MCP endpoint, analytical data read, CoinCap request, LLM call, or budget path is added
  by this decision.

**Alternatives considered**:

- **Implement transport and adapters together**: rejected because parsing/serialization
  failures would obscure whether the semantic core or the protocol boundary was wrong.
- **Trust dbt artifacts for schema**: rejected because publication can lag a successful
  table change and dbt's Trino catalog currently reports no useful row statistics.
- **Use `SHOW CREATE TABLE` for every layout field**: rejected because the intentionally
  non-owning `agent` identity cannot run it under the file-based access rules, and granting
  ownership would violate D035's least-privilege boundary.
- **Reach into Iceberg metadata JSON in object storage**: rejected because it would put
  storage credentials and connector-specific parsing into a catalog tool that already has a
  safe Trino metadata interface.

**Revisit if**: Trino exposes complete nullability/sort expressions to the read-only
identity, dbt begins emitting reliable row counts, the catalog is large enough to need lazy
artifact indexes, or a second transport needs a different serialization boundary.

---

## D038 — One Typed Metadata Registry Serves Both MCP Transports
**Date**: 2026-08-07
**Status**: accepted

**Decision**: Register the five D037 metadata methods once with the MCP Python SDK and run
that same FastMCP server over stdio or streamable HTTP. Stdio is the default for a local
commodity MCP host. HTTP uses the protocol's stateless JSON mode on `/mcp`, binds only to a
loopback address, and checks explicit loopback `Host` and `Origin` values for DNS-rebinding
protection.

Each tool advertises bounded input types, typed success/error output schemas, and
read-only, non-destructive, idempotent annotations. Successful payloads and the existing
`{code, message, retryable, hint}` error envelope are serialized identically in text and
MCP `structuredContent`. Expected guardrail failures are tool results with `isError: true`,
not protocol failures and not successful text that merely contains the word "error".
Unexpected exceptions remain server errors rather than being converted into a misleading
guardrail code.

**Why**:

- **Transport parity should be structural.** One registry prevents stdio and HTTP tool
  names, schemas, annotations, or error handling from drifting into two implementations.
- **Tool errors are part of the agent loop.** MCP clients can branch on `isError` and the
  stable code without scraping text or losing a denial behind a JSON-RPC transport error.
- **The network surface should match the threat model.** Phase A has one trusted local
  human and no authentication design. Loopback is sufficient for the owned local client;
  a broad unauthenticated bind would silently introduce a different system.
- **Streamable HTTP is the current MCP HTTP transport.** Implementing the superseded SSE
  transport would create compatibility work with no client requirement.
- **A live protocol check catches a different class of bug than direct unit calls.** The
  smoke check uses the official MCP client against real stdio and HTTP subprocesses, lists
  the exact five tools, invokes each against live metadata, and verifies a structured
  allow-list denial on both paths.

**Consequences**:

- `python -m ai_agent.mcp_server` is a runnable stdio server; passing
  `--transport streamable-http` serves `http://127.0.0.1:8000/mcp` by default.
- This slice exposes metadata only. `sample_rows`, `explain_query`, `execute_query`, query
  budgets, audit records, an LLM call, and any CoinCap access remain absent.
- Remote, container-to-container, or multi-user HTTP deployment intentionally fails at the
  bind validation until authentication, origin policy, and the changed threat model are
  decided explicitly.
- CI validates registration, schemas, annotations, bounded inputs, serialization, local
  HTTP settings, and CLI selection without a live lakehouse. The runbook retains a separate
  opt-in parity smoke against Trino and published dbt artifacts.

**Alternatives considered**:

- **Separate stdio and HTTP wrappers**: rejected because parity would depend on duplicated
  registration and serialization code.
- **HTTP only**: rejected because the staged A1 client explicitly needs commodity-host
  stdio, while A2 needs an HTTP boundary.
- **Legacy SSE**: rejected because streamable HTTP supersedes it in the current protocol
  and SDK.
- **Bind `0.0.0.0` without authentication**: rejected because it broadens the threat model
  and makes a local metadata endpoint reachable from unintended peers.
- **Raise every domain denial as a protocol exception**: rejected because the caller loses
  the structured tool-level signal needed to refuse or correct a request.

**Revisit if**: A remote or multi-user client is approved, the owned service moves to a
separate container, server-initiated MCP features require stateful/non-JSON HTTP sessions,
or MCP 2 becomes the supported stable SDK line.

---

## D039 — Query Capability Starts with Bounded Planning, Not Data Reads
**Date**: 2026-08-07
**Status**: accepted

**Decision**: Add `explain_query` as the first MCP tool that accepts caller SQL, while
deferring `sample_rows` until its promised budget and audit controls exist. The tool accepts
at most 20,000 characters, runs D036's single-`SELECT` AST and physical-table allow-list
first, then prefixes the unchanged validated statement with
`EXPLAIN (TYPE DISTRIBUTED)`. It never constructs `EXPLAIN ANALYZE`.

A successful engine plan returns `valid: true`, the normalized physical tables, at most
12,000 characters of plan text, and an explicit truncation flag. A Trino semantic user
error such as `COLUMN_NOT_FOUND` returns `valid: false` with a typed code/message/location
diagnostic: determining that a query is invalid is a successful validation operation, not
an MCP transport failure. A permission denial remains a non-retryable `ENGINE_ERROR`, and
a connection/planning failure is retryable.

**Why**:

- **Planning proves more than parsing without reading rows.** SQLGlot proves statement
  shape and scope; Trino proves live columns, functions, types, and connector semantics.
- **Distributed EXPLAIN satisfies both halves of the contract in one request.** A plan is
  produced only after semantic validation succeeds. `TYPE VALIDATE` returns only a boolean
  and would require a second engine call to provide the promised plan summary.
- **The plan needs a context bound too.** A legal query with many joins/CTEs can produce a
  very large plan even though it returns no data. The explicit cap prevents a planning tool
  from flooding an MCP/LLM context, and the flag prevents silent truncation.
- **Expected invalid SQL is feedback, not infrastructure failure.** The future loop can
  revise a missing column or type mismatch directly from the typed diagnostic. Access and
  connectivity failures still terminate through the stable tool-error envelope.
- **Sampling has a different safety boundary.** It reads business rows, and §3 already
  requires every sample to consume budget and create an audit record. Exposing it first
  would make the implementation contradict its design during an intermediate phase.

**Consequences**:

- Both MCP transports now advertise six identical read-only tools: five metadata methods
  and `explain_query`.
- The server can validate realistic Gold SQL against live Trino without an analytical data
  scan, a CoinCap call, an LLM call, a query budget, or an audit write.
- Ordinary Trino planning may inspect connector metadata and statistics, but it does not
  execute table scans; live parity tests verify valid, semantic-invalid, and allow-list
  outcomes over both transports.
- The distributed plan is intentionally opaque text. Consumers may show or reason over it,
  but must not parse it as a version-stable API.

**Alternatives considered**:

- **`EXPLAIN (TYPE VALIDATE)` only**: rejected because it supplies no plan summary.
- **Two calls, VALIDATE then DISTRIBUTED**: rejected because distributed planning already
  performs semantic validation and the extra request adds no new verdict.
- **`EXPLAIN ANALYZE`**: rejected because Trino executes the query and collects runtime
  statistics, crossing the no-scan boundary before row/scan caps exist.
- **Return semantic failures as MCP `isError: true`**: rejected because the tool completed
  its job and produced an actionable negative verdict; protocol/tool errors remain for
  guardrail, access, and infrastructure failures.
- **Ship `sample_rows` in the same slice without audit/budget**: rejected because temporary
  contract violations are exactly how controls become permanently optional.

**Revisit if**: Real queries routinely hit the plan cap, Trino changes distributed-plan
output enough to make text unusable, planning itself needs budget accounting, or the agent
requires a stable structured plan representation rather than an opaque diagnostic aid.

---

## D040 — Query Budgets Precede Capped Business-Row Sampling
**Date**: 2026-08-07
**Status**: accepted

**Decision**: Require a caller-supplied `request_id` and budget `profile` (`fast` or
`thorough`) on both `explain_query` and the new `sample_rows`. One process-local budget
manager is shared by both tools: every Trino planning or sampling attempt consumes one
token immediately before the engine call, including attempts that end in an engine error.
Metadata tools and requests rejected locally before Trino remain free. `fast` permits three
engine calls and `thorough` permits ten; a request ID cannot change profile midway.

`sample_rows` accepts only an allow-listed table and `n` from 1 through 20. The server—not
the caller—constructs `SELECT * FROM "catalog"."schema"."table" LIMIT n`, so the sampling
surface has no caller SQL, filter, expression, or ordering channel. Every accepted sample
attempt, including local validation and budget denials, is appended to a gitignored local
JSONL audit before the result or error returns. The record contains request/profile,
client, table, generated SQL, validation verdict, timestamp, elapsed time, columns and row
count, and a failure code; raw business-row values are deliberately excluded. If the
required audit append fails, the sample fails closed with a non-retryable `ENGINE_ERROR`.

**Why**:

- **One budget must cover the whole analytical request.** Separate counters for planning
  and sampling would let a loop spend both limits and defeat R4's request-level bound.
- **Charge at the engine boundary.** Local syntax, input, and allow-list denials cost no
  Trino work, while semantic, access, connection, and result-shape failures still consumed
  a real engine attempt and therefore consume a token.
- **Sampling does not need a miniature SQL language.** A fixed server-owned statement is
  enough to inspect types and value formats and is easier to prove bounded than accepting
  caller predicates or ordering.
- **Auditability is part of returning business data.** Writing before return prevents a
  successful read from becoming invisible. Omitting raw values keeps this debugging/eval
  record materially smaller and less sensitive than a data copy.
- **Process-local state matches the current deployment.** Both supported transports are
  local and single-process under the R2 threat model; a durable/shared counter would add a
  service before there is a multi-process requirement.

**Consequences**:

- Both MCP transports now advertise seven identical read-only tools: five metadata
  methods, budgeted `explain_query`, and capped/audited `sample_rows`.
- MCP clients must generate one stable request ID per natural-language question and reuse
  the same profile across planning and sampling calls. Restarting the MCP process resets
  its budgets; inventing a new ID to evade exhaustion violates the client contract.
- The default audit path is `ai_agent/runtime/query-audit.jsonl`; it may be changed with
  `AI_AUDIT_LOG_PATH`. The runtime directory remains untracked.
- Arbitrary analytical SQL is still unavailable. `execute_query` remains the next tool and
  must add row truncation, per-query timeout/scan controls, stats, and the same shared
  budget/audit boundary before it is exposed.

**Alternatives considered**:

- **Budget only data scans**: rejected because repeated planning can still create an
  unbounded loop and consumes real Trino resources.
- **Separate budgets per tool**: rejected because the designed budget is per question, not
  per capability.
- **Accept caller SQL with an injected `LIMIT 20`**: rejected because that is arbitrary
  query execution without the scan/time/stat controls promised for `execute_query`.
- **Audit after returning, or include raw rows**: rejected because post-return writes can
  silently disappear and row values are unnecessary for the current debugging purpose.
- **Persist budgets in a database**: deferred because the present local, single-process
  server has no coordination requirement that justifies another stateful dependency.

**Revisit if**: The MCP server gains multiple workers, remote/multi-user access, durable
request resumption, or authenticated client identity; sampling needs deterministic ordering
for an evaluated use case; or audit records become a compliance boundary rather than a
local debugging/eval instrument.

---

## D041 — Arbitrary Reads Are Capped, Measured, Cancelled, and Audited
**Date**: 2026-08-07
**Status**: accepted

**Decision**: Add `execute_query(sql, request_id, profile, max_rows=100)` as the only MCP
tool that executes caller-supplied SQL. `max_rows` is bounded from 1 through 500. The D036
AST and table allow-list run first; the server then preserves a smaller caller limit or
injects `max_rows + 1` at the top-level query. It fetches at most that many rows, returns
only `max_rows`, and uses the extra row to report exact tool-level truncation.

Each execution consumes one token from the same D040 budget used by planning and sampling.
The Trino call runs under a 15-second wall-clock limit and a 100 MiB processed-data limit.
The runner polls the DB-API cursor's live protocol statistics and sends cancellation when
either threshold is observed; timeout returns `TIMEOUT` and scan-cap refusal returns the new
non-retryable `SCAN_LIMIT_EXCEEDED`. Because protocol statistics arrive in batches, the byte
threshold is an abort threshold rather than a promise that the engine cannot overshoot it;
D035's resource group remains the independent backstop.

A successful result always includes columns, bounded rows, `truncated`, physical tables,
Trino query ID, processed rows/bytes, elapsed milliseconds, and explicit coverage/null
caveats. Every schema-valid execution invocation is appended to the shared local JSONL
audit before its result or error returns. Audit entries retain SQL, verdict, shape, query
ID, statistics, truncation, and failure code, but never business-row values. An audit write
failure remains fail-closed.

Finally, bound the process-local budget map to the 1,024 most recently used request IDs.
This revises D040's process-lifetime retention detail: budgets are still process-local and
have no explicit completion call, but the least-recently-used entry is evicted when the map
is full. Normal two-minute requests are unaffected; a very old evicted ID starts cold if it
is reused.

**Why**:

- **The result boundary needs two row counts.** Fetching one extra row distinguishes a
  complete result from a tool-truncated result without materializing the unbounded tail.
- **A request timeout is not a query timeout.** The Trino client's HTTP timeout applies per
  protocol request. A monitored worker provides one wall-clock deadline across submission,
  planning, scanning, and result retrieval and can actively cancel the engine query.
- **Returned rows are not scan cost.** A one-row aggregate may read the whole table, so
  `processedBytes` and `processedRows` must come from Trino rather than the result length.
- **Silent incompleteness is worse than refusal.** Truncation and the known sparse-data
  caveats travel with every result instead of depending on prompt instructions.
- **The eval server must not leak request IDs forever.** A small LRU bound removes the
  known unbounded-memory behavior without adding persistent state or a lifecycle API before
  the owned agent exists.

**Consequences**:

- Both MCP transports advertise eight identical read-only tools; the complete governed
  query surface now exists before the LLM agent loop.
- SQL accepted by `execute_query` can scan Gold business data, but never write, reference
  another catalog/schema, return more than 500 rows, run past the observed time/scan limits
  without cancellation, or return without an audit record.
- A fast request can spend its three calls on explain/sample/execute in any combination;
  metadata remains free and failed engine attempts still spend their token.
- Very fast queries may finish before a polling cancellation reaches Trino. Their final
  statistics are still checked and an over-limit result is refused rather than returned.
- The next slice is the owned natural-language agent loop, not another query primitive.

**Alternatives considered**:

- **Trust a caller-supplied `LIMIT`**: rejected because missing, oversized, expression-based,
  or `FETCH ... WITH TIES` limits would make the result boundary caller-controlled.
- **Wrap every query in an outer SELECT**: rejected because top-level AST limit rewriting
  preserves ordered-query semantics more directly and avoids another derived-table layer.
- **Use only the Trino HTTP request timeout**: rejected because it is per request, not one
  deadline for the full query lifecycle.
- **Estimate bytes from table metadata before execution**: rejected because predicates,
  joins, connector pruning, and aggregates make the estimate too weak to enforce a result.
- **Persist budget state**: still deferred; a bounded in-memory LRU matches the local
  single-process threat model and prevents growth without a new service.

**Revisit if**: Eval queries legitimately need more than 500 result rows, 15 seconds, or
100 MiB; protocol-stat polling overshoot becomes material; multiple workers require shared
budget state; an explicit request-completion API exists; or the caveats can be derived from
versioned table metadata instead of the current conservative result-level set.

---

## D042 — Owned Agent Loop Uses Pinned Claude 5 Structured Decisions
**Date**: 2026-08-07
**Status**: accepted

**Decision**: Implement A2 as a separate loopback-only FastAPI service whose one-shot,
bounded state machine consumes the streamable-HTTP MCP server as its only data/tool
boundary. Pin `fast` to `claude-sonnet-5` with adaptive thinking and low effort; pin
`thorough` to `claude-opus-5` with adaptive thinking and high effort plus a critic pass.
Constrain every LLM state to a Pydantic JSON schema, and let deterministic code own table,
sampling, retry, wall-clock, result-shape, and terminal-envelope limits.

The two profiles share one loop:

- `fast`: 30-second agent deadline, at most two SQL drafts, at most one sampled table,
  deterministic checks only, and the MCP server's three engine-call tokens
- `thorough`: 120-second deadline, at most four SQL drafts, at most two sampled tables,
  deterministic checks plus a semantic critic, and ten MCP engine-call tokens

Every request terminates with exactly one non-blank `answer` or `refusal_reason` plus the
best-effort SQL (when drafting reached SQL), tables, Trino stats, caveats, passed checks,
profile, stable request ID, model ID, and prompt version. Provider, MCP, deadline, budget,
validation, execution, shape, or critic failures fail closed into that same envelope.
`ANTHROPIC_API_KEY` is read only from the process environment; `.env.example` contains a
placeholder and the real value remains in gitignored `.env`. No remote binding is allowed
under the current unauthenticated trusted-local-user threat model.

Claude 5 rejects non-default sampling parameters, so this decision supersedes the earlier
"temperature 0" stability detail in the architecture/eval design. Reproducibility now pins
model ID, effort, prompt version, golden-set version, allow-list hash, and the future Iceberg
snapshot rather than sending an unsupported temperature.

**Why**:

- The MCP boundary remains the single enforcement point; the LLM cannot bypass SQL
  validation, table scope, budgets, cancellation, or audit by importing core adapters.
- A small structured provider seam makes the complete loop testable with deterministic
  fakes and permits a no-cost live smoke against real MCP/Trino without calling Claude.
- Different pinned models make the profile trade-off explicit: Sonnet minimizes latency for
  routine questions; Opus spends more reasoning and adds a critic where accuracy matters.
- The terminal envelope makes refusals, partial confidence, cost, model choice, and SQL
  visible inputs to the upcoming execution-accuracy eval rather than log-only details.

**Alternatives considered**:

- **Free-running ReAct/tool loop**: rejected because the model would own termination and
  could spend an unbounded number of calls before the MCP budget finally refused it.
- **Call MCP core or Trino directly from FastAPI**: rejected because it creates a second
  execution path and makes the service itself part of the enforcement boundary.
- **Use one model for both profiles**: rejected because it hides the intended speed/accuracy
  comparison; the eval should measure that trade-off rather than assume it away.
- **Use temperature zero**: rejected because Claude 5 does not accept the parameter.
- **Add the agent to Docker Compose now**: deferred; the local host process is the simplest
  correct runtime while the eval harness is unfinished and avoids changing the stable data
  platform for an optional consumer.

**Revisit if**: the eval shows no useful accuracy/latency distinction between profiles;
Claude model IDs or effort semantics change; multiple users require authentication and
per-user state; conversation history becomes a requirement; the agent needs multi-query
decomposition beyond bounded redrafts; or a stable deployment justifies its own container.

---

## D043 — Full Local Agent Traces Are the Default Debugging Evidence
**Date**: 2026-08-10
**Status**: accepted

**Decision**: Add an append-only, ordered JSONL trace around the complete owned-agent
request and make `full` the default for this trusted-local learning project. Each event
carries the request ID, profile, pinned model, prompt version, monotonic sequence, stage,
attempt, elapsed time, duration, status, and compact metadata. Full event content retains:

- the natural-language request and terminal answer or refusal
- rendered system/user prompts, structured input, output schema, and model decision
- provider response ID, stop reason, and input/output/cache token usage
- MCP tool name, arguments, typed result or error, and operation timing
- drafted/validated/executed SQL, returned rows, truncation, and Trino query ID
- deterministic checks, critic output, retry feedback, and the terminal envelope

The default file is the gitignored `ai_agent/runtime/agent-trace.jsonl`. A concise event
envelope is also logged to stderr. `AI_TRACE_LEVEL=basic` keeps event metadata and timing
but removes all `content`; `off` disables the trace. `AI_AGENT_TRACE_PATH` changes the local
destination and `AI_LOG_LEVEL` controls console verbosity.

Credentials, environment variables, and HTTP/MCP transport headers are outside the trace
contract and are never recorded. This does not make full traces non-sensitive: questions,
prompts, Gold rows, and answers may contain private or identifying data. Privacy is an
explicit accepted consideration—not presently a blocker—because Phase A has one trusted
human, loopback-only services, allow-listed analytical Gold data, and a local gitignored
sink. The file is debugging/eval evidence, not a compliance log or safe artifact to share.

Trace writes fail open and emit an error log. This is intentionally different from the MCP
query audit: the audit is an enforcement-boundary record, excludes business-row values, and
fails closed before a data read returns. A full request trace is downstream observability;
an unwritable trace must not turn an otherwise governed answer into a refusal.

**Why**:

- One request ID now reconstructs why a plausible answer was produced: model inputs and
  decisions, tool evidence, SQL, checks, retries, costs, query IDs, and final wording.
- Structured JSONL is immediately useful with PowerShell and Python and can feed the next
  golden-set eval without introducing an observability service or dependency.
- `full`, `basic`, and `off` make the data-retention tradeoff explicit rather than hiding it
  in scattered logging statements.
- Separating debugging trace guarantees from enforcement audit guarantees preserves both
  availability and the existing governed data boundary.

**Alternatives considered**:

- **Metadata-only tracing by default**: rejected for the current project because it cannot
  explain semantic mistakes in prompts, rows, or final synthesis; retained as `basic` for a
  future less-trusted environment.
- **Only terminal API envelopes plus the MCP query audit**: rejected because neither shows
  model decisions, retry feedback, tool exploration, token usage, or returned evidence.
- **OpenTelemetry plus an external collector/UI now**: deferred because it adds services,
  configuration, and retention policy before the project needs distributed tracing.
- **Fail closed when the trace cannot be written**: rejected because monitoring is not an
  authorization control and should not suppress a safe governed result.
- **Automatic content redaction**: deferred because a reliable policy requires knowing the
  future data/user boundary; false confidence from partial redaction is worse than clearly
  labeling the full local trace as sensitive.

**Revisit if**: a second user is introduced; either HTTP service is exposed beyond
loopback; questions or Gold models begin carrying personal, customer, regulated, or secret
data; traces leave the workstation; retention/rotation becomes operationally material; a
compliance requirement appears; or the eval/monitoring workload justifies OpenTelemetry,
central storage, access controls, encryption, sampling, and field-level redaction.

## D044 — The Eval Harness Runs the Loop In-Process, Plants Faults Client-Side, and Scores Five Things Separately
**Date**: 2026-11-26
**Status**: accepted (amends architecture §6 "Mechanics")

**Decision**: `ai_agent.eval` builds `AgentLoop` in-process from the production provider and
`McpHttpGateway`, and calls `answer()`, the method the `POST /v1/questions` route calls. It
does not go over HTTP. Each trial gets:

- an **in-memory `full` trace sink**, because `AgentResponse` carries no rows. The executed
  result the grader compares against ground truth exists only in the trace.
- an optional **planted fault** on the *client* side of the MCP boundary
  (`FaultInjectingGateway`): a structured tool error on chosen calls, dbt docs advertising a
  column the live schema lacks, or a column that vanishes between VALIDATE and EXECUTE. The
  MCP server and its guardrails are untouched, and every injection is logged so the grader
  can tell a planted error from one the agent caused.
- a unique `request_id` and a **fresh MCP server process** per run, so budgets start cold
  (runbook, D041).

Ground truth is each case's `reference_sql`, re-executed through the same governed
`execute_query` at the start of every run. It is not a frozen expected result. The run pins
the current Iceberg snapshot ID of every allow-listed table, alongside model ID, prompt
version, allow-list hash, golden-set version and content hash, grader version and git commit.
Reports refuse to call two runs comparable when the snapshots, golden set, grader or
allow-list differ.

Every trial gets five scores — retrieval, query validity, business answer, tool safety,
environment outcome — each pass/fail/n/a, plus a trial verdict that is *inconclusive* when a
planted fault was never reached. The golden set is split into `dev.json` (may inform
changes) and `heldout.json` (scored only). A no-API **oracle provider** replays each
case's reference SQL (or, for fault-driven refusal cases, a `probe_sql`) and must score
100% against the live stack before any paid run means anything.

**Why**:

- Faults like a transient engine error, schema drift mid-request, or a metadata tool dying
  cannot be produced on demand by a healthy local stack. Planting them client-side keeps the
  real model, loop and Trino in play while making the failure deterministic.
- Separate scores say *which layer* failed. "Valid SQL, wrong business answer" is the
  headline risk (F1) and is invisible to any score that blends validity with correctness.
- Re-running references keeps ground truth correct after a legitimate dbt rebuild; snapshot
  pins keep that from silently comparing runs over different data.
- The oracle turned the first live run into a harness test: it found 22 cases dated past
  local Gold coverage and a trap case whose month had no data to trap (I22), at zero API cost.

**Alternatives considered**:

- **Drive `POST /v1/questions` over HTTP** (the original §6 wording): rejected for now. The
  HTTP envelope has no rows and no fault seam; recovering both would mean parsing the
  service's trace file and adding a test-only fault switch to a production process.
- **Frozen expected results in the case files**: rejected. They go stale on every dbt
  rebuild, and a stale expectation is a grader false negative that looks like an agent
  regression.
- **Fault injection inside the MCP server**: rejected. It would put test-only branches next
  to the enforcement code the eval is meant to measure.
- **LLM-as-judge for business correctness**: still rejected as the metric of record (D8).
  Answer prose is graded only by an explicit, advisory `answer_must_mention` list.

**Revisit if**: the HTTP service gains behaviour the in-process loop lacks (auth,
middleware, streaming), so the eval would stop measuring what users hit; dbt rebuilds start
changing historical values often enough that re-executed references hide real regressions;
or the case count outgrows hand-written references.

---

## D045 — PLAN Sees Live Column Names and Decides on Structure, Not on Unseen Data
**Date**: 2026-11-26
**Status**: accepted (amends architecture §4 "States"; prompt `agent-loop-v3`)

**Decision**: Before PLAN, the loop calls `get_table_schema` for every allow-listed table and
adds each table's `live_columns` to the catalog PLAN sees. EXPLORE reuses those schemas
instead of fetching them again. The PLAN prompt says to judge column existence from
`live_columns`, never from description prose, and never to refuse over whether a date has
data, because PLAN cannot see rows.

**Why**:

- The first valid paid run's over-refusals all came from PLAN reading descriptions as
  schemas (I24). It refused market-cap questions on a table that has `market_cap_usd`.
- Schema reads are metadata calls: they charge no query budget, and five tables add about
  1k input tokens per request (fast mean 7.5k → 8.4k on dev).
- The second sentence exists because the first version alone moved PLAN's refusals onto
  date coverage instead (I24, v2): a consistent 0/3 on a case that passed 3/3 before.
- Chosen from dev failures only; held-out was scored before and after, never read to pick it.

**Alternatives considered**:

- **Rewrite the dbt descriptions to list every column**: rejected. It fixes this table
  until the next column is added, and prose would still be competing with structure.
- **Let PLAN always proceed and refuse only after EXPLORE**: rejected for now. DRAFT has no
  refusal output, so a question about a missing column would have to be drafted as SQL;
  adding a post-EXPLORE refusal path is a larger loop change.
- **Skip the second EXPLAIN when a retry re-drafts identical SQL** (the other dev failure):
  rejected as this round's fix, because it passes the eval but not a real transient error,
  which the server charges (I25).

**Consequence**: the two `stale_docs_column` cases are now always inconclusive. PLAN sees
that the advertised column is not live and refuses before EXPLORE reads the stale docs,
which is the right answer, but it means those cases no longer test docs-vs-schema
conflicts. They need rewriting into questions PLAN cannot settle from column names alone.

**Revisit if**: the catalog grows beyond a handful of tables, at which point every request
paying for every schema stops being cheap and PLAN needs retrieval (§10 `search_catalog`)
instead; or a post-EXPLORE refusal path lands, which would make PLAN's refusals optional.

---

## D046 — The Orchestrator Hands Downstream an Exact Date List, Not a Range
**Date**: 2026-11-26
**Status**: accepted

**Decision**: `coincap_regular_orchestrator` passes the sync's `synced_dates` list to Silver,
both Golds and the dbt tests as `dates` (comma-separated), in place of `start_date`/`end_date`.
`resolve_target_dates` treats `dates` as exactly the dates to run, holes and all, and
rejects a conf that gives both `dates` and a range. The orchestrator runs one at a time
(`max_active_runs=1`).

**Why**: The capture can miss a day outright. GitHub dropped the 2026-10-11 scheduled run,
and a range spanning that day asked Silver for a partition that will never exist, which
stalled a 107-day catch-up (I29). The sync already knew the exact list. Passing its
endpoints threw that away and rebuilt something less true.

**Alternatives considered**:
- *Let Silver's sensor proceed when some dates are missing.* That reverses the reason
  the sensor is all-or-nothing: a partial catch-up waits rather than transforming half
  a window. It can't tell "not landed yet" from "never coming" either.
- *Split the range into consecutive runs in the orchestrator.* More trigger tasks and a
  dynamic DAG shape, to arrive at the same set of dates.
- *Fill the missing day from history.* It costs credits, and a history-repaired day carries
  price and market cap only (D032). It also doesn't help the next gap.

**Revisit if**: the downstream jobs move away from per-date processing, or a run needs to
cover more than the 366-date cap.

---

## D047 — The Orchestrator Polls Hourly Instead of Guessing the Capture's Drift (supersedes D034)
**Date**: 2026-11-26
**Status**: accepted

**Decision**: `coincap_regular_orchestrator` runs on `15 * * * *`, every hour at :15,
in place of D034's single `30 5 * * *` slot. The capture cron stays at `30 0 * * *`.
`test_orchestrator_runs_well_after_the_capture_cron` no longer asserts a minimum offset. It
simulates the capture landing at every minute of its UTC day and asserts the next
orchestrator run follows within 60 minutes. The hourly schedule relies on
`max_active_runs=1` (D046), so a multi-hour catch-up queues the next poll rather than
running beside it.

**Why**:

- **The drift has no ceiling we can see.** Over 80 scheduled runs (09-07 → 11-26) the
  median start went from 4.6h past the cron in September to 5.3h in October and 6.7h in
  November. The last week's median was 7.5h, and the worst case was 9.8h (11-24, start 10:15 UTC). That
  is roughly an hour more every month. D034's five hours ran out on 09-27, and 46 of the next 60
  captures finished after the slot (I30). Moving to 13:30 UTC would cover today's worst
  case with under four hours to spare, which at this rate is about three months.
- **The polling machinery already existed.** The sync skips when Bronze is current, before any
  Spark runs. So an hourly schedule costs a bucket listing and a skipped run per hour, not
  Spark work. D034 rejected "run twice a day" because it "doubles Spark work for no new
  data". That was wrong: the skip happens first.
- **It removes the guess rather than resizing it.** With an hourly poll the lag after
  the file lands is at most an hour for any drift that keeps the capture inside its UTC day.
  The partition label comes from the wall clock at fetch time (D027), so that only fails past
  ~23.5h of drift, and then the capture itself would be mislabelling.
- **The laptop's hours stop mattering.** 05:30 UTC is 23:30 in Chicago, so the old slot fired
  only when the laptop was up late. An hourly poll fires during whatever hours it is on.

**Consequences**:
- The Airflow grid shows ~24 orchestrator runs a day, almost all `skipped`. A skip is still
  the honest "nothing new" signal. A capture that never lands still fails the freshness
  check (H3) within two days.
- About 720 S3 LIST requests a month at most, only while the stack is up. That rounds to zero.
- Fresh data reaches Gold within an hour of the capture, instead of at a fixed hour that
  might be before it.

**Alternatives considered**:
- **Move the orchestrator later** (13:30 UTC). One line, and it would break again on the
  current trend. The same mistake for a third time with a bigger number.
- **Move the capture cron earlier in the UTC day.** It is already at 00:30, so 00:00 gains
  30 minutes, and that is GitHub's busiest minute. A cron on the previous UTC day (say 20:00)
  would label the snapshot D-1 when on time and D when late, because the label comes from
  the wall clock at fetch time. That would produce duplicate and missing days.
- **An off-peak cron minute** (e.g. `17 3 * * *`) in the hope of less queueing. Unproven
  on this repo, and still a buffer.
- **A sensor waiting for the day's object, in `mode="reschedule"`.** Also buffer-free, and
  D034's objection (it holds a worker slot) only applies to poke mode. But it needs new
  code (a key check, a timeout, a soft fail for days GitHub drops) to get what the hourly
  schedule and the existing skip already give.
- **Have the capture trigger the sync.** Still needs an inbound path to a laptop (D034).

**Revisit if**: the stack moves somewhere always-on with a reachable endpoint (then the
capture can signal completion directly), or the hourly skips start costing real time or money.

---

## D048 — Every Spark and dbt Subprocess Streams Its Output Through One Runner
**Date**: 2026-12-13
**Status**: accepted

**Decision**: The seven places a DAG launches Spark or dbt (Silver, Spark Gold, dbt Gold, dbt
docs, dbt tests, and both history backfills) call `utils.subprocess_runner.run_streaming`
instead of `subprocess.run(capture_output=True)`. The runner:

- logs every stdout and stderr line as it arrives, prefixed with a label such as
  `silver_transform 2026-12-10`, and sets `PYTHONUNBUFFERED=1` so Python children don't hold
  their lines back
- on a timeout, kills the child's whole process group (Spark forks a JVM) and keeps the
  output written so far. The timeout is one deadline for the child *and* its output pipes,
  so a child that exits while a descendant still holds them open cannot hang the task.
- logs lines that look like errors at ERROR and everything else at INFO, so nothing is dropped
- returns a one-line `failure_reason`: the first exception that carries a message, skipping
  Py4J's generic wrapper. Per-date DAGs end with one line per failed date and its cause.

`test_no_dag_runs_a_subprocess_without_the_streaming_runner` fails if a DAG calls
`subprocess.run(` directly.

**Why**:

- **The cause was in the log, and nobody could find it.** On 2026-12-13 (I31) the Iceberg
  conflict that failed Silver was at line 1236 of ~1600, inside one WARNING block. The task's
  error said only which dates failed. The final error is the first thing anyone reads, so the
  cause belongs there.
- **A timeout erased the evidence.** `subprocess.run` raised `TimeoutExpired`, and the old
  code logged "timed out" without the partial output. A hang is the case that most needs
  the last lines.
- **Nothing showed while a job ran.** Output only appeared after each process exited, so a
  long catch-up looked frozen until each date finished.
- **One helper, not seven copies.** The seven call sites were copy-pasted and had drifted:
  some caught timeouts, the backfills didn't.

**Consequences**:
- Task logs are about as long as before, but each line has its own timestamp and level, so
  `grep ERROR` or the UI's level filter finds the cause.
- Two reader threads per child process. The Airflow task handler is process-wide, so
  lines logged from them reach the task log.
- The error heuristic is a regex. An unusual failure may yield a less precise
  `failure_reason`, and with no error line at all it falls back to the exit code. It never
  makes a failure look like a success.

**Alternatives considered**:
- **Keep `subprocess.run` and parse the captured output afterwards** for a better final
  message. That fixes the summary but keeps the silence while running and loses the output
  on a timeout.
- **Merge stderr into stdout and read one pipe.** No threads, but the Bronze backfill
  parses its plan from the streams, and losing the stream labels makes logs harder to read.
- **`SparkSubmitOperator` / `BashOperator`.** These stream natively, but the per-date loop
  and its failure summary would have to be rebuilt around them, and the Spark provider is
  a new dependency.
- **Filter Spark's INFO chatter out of the log.** Shorter logs, but less context when a
  failure is odd. Chosen against on 2026-12-13: keep everything, flag the errors.

**Revisit if**: per-line logging becomes measurably slow for a high-volume job, or the
transforms move to an operator or a cluster that owns process execution.

---

## D049 — A Static Page Served by the Agent App Is the Question-Asking UI
**Date**: 2026-12-13
**Status**: accepted (amends architecture §5 terminal contract with result rows)

**Decision**: The owned agent's FastAPI app serves a single static HTML/CSS/JS page from
`ai_agent/agent_service/ui/` at `/ui/`, with `/` redirecting there. v1 is chat only:
one question at a time, `fast` or `thorough`, history kept in the browser tab, every reply
rendered as the typed envelope (answer or "Not answered", then an Evidence panel with
checks, SQL, Trino stats, rows and caveats). To show rows, the envelope gains
`result_columns`, `result_rows` and `result_truncated`, copied from the last execution
that belongs to the final SQL. The app also rejects any request whose `Host` is not
loopback.

**Why**:

- **The Superset dashboard was the wrong shape for how the data gets used.** Its filters
  behave unexpectedly, and one tooltip sums percentages into a meaningless "Total". In
  practice the questions went to the agent over `Invoke-RestMethod` instead. The backend
  was done; the missing piece was a front end.
- **No new dependency, process or toolchain.** FastAPI already ships `StaticFiles`. Serving
  from the same app keeps the page same-origin (no CORS), and the existing loopback-only
  bind covers it. `python -m ai_agent.agent_service` is still the only command.
- **Evidence is the point.** The agent's value over a chart is that it can refuse, and say
  why. An answer is only checkable when the SQL and the rows it came from sit next to it.
  The rows were already in the full trace (D043). Putting them in the envelope means
  the UI never reads trace files. They are already bounded by `execute_query`'s cap
  (default 100, max 500).
- **The Host check closes a gap a browser client makes real.** The loopback bind stops
  other machines, but not DNS rebinding: a page on any site can point its own hostname at
  127.0.0.1 and become same-origin with the app, able to spend model budget and read Gold
  rows. The MCP frontend already guarded against this (D038); the agent app did not,
  and that gap existed before this UI (I33). It now requires `127.0.0.1`, `localhost` or
  `[::1]`.

**Alternatives considered**:

- **React + Vite (or similar).** The strongest portfolio signal and the most flexible, but
  a Node toolchain, a build step and a second dev server for one page with one form.
  Worth it only once the UI has state worth a framework.
- **Streamlit.** Quick to write, but it adds a Python dependency and a third process, and
  its layout fights a chat-plus-evidence design.
- **Chat plus fixed views (latest snapshot, cumulative change, coverage timeline).**
  Deferred. They would run fixed SQL through `execute_query`, a second query path next to
  the agent's, and they rebuild part of what Superset already does.
- **Rows only from the trace file.** Rejected. The UI would depend on `AI_TRACE_LEVEL=full`
  and on parsing a debug log, and `basic`/`off` would silently remove the evidence.

**Consequences**:

- The envelope is larger by up to the row cap. Eval reports don't embed envelopes, so
  committed reports don't grow.
- Refusals carry rows too when a result exists (for example a shape mismatch), so a failed
  check can be judged against what came back.
- Tests that call the app must use a loopback base URL; `http://testserver` is now
  rejected like any other foreign host.

**Revisit if**: the UI needs follow-up questions with memory (the loop is one-shot by
design, D042), fixed views, or charts; or the agent is ever exposed beyond loopback, which
needs authentication before any UI concern.

---

## D050 — Retire the Five DAGs the Daily Pipeline Outgrew
**Date**: 2026-12-13
**Status**: accepted

**Decision**: Delete five DAGs, plus the code and tests that only they used. The Airflow
inventory becomes exactly the daily pipeline: `coincap_regular_orchestrator`,
`silver_coincap_assets`, `gold_coincap_assets`, `gold_dbt_coincap_assets`,
`gold_dbt_coincap_tests`. `test_only_the_daily_pipeline_dags_exist` pins that set.

| Retired | Last ran | Replaced by / why it goes |
|---|---|---|
| `hello_world` | never (0 runs) | M1 check that the scheduler and MinIO worked. The real DAGs prove that every hour |
| `bronze_coincap_assets` | 2026-07-29 | The GitHub Actions capture (D026, D027). Kept since as a "manual one-off", but `/assets` is live-only, so a one-off can only fetch *today*. Given a past `target_date` it would file today's prices under that date: the I10/I17 failure, available on demand |
| `bronze_capture_sync` | 2026-07-30 | The orchestrator's `sync_captured_snapshots` task runs the same `utils.capture_sync` logic, then hands the dates downstream. A sync that stops at Bronze is the I29 stranding, triggered by hand |
| `bronze_coincap_history_backfill`, `silver_coincap_history_backfill` | 2026-07-30 | D032: the gaps stay, and history is not bought back. Idle since |

Removed with them: `spark/silver_backfill_plan.py`, `spark/silver_history_backfill.py`,
`dags/schemas/coincap_history.py`, five run-date helpers only the backfills called, and
their tests (149 → 119). Kept: `utils/bronze_snapshot.py` and `utils/coincap_api.py`
(the capture script imports both), `utils/capture_sync.py` (the orchestrator), and all data.
The history tables (`silver.crypto.asset_market_cap_history`, `total_market_cap_history`)
and the backfilled dates already merged into `price_snapshots` stay where they are.

**Why**:

- **A DAG that exists is a DAG someone can trigger.** Two of the five could do harm when
  run: the laptop fetch could mislabel a partition, and the standalone sync could strand
  dates in Bronze. Neither had a job left that the daily path doesn't do better.
- **Dead code still costs.** Each retired DAG had integrity tests, runbook sections and
  README lines describing it as current. The README still said the orchestrator triggered
  `bronze_coincap_assets` four months after D027 stopped that. Every reader had to work out
  which half of the docs was true.
- **Git history is the archive.** The code is recoverable from any commit before
  2026-12-13. Keeping it live "just in case" kept it looking like something we run.

**Consequences**:
- **One repair path is gone.** A date whose observation was written under two labels (every
  coin at 0.00% change) used to be fixed with a one-day history backfill. With the cloud
  capture as the only Bronze writer, that duplicate is unlikely: a late capture produces a
  missing day, not a duplicate. If it happens anyway, restoring the backfill from git spends
  credits and needs a human's agreement (AGENTS.md).
- **No sync-only and no Bronze-only replay.** Every path into Bronze now goes through the
  orchestrator and on to Silver and Gold.
- The retired DAGs stay in Airflow's metadata DB as inactive, with their run history, until
  `airflow dags delete <dag_id>` is run. That deletion can't be undone and is a separate,
  manual step.

**Alternatives considered**:
- **Pause them instead of deleting.** Paused DAGs still load, still show in the UI, and keep
  their docs and tests alive, and one click unpauses them. It hides the problem rather than
  removing it.
- **Keep the history backfills behind a flag.** D032 settled the question, and code nobody
  runs drifts from the schema it writes to.
- **Keep `bronze_capture_sync` as a debugging tool.** The orchestrator with `overwrite=true`
  over one date does the same sync, and also finishes the job.

**Revisit if**: CoinCap's history becomes free or cheap enough to reopen D032, or a
duplicate-observation date turns up in data captured after 2026-07-31.

---

## D051 — Every Run Retries What a Layer Is Missing; Starting the Stack Is the Catch-Up
**Date**: 2026-12-13
**Status**: accepted

**Decision**: Three changes so an occasional `.\scripts\stack.ps1 up` brings every layer
current with nothing to choose by hand.

1. **The orchestrator heals.** A new `plan_target_dates` task sits between the sync and the
   paused-DAG guard. It processes the dates the sync just landed **plus every capture-bucket
   date missing from Silver or from any of Gold's per-date tables**, found with seven
   `SELECT DISTINCT snapshot_date` queries through Trino (`utils/layer_coverage.py`). A Gold
   layer counts a date done only when all three of its tables (daily snapshot, rank change,
   rolling average) hold it, because a build that failed halfway leaves the first one written.
   **It also rebuilds every captured date up to 30 days after any Silver date it writes**
   (`gold_dependents`). Gold's changes and 14/30-day comparisons read earlier Silver dates
   once, at build time, so repairing Silver alone would leave those rows stale with every
   date present (I32). It skips the run when the list is empty.
2. **Silver and both Gold DAGs (and the dbt tests) run one at a time** (`max_active_runs=1`),
   the guard I31 named. A second triggered run queues; it doesn't collide on Iceberg commits.
3. **`stack.ps1 up` starts one orchestrator run** once the scheduler is healthy and has
   parsed the orchestrator file after the start time (`scripts/catch_up.py`). `-Wait` follows
   it and prints `scripts/coverage_report.py`; `stack.ps1 coverage` prints it any time.

**Why**:

- **Stranding was the failure mode, every time.** I29 and I31 had the same shape. Dates
  reached Bronze, something downstream failed, and since Bronze already had them no later
  sync offered them again. The fix each time was a hand-built run over the right window,
  done by someone who had noticed. Today's 2026-08-11 → 11-26 catch-up was that. Asking
  the warehouse what it holds replaces "remember what failed" with "look". The question is
  cheap, seven small queries an hour.
- **Presence is checked, correctness is planned.** The heal sees missing rows, not wrong
  ones. Stale Gold values are prevented by the dependency rule above rather than detected,
  because the dependency is known (Gold's look-back is fixed in `gold_transform.py` and the
  dbt models), and detecting every kind of stale value would mean a query per Gold column.
- **Scoped to the capture bucket, so known gaps stay gaps.** Bronze also holds 2026-03-15 →
  03-18 from the old local fetch, never promoted on purpose (D028, D032). Comparing against
  Bronze would retry them forever. Comparing against the capture (from 2026-07-29) excludes
  them with no exception list.
- **The I31 guard belongs on the DAGs that write.** The orchestrator's limit could not
  stop I31, because at boot the scheduler used the *stored* DAG, from before the limit
  existed. Silver and Gold change rarely, so their limit is already in force at boot.
- **The start script waits for the parse** for the same reason. A run triggered before the
  scheduler has read the current file runs the old DAG.

**Consequences**:
- A date that can never be processed fails the orchestrator **every hour**. That is
  intended: loud beats a silent hole. The runbook entry "The same date is retried every
  hour" covers it.
- A healed date re-runs **all** layers, not just the one that missed it. Simpler, and
  Silver and dbt are idempotent per date. Spark Gold averaged about 20 seconds a date
  in the 2026-12-13 catch-up.
- Repairing an old Silver date costs up to 30 more dates of rebuild, Silver included,
  because one date list feeds every layer. That holds even for a manual run narrowed with
  `start_date`/`end_date`: the window bounds what is synced and retried, not the Gold dates
  that read it. The everyday run writes only the newest date and rebuilds nothing extra.
- If a Gold model ever looks back further than 30 days, `GOLD_LOOKBACK_DAYS` must grow with it.
- The orchestrator now needs Trino to plan. Trino was already required by dbt Gold.
  `plan_target_dates` has 3 retries a minute apart for a slow boot. It fails rather than
  assume nothing is missing.
- `stack.ps1 up` triggers a run even when the scheduler has just started one (the boot run,
  `catchup=False`). The extra run queues and then finds nothing, which costs a few seconds.
  That beats guessing whether the boot run predates the current file (I31).
- No hosting change. The laptop still has to be on for Silver and Gold to move. The capture
  is what never stops (D026), and with Docker Desktop's *start at login* setting the stack
  resumes after a reboot on its own (`restart: unless-stopped`).

**Alternatives considered**:
- **Track failures in Airflow state** (a list of dates to retry). It duplicates what the
  warehouse already knows, and can disagree with it.
- **Compare against Bronze.** Retries the D032 dates forever (above).
- **Per-layer retry lists** (re-run only Spark Gold for a date only Spark Gold lacks). More
  wiring through four DAGs, to save seconds of Spark on a rare path.
- **Always-on hosting** (a small VM). Removes the laptop dependency, but adds a monthly bill
  and a server to keep patched for a learning project. Revisit if the local stack stops
  being enough.

**Revisit if**: the hourly Trino queries show up in Trino's load, a date gets stuck in the
retry loop and needs a skip list, or the stack moves off the laptop.

## D052 — The Web UI Gets a Market Page Built From Fixed Queries Through MCP
**Date**: 2026-12-15
**Status**: accepted (takes up the "fixed views" alternative D049 deferred)

**Decision**: The web UI gains tabs, **Ask** and **Market**. The Market page shows the latest
snapshot and how it moved over a chosen window: the latest day, 14, 60 or 180 days, counted
back from the latest `snapshot_date` in Gold, not from today. It has stat tiles, a
per-coin price-change bar chart, a total-market-cap line, one coin's price line (picked
from a list, a bar or a table row), and the latest-day table with 14/30-day rank moves.
Its data comes from `GET /v1/views/market?window=` and `GET /v1/views/coin?coin=&window=`
on the agent app (`ai_agent/agent_service/views.py`). These run a small fixed set of
reviewed SQL through the MCP `execute_query` tool, with no model. The window must be one
of the four sizes, and the coin id must match `^[a-z0-9][a-z0-9-]{0,63}$`; both are
checked before any SQL is built. One page load is one `request_id`
(`ui-view-market-…`/`ui-view-coin-…`) under the `thorough` budget of ten calls. The
Market load uses up to three of them. Each query returns at most 500 rows. Charts are
hand-written SVG in `ui/charts.js`, with no library.

**Why**:

- **Some questions shouldn't cost a model call.** "How did the market move this month?"
  gets asked again and again, and the answer is the same query each time. A fixed view
  answers it instantly and for free. The agent stays for questions nobody wrote a view for.
- **Through MCP, not around it.** The governed path already enforces read-only SQL, the
  table allow-list, row/scan/time caps and the query audit. Going to Trino directly from the
  agent app would have been a second door into the data, one without those guards. The
  cost is one HTTP hop to a process that must be running anyway for Ask.
- **The window is anchored on the data, not the calendar.** The pipeline can lag by a day
  or more, and "last 14 days" counted from today would quietly show 13 or fewer. The page
  says which date it runs through.
- **Gaps are shown, not smoothed.** Lines break where dates jump, and the missing spans are
  shaded and named in the hover readout ("No data Jun 18 to Jul 3"). Window-wide totals
  only sum the coins in the latest snapshot, because repaired July days hold 25 coins
  and the top 20 drifts. A day with fewer of those coins says so ("19 of 20 coins"). The
  market-cap tile compares against the first day on which all of today's coins have a row.
- **Hand-written SVG over a chart library.** Two chart types, no build step, and no
  external requests (D049). A library would bring a dependency, a CDN or a vendored
  bundle, and more ability than this page will ever use. The up/down colours are a pair
  the dataviz palette validator passes, and every value also carries a sign. Each chart
  also has a "Show as table" twin, so a reader never depends on the hover readout.

**Alternatives considered**:

- **Query Trino directly from the agent app.** Fewer moving parts per request, but it
  duplicates the guardrails or skips them, and splits the audit across two logs.
- **Let the agent draw the page** ("show me the market for 60 days"). Every view would cost
  model calls, take seconds, and need eval coverage for chart quality. Charts in agent
  answers are planned separately and kept small.
- **A charting library (Chart.js, ECharts, Vega-Lite).** More capable, but see above. Worth
  it if the page grows past a handful of chart types.
- **Free-form date ranges.** The four presets cover the use cases. A free range would need
  date validation and a check against the 500-row cap at long ranges.

**Consequences**:

- Opening the Market tab needs MCP (and Trino) up, as Ask does. If MCP is down, the views
  return HTTP 503 with the reason, and the page says so above the last good render.
- View queries appear in `query-audit.jsonl` under `ui-view-…` request ids, never in the
  agent trace.
- The row counts stay bounded: at 180 days the largest query returns about 165 rows, one
  per day with data.

**Revisit if**: a view needs more than one window of daily rows per coin (the 500-row cap),
the page grows past a few chart types, or the UI leaves loopback (D049's condition).

---

## D053 — The Capture Tries Every Four Hours and Skips Once the Day Is Captured
**Date**: 2026-12-15
**Status**: accepted (amends D026's single daily slot)

**Decision**: `.github/workflows/daily-capture.yml` runs on `17 */4 * * *`, six slots per UTC
day, instead of `30 0 * * *`. `scripts/capture_daily_snapshot.py` decides whether a run
does anything:

1. Before any CoinCap call, it lists the exact key for today. If the key exists, it logs
   and exits 0.
2. Otherwise it fetches and uploads with `IfNoneMatch="*"` (an S3 conditional write), so
   an existing snapshot is never replaced. A 412 from that write counts as "already
   captured" and exits 0.
3. The check needs **`s3:ListBucket`** on the writer key. Without it, the check gets
   AccessDenied, logs a warning and captures anyway (fail open). Any other bucket error
   still fails the run.

The date label is unchanged: the UTC wall-clock date at fetch time (I6, I10).

**Why**:

- **One slot gave one chance a day, and drift used it up.** Drift reached 21.4h on 12-02,
  and no run started during 2026-12-03 UTC (I35). With six slots, a day is lost only if
  all six land outside it. Under uniform drift each slot moves together, four hours apart,
  so several land in every day.
- **The extra runs have to be free, or the fix becomes a cost problem.** A capture costs
  about 2 CoinCap credits, against a 500-credit monthly free tier. Six captures a day would
  be ~372 credits a month. With the check, the day's first run pays and the other five
  are a bucket listing.
- **Keep the first snapshot, not the last.** The first run of a day is the one closest to
  the start of the day it labels. The conditional write makes "first wins" hold even when
  the check can't run, so a missing grant changes cost, never data.
- **Fail open on a missing permission.** A capture that refuses to run without the grant
  would bring back the failure this decision is for. A warning in the log, and the credit
  meter, make the missing grant visible without losing a day.
- **`s3:ListBucket`, not `s3:GetObject`.** Listing one exact key answers "does it exist?"
  and still doesn't let the writer read data. `HeadObject` needs `GetObject`, and without
  `ListBucket` a missing key returns 403, not 404, so the answer would be ambiguous.

**Consequences**:
- The orchestrator's mirror (`CAPTURE_CRON_UTC`) follows the new cron. Its hourly poll
  (D047) already handles a capture landing at any hour.
- GitHub Actions minutes go from ~31 to ~186 runs a month. Free on a public repo; each run
  is under a minute.
- Until `s3:ListBucket` is granted, the worst case is six captures a day, ~372 credits a
  month. In December 2026 the 12-03 history repair (D054) adds ~40 calls on top, ~412 of 500.
- A manual dispatch with `--date` for a date that already exists now does nothing, where
  it used to overwrite. That is safer: `--date` relabels live data (I6), so overwriting a
  real day with it was never correct.
- The 60-day inactivity rule still applies. Six scheduled runs a day don't count as repo
  activity.

**Alternatives considered**:
- **Label the snapshot with the scheduled slot's date** instead of the fetch date. That
  would have filed live 12-04 prices under 12-03, the I10 mislabelling in another form.
- **Run every hour.** Twenty-four chances a day doesn't help: four-hour spacing already
  covers the day several times over, and hourly runs crowd GitHub's queue for nothing.
- **Mark "captured" in a GitHub Actions cache or artifact.** Avoids the IAM change, but
  adds a second source of truth that can disagree with the bucket, the only one that matters.
- **Move the capture off GitHub Actions** (a cloud scheduler with timing guarantees). It
  fixes drift at the source, but brings a new service and account for a once-a-day call.

**Revisit if**: a UTC day is missed with six slots in place, the CoinCap credit meter shows
more than one capture a day after the grant, or GitHub's scheduled runs start being dropped
in batches rather than drifting.

---

## D054 — One Missed Recent Day Is Repaired From History; Wider Gaps Still Stay
**Date**: 2026-12-15
**Status**: accepted (narrows D032 for a single recent day; D032 still holds for the gaps
it names)

**Decision**: 2026-12-03, the one day the capture missed between two captured days, is
rebuilt from CoinCap's history endpoints by a one-off script,
`scripts/repair_day_from_history.py`, using the pure logic in `dags/utils/history_repair.py`.
It writes one Bronze snapshot in the captured layout. Silver and both Golds are then run by
hand for that day and the 30 days after it. The script takes the two neighbouring captured days'
coin list and metadata. For each coin it fetches the 15-minute price and market-cap points
nearest the instant **halfway between the neighbours' fetch times** (2026-12-03 11:37
UTC). It checks each price against the neighbours and writes nothing unless every coin passes.
2026-10-11 stays a gap.

**Why**:

- **One day is cheap, and it sits in the data people now look at.** The Market tab
  (D052) draws 14/60/180-day lines. A missing day in the middle of the most recent two weeks
  breaks every one of them, nulls the next day's 1-day change, and the 14- and 30-day
  rank moves that land on it. Roughly 40 small history calls, each returning a few points,
  are worth that. D032 rejected an 87-day fill (a year of quota for a hole of three-fifths
  empty columns) and a 4-day March fill nobody queries. Neither reasoning applies to one
  recent day.
- **The midpoint instant, not the daily point.** A captured day is a point-in-time
  `/assets` price at whatever hour the capture ran. CoinCap's `d1` history point is the
  price at 00:00 UTC. Dec 2's capture ran at 21:53 UTC, so a `d1` Dec 3 would sit two
  hours after it. Dec 3 would read almost flat, and Bitcoin's ~10% fall that day would
  land entirely on Dec 4. The midpoint of the neighbours' fetch times spaces the three
  observations evenly (14 h and 13.7 h apart). Asking for half an hour of 15-minute points
  around it keeps every response to a few points, and so to few credits.
- **Honest about what it is.** Volume, VWAP and 24h change stay null, because history
  doesn't provide them (D024) and inventing them is the I11 mistake. `fetched_at_utc` is
  the real repair time, so the provenance audit (D033) shows the day as fetched late. The
  coverage report lists it as "repaired from history", not as captured.
- **Metadata from a neighbour.** Silver upserts each coin's `symbol`, `name`,
  `max_supply` from every day it processes. A repaired day with null metadata would
  overwrite good values until the next capture. They are copied from the day after, and
  `supply` is that day's market cap divided by price.
- **Bronze only, processed by hand.** The writer key for the capture bucket lives only in
  GitHub, and the capture bucket's meaning is "what the capture fetched". So the repair
  writes local Bronze, and the orchestrator, which only retries captured dates, never
  touches it. If Bronze were ever rebuilt from the capture bucket, the day would have to be
  repaired again. Silver keeps it either way (D028).

**Alternatives considered**:

- **Restore the retired history backfill DAGs (D050).** They wrote separate history tables
  and merged them into Silver through a two-stage plan, which is much more machinery for
  one day. It also covers every coin Silver has ever seen (25 rows on the July repairs, I17).
- **Use the `d1` points.** Cheaper to reason about, but wrong in time, as above.
- **A free exchange API (D032's alternative).** One exchange's prices next to CoinCap's
  aggregate: a provenance change, not a repair.
- **Leave it.** D032's default, and still right for anything wider or older.

**Consequences**:

- The 2026-12-03 repair took 41 successful calls: two per coin (40), plus one discarded
  `d1` probe on Bitcoin that settled the `d1` question. Four more requests were refused
  with the per-minute 429 and returned no data. Every price came out within 18% of its
  neighbours' mean; Zcash moved most, at 715 between 780 and 957. CoinCap's responses
  carry rate-limit headers but no credit count, so the credit cost was not measured.
- The prevention lives elsewhere: the capture's scheduling drift is what missed the day
  (I35). Its fix (D053) makes a repair rarely needed.
- The runbook's "Repair a day the capture missed" is the procedure. It needs both
  neighbours in Bronze, a person deciding the credits are worth it, and a manual Silver +
  Gold run, because the orchestrator won't schedule a date that isn't in the capture.

**Revisit if**: repairs become routine (then the capture is still broken, so fix that
instead), a gap is wider than a day or two, or CoinCap's history endpoints change what they
return.

## D055 — The Web UI Gets a Data Health Page; Known Gaps Are Listed in Code
**Date**: 2026-12-15
**Status**: accepted (builds on D052)

**Decision**: The web UI gains a third tab, **Data health**. It answers three questions:
how fresh is the data, which days are thin or missing, and do we know why. Its data comes
from `GET /v1/views/health` (`ai_agent/agent_service/health.py`), two fixed queries over
Gold's `data_availability_daily` through MCP `execute_query`, with no model, under one
`ui-view-health-…` request id. The page shows four tiles (latest data and its lag, the
latest day's row counts, days with data, and what needs a look), a calendar with one
square per day and one row per month, a table of every stretch without full detail, and
the latest day's row count in each Silver and Gold table.

- **Runs, not days.** The coverage table has one row per calendar day (336 today) and
  would pass the 500-row cap in 2027. The query groups consecutive days in the same state
  into runs (gaps and islands, 16 today) and the page expands them back into days.
- **Five states.** *Full detail*; *price and market cap only* (an available day without
  volume, i.e. rebuilt from price history, D024); *partial* (a layer short of rows);
  *missing*; and *not processed yet* (the newest missing stretch, ending on the day the
  table was last built). Freshness compares the latest date with data to today's UTC date:
  0–1 days is current, because the capture runs once a UTC day and can start hours late;
  2 is behind; 3 or more is stale.
- **Known gaps are a short list in `health.py`.** The coverage table can say a day is
  missing but not why; the reasons live in this log. So `KNOWN_GAPS` lists the two
  understood stretches (2026-03-15 → 03-18 and 04-08 → 07-03, both D032), each with its
  reference. A missing stretch that matches none of them shows in red as "no reason
  recorded". Partial days always count as needing a look.
- **Colour means how much data, and red means act.** Filled blue is data (a lighter blue
  for price-only days), an empty outline is a known gap, amber is partial and red is
  unexplained. The fills pass the dataviz validator's colour-blind and normal-vision
  checks; the amber is the reserved warning colour and is under 3:1 by design. Every
  state is also named in the legend, the hover readout and the table.

**Why**:

- **An admin needs to see a new hole without reading SQL.** Before this, a missed capture
  surfaced when a chart looked odd or the coverage report was run by hand. On this page a
  new gap is the only red square.
- **A calendar, not a strip.** At a year across one row, a single missing day is under
  3px wide. One row per month keeps every day about 20px and pointable, and keyboard
  arrows step through days.
- **Gaps we chose to keep shouldn't look like alarms.** Painting the 87-day pause red
  would make the page permanently alarming and teach the reader to ignore it.

**Alternatives considered**:

- **Record the reason in the data** (a seed table of known gaps joined in dbt). It keeps
  the explanation next to the coverage and lets the agent cite it too. It is the better home
  if the list grows or the agent needs it; for three entries it is a model change, a seed,
  a test and a rebuild to say what the docs already say.
- **One row per day from SQL.** Simpler, but it breaks at the row cap in a few months.
- **Show Bronze and the capture bucket too.** That would catch a capture that arrived but
  never reached Silver. The MCP allow-list stops at Gold on purpose; widening it is its own
  decision. `scripts/coverage_report.py` remains the tool for that.
- **Agent activity from the trace logs** (questions per day, refusals). Useful, but a
  different audience from data health; left for later.

**Consequences**:

- A new permanent gap needs a `KNOWN_GAPS` entry with its decision or incident, or the
  page keeps flagging it. That is the intended pressure.
- Opening the tab needs MCP and Trino up, like the other two tabs.
- The coverage table is rebuilt only when dbt runs, so "not processed yet" covers days the
  pipeline hasn't reached; the freshness tile is what says how late that is.

**Revisit if**: `KNOWN_GAPS` grows past a handful or the agent needs the reasons (move them
into a dbt seed), the admin view needs Bronze, or the UI leaves loopback (D049).

## D056 — 2026-10-11 Is Repaired From History Too (amends D054)
**Date**: 2026-12-15
**Status**: accepted (reverses D054's "2026-10-11 stays a gap"; D054's method is unchanged)

**Decision**: 2026-10-11, the day GitHub dropped the scheduled capture (I29), is rebuilt the
same way as 2026-12-03: `scripts/repair_day_from_history.py`, then Silver for the day and
both Golds and the dbt tests for it and the 30 days after it (10-11 → 11-10). It comes out
of `KNOWN_GAPS` in `health.py`, so the Data health page draws it as a price-only day.

**Why**:

- **D054's argument applies to it as well.** One missing day between two captured days,
  inside the 60- and 180-day windows the Market tab draws. It broke those lines and nulled
  10-12's 1-day change and the rank moves that landed on it. D054 kept it only because it was
  older; once 12-03 had proved the method and its cost, there was no reason to keep one gap.
- **The neighbours bracket it tightly.** 10-10 and 10-12 were both captured near 06:15 UTC
  (06:09 and 06:19), so the repair instant, 2026-10-11 06:14 UTC, sits 24 hours from each.
  Every price fell within 4% of a neighbour; the widest move was Cardano, 0.2464 against
  0.2529 and 0.25271.

**Alternatives considered**: leave it, as D054 said. Still right for anything wider; the
remaining gaps (2026-03-15 → 03-18 and 04-08 → 07-03) stay under D032.

**Consequences**:

- The repair took 40 successful CoinCap calls, two per coin (one Bitcoin probe of two, then
  38), with no 429s. Price and market cap only: volume, VWAP and 24h change are null (D024).
- Every day from 2026-07-04 to today now has data. The only gaps left are D032's.
- I29's cause is unchanged and still possible; D053's schedule is what makes it rare.

**Revisit if**: the same as D054.

## D057 — Answers Show Their Rows as a Table, and May Ask for One Chart the Rows Can Support
**Date**: 2026-12-15
**Status**: accepted (prompt `agent-loop-v4`; golden set `2026-12-15.1`; grader `grader-v4`)

**Decision**: When an answer comes back with two or more result rows, the web UI shows them
in a formatted table directly under the answer, instead of only in the collapsed Evidence.
The answer stage may also return an optional `view`: a column order for that table, one line
chart (a date column against a number) or one bar chart (a label against a number, at most
30 rows). The prompt (v4) tells the model the reader sees every row in the table, so past
three rows it answers in one or two sentences with the headline and does not list them.

- **The model names columns; it never supplies numbers.** `ResultView` is `kind`, `columns`,
  `x`, `y`. The chart is drawn from `result_rows`, the same rows the checks already passed,
  never from figures in the prose.
- **Code checks the view against the rows before anyone sees it.** `check_result_view` in
  `loop.py`: the names must be result columns, `y` must be numeric, a line needs ISO dates
  with no date repeated (one series), a bar at most 30 rows, any view at least two rows. A
  view that fails is dropped and the trace gets `result_view_rejected` with the reason. The
  answer still goes out; a bad chart costs the chart, never the answer.
- **The table needs no model at all.** It appears for every multi-row answer, including runs
  on prompts before v4, so the readable list does not depend on the model choosing it.
- **Formatting comes from the column name.** `*_pct` reads as a signed percentage and
  `*_usd`, price, market cap and volume as money (the Market page's formats, now shared in
  `ui/format.js`); other numbers get thousands separators. Charts reuse the Market tab's
  hand-written SVG (D052).
- **The eval scores presentation, but only as advice.** Cases can set `expect_view` (the
  kinds that read well, or `none`) and `answer_max_numbers` (how many figures the prose may
  quote). Both are advisory: they show in the report's metrics and an "Advisory misses" list
  and never change a verdict, which still grades the data. Three new dev cases (a user's
  "biggest single-day drop" question pinned to fixed dates, a 30-day Bitcoin line, a top-10
  table) and two single-value controls carry them. The oracle proposes each case's first
  expected view, so a free oracle run proves every expected view fits its case's data.

**Why**:

- **A list in prose is hard to read.** The question that prompted this, the biggest one-day
  drop per coin over 90 days, came back as a paragraph of 20 percentages. The rows were
  already in the envelope (D049); they just weren't shown where the reader looks.
- **Free-form chart specs from a model are a new way to be wrong.** Limiting the model to
  naming columns of a result that has already passed the shape checks keeps the chart as
  trustworthy as the table: there is nothing in it the query did not return.
- **Presentation is taste, and should not move accuracy numbers.** Folding it into the
  verdict would make a correct answer with a wordy paragraph count as a failure, and would
  break comparison with every earlier run.

**Alternatives considered**:

- **Table only, no model involvement.** That covers most of the value, and is why the table
  doesn't depend on the view. The view adds the cases a table reads badly: a daily series is
  a line, and a ranking of 20 is easier as bars.
- **Let the UI guess the chart from column types.** Cheap, but it can't tell "price per day"
  (a line) from "the day each coin bottomed" (also a date and a number, but a ranking); the
  model has read the question, the UI hasn't.
- **A general chart spec (multiple series, stacked bars, axis options).** More to validate,
  more ways to draw something misleading, and the Market charts only do one series. Kept to
  line, bar and table until a real question needs more.
- **Count numbers in the answer as a hard check.** Some good answers need a few figures, and
  the right number depends on the question; per-case limits as advice fit better.

**Consequences**:

- `agent-loop-v4` changes the answer stage, so earlier eval runs are not comparable to new
  ones (`compare` will say so); `answer_must_mention` checks on list questions may miss more
  often now that the model is told not to list rows. Watch `ans-top5-mcap-names`.
- `AgentResponse` gains `result_view` (null by default); existing callers are unaffected.
- `app.js` became an ES module to share the chart and format code, and the bar chart takes
  a `labelWidth` for full coin names.
- The eval's coverage-date bound moved to 2026-12-14, so cases may use dates after August.
- The first paid run caught the check being too strict: the model sent `columns` with every
  chart, and the first version allowed them only on a table, so all three views were dropped.
  `columns` is now the table order under any view (I39).

**Revisit if**: questions need two series on one chart (compare two coins), the model's views
are dropped often (`result_view_rejected` in traces), or answer brevity hurts the
`answer_must_mention` checks in a paid run.

## D058 — Market groups known stablecoins in the browser
**Date** 2026-12-15 · Accepted

The Market tab uses a short list of CoinCap IDs in `ui/market-data.js` to mark
stablecoins and group their share of the latest snapshot. The legend names the members.
An unrecognized coin stays in Other coins unless it has its own segment. The label
has no effect on Gold, the agent or the coins included in the trends.

Gold has no stablecoin flag. A dollar price would miss a depeg and pick up unrelated
assets, and symbols can be reused. A shared classification in Gold would be useful
if other consumers need the same labels or the list starts changing frequently.

The cap and 24h volume breakdowns use reported values only and display the count.
Missing comparisons and coins seen only once in a multi-day window are excluded
from breadth. Each chart has a table. CSS draws the ring and ranked bars alongside
the existing SVG lines, keeping the local page free of new dependencies and queries.

## D059 — A selected coin opens in a separate panel (updates D052)
**Date** 2026-12-15 · Accepted

The time window applies to the whole market. Opening a price bar, a volume bar or
a snapshot row shows one asset in a native dialog. Only that dialog has a coin
selector. It requests the coin trend on demand for multi-day windows. A single
day uses the snapshot already loaded.

An inline coin picker beside market totals made it look like the totals were filtered
too. A separate page would lose the place in the rankings. Closing the dialog brings
focus back to the original row. Revisit this layout if comparing several coins at
once becomes a goal.

## D060 — Market uses Gold's stored snapshot averages
**Date** 2026-12-15 · Accepted

The latest snapshot and coin trend queries left join `weekly_roll_avg` on coin ID
and snapshot date. This keeps all daily rows when an average is missing and adds
no requests. Market compares 24h volume with the stored volume average and draws
the stored price average as a dashed line. Both price series break at missing dates.

Computing the average in the browser would drop earlier observations at the left
edge of each window. Requiring seven consecutive days would hide values that Gold
already supplies after gaps. The label says "7-snapshot avg" because the window
contains up to seven observations including the current one. Missing volumes are
skipped. Revisit if Gold publishes observation counts or a calendar-week metric.

## D061 — Market opens with a short written overview, checked against the page's own figures
**Date**: 2026-12-15
**Status**: accepted (prompt `market-overview-v1`, model `claude-sonnet-5`)

**Decision**: The Market tab has an Overview panel under the metric tiles. Claude writes two
to four sentences about what stands out. The latest day's overview is written automatically
the first time the page is opened after new data. A 14-, 60- or 180-day overview is written
only when the reader clicks "Write the N-day overview". Every overview is saved, and the
saved copy is shown until the data changes.

- **The model sees facts, not rows.** `market_facts` in `overview.py` reduces the window's
  `MarketView` to the page's own figures, already formatted the way the page shows them:
  total cap and volume, breadth, the top three gains and losses, the cap change since the
  first fully reported day, the days with data, and the biggest 14-day rank moves. The
  model runs no SQL and gets no tools.
- **Every figure is checked.** `check_overview` extracts each number, money amount,
  percentage and date from the text and requires it to appear among the facts, ignoring
  only the sign (prose can say "fell"). "$1.57T" passes; "1.57 trillion", "$1.6T" and a
  count the model computed itself do not. An overview that fails is saved as `rejected`,
  its text stays in the saved file and never reaches the page, and the panel offers
  "Try again".
- **The cache key is the facts.** A file per window under `ai_agent/runtime/overviews/`
  (gitignored), named by a hash of the facts, the prompt version and the model. Any data
  change that moves a shown figure gets a new overview; a reload or a pipeline run that
  changes nothing visible reuses the old one. Reading never calls the model or needs an
  API key; only `POST /v1/views/overview` writes, and it reuses a saved overview for the
  same facts.
- **One write at a time.** A lock means two tabs opening the page together pay for one
  overview. A provider failure is not saved, so the next open tries again.

**Why**:

- **The reader wanted a summary, but a summary is where a model invents numbers.**
  Restricting it to quoting pre-formatted facts makes that checkable by plain string
  comparison, the same idea as D057's chart check: the model chooses what to say and code
  decides whether its figures are real.
- **Automatic only where it is cheap and expected.** One Sonnet call, at most once per
  data day for the latest day. The first live call took 978 input and 244 output tokens
  (about $0.004) and passed the check, quoting every figure as given. Longer windows behind a
  button keep a reader who flips between windows from paying for overviews nobody reads,
  and the button makes the model call a visible step, which suits a learning project.

**Alternatives considered**:

- **Write it at the end of the Gold build.** That would make the pipeline depend on the
  Anthropic API, so a model outage could fail a data run, and it would spend money on
  days nobody opens the page.
- **Store it in a Gold table.** Model prose next to tested figures would look as
  trustworthy as they are. Gold stays deterministic.
- **Key the cache on the Iceberg snapshot id.** Needs an extra metadata query, and changes
  on runs that rewrite a table without changing any shown figure. The facts hash needs
  neither.
- **Write on every page load.** A few seconds and a model call per load, and different wording
  for the same numbers each time.

**Revisit if**: rejections are frequent in practice (the saved files show the text and the
reason), the page's figures change shape (update `market_facts` with them), or the UI is
ever exposed beyond loopback (an automatic model call per visitor needs a budget).

## D062 — Gold is published to S3 after each tested run, for a hosted read-only copy of the agent UI
**Date**: 2026-12-20
**Status**: accepted (phase 1 of the hosted UI; the host and query engine are not decided yet)

**Decision**: The agent UI will get a hosted copy that answers while this PC is off. The
pipeline stays local (D026): only its output goes to the cloud. A new last task in
`coincap_regular_orchestrator`, `export_gold`, runs after the dbt Gold tests pass and
copies the five allow-listed Gold tables plus the dbt `manifest.json` and `catalog.json`
into the capture bucket:

- `gold-export/runs/<UTC stamp>/` holds one Parquet file per table, the two dbt artifacts,
  and `export.json` (row counts, column types, newest `snapshot_date` per table).
- `gold-export/latest.json` points at the newest complete run. It is written last, so a
  reader that follows it never sees a half-written export; an empty table or a missing
  artifact stops the run before the pointer moves.
- Parquet column types come from Trino's own result description. A type the exporter does
  not know fails the export instead of becoming a string.
- It uses a third key, write-only to `gold-export/*` (the capture key writes Bronze's
  prefix, the sync key reads it). Without that key the task **skips** and logs why; with
  it, any failure fails the run.

**Why**:

- **Hosting the whole stack costs money; hosting its output costs nothing.** An always-on
  VM for Spark, Trino, Airflow and Superset is about €21 a month at Hetzner and about $100
  at AWS on demand; AWS's managed equivalents need a rewrite and MWAA alone is about $200.
  Gold is about 0.7 MB a run (5,035 rows in the three daily tables on 2026-12-20).
- **The cloud copy is only as fresh as the last local run, and that is acceptable.** The
  Data health page already shows the newest date, so a stale copy says so.
- **Exactly the allow-list.** A test keeps `GOLD_TABLES` equal to
  `config/ai-agent/allowed-tables.json`, so the hosted agent can never read a table the
  local one can't.
- **Opt-in.** The local pipeline must keep working for someone with no cloud account.

**Alternatives considered**:

- **Run the whole project on a VM, or rebuild it on AWS services**: priced above; rejected
  on cost, and the rebuild would reverse D026.
- **A tunnel to the local stack** (Cloudflare Tunnel, Tailscale): free, but offline
  whenever the PC is.
- **Copy the Iceberg files**: the cloud reader would need the Postgres JDBC catalog too.
  Plain Parquet needs nothing.
- **Overwrite one fixed folder**: a reader could see some tables from one run and some
  from the next. Run folders plus a pointer avoid that without a delete permission.
- **Fail the run when the key is missing**: every local run would fail until the cloud
  side exists.

**Revisit if**: a failed export needs automatic retrying (today the next run that builds
Gold exports again, or the manual command in the runbook does), the hosted reader needs
history rather than the latest run, or old run folders cost anything (add an S3 lifecycle
rule on `gold-export/runs/`).

## D063 — Individual coin colors and local logos (extends D058)
**Date** 2026-12-16 · Accepted

The share ring keeps four groups so small slices stay readable. Individual coins
get their own accents in the rankings, volume bars and detail chart. Gain and loss
colors still show direction. The diamond and text label identify stablecoins.

The browser maps Gold coin IDs to colors and local SVG filenames. Tickers can be
reused, and a remote icon service would add a network dependency to every visit.
An unfamiliar ID gets a repeatable hue and an initial. Revisit the manual mapping
if the tracked set changes frequently or another client needs the same artwork.

## D064 — Search narrows the latest rows only (extends D059)
**Date** 2026-12-16 · Accepted

Find coin focuses the latest snapshot search. It matches name, symbol or Gold
coin ID and combines with the stablecoin filter. The counts show how many rows
remain. Selecting a result opens the same drawer as the rankings.

A page-wide filter would change the meaning of market share and breadth as
someone typed. Keeping the search local also avoids extra queries. Revisit if
the page gains an explicit comparison mode for a selected set of coins.

## D065 — Outages are labelled, not refused; the UI keeps its place and its bars
**Date**: 2026-12-20
**Status**: accepted (extends D049, D052, D059)

**Decision**: Three changes from one usability pass over the web UI:

1. **An outage is a `service_failure`, not just a refusal.** The terminal envelope gains
   `service_failure: {service: model | data | agent, message, retryable} | null`. It is
   set when the Anthropic API call itself failed (HTTP error, network, timeout), when the
   MCP server never answered, or when an unexpected error escaped the loop. It is null
   for every decision about the question and for a model response that arrived but was
   unusable (a refusal stop, invalid JSON). `refusal_reason` still holds the raw error,
   unchanged. Ask shows the readable message under "The model service failed" (or the
   data/agent equivalent), the raw text under Technical details, and **Try again** in the
   same mode. The overview endpoint's 503 uses the same message.
2. **Market keeps its place in the URL**: `#market?window=60&coin=bitcoin`. Changing the
   window or opening/closing a coin replaces the current history entry. Reload restores
   both, and Back from another tab returns to them. The plain `#market` tab link keeps
   whatever window is on screen.
3. **The masthead is sticky on every tab, and Market's toolbar** (title, Find coin, window)
   **is sticky under it above 54rem.** `scroll-padding-top` tracks their measured height.
   Below 34rem of height both unpin. Every date goes through `format.js`: "Dec 20, 2026",
   or "Dec 20" for ticks and recent moves.

**Why**:

- **A bad API key looked like the agent declining the question.** The reply read "Not
  answered" followed by `Error code: 401 - {'type': 'error', ...}` (I42). The two need
  different actions: rephrase versus fix the service. Only the second can be retried
  unchanged.
- **A separate field, not rewritten text.** The eval grader classifies infrastructure
  failures by matching `refusal_reason` text (I23, I26), and the trace and audit files
  quote it. Rewriting it would silently turn inconclusive trials into graded refusals.
- **The URL is the only state that survives a reload** without new storage. Replacing
  rather than pushing history keeps Back meaning "the previous tab", not "the previous
  click".
- **Market is three screens tall** (2,679px at 1440×900 on 2026-12-20). The window
  picker and Find coin used to scroll away with the title, so changing the window from
  the snapshot table meant scrolling back up. Three formats of one date ("Dec 20, 2026", "Dec 20 2026", "2026-12-20") on
  three tabs read as three data sources.

**Alternatives considered**:

- **Parse the provider error in the browser**: ties the UI to SDK message formats and
  still leaves the eval and the UI with different ideas of an outage.
- **`pushState` per window change**: Back would replay every window click before leaving
  the tab.
- **Pin the toolbar on phones too**: it wraps to two rows there (130px). With the 102px
  masthead that is 29% of a 375×812 screen.

**Revisit if**: the grader moves to `service_failure` (then `refusal_reason` could become
readable too), Ask gains state worth restoring (history, a draft), or another tab needs a
toolbar of its own.

## D066 — The agent can use this machine's Anthropic sign-in instead of an API key
**Date** 2026-12-20 · Accepted · Supersedes the key-only part of the agent service decision
("`ANTHROPIC_API_KEY` is read only from the process environment")

The agent service and the eval runner build their Anthropic client without naming a
credential, so the SDK chooses one. `ANTHROPIC_API_KEY` is still used first when it is set.
With no key set, the client uses the profile that `ant auth login` saved on this machine
(`%APPDATA%\Anthropic\` on Windows, `~/.config/anthropic/` elsewhere). The SDK renews that
profile's short-lived token by itself. Startup fails only when neither exists, or when
the key is set but blank or still the `.env.example` placeholder. The SDK would send that
key as-is rather than look for a sign-in. The SDK minimum moves from 0.117 to 0.120, the
version these tests were written against.

**Why**: the Console key the agent used, `data-eng-2` (`sk-ant-usr-…`), expires in late
December 2026. The key before it expired in September. Each expiry means editing `.env`
and restarting the agent. A sign-in renews itself and keeps the secret out of the repo
folder.

**Alternatives**:
- **A non-expiring key**: no code change, but it is a long-lived secret in `.env`, and it
  still needs replacing whenever someone rotates it.
- **Run `ant` inside WSL as the Console suggests**: the agent runs on Windows Python, which
  looks in `%APPDATA%`, so it would never see a sign-in made in WSL's home folder.

**Revisit if**: the agent runs in a container or on a hosted server, for example the
hosted UI in D062. Those have no interactive sign-in. Give them an API key, or the SDK's
workload identity variables, through their own secret store.

## D067 — Jupyter and Superset are opt-in, and don't restart themselves
**Date**: 2026-12-20
**Status**: accepted (extends D051)

**Decision**:

1. **`jupyter-lab` moves to a `tools` Compose profile**, beside Superset's `serving`.
   `stack.ps1 up` and `make up` now start only the core: Postgres, MinIO, Trino, the Airflow
   webserver and scheduler, and the one-shot init containers. `stack.ps1 lab` (or
   `make lab`) starts Jupyter. `stack.ps1 superset` starts Superset as before.
2. **The opt-in services use `restart: "no"`**: `jupyter-lab`, `superset` and
   `superset-db`. The core keeps `restart: unless-stopped`, so D051's reboot recovery is
   unchanged.
3. **Stopping or reading logs names both profiles**: `stack.ps1 down`, `logs` and
   `status`, and the Makefile's `down`, `restart`, `ps`, `logs` and `clean`. Stopping the
   stack now stops Jupyter and Superset too (I44). `stack.ps1 restart` therefore comes
   back with the core only.

**Why**:

- **They ran days after their last use.** On 2026-12-20, `docker stats` showed Superset
  and its database holding ~320 MiB and Jupyter ~100 MiB, all up for five days. Superset
  had been started once. `unless-stopped` then brought it back after every Docker restart,
  so the "optional" profile gated only its first start.
- **Neither is on the data path.** The pipeline, dbt and the agent use only Trino, MinIO
  and Postgres. Jupyter shares the Airflow image, so making it opt-in costs no build.
- **The saving is small but free**: about 420 MiB of the stack's ~7.7 GiB. No service
  behaves differently once started; only when it starts changes.

**Consequence**: `stack.ps1 down -Volumes` now also deletes `superset-metadata-data`
(Superset users and unexported UI edits). Before, Superset was still running, so the
volume was skipped by accident. That matches what `-Volumes` says it does, "delete local
data". The bootstrap rebuilds the managed dashboard.

**Alternatives considered**:

- **Keep `unless-stopped` on the opt-in services and rely on `down`**: a stack that is
  never `down`'d, D051's normal reboot path, would still restart Superset forever.
- **Make the Airflow webserver opt-in** (~820 MiB): a bigger saving, but its UI is how
  runs are watched, so it is part of the normal loop.
- **Cap Trino's memory**: the biggest consumer by far, at 4.6 GiB with `-Xmx1G`, so most
  of it is outside the Java heap. A cap needs measuring what dbt and the agent actually
  need first. Left for its own change.

**Revisit if**: Jupyter or Superset becomes part of the daily loop, or a Trino memory
change makes this saving irrelevant.

## D068 — Market separates the latest day from what the window changes; commentary waits for a click
**Date**: 2026-12-21
**Status**: accepted (amends D052, D061 and D065)

**Decision**:

1. **Two sections.** *Latest day* holds market cap, 24h volume, stablecoin share, market
   share and volume leaders. *Change over time* holds the window picker and everything it
   changes: market cap change, prices up and down, the trend and price change by coin. It
   sits on one tinted sheet. In the All coins table, the one column that follows the window
   has the same tint. Changing the window dims and redraws that section, not the latest day.
2. **The picker is pinned only inside its own section**, on wide screens. D065 pinned a
   page-wide toolbar. Find coin now scrolls away with the page title.
3. **Market cap change compares the same coins on both dates**, from the first day with
   data in the window. `market_trend_sql` returns `same_coins_latest_cap_usd`, the latest
   cap of the coins that reported on each date. The tile names the count when it is short
   ("same 19 coins"). The written overview's facts use the same rule (I45).
4. **The full/partial coverage strip is gone from the trend.** The count of coins stays in
   the hover readout and in the chart's table. Days with no data are still shaded.
5. **No commentary is written until the reader clicks**, for any window. A saved one still
   shows by itself.
6. **Volume leaders draws the top 8.** The chart's table has every coin.

**Why**:

- **The picker looked like it governed the page, and it didn't.** It sat in the page
  toolbar, above market share and volume leaders, which never change with it. Window and
  latest-day panels alternated down the page, so the reader had to work out from the labels
  what a click had changed. Position now answers that.
- **The strip drew attention to almost nothing.** On 2026-12-21 the 60-day view had 47 of 60
  days marked partial, and every one of them was a single coin short.
- **The first automatic model call came before anyone knew the commentary was wanted.** With
  a dead sign-in it also put an error on every visit (I46).

**Alternatives considered**:

- **Keep one toolbar and badge each panel with its period**: more labels on a page whose
  problem was having to read labels.
- **A feature flag for commentary**: a setting to maintain for something one button does.
- **Drop days with a missing coin**: would remove most of the 60- and 180-day line.

**Revisit if**: a latest-day panel gains a trend of its own, or commentary turns out to be
opened every day and is worth writing ahead of time again.

## D069 — The coin panel has its own period, separate from the page's window
**Date**: 2026-12-21
**Status**: accepted (amends D059)

**Decision**: The coin panel has a 14 / 60 / 180-day picker above its price chart. It opens on
the page's window (14 days when the page shows 1 day), and changing it affects that panel only.
The change since the period's first price, the low and the high sit with the chart in one tinted
block, as in *Change over time* (D068). The price at the top of the panel now shows the 1-day
change, which no picker affects. The period isn't kept in the URL.

**Why**:

- To see one coin over a longer period, the reader had to close the panel, change the page's
  window and find the coin again.
- Changing the page behind an open panel would repeat the problem D068 fixed: a control whose
  effect is out of sight.
- `GET /v1/views/coin` already took a window, so this needed no new query, endpoint or table.

**Alternatives considered**:

- **Add a 30-day period**: the service accepts a fixed list of windows. One period in the panel
  that the page doesn't have wasn't worth widening it.
- **Let the panel change the page's window**: see above.

**Revisit if**: readers want to share a link to a coin at a particular period.

## D070 — `fast` and the market commentary move to Claude Sonnet 5.5
**Date**: 2026-12-21
**Status**: accepted, eval not yet rerun (amends D042 and D061)

**Decision**: `FAST_MODEL_ID` is now `claude-sonnet-5-5`. That covers Ask's `fast` profile and the
Market commentary. Low effort, the 4,096-token cap and the prompts are unchanged. `thorough`
stays on `claude-opus-5`.

**Why**:

- It succeeds Sonnet 5 at the same input and output prices.
- The request already fits it: adaptive thinking, structured output, no forced tool calls, no
  replayed conversation. Only the model ID changed.

**What this does to the numbers**: every `fast` result under `ai_agent/eval/reports/` was measured
on Sonnet 5 and does not describe this model. Effort levels are recalibrated in 5.5, so `low`
may think more or less than before. Commentary saved by Sonnet 5 isn't reused, because its
cache key includes the model.

**Alternatives considered**:

- **Wait for an eval run first**: it costs money, so it is a separate choice. The model is one
  constant to put back.
- **Move `thorough` to Opus 5.5 too**: not asked for, and it would need its own eval.

**Revisit if**: an eval run shows `fast` doing worse than its Sonnet 5 results, or answers start
stopping at the token cap.

> The two parallel branches both recorded D073. Use **D073 grounding** for numerical verification and **D073 UI** for browser storage. Both original entries are preserved below.

## D071 — Allow a second exact reference for open-ended rank comparisons

**2026-12-21** · Accepted for grader-v5 and golden set `2026-12-21.3` (I51).

**Decision** — Keep exact row matching by default. The open-ended 45-day case can
also accept a complete leaderboard. Execute both reference queries through MCP and
verify that the full board yields the same extremes, including ties. Require all the
leaderboard's dates, identities, ranks and signed moves, and a mention of every
extreme by name or unique symbol. Only this case opts in. The agent is unchanged.

**Why** — The user accepted either the winners alone or the complete comparison.
Matching a subset of the returned rows would let duplicates, invented supporting data
and arbitrary omissions through. A fixed row cap would also assume the same coins are
tracked on every date. The second reference measures coverage at query time.

**Alternatives** — Accepting any superset loses the guarantees above. Changing the
question to demand only the winners removes the original planning regression case.

**Revisit if** — More cases need other result shapes, or claim-level grading can verify
the direction and counts in prose. The current mention check establishes presence only.

## D072 — Build numerical Ask answers from the final query result

**2026-12-23** · Accepted for `agent-loop-v6` and `grader-v6` (I51).

**Decision** — Give ANSWER a deterministic summary. Keep that exact text or a
headline with no detected quantities. Replace other numerical prose with the summary
and remove numerical model caveats. Preserve system disclosures and evidence.
Score the delivered answer separately from the SQL result. Record draft corrections
as an advisory so a successful fallback remains visible.

**Why** — Three drafts counted seven, six and five unchanged ranks over the same
nineteen rows. All three numbers occur in the rank columns. Only six rows have equal
prior and current ranks. For recognized rank comparisons, compute every signed
move from the pair of ranks and retain every tied extreme. Limit the claim to
the coins shown. If the dates, names or ranks are ambiguous, avoid inferring
winners. A truncated result gets a disclosure and the displayed row count.

**Alternatives** — Matching numbers anywhere in the rows permits the wrong count,
entity or sign. Prompt instructions alone leave the original failure possible.
Another model call adds cost and has no independent ground truth.

**Revisit if** — Correct paraphrases trigger frequent replacements or generic table
summaries obscure the answer. Add tested renderers for those shapes. The detector
covers digits and common English quantities. Qualitative errors and unrecognized
wording remain possible. The runtime and grader share a renderer, so regression tests
must assert expected text against independently counted fixtures.

## D073 — Verify numerical relationships and report each fallback action

**2026-12-23** · Supersedes D072's exact-wording requirement for supported claims
in `agent-loop-v7` and `grader-v7` (I52, I53).

**Decision** — Accept a numerical paraphrase only when all its clauses match
supported evidence. Bind the coin to its movement, direction, dates and optional
rank endpoints. Verify ties and unchanged counts from the rows. When both rank
columns are absent, allow explicit signed changes but never infer endpoints.
Check two-decimal USD comparisons against the unrounded prices. Preserve
supported date coverage and SQL limit caveats independently. Keep the verified
summary as the fallback.

**Why** — All 15 blind drafts had correct numbers. Exact matching replaced all
15, including three useful answers that became row counts. The single advisory
also hid the difference between rewriting the main answer and dropping a caveat.
The reports now count these actions separately. Two fixed-date counting questions
measure the specific mistake behind I51 even if the loop repairs the draft.

**Alternatives** — A list of permitted numbers accepts swapped names or signs.
An extra judge adds cost without supplying independent evidence. A bounded set
of supported phrases lets us test wrong relationships by changing one fact at a time.

**Revisit if** — Other query shapes or wording account for frequent correct drafts
being replaced. The grammar covers a subset of English. The SQL result still
needs a separate business check, especially when the query omits rows.

## D073 — Answers are saved in the browser, and the question box sits above them
**Date**: 2026-12-23
**Status**: accepted (amends D049)

D071 and D072 are used on `feat/answer-grounding`.

**Decision**: Ask saves its newest 20 answers in this browser's `localStorage` and lists them,
collapsed, after a reload. The question box is now above the answers, newest first. Cancel stops
the page waiting for an answer. Outages and cancelled questions aren't saved.

**Why**:

- Each answer costs a model call, and a reload threw it away.
- With saved answers above it, the box would open far down the page.
- `localStorage` needs no store, endpoint or cleanup job.

**What it doesn't do**: Cancel can't stop work the service has already started, and the page says
so. Saved figures are from the day they were asked, so each one shows its date.

**Alternatives considered**:

- **Save on the server**: works across browsers, but needs a store and a retention rule for one
  local user.
- **Make Cancel stop the agent too**: needs changes to the agent loop, which was being changed on
  another branch at the time.

**Revisit if**: the page is hosted for other people, or a cancelled question's cost matters.

## D074 — Put Evidence between the answer and its results

**2026-12-23** · Applies to fresh and saved Ask replies.

Keep the answer and any truncation warning visible. Show row and caveat
counts before a reader scrolls through a long table. Open Evidence to see
caveats first, followed by checks, SQL and request details. Keep the original
multi-row values in their own disclosure so the formatted table only appears
once by default.

Putting Evidence below the table made it easy to miss limitations. Expanding
every detail by default pushed the results off screen. Revisit if readers
regularly overlook a caveat that changes the interpretation of an answer.

## D076 — Keep demo answers reproducible from local Gold and recorded sessions

**2026-12-23** · Extends D062. Use DuckDB to read a local copy of a single
tested Gold export. Keep the original pipeline as the only producer of Gold.
The five approved tables fit in memory. Load them before disabling external
access so the current snapshot stays usable if the source files change.

Bundle two price studies and five curated recordings with the UI. Show which
examples were calculated and which came from Ask or an evaluation. An example
can then be opened repeatedly without spending tokens or changing dates.

A second pipeline would duplicate the business logic. Pointing a public chat
at the local reader would bypass the current Trino checks. Revisit the query
boundary and authentication before offering live questions on a hosted demo.

## D077 — Pair a daily price line with its matching volume

**2026-12-23** · Extends D057 and D076. When a validated Ask line uses
`price_usd` or `price`, show visible `volume_usd_24hr` from the same rows
as bars below the line. Both names can share an asset prefix. Require a
price on each row and finite nonnegative volume wherever present. Keep
missing volume separate from zero. Demo uses the same chart with a fixed
45-day Bitcoin query.

The two scales differ by orders of magnitude. Aligning the dates and
sharing a readout keeps them comparable without changing the model
contract or guessing from question wording. Revisit if another pairing
needs explicit series selection. D032 still applies to historical gaps.

## D078 — Give the public demo a separate static page

**2026-12-23** · Extend D076 with an examples-only build. Share the chart
and evidence code with the local Demo tab. Package a dedicated entry page
and an explicit list of assets. The normal UI starts service checks and
loads live clients even if a visitor lands directly on Demo. Hiding those
tabs would leave those dependencies in the public page.

Every visitor sees the same reviewed questions, dates, SQL and rows. There
is no login, access request, live inference or automatic publication.
Revisit once invited users need to submit questions and we have a way to
bound their access, usage and cost.

## D079 — Figures lead an answer; Ask is a query page, not a chat

**2026-12-23** · Amends the look of D049 and D073. Keeps D074's order. (D078 is on the public demo
branch.)

Ask had drifted into a chat app: a rounded composer, suggestion cards that became pills, and a
striped card per reply. Every price and percentage was set like the words around it. Now the
question is the heading of its result, and the figures stand out:

- A one-row answer shows up to four values as large figures, taken from the **returned row**, not
  from the answer text. A starting or prior value never leads.
- Inside a sentence, prices, percentages and signed rank moves are heavier and stay on one line.
  They turn blue or red only when a sign, or a word right before them such as "down", gives the
  direction. The words of the answer are never changed.
- SQL is laid out by clause in Ask and Demo. Only whitespace changes, and **Copy query** copies
  that layout.
- One bundled font, Archivo (OFL, 90 KB, Latin only), replaces the system fonts. Its narrow cut
  suits figures. The page still makes no outside requests.

**Alternatives considered**:

- **System fonts**: nothing to add, but large figures looked generic.
- **Have the model mark up its own figures**: changes the checked answer contract for a display
  concern.
- **A SQL formatting library**: a dependency and a build step for about 100 lines of layout.

**Revisit if**: answers use wording that colors a figure the wrong way, or figures in another
script or currency are needed.

## D080 — A grey page behind white surfaces

**2026-12-24** · Amends the look of D079.

D079 removed boxes and shadows and left white panels on a white page. Market still held together
through its charts and tinted section, but Demo and Ask read as loose text. Now the page is grey
(`#e7ecf3`) and content sits on white, bordered surfaces, still without shadows.

The blue band marks the question in Ask, the question and answer in Demo, and what the window
picker controls in Market. A Demo example has three parts: the answer, the chart or rows it rests
on, and the query.

**Alternatives considered**: darker borders on a white page, which adds lines without separating
page from content; shadows, which D079 removed on purpose.

**Revisit if**: a page needs surfaces nested more than one level deep.

## D081 — Call the interface Market Trace and tell one story

**2026-12-24** · Extends D076, D078 and D080. Replaces the About layout from D073.

The local app and the standalone page now share the name **Market Trace**. "Crypto lakehouse" stays
as the description of the architecture. The word "crypto" sits beside the name, in the public title
and the Explore heading, not in it. The repository, `#demo` links, example IDs and saved-answer
storage key keep their names, so existing links and history still work.

- **Explore** (was Demo) opens on Bitcoin and leads with large figures computed from the bundled
  rows. The counting example shows 7 of 19 or 6 of 19 above the recorded answer, which is unchanged.
- **The story** sets breaks in commits against missing days: 96 and 87, then 107 and 1. Both pages
  carry the same text, and a test fails if they differ. A shared script would avoid the copy, but
  the text would then need JavaScript to appear.
- **The public package** now includes one folder, `fonts/`. The builder still refuses any file or
  folder it doesn't list. The page's security policy allows fonts from its own site only.
- **Market** states full coverage once. Counts return beside the figures as soon as a coin is missing.

**Alternatives considered**: "crypto" in the name, which is clearer on its own but reads like a coin
product; a logo, which added nothing the name didn't.

**Revisit if**: visitors can't tell from the name and heading what the page is about.

## D082 — Offer a tour of the real page, and let one file remember the answer

**2026-12-24** · Extends D078 and D081.

First-time visitors get a one-line invitation under the header. Nothing moves until they accept.
The tour then points at the real controls: four steps on the standalone page, five in the local app,
one per tab. A **Tour** button in the header replays it.

- **One engine, two step lists.** `ui/tour.js` places the callout and knows nothing about views or
  storage. Each step looks up its target every frame, so a slow view, a redrawn chart or a turned
  phone needs no special handling.
- **No trace in the address.** The local tour switches tabs without changing the hash. Back, reload
  and copied links never contain a tour step. Finishing puts the starting view, scroll position and
  open sections back. Going elsewhere ends the tour and keeps the visitor's choice.
- **No paid calls.** Steps open tabs and point. They never send a question or write commentary.
- **An exception to "the public page stores nothing".** It now saves one value, `1`, under
  `market-trace.tour.public.v1`, so the invitation doesn't return on every visit. Only
  `ai_agent/public/tour-memory.js` may touch browser storage. The package test checks its key, value
  and calls, and still rejects storage in every other file.

**Alternatives considered**: a tour library, which is a dependency for about 300 lines; a welcome
screen or video, which shows a copy of the page and goes stale; asking on every visit, which avoids
storage but nags returning visitors.

**Revisit if**: the steps no longer fit in about 30 seconds, or visitors skip the tour and still
can't find the SQL.

---

## D083 — Give the tour a card and dim the page around what it explains

**2026-12-24** · Extends D082, which still governs steps, storage and the address.

The first tour callout was a plain bordered box, on a page made of bordered boxes. It is now a card
with a coloured header, an icon and step count, a close button, progress dots, then Back and Next. The
look follows an onboarding card I already liked.

- **Still a tour of the real page.** A centred card would only describe the app. This one stays
  beside the control, and the page dims around it.
- **Everything the step mentions stays lit.** The count and its two dates, or the SQL and "Show table",
  share one lit box. It stops at the pinned header.
- **The dimming is only a shadow.** Clicks pass through, so a visitor can still switch dates or
  examples during the tour. That is why the card isn't a modal dialog.
- **Arrow keys change steps only while focus is in the card.** Charts and the question box need their
  own arrow keys.

**Cost**: the card is about 70px taller. On short phones the dots are hidden, because the
card otherwise covered the volume dash that the step describes.

**Revisit if**: visitors read the dimmed page as disabled.

---

## D084 — Show the whole tool in the public demo, from saved copies

**2026-12-24** · Supersedes D078's examples-only scope. Its other rules stand: a separate entry page,
an explicit list of files, no login, no live calls and no automatic publishing. Also replaces the
four public tour steps in D082.

The public page only had saved examples. A visitor could not tell that the project has a Market page
or an Ask page, and the tour never mentioned them. It now has four tabs: Explore, Market, Ask and a
short About. Data health and the detailed About sections stay local.

- **Market is the real page on a dated copy.** `market.js` gets its data from `market-source.js`. Each
  app has its own file with that name: one asks the service, the other reads
  `market-snapshot.json` (about 160 KB, 20 coins, 180 days). Commentary is left out because the service
  writes it on request.
- **Ask replays four recorded answers.** They are the local page's starter questions, each asked once in
  Fast mode and drawn by the same code (`answer.js`). A list of questions replaces the box, because a box
  that can't be typed in looks broken.
- **Recordings are kept word for word.** Some use the plain fallback sentence from D072, such as "The
  table shows 5 rows." To improve one, improve the agent and record it again.
- **Identifiers stay out.** The capture drops request and model IDs, and the build rejects unknown fields.

**Alternatives considered**: live questions, which need a host, sign-in and spending limits (D062 is the
first step); screenshots of the other tabs, which can't be explored; a second copy of the Market code,
which would drift.

**Revisit if**: a hosted agent exists with limits on access, use and cost.

---

## D085 — Write a real sentence for the result shapes Ask returns most

**2026-12-24** · Extends D072. Accepted for `agent-loop-v9` and `grader-v9` (I58).

When a draft can't be verified, Ask shows a summary computed from the rows. For most multi-row
results that was "The table shows 5 rows." `summaries.py` now covers three more shapes: one coin's
prices over time, coins listed by market cap rank, and rank changes over a stated number of days.
One-row answers name the coin and date first and use rounded, labeled values.

- **The check on drafts is unchanged.** It accepts the same wording as before.
- **Doubt means the generic sentence.** Repeated dates, a missing price, a previous price that disagrees
  with the day before, or a rank column with an unclear sign all fall back.
- **Rounding keeps what matters.** Prices from $1 to $10 keep up to four decimals and smaller ones four
  significant digits, so a stablecoin at $1.0002 doesn't read as $1.00. Evidence keeps the exact values.
- **Units come from column names**, because the model renames columns between runs.

**Alternatives considered**: accepting more of the model's wording, which would have needed a rule for
every phrasing and might have let a wrong count through (I58); asking the model to try again, which costs
another call and has no independent check.

**Revisit if**: a common question still ends in "The table shows N rows." Add a tested sentence for it.

---

## D086 — Compare price changes over a shared window

**2026-12-26** · Extends D085 for `agent-loop-v10` and `grader-v10` (I59).

When Ask replaces an unsupported draft, it can now name the largest and smallest drops
or gains among the coins shown. Each row must cover the same dates and its percentage
must agree with the two USD prices. Mixed directions and tied extremes keep the generic
fallback. This avoids treating a limited result as a ranking of the entire market.

The grader reconstructs the same sentence from the rows. A new model call would cost
money and still need verification. Revisit when other column names or ties recur.

## D087 — Offer Data health at the end of the local tour

**2026-12-26** · Revises the story in D081 and the local steps in D082.

Most visitors can finish after Ask, Explore, Market and About. Anyone interested in
coverage can extend the tour by two steps. A choice on the card works on every visit
without a feature flag, user roles or another saved preference. The public demo has
no Data health tab and keeps its own tour.

About now pairs the project's learning goal with a comparison readers can repeat in
Explore. The detailed collection history stays in the project journal. Revisit if
visitors need different access to the data itself.

## D088 — Soften the surfaces, and let each figure carry its context

**2026-12-26** · Amends the look of D079 and D080. Their other rules stand: a grey page, white
surfaces, no shadows, one font.

With 4 to 6px corners everywhere, the interface looked hard and boxy, and three places used their space
badly.

- **Corners step down with size.** Sheets are 14px, controls 9px and small marks 6px, set as variables in
  `styles.css`. The question box (18px) and Market's tinted section (20px) are the two larger exceptions.
- **Ask is one box.** Text, the Fast/Thorough switch and the Ask button share a surface, with examples as
  chips under it. This reverses D079's plain query bar, which looked unfinished. Answers are still
  results headed by their question, not chat bubbles.
- **Explore shows a price journey.** The start and end prices are the same size, joined by a line that
  carries the change. The old header set the change at 48px, then repeated all three figures in the
  sentence. Computed sentences now add something new, such as the peak volume or the range. Recorded
  answers keep their exact words.
- **Latest day explains its totals.** Under each figure, a bar and one line: coins up and down with the
  day's price move, volume against its 7-snapshot average, and which coins make up the stablecoins.
  They use the rows Market already loads.

The day's price move works back each coin's previous cap from its price change, so it leaves out changes
in supply. It is worded as "Prices", not "Market cap". A coin with no previous day is left out, and the
line then gives the count.

**Alternatives considered**: equal tiles or a large sentence in Explore, which were mocked up and not
chosen; polishing the old Ask bar in place; small trend lines in the Latest day figures, which would
need a window in the one section that has none (D068).

**Revisit if**: the average tick or the up and down bar needs explaining to a new reader.

---

## D089 — Two views of one saved demo

**2026-12-26** · Extends D084 and revises D087 for the standalone demo. D088 is
reserved for the interface work on `feat/softer-interface`.

The default link opens the charts and recorded answers. The `?view=technical`
link also shows SQL, checks, data coverage and the pipeline explanation. Both
views show the dates and preserve missing readings in charts. The technical
coverage counts come from the saved Market trends, so they describe exactly
what a visitor can inspect without connecting to the local service.

Two builds would let the data drift. A saved browser preference would make a
shared link unpredictable. Keep one static package and let the link choose the
presentation. Anyone with access can inspect the four JSON files. The host
controls access to the entire package. Revisit if different audiences need
different permissions or live questions.

---

## D090 — Live questions on the hosted site, read from S3

**2026-12-26** · Supersedes the "no live calls" rule in D078 and D084, and the saved Market copy in
D084. Carries out the S3 plan in D062. Extends D089.

Ask is the main feature, and the hosted site could only replay it. Anyone with the link can now ask
a question. Recorded answers come first, and the box opens when a visitor chooses to try it.

| Approach | Trade-off |
|---|---|
| **Run Ask inside the Vercel site, reading Gold from S3 (picked)** | Works with the PC off and adds no hosting cost. Needs a second query engine and proof that it agrees with Trino |
| Tunnel from the site to the PC | Least new code. Fails whenever the PC is off and opens a path into it |
| Rent a server for the whole stack | Closest to local. About €21 a month plus upkeep |

- **One agent, two engines.** The hosted service uses the same `AgentLoop`, prompts, SQL validator,
  allow-list and answer checks. Only the tools differ: DuckDB in memory instead of the MCP server and
  Trino. The model still writes Trino SQL, which is validated first and then translated.
- **Checked against Trino.** 271 saved queries ran on both engines over the same data. 269 returned the
  same rows and both engines rejected the other two. A separate probe of functions the saved queries
  don't use found quiet differences, which were fixed or listed in the
  [comparison](superpowers/plans/2026-12-26-engine-comparison.md).
- **Freshness is stated, not promised.** Ask and Market show "Data as of" with the date of the newest
  upload. The PC uploads it, so a week with the PC off means week-old data.
- **Simple limits.** A $5 monthly cap on a separate model workspace is the hard ceiling, about 170
  questions. A firewall rule allows 10 questions per address in 10 minutes. Questions are Fast only and
  up to 300 characters. No accounts or sessions, because the site isn't promoted.
- **Little is logged.** Each question logs its outcome, time and token counts, never its text or SQL.
- **The one-day example is gone.** The "One day makes a difference" panel and its Explore example
  (D087) explained a detail before a visitor knew what the project was. About now tells how the project
  started and why the data has a gap.

**Alternatives considered**: an access code for Ask, which adds a step for the few people who visit;
keeping live Ask local and only recording more answers, which still doesn't show that it works.

**Revisit if**: the site is promoted, the cap is reached often, or a hosted answer differs from the local
one for the same data and SQL.

## D091 — Say when a date has no data, and compare the ends of a period

**2026-12-26** · Extends D085 and D090 for `agent-loop-v11` (I63).

- **Dates without data get an explanation.** On the hosted site, when a query returns nothing and names
  dates Gold has no rows for, Ask says so and gives the nearest days with data. Code reads the dates
  from the SQL, so the model can't get them wrong. It also skips the second paid draft, which couldn't
  have found the day either. An empty result on a covered date still goes back to the agent.
- **A change over a period compares its two ends.** The draft prompt now says so, with 7 days for a week
  and 30 for "lately", and names the columns the summary sentence can read.
- **Mixed directions get a sentence.** One coin rising while another falls used to give only a row count.

**Alternatives considered**: a larger Fast query budget, which pays for another attempt that finds the
same gap; doing the same for local Ask, whose tools would need another Trino query for each empty result.

**Revisit if**: people mean something else by "lately", or the evaluation set scores lower on v11.
The evaluation set has not been run on v11 yet.

## D092 — One Ask page, and no Explore tab

**2026-12-27** · Extends D090. Supersedes Explore from D081 to D089, including "Copy example link".

Once Ask was live, Explore looked like a second, older version of the same thing.

| Option | Trade-off |
|---|---|
| **One Ask page: question box, example cards, one answer (picked)** | Shows that a visitor can ask and what they get back. Needs new cards |
| Examples first, box below | Explains before asking, but six cards push the box off a phone's first screen |
| Rerun the examples on new data | Always current, but needs another endpoint. An introduction can be old if it says so |
| Remove Explore only | Quickest, but leaves the box under a long answer |

- **Every answer says what it is.** "Example, recorded Dec 24, 2026" or "Live answer, data as of
  Dec 27, 2026", above the question.
- **Card pictures come from the recorded rows,** so a picture can't disagree with its answer. Opening a
  card never calls the model.
- **A card appears once its answer is recorded.** Ethereum vs Bitcoin and Biggest drops are new
  questions, so the page can open without them.
- **All examples are real Ask answers.** Explore's three calculated price charts are gone, with their
  generator. Old `#demo` links open Ask.
- **One-day gains and drops get a sentence** with the largest move and its date (I64). The draft prompt
  names the columns that sentence reads: `agent-loop-v12`.

**Revisit if**: visitors open examples but never ask, or the evaluation set scores lower on v12. It has
not been run on v11 or v12 yet.

## D093 — Save visitors' questions and answers

**2026-12-27** · Extends D090. Supersedes its "Little is logged" rule for saved questions; the Vercel
logs still hold no question text or SQL.

The site is open, and nobody could tell what people asked or which questions failed.

| Option | Trade-off |
|---|---|
| **One private file per question in the existing S3 bucket (picked)** | No new service, and the site's key can only add files. Needs a small command to read them |
| Write the text to the Vercel logs | No setup, but logs are kept for a short time and are awkward to review |
| A hosted database | Easy to query. Another service to run for a few questions a week |

- **What is saved:** the question, outcome, answer with its rows, SQL, data date, Gold upload, prompt
  version, model, time and tokens. Failed and declined questions are saved too, because they teach the most.
- **What isn't:** IP address, browser, cookies or any visitor ID. The question itself can still contain
  personal details, so the page says questions are saved and asks people not to include any.
- **Deleted after 180 days** by an S3 lifecycle rule. The local download is replaced each time, so
  deleted questions leave the PC too.
- **An answer matters more than its record.** Saving gets one try and at most 3 seconds, before the
  reply, because Vercel may stop the function after it. If it fails, only the error type is logged.
- **Saved answers aren't test cases yet.** Each needs a checked reference answer before it joins the
  evaluation set, and an example is recorded again rather than copied.

**Alternatives considered**: saving only failures, which hides what people like to ask; asking for consent
on each question, which is a lot for a site that saves nothing about the person.

**Revisit if**: the site is promoted, people type personal details, or reading the files by hand gets slow.

## D094 — Ask uses Market's stablecoin list

**2026-12-28** · Extends D060 and D085.

The first question saved from the live site asked how the stablecoin share had changed over 60 days. Ask
declined, correctly: Gold has no asset type. But Market already showed that share from a reviewed list.

| Option | Trade-off |
|---|---|
| **Give the model Market's list of five coin IDs (picked)** | A small change. A test keeps the Python and JavaScript copies the same |
| Add an asset type to Gold | One source for everything, but it touches Spark, dbt, the export and the allow-list |

- **The rule names the coin IDs and forbids adding to them.** "The market" means the tracked coins that day,
  about 20, never all of crypto. Prompt `agent-loop-v13`.
- **The sentence is written by code** from the share on the first and last dates, with the high and low. It
  always says that coins entering or leaving the tracked list also move the share: USDe was tracked on 32 days.

**Revisit if**: a second category is needed, such as wrapped or staked coins. Then it belongs in Gold.

## D095 — Example cards show their answer, and About shows the system

**2026-12-28** · Changes the look of D092's cards and replaces the About story.

- **Cards.** The old pictures were unlabelled blue bars, so Ethereum vs Bitcoin was two blocks. Each card is now
  a question with a small answer: up to four named coins with values, or a line with its result. Values
  still come only from the recorded rows. Labels also let a gain and a drop share one picture.
- **The stablecoin question replaces Solana averages.** Its card appears once an answer is recorded.
- **About.** The story of a laptop being switched off was too small to be technical and too detailed to be a
  summary. About now has a one-line summary, the architecture in three lanes, four lessons, and why a
  learning project uses more tools than 20 coins need. The longer story stays in `journey.md`.
- **The lessons come from this repo's incidents:** I2 and D032 (backfill cost), I10 and I11 (a fake flat day), I29 and D051
  (a range with a hole) and I23 (crashes scored as refusals). They replace three headline figures, which told a
  technical reader little.
- **The architecture picture is one line with stops,** like the trace in the name, and leads with the tools. A first
  version used boxes, which looked generic. It is plain lists styled with CSS, so it turns vertical on a phone and
  reads in order with a screen reader. The local app shows the same section.
- **Both pages now say they cover the 20 largest coins.**

**Revisit if**: the capture limit changes from 20, or the public site stops using DuckDB. Both are named in the text.

## D096 — Separate market questions from evaluation examples

**2026-12-28** · Extends D095 and changes D089 for recorded answers. Show collapsed
evidence on saved examples in both views. Their SQL and rows already ship together.
Live SQL stays in the technical view. The Bitcoin card and its summary use the same
date-sorted prices, with return computed before rounding.

Keep the historical counts and hourly refusal in About. Adding them to the deck
would mix fixed evaluation cases with periodically refreshed successful answers.
The counts come from the archived demo at 834bbdb. The refusal quotes the
`refuse-hourly-grain` trial in `v4-dev-fast.json`. Revisit if evaluations become
part of the recording workflow.

## D097 — Keep missing days visible and measure the wait for storage

**2026-12-29** · Extends D093 and D095. The cards reuse the full chart’s daily
runs and calendar scale. A break and a short label keep missing days visible
without adding another axis. Each card shows when the answer was recorded.
The technical switch changes the current view in place to preserve a live answer.

Use the request start for the private object key. Record processing time in the
object, then record the observed wait and total handler time in the service log.
A second write to store the first write’s duration would add cost and latency.
Revisit if operators need a per-request timing join or the hosting platform
provides a durable asynchronous write queue.

---

## D098 — Local services accept connections from this computer only

**2026-12-29** · Closes item 6 of `project-assessment.md`. Extends D013.

Docker published every service to the whole network, including Trino, which has no login.

| Option | Trade-off |
|---|---|
| **Bind each port to `127.0.0.1` and `[::1]` (picked)** | Nothing to set up. Needs IPv6 loopback, which Windows and Docker Desktop have |
| Bind `127.0.0.1` only | Simpler, but each `localhost` connection from Python on Windows took 2.09 s in a test |
| Rely on the Windows firewall | Depends on settings outside the repository |

JupyterLab no longer has a default token. `stack.ps1 lab` writes a random one to `.env` when it is
empty. Compose passes it through the environment, because an empty `--ServerApp.token` turns the login
off while an empty `JUPYTER_TOKEN` makes Jupyter generate its own.

**Revisit if**: another device has to reach the stack. Put a login in front of it first.

## D099 — Keep generated launcher secrets in the environment file

**2026-12-30** · Extends D098. Compose reads the project’s `.env` file. Setting
the same value in the calling shell gave a generated secret precedence over
later edits to the file (I69). The launcher now writes only the file and
continues to respect explicit shell overrides for Jupyter and Superset.

JupyterLab uses its default origin checks. The notebook workflow opens the
server directly, so it does not need a wildcard origin. Revisit if a separate
frontend needs access and can name its exact origin.
