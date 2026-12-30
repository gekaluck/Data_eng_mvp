# Runbook

## Purpose

This runbook documents the normal operating paths for the local CoinCap lakehouse and the first checks to run when something looks wrong.

## Main DAGs

Regular flow:

- `coincap_regular_orchestrator`
- `silver_coincap_assets`
- `gold_coincap_assets`
- `gold_dbt_coincap_assets`
- `gold_dbt_coincap_tests`

That is the whole inventory. Five DAGs were retired on 2026-12-13 (D050): `hello_world`,
the laptop CoinCap fetch `bronze_coincap_assets`, the standalone `bronze_capture_sync`,
and both history backfills. Their code is in git history before that date.

## Starting Up After Time Away

```powershell
.\scripts\stack.ps1 up -Wait
```

That is the whole procedure (D051). Once the scheduler has parsed the current DAG files, it
starts one orchestrator run. The run syncs every capture Bronze lacks and retries every
captured date Silver or either Gold table is missing. `-Wait` follows the run to the end and
then prints per-layer coverage. Without `-Wait` the run continues in the background; check
it with:

```powershell
.\scripts\stack.ps1 coverage
```

`never captured (permanent gaps)` in that report lists days the capture missed that
nobody rebuilt; no run can fill them. `never captured, repaired from history` lists missed
days rebuilt by hand from CoinCap history: 2026-10-11, a run GitHub dropped (I29, D056), and
2026-12-03, which drift carried the only daily run past (I35, D054). They are in every layer
at lower fidelity. The six-slot schedule now makes both causes rare (D053). A
layer missing dates while a run is going is normal.
If a layer is still missing dates after a run **finished**, see "The same date is retried
every hour" below.

Optional: with Docker Desktop's *Start Docker Desktop when you sign in* setting on, a
stack that was not `down`'d comes back by itself after a reboot (every core service has
`restart: unless-stopped`), and the hourly poll does the rest. Jupyter and Superset are
opt-in and stay down after a reboot (D067). Start them with `.\scripts\stack.ps1 lab` and
`.\scripts\stack.ps1 superset` when you need them. `-NoCatchUp` starts the stack
without triggering a run.

If `up` prints `Attaching to …` and then streams container logs without returning, that
checkout predates the I34 fix. The containers are fine, and the hourly poll catches up at
the next `:15`. Don't press Ctrl-C in that tab, which stops every container. Pull the fix,
or start a run now from another terminal in the repo root. `--since` is the UTC time the
stack started; the script waits until the scheduler has parsed the DAG after it (I31):

```powershell
docker compose exec -T airflow-scheduler python /opt/airflow/scripts/catch_up.py --since <UTC time you ran up, e.g. 2026-12-15T17:32:00Z> --wait
```

## Normal Daily Run

Use `coincap_regular_orchestrator`.

For scheduled runs:

- The orchestrator syncs whatever the cloud capture has landed since last time
- `plan_target_dates` adds every captured date a layer is missing (D051), then Silver, Spark
  Gold, dbt Gold and the dbt tests run over that list. Its log line
  `Processing N date(s): X newly synced, Y retried` says which were which
- A run with nothing new and nothing missing **skips** rather than reprocessing identical partitions
- After the laptop has been off, the first run is the catch-up — no special procedure

For a manual one-day rerun of the whole chain:

1. Trigger `coincap_regular_orchestrator`
2. Set `start_date` and `end_date` to the same `YYYY-MM-DD`, and `overwrite=true`
   (without `overwrite` the sync finds nothing to do and the run skips)
3. Monitor each downstream DAG run from the orchestrator graph and logs

Expect more than one date. Rewriting Silver for a date also rebuilds every captured date up
to 30 days after it, because their Gold changes and 14/30-day comparisons read it (D051,
I32). `plan_target_dates` logs them as `Rebuilt: ...`.

The orchestrator takes `start_date`/`end_date`, not `target_date` — it processes the
window the sync discovered rather than a single assumed day.

There is no "sync only" DAG any more (D050). The orchestrator's sync task is the only
path into Bronze, and it always hands what it copied to Silver and Gold.

## Manual One-Day Replay

Use this when the regular run already happened but one layer was wrong.

Bronze cannot be replayed. CoinCap's `/assets` returns only the live market, so a past
date cannot be fetched again. A day the capture never produced stays a gap (D032).

### Silver only

Trigger `silver_coincap_assets` with:

- `target_date=YYYY-MM-DD`

Important:

- Silver resolves the expected Bronze partition from `target_date`
- if you do not pass `target_date` on a manual run, the sensor may wait for the wrong partition

### Spark Gold only

Trigger `gold_coincap_assets` with:

- `target_date=YYYY-MM-DD` for a single date, **or**
- `start_date=YYYY-MM-DD` and `end_date=YYYY-MM-DD` to rebuild an inclusive range
  (each date is built in turn; per-date partition overwrite, so unrelated dates are
  untouched). Use this to rebuild a whole window in one run.
  Ranges over `MAX_GOLD_RANGE_DAYS` (366) are rejected as a safety guard.

### dbt Gold only

Trigger `gold_dbt_coincap_assets` with:

- `target_date=YYYY-MM-DD`

Then, if needed, trigger:

- `gold_dbt_coincap_tests`

with the same `target_date`.

## Backfill Procedure

There is none. The history backfill DAGs were retired (D050), following D032's decision
not to buy history back. Gaps in the record stay gaps.

Restoring a backfill means bringing `bronze_coincap_history_backfill`,
`silver_coincap_history_backfill` and their Spark scripts back from git history (before
2026-12-13). That spends CoinCap credits, so agree it with a human first (AGENTS.md). The
history tables they wrote (`silver.crypto.asset_market_cap_history`,
`total_market_cap_history`) and the dates already merged into `price_snapshots` are still
there.

### Repair a day the capture missed

Use this only for **one recent day** missing between two captured days, and only when
someone has decided the day is worth some CoinCap credits (D054). Wider gaps stay gaps
(D032). The script runs in the scheduler container, which has the CoinCap key and the
MinIO connection, and needs both neighbouring days in Bronze.

1. **Measure the cost on one coin.** Nothing is written, and every response is cached
   in the container under `/tmp/history-repair-<date>`, so the coin isn't fetched twice:

   ```powershell
   Get-Content scripts\repair_day_from_history.py | docker exec -i data_eng_mvp-airflow-scheduler-1 python - --date 2026-12-03 --coins bitcoin
   ```

   CoinCap's responses carry no credit count. Check usage on the CoinCap dashboard if it
   matters this month.
2. **Fetch the rest (dry run)**: the same command without `--coins`. That is two calls per
   coin, one every 20 s, so about 15 minutes. Each coin prints its repaired price next to
   its two neighbours' captured prices, and a price more than 35% from their mean stops
   the run. CoinCap still returned the occasional per-minute 429 at that spacing
   ("identical immediate retries will fail"). Wait a minute and run it again: cached
   coins aren't fetched again.
3. **Write it**: the same command with `--write`. It refuses to overwrite a Bronze day that
   exists.
4. **Process it by hand.** The orchestrator only retries dates it finds in the capture
   bucket, so it will never pick this day up. Trigger Silver for the day, then both Golds
   and the dbt tests for the day **and** every later date within 30 days. Their 1-day,
   7-day, 14-day and 30-day figures read it (I32):

   ```powershell
   docker exec data_eng_mvp-airflow-scheduler-1 airflow dags trigger silver_coincap_assets --conf '{\"dates\": \"2026-12-03\"}'
   # when Silver has succeeded, with DATES = 2026-12-03 plus each later captured date to +30 days:
   docker exec data_eng_mvp-airflow-scheduler-1 airflow dags trigger gold_coincap_assets --conf '{\"dates\": \"<DATES>\"}'
   docker exec data_eng_mvp-airflow-scheduler-1 airflow dags trigger gold_dbt_coincap_assets --conf '{\"dates\": \"<DATES>\"}'
   # when both Golds have succeeded:
   docker exec data_eng_mvp-airflow-scheduler-1 airflow dags trigger gold_dbt_coincap_tests --conf '{\"dates\": \"<DATES>\"}'
   ```

What a repaired day looks like: price and market cap are the 15-minute history points
nearest the instant halfway between the neighbouring captures. Volume, VWAP and the 24h
change are null. `scripts/audit_bronze_provenance.py` lists it as fetched late, which is
true; the null 24h change tells it apart from a mislabelled live fetch (I10).

## Key Validation Queries

### Silver date coverage

```sql
select snapshot_date, count(*)
from silver.crypto.price_snapshots
where snapshot_date between date '2026-03-20' and date '2026-04-02'
group by 1
order by 1;
```

### Gold row presence for one date

```sql
select count(*)
from gold.crypto.daily_snapshot
where snapshot_date = date '2026-04-02';
```

```sql
select count(*)
from gold.crypto_dbt.daily_snapshot
where snapshot_date = date '2026-04-02';
```

### Compare Spark Gold vs dbt Gold

```sql
with spark_old as (
    select *
    from gold.crypto.daily_snapshot
    where snapshot_date = date '2026-04-02'
),
dbt_new as (
    select *
    from gold.crypto_dbt.daily_snapshot
    where snapshot_date = date '2026-04-02'
)
select * from spark_old
except
select * from dbt_new

union all

select * from dbt_new
except
select * from spark_old;
```

## First Checks By Symptom

### The orchestrator keeps skipping

The sync found nothing new, which means no fresh snapshot reached the bucket. Check, in
order:

- the GitHub Actions "Daily CoinCap capture" workflow — is it still enabled? GitHub
  disables scheduled workflows after 60 days of repo inactivity
- its recent runs for failures (an expired CoinCap key, or IAM changes)
- whether the object for the expected UTC date actually exists in the capture bucket

A skip is the correct response to "nothing new", so the fault is upstream in the cloud
capture, not in the local stack.

### Bronze is current but Silver and Gold are weeks behind

Since D051 this fixes itself: the next orchestrator run retries every captured date a
layer is missing. `.\scripts\stack.ps1 coverage` shows what is missing where. If it
persists across finished runs, see "The same date is retried every hour". The checks
below are from before D051, when a date synced into Bronze but failed downstream was never
offered again (I29), and they still help with diagnosis. Check, in order:

- Find the newest date in each layer. A run's success flag doesn't show it:

  ```bash
  docker compose exec minio sh -c 'ls /data/bronze/crypto/assets/year=2026/month=11'
  ```

  ```sql
  select max(snapshot_date), count(distinct snapshot_date) from silver.crypto.price_snapshots;
  ```

- The orchestrator's `trigger_silver_assets` log, then the Silver run's `wait_for_bronze`
  log. A line like `Checking 108 Bronze partition(s) -> missing=2026-10-11` followed by
  `Sensor has timed out` means Silver was asked for a date Bronze does not have.
- Capture runs around the missing date (`gh run list --workflow=daily-capture.yml --limit 60`).
  A UTC day in which **no run started** is lost to `/assets`: GitHub dropped the schedule
  (I29) or drift carried every slot past it (I35). Compare start times, not run counts.
  Since D053 there are six slots a day, so this should take several dropped runs in a row.
  A single recent day can still be rebuilt at lower fidelity: see "Repair a day the
  capture missed" (D054).

To recover, run the window once. The sync re-copies it and hands Silver and both Golds
exactly the dates it found, gaps included:

```bash
docker compose exec airflow-scheduler airflow dags trigger coincap_regular_orchestrator \
  --conf '{"start_date": "2026-08-11", "end_date": "2026-11-26", "overwrite": true}'
```

This makes no CoinCap calls. A range given *directly* to `silver_coincap_assets` is still
treated as consecutive days, so for a window with a hole, pass `dates` (a comma-separated
list) to the downstream jobs instead of `start_date`/`end_date`.

### Every layer is exactly one day behind, and nothing failed

This was the symptom of a fixed orchestrator slot that GitHub's drift outran (I14, I20,
I30). Since D047 the orchestrator polls hourly at `:15`, so a capture is processed within
an hour of landing however late it ran. A day-behind lag now means the polls themselves
aren't happening or aren't seeing the file. Check, in order:

- Is the orchestrator running every hour? The grid should show a run per hour, mostly
  `skipped`. Hourly runs that are all `queued` mean one long run is holding
  `max_active_runs=1`, so look at that run instead.
- Did today's capture actually run and upload? `gh run list --workflow=daily-capture.yml --limit 10`.
  The day's first run logs `Uploaded ... day=DD`. Later runs that day log
  `already exists ... Skipping` (D053), so look at the earliest run started today.
- The orchestrator's `sync_captured_snapshots` log after the capture's completion time. It
  should list today's date. A skip *after* the upload means the sync is reading a
  different bucket or prefix than the capture writes.

A single catch-up run needs no arguments. The sync copies whatever Bronze lacks and hands
exactly those dates downstream.

### The orchestrator fails on `check_downstream_dags_ready`

A DAG it is about to trigger is paused or missing. The message names it. Unpause with:

```bash
docker compose exec airflow-scheduler airflow dags unpause gold_coincap_assets
```

This check exists because triggering a paused DAG does *not* fail — it queues a run the
scheduler never starts, and the orchestrator waits on it forever (I9). If the DAG is
reported as unknown rather than paused, look for a DAG import error instead.

### The sync fails with "the capture bucket is stale"

Files have stopped arriving in the capture bucket. The message gives the newest date it
found and how old it is. Check, in order:

- the GitHub Actions "Daily CoinCap capture" workflow — still enabled? GitHub disables
  scheduled workflows after 60 days of repo inactivity
- its recent runs, for an expired CoinCap key or an IAM change
- the bucket itself, for the expected UTC date

To re-sync an old date deliberately without tripping this, set `CAPTURE_MAX_AGE_DAYS=0`.

A stale bucket is a *failure* rather than a skip on purpose: a dead upstream and a quiet
one are otherwise indistinguishable from inside the sync (I1).

### A Gold coverage test fails

- `gold_covers_every_silver_date` — a Silver date never got built into one or both Golds.
  Rebuild that date (see "Spark Gold only" / "dbt Gold only" above).
- `gold_implementations_agree_per_date` — the two implementations disagree. Usually one of
  them was built by an older version of the model: changing a transform does not rebuild
  the partitions it already produced. Rebuild the listed dates in both engines.
- `daily_snapshot_no_stale_null_change` — a date was built before its predecessor landed in
  Silver, so its change is null and nothing recomputes it (I12). Rebuild the listed dates.
- `daily_snapshot_no_duplicate_fetch_dates` — two adjacent dates hold the same observation.
  This is a *data* defect, not a build one; see I10/I17 and the repair path below.

### A date shows 0.00% change for every coin

One API response was written under two date labels, so the day-over-day change is exactly
zero for all coins at once (I10, I11, I17). Twenty assets never all close exactly flat.

Confirm it, then repair the duplicate date from history:

```sql
select snapshot_date, count(*) filter (where price_usd = prev_price_usd) as unchanged, count(*) as coins
from gold.crypto.daily_snapshot group by 1 having count(*) = count(*) filter (where price_usd = prev_price_usd);
```

The repair path this entry used to describe, a one-day history backfill, was retired
(D050). With the cloud capture as the only Bronze writer, this defect is unlikely. Each
capture labels its file with its own fetch date, so a late capture shows up as a missing day,
not a duplicate. If it does happen, record it as an incident and decide between leaving
the bad date out of Gold and restoring the backfill from git history (see "Backfill
Procedure"). The second option spends credits and needs a human's agreement.

For dates written after 2026-07-31, check the cause directly rather than inferring it — the
Bronze provenance audit names the mislabelled date and how late its fetch was:

```bash
docker compose exec airflow-scheduler python /opt/airflow/scripts/audit_bronze_provenance.py
```

It reports how many dates it could check at all: objects older than that date carry no
provenance columns and are counted as unauditable, not as clean (D033). Exit code is 1 when
anything is flagged. `--max-lag-hours` loosens or tightens how late a fetch may be for its
partition date (default 36h: the cloud capture runs ~0.5h in, a scheduled local run ~24h).

### A task failed and you need to know why

Start with the task's **final error**, not the top of its log. Every Spark and dbt task
ends with one line per failed date and its cause (D048), for example:

```text
Silver transform failed for 2 of 14 date(s):
  2026-12-10: org.apache.iceberg.exceptions.ValidationException: Found conflicting files ...
  2026-12-12: timed out after 600s; RuntimeError: ...
```

- **The orchestrator failed.** Its `trigger_*` error only says the child DAG failed. The
  cause is in the child run: open it from the orchestrator's graph, or list it with
  `airflow dags list-runs -d silver_coincap_assets -o plain`.
- **You need context around the cause.** Every child-process line is prefixed with its
  label (`[silver_transform 2026-12-10 stderr]`), and error-looking lines are at ERROR.
  Filter the log view to ERROR, or grep the attempt log:

  ```powershell
  docker compose exec airflow-scheduler sh -c 'grep -n "ERROR" "/opt/airflow/logs/dag_id=silver_coincap_assets/run_id=<run>/task_id=run_silver_transform/attempt=1.log"'
  ```

  Logs live in the `airflow-logs` Docker volume, not the repo's `./logs` folder.
- **The cause is a scheduling problem** (runs that should not exist, runs that never
  started). That is not in any task log. Read `make logs-scheduler`.
- **The logs say it failed, but did the data land?** Check the layer itself (Key Validation
  Queries). The writes are idempotent, so a failed run may still have written most dates.

### Two orchestrator runs start together right after a boot

The DAG on disk changed while the stack was down (a new schedule or `max_active_runs`). For
about the first minute the scheduler acts on the *stored* copy, so it can create more than
one run before the new file is parsed (I31). Check right after `docker compose up -d`:

```powershell
docker compose exec airflow-scheduler airflow dags list-runs -d coincap_regular_orchestrator -o plain
```

Since D051 this is harmless. Silver and both Gold DAGs take one run at a time, so the
second orchestrator's Silver run queues instead of colliding on `MERGE INTO coins`. If a
date fails anyway, the next hourly run retries it. You need do nothing, but `stack.ps1 up`
avoids the race in the first place: it waits for the fresh parse before it triggers.

Before D051, two `running` runs over the same dates made Silver's `MERGE INTO coins`
conflict (`ValidationException: Found conflicting files`). If every copy failed, those
dates were stranded until a hand-built catch-up (I29, I31).

### The same date is retried every hour

`plan_target_dates` logs `Retried: <dates>` on every run, and the run fails each time on
the same date. Something about that date cannot be processed. D051 retries it every hour
on purpose, so the failure stays loud instead of becoming a hole nobody notices. Find
the cause the usual way ("A task failed and you need to know why"). If the date truly
cannot be fixed, delete its Bronze object **and** its capture-bucket object only after
recording an incident, because that turns it into a permanent gap.

### plan_target_dates fails

It queries Trino for each layer's dates, so it fails when Trino is down or slow to start.
It has 3 retries a minute apart, which covers a normal boot. Check
`docker compose ps trino` and that `http://localhost:8081` answers. It deliberately does not
carry on without Trino: assuming nothing is missing would quietly turn off the retry.

### The sync task fails with AccessDenied

The local `capture_s3` connection needs a **read** key with both `s3:GetObject` (on
`<bucket>/crypto/assets/*`) and `s3:ListBucket` (on `<bucket>`, no `/*`). The capture
workflow's key is write-only by design and will fail here. Confirm `.env` has the reader
credentials, not the writer's.

### The capture logs `lacks s3:ListBucket`, or CoinCap credits drain faster than 2 a day

The capture runs every four hours and should call CoinCap once per UTC day (D053). Every
other run lists today's key and skips. If the writer key can't list, the check gets
AccessDenied and the run captures anyway, so the day is safe but each run costs credits
(about 12 a day). First checks:

- The run log (`gh run view <id> --log`). `lacks s3:ListBucket` means the IAM grant is
  missing. Add `s3:ListBucket` on `arn:aws:s3:::<bucket>` to the writer's policy (the
  JSON is in `docs/autonomous-daily-capture.md`, setup step 2). No workflow change needed.
- `already exists ... Skipping` on every run after the day's first one means the skip works.
  Credits are going somewhere else, such as a manual history call.
- `appeared before this upload; kept the existing snapshot` means the fail-open path ran
  and the conditional write kept the first snapshot. No data harm, just a wasted fetch.
- A run that **fails** on the listing with anything other than AccessDenied (`NoSuchBucket`,
  a bad endpoint) is a real misconfiguration. Those don't fail open.

### Set up, check or republish the Gold export (D062)

`export_gold` is the orchestrator's last task. It copies Gold to `gold-export/` in the
capture bucket after the dbt Gold tests pass.

**Set it up once.** Create a third IAM user (no console access) with only this inline
policy. It can't read, list or delete anything:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": "s3:PutObject",
      "Resource": "arn:aws:s3:::<bucket>/gold-export/*"
    }
  ]
}
```

Put its key in `.env` as `GOLD_EXPORT_S3_ACCESS_KEY_ID` / `GOLD_EXPORT_S3_SECRET_ACCESS_KEY`.
Then recreate the Airflow containers (`docker compose up -d`), because the connection is
built from `.env` only when a container is created.

**First checks by symptom:**

- **The task is skipped.** Its log says why: the key or `CAPTURE_S3_BUCKET` is empty, or
  the containers predate the key. Skipping is the designed behaviour without a key.
- **AccessDenied.** The key isn't the export writer's, or the policy's resource lacks the
  `gold-export/*` suffix.
- **"Gold table … is empty" or "dbt artifact … is missing".** Gold or the dbt docs step
  failed upstream. Fix that first. `latest.json` still points at the previous good run.
- **"does not know how to store Trino type".** A Gold column changed type. Add the type to
  `arrow_type` in `dags/utils/gold_export.py`, with a test.

**Republish by hand.** For example, after a failed export: the next hourly run skips when
there's no new data, so it won't retry on its own.

```powershell
docker compose exec -w /opt/airflow/dags airflow-scheduler python -m utils.gold_export
```

It prints the run stamp and row counts, or `Skipped: …`. In the bucket, `latest.json`
names the newest complete run.

### Bronze succeeded but Silver is waiting

Check:

- manual Silver run used the correct `target_date`
- the Bronze S3 partition exists for that date
- `wait_for_bronze` logs show the expected key

### Silver succeeded but Gold is empty

Check:

- `silver.crypto.price_snapshots` has rows for the requested `snapshot_date`
  (with no rows for that date, `daily_snapshot` is genuinely empty and the validator fails)
- `daily_snapshot` tolerates a missing prior day — the row is kept with a null
  `price_change_pct` / `price_change_rank`, so a gap no longer empties the table
- rolling metrics require enough history in Silver
- 14d/30d comparisons require exact historical dates in Silver

### dbt Gold failed but Spark Gold passed

Check:

- dbt compiled SQL in `dbt/target/compiled`
- Trino-compatible SQL and Iceberg configs
- file encoding issues such as UTF-8 BOMs
- whether `run_dbt_gold` or the downstream `publish_dbt_artifacts` task failed
- after a successful publish, both `dbt/artifacts/manifest.json` and
  `dbt/artifacts/catalog.json` exist; rerun the leaf DAG rather than copying files from
  `dbt/target/`

### AI client gets `Access Denied` from Trino

Check:

- the Trino client user is exactly `agent`
- the table is one of the fully qualified names in
  `config/ai-agent/allowed-tables.json`
- the query targets `gold.crypto_dbt`; Silver, Spark Gold, writes, and newly added dbt
  tables are denied by design
- Trino startup logs contain `Loaded resource group configuration manager file` and
  `Loaded system access control file`; after a config change, use
  `docker compose up -d --force-recreate trino`

### AI metadata adapter is stale or incomplete

Run the isolated adapter tests first, then the opt-in adapter smoke check. The smoke uses only
fixed-shape `DESCRIBE` and Iceberg metadata-table reads as Trino user `agent`; it does not
query CoinCap or scan Gold business rows.

```powershell
$repoRoot = (Get-Location).Path
docker run --rm --mount "type=bind,source=$repoRoot,target=/workspace" `
  -w /workspace -e AI_TRINO_HOST=host.docker.internal python:3.12-slim `
  sh -c "pip install -q -r ai_agent/requirements.txt && python -m ai_agent.smoke_metadata"
```

Expected: all five allow-listed tables appear, each has live column/stat/snapshot metadata,
and `schema_warnings` is empty. If it fails or warns:

- an allow-listed model missing from the published manifest is a hard failure; compare
  `config/ai-agent/allowed-tables.json` with dbt's physical `alias`, not its SQL filename
- regenerate `dbt/artifacts/` with the `publish_dbt_artifacts` task after changing dbt docs;
  do not substitute scratch files from `dbt/target/`
- a `Live columns missing dbt descriptions` warning means `schema.yml` is behind Iceberg;
  an `absent from the live table` warning means the artifact docs are ahead of Iceberg
- `nullable: null` is expected when Trino does not expose an Iceberg constraint; do not
  reinterpret it as nullable or non-nullable
- a retryable `ENGINE_ERROR` points to Trino health/access; a non-retryable one points to an
  incompatible metadata-table shape and should be checked against the pinned Trino version

### Check the governed MCP server manually

The server has one tool registry and two frontends. The most useful manual check exercises
both with the official MCP client, calls all five metadata tools plus `explain_query`,
`sample_rows`, and `execute_query`, and verifies semantic, allow-list, and budget denials.
It does not call CoinCap. Gold reads are one server-owned two-row sample and one analytical
query returning one row while fetching one extra to prove truncation.

With Trino running locally:

```powershell
$repoRoot = (Get-Location).Path
docker run --rm --mount "type=bind,source=$repoRoot,target=/workspace" `
  -w /workspace -e AI_TRINO_HOST=host.docker.internal python:3.12-slim `
  sh -c "pip install -q -r ai_agent/requirements.txt && python -m ai_agent.smoke_mcp"
```

Expected: separate `stdio` and `streamable-http` reports list exactly `list_tables`,
`get_table_schema`, `get_table_snapshots`, `get_lineage`, `get_model_docs`,
`explain_query`, `sample_rows`, and `execute_query`. Both report the same first allow-listed
table, `explain_valid: true`, `semantic_denial_code: COLUMN_NOT_FOUND`, `sample_rows: 2`,
`execute_rows: 1`, `execute_truncated: true`, a non-empty `execute_query_id`, non-negative
`execute_stats`, two `execute_caveats`, `budget_denial_code: BUDGET_EXCEEDED`, and
`denial_code: TABLE_NOT_ALLOWED`.

`plan_chars` is the bounded distributed plan returned by Trino. If `explain_query` returns
`valid: false`, inspect its `diagnostic.code`, `message`, and optional line/column before
changing the SQL. A structured retryable `ENGINE_ERROR` instead means planning could not
reach Trino; a non-retryable access error means the restricted `agent` configuration has
drifted. Never replace the server-owned `EXPLAIN` with `EXPLAIN ANALYZE`, which executes the
query and violates this tool's no-scan boundary.

`explain_query`, `sample_rows`, and `execute_query` require a `request_id` and `profile`.
Reuse one stable ID for the whole natural-language question and keep its profile fixed:
`fast` allows three total Trino attempts and `thorough` allows ten. Metadata calls and
requests rejected locally before Trino are free. A semantic planning error, connection
failure, timeout, scan refusal, or other attempted engine call still spends one token;
starting a new request ID to evade exhaustion violates the tool contract.

Every schema-valid `sample_rows` or `execute_query` invocation must append an audit record
before returning a result or error. Inspect the latest records from the repository root:

```powershell
Get-Content ai_agent/runtime/query-audit.jsonl -Tail 5
```

The default file is gitignored and contains request/profile, tables/SQL, validation verdict,
timing, columns/row count, truncation, query ID, work stats, and failure code—never raw row
values. Set
`AI_AUDIT_LOG_PATH` before server startup to use another local path. `Required query audit
write failed` means the parent path cannot be created or appended; fix its path/permissions
and retry with the same request ID. The failure is deliberately non-retryable at the tool
boundary so business rows are never returned without their audit record.

### `execute_query` returns `TIMEOUT` or `SCAN_LIMIT_EXCEEDED`

These are deliberate guardrail outcomes, not transport failures. `execute_query` returns at
most 500 rows (100 by default), monitors the complete query for 15 seconds, and polls Trino
protocol statistics for a 100 MiB processed-data threshold. It sends Trino cancellation
when a threshold is observed. Statistics arrive in response batches, so a query can
overshoot the byte threshold before cancellation; a very fast query can finish before the
cancel request arrives. In both cases the over-limit result is refused and audited.

First checks:

- inspect the audit record's `query_id`, `elapsed_ms`, `rows_read`, `bytes_read`, and
  `failure_code`
- use the query ID in `docker compose logs --tail 250 trino` to confirm `USER_CANCELED` or
  inspect why the query completed before cancellation
- narrow date predicates, remove unnecessary joins, or aggregate earlier; retry only while
  the original request budget has tokens
- do not raise the hard constants to make one query pass; revisit D041 if representative
  golden-set queries consistently need more than 15 seconds or 100 MiB

An `ENGINE_ERROR` instead indicates invalid Trino semantics, access drift, connectivity, or
an incompatible result shape. Its `retryable` field distinguishes infrastructure from a
query/access error.

To wire a local MCP host directly, install `ai_agent/requirements.txt` in Python 3.12 and
configure this stdio command (it is also the default):

```powershell
python -m ai_agent.mcp_server --transport stdio
```

Do not judge stdio by running it in a terminal and typing text: stdout carries MCP protocol
frames and is meant for an MCP client. For an inspectable local endpoint, start:

```powershell
python -m ai_agent.mcp_server --transport streamable-http
```

Then connect an MCP client to `http://127.0.0.1:8000/mcp`. `AI_MCP_PORT` and
`AI_MCP_PATH` (or `--port` / `--path`) may change the local endpoint. The host is
intentionally restricted to `127.0.0.1`, `localhost`, or `::1`; `0.0.0.0` fails closed.
Do not work around that validation to expose the server remotely: this slice has no remote
authentication design. HTTP 421 responses usually mean the client's `Host` or `Origin`
header is outside the explicit loopback DNS-rebinding allow-list.

### Run and check the owned natural-language agent

The agent is a separate host process. It requires the MCP HTTP frontend and never connects
to Trino directly. Use two PowerShell terminals from the repository root after installing
`ai_agent/requirements.txt` in the active Python 3.12 environment.

Terminal 1 — start MCP:

```powershell
python -m ai_agent.mcp_server --transport streamable-http
```

Terminal 2 — start the agent. It needs one Anthropic credential (D066):

- **Sign-in (preferred on this machine).** Run `ant auth login` once in your own
  PowerShell window. Install the Windows `ant` CLI ("Other ways to install" in the Console),
  not the WSL one, because Windows Python can't see a sign-in made inside WSL. The SDK
  renews the token itself. Leave `ANTHROPIC_API_KEY` out of `.env` and out of this terminal
  (`Remove-Item Env:ANTHROPIC_API_KEY -ErrorAction SilentlyContinue`), because a key always
  wins over the sign-in.
- **API key.** This snippet loads it from gitignored `.env` into this process without
  printing it. It does nothing if `.env` has no non-blank `ANTHROPIC_API_KEY=` line.

```powershell
$keyLine = Get-Content .env | Where-Object { $_ -match '^ANTHROPIC_API_KEY=\S' } | Select-Object -First 1
if ($keyLine) { $env:ANTHROPIC_API_KEY = ($keyLine -split '=', 2)[1].Trim() }
python -m ai_agent.agent_service
```

The service intentionally does not auto-load `.env`; a key exists only in the child
process environment. It starts at `http://127.0.0.1:8010` and uses
`http://127.0.0.1:8000/mcp` by default. `AI_AGENT_PORT` and `AI_MCP_URL` may change those
loopback endpoints. `AI_AGENT_HOST=0.0.0.0` fails closed because this service has no remote
authentication design.

In a third terminal, check health and submit one request:

```powershell
Invoke-RestMethod http://127.0.0.1:8010/health

$body = @{
  question = 'Which two coin symbols are present in the latest daily snapshot?'
  profile = 'fast'
  request_id = 'manual-fast-1'
} | ConvertTo-Json
Invoke-RestMethod -Method Post -Uri http://127.0.0.1:8010/v1/questions `
  -ContentType 'application/json' -Body $body
```

Expected: HTTP 200 with exactly one of `answer` or `refusal_reason`, plus `sql`,
`tables_used`, `result_stats`, the returned `result_columns`/`result_rows` (with
`result_truncated`), `caveats`, passed `confidence` checks, the selected
`model_id`, `result_view` (a checked table or chart hint, or null; D057), and
the current `prompt_version` (`PROMPT_VERSION` in `contracts.py`). Runtime failures are deliberate terminal
refusals, not HTTP 500 answers fabricated from model memory. Invalid request shape/profile
returns HTTP 422.

Every production request also appends an ordered trace to
`ai_agent/runtime/agent-trace.jsonl`. The trusted-local default is `full`: it includes the
question, rendered prompts and schemas, structured model decisions and token usage, MCP
tool arguments/results, SQL, returned rows, checks, retries, Trino query IDs, and the final
answer/refusal. Watch the concise console envelopes in Terminal 2, or inspect one request
from another PowerShell terminal:

```powershell
$events = Get-Content ai_agent/runtime/agent-trace.jsonl |
  ForEach-Object { $_ | ConvertFrom-Json }
$events |
  Where-Object request_id -eq 'manual-fast-1' |
  Sort-Object sequence |
  Select-Object sequence, event, stage, attempt, status, elapsed_ms, duration_ms
```

Inspect the SQL/result evidence and provider cost separately:

```powershell
$events |
  Where-Object { $_.request_id -eq 'manual-fast-1' -and $_.event -eq 'tool.completed' } |
  Select-Object metadata, content
$events |
  Where-Object { $_.request_id -eq 'manual-fast-1' -and $_.event -eq 'llm.completed' } |
  Select-Object stage, attempt, duration_ms, metadata
```

The execution `tool.completed` metadata contains the Trino `query_id`; use the same
`request_id` in `ai_agent/runtime/query-audit.jsonl` to correlate the full agent narrative
with the MCP enforcement record. The query audit deliberately omits returned rows and fails
closed if unwritable. The agent trace includes rows in `full` mode and fails open with an
error log because observability is not an authorization boundary.

Set trace behavior in the agent process before startup:

```powershell
$env:AI_TRACE_LEVEL = 'full'  # full | basic | off
$env:AI_AGENT_TRACE_PATH = 'ai_agent/runtime/agent-trace.jsonl'
$env:AI_LOG_LEVEL = 'INFO'
```

`basic` retains event names, correlation, timings, counts, query IDs, token usage, and other
metadata but sets every event's `content` to null. `off` writes no request trace. Full mode
does not record credentials, environment variables, or transport headers, but it **does**
record questions, prompts, Gold result values, and answers. Treat it as sensitive local
debug/eval data: it is gitignored, but do not attach or paste it without reviewing the
content. Privacy is accepted for this single-user loopback learning project (D043), not
declared irrelevant. If the file grows, stop the agent and archive it without overwriting an
existing archive:

```powershell
$stamp = Get-Date -Format 'yyyyMMdd-HHmmss'
Move-Item -LiteralPath ai_agent/runtime/agent-trace.jsonl `
  -Destination "ai_agent/runtime/agent-trace-$stamp.jsonl"
```

Use `profile=thorough` only when the additional latency and hosted-model cost are wanted.
It pins `claude-opus-5`, allows up to four drafts, and adds a critic; `fast` pins
`claude-sonnet-5-5`, allows two drafts, and skips the critic. Stop both servers with Ctrl+C.

For a no-cost end-to-end check of the state machine, real MCP client, and live Trino data,
run the scripted-provider smoke below. It starts its own temporary MCP HTTP process, runs
both profiles, and makes **no Anthropic or CoinCap call**:

```powershell
$repoRoot = (Get-Location).Path
docker run --rm --mount "type=bind,source=$repoRoot,target=/workspace" `
  -w /workspace -e AI_TRINO_HOST=host.docker.internal python:3.12-slim `
  sh -c "pip install -q -r ai_agent/requirements.txt && python -m ai_agent.smoke_agent"
```

Expected: `hosted_model_called` is `false`; both profiles return an answer over
`gold.crypto_dbt.daily_snapshot`; the thorough report includes `critic_passed`; and each
report identifies `scripted-no-api` while still carrying real Trino work statistics and
the standard data caveats. The `trace` report must also contain two request IDs, Trino query
IDs, and `true` checks for the full question, model prompts, returned rows, and terminal
answers. Its trace file exists only in a temporary directory and is removed after inspection.

If startup says `No Anthropic credential found`, run `ant auth login` in a Windows
PowerShell window, or load a key with the snippet above in the same terminal. If it says the
key is `blank or still the .env.example placeholder`, either set a real key or remove the
variable (`Remove-Item Env:ANTHROPIC_API_KEY`) to use the sign-in. A 401 on the first
question after a sign-in usually means the sign-in expired or was revoked: run
`ant auth login` again and restart the agent. If the response refuses with an
MCP `ENGINE_ERROR`, check the MCP process, Trino health, and `AI_MCP_URL`. Treat
`BUDGET_EXCEEDED`, deadline exhaustion, column-shape mismatch, or critic failure as evidence
to inspect—not as reasons to bypass the guardrail or raise limits for one question.

### Preview and package the public site

From the repository root. The preview needs the Python packages and a copy of one Gold
export: the folder with `latest.json` and `runs/<stamp>/`.

```powershell
.\.venv\Scripts\python.exe -m pip install -r ai_agent/requirements-hosted.txt
.\.venv\Scripts\python.exe -m ai_agent.hosted.preview --gold ai_agent/runtime/local/gold-export --fake-answers
```

Open [the preview](http://127.0.0.1:8020/) and stop it with Ctrl+C. With `--fake-answers`
nothing reaches the model: a question containing `refuse`, `fail`, `down` or `limit` shows
that state, and any other question shows a recorded answer. Without it, **each question is
a paid model call** (about $0.03).

Package the site:

```powershell
.\.venv\Scripts\python.exe -m ai_agent.public_demo
```

This writes `ai_agent/runtime/public-site`: static files in `public/`, and `app.py` with only
the modules the service needs. It deploys nothing. If it reports unexpected files, look at
what is in the folder first. An `.env` file there would be deployed, so it stops the build.
Files that a newer version no longer packages, such as Explore's `demo*` files (D092), also stop it.
Delete them and run it again, but keep `.vercel`, which links the folder to its project.

**Before publishing**, review the questions, answers, SQL and rows in `ask-recordings.json`.
Visitors can download it. The field checks can't catch private text inside an
otherwise valid answer. Market and live Ask show current CoinCap data, so confirm display
rights before opening the site.

### Choose the everyday or technical view

- Open **Evidence** on a recorded card for SQL and original rows. Open `#about?section=checks`
  for the archived rank counts and refusal. Neither action submits a question.
- Select **Technical view** in the header or add `?view=technical` before the hash for live answer SQL,
  pipeline details and Data health. For example, open
  [data coverage](http://127.0.0.1:8020/?view=technical#health).
- The link only changes what is shown. Both views get the same files.

### Set up the hosted site

Do these once, in this order. Menu names on these sites change, so go by the setting.

1. **Keep it private.** The site uses the Vercel project `market-trace`. To start over, create an
   empty one with `npx vercel project create <name>`. In the project, open
   **Settings > Deployment Protection** and set Vercel Authentication to **All Deployments**.
   Leave exceptions and shareable links off until you decide to open the site. To open it, choose
   **Standard Protection**: the main address is public and the others still need a Vercel sign-in.
2. **Model key.** In the [Claude Console](https://platform.claude.com/), create a workspace for the
   site and set its monthly spend limit to **$5**. Create an API key **in that workspace**. This limit
   is the only hard ceiling on the bill.
3. **S3 key.** In AWS IAM, create a user without console access. Give it only this inline policy,
   then create an access key:

   ```json
   {
     "Version": "2012-10-17",
     "Statement": [
       {
         "Effect": "Allow",
         "Action": "s3:GetObject",
         "Resource": "arn:aws:s3:::<bucket>/gold-export/*"
       }
     ]
   }
   ```

4. **Settings.** In **Settings > Environment Variables**, add `ANTHROPIC_API_KEY`, `GOLD_S3_BUCKET`,
   `GOLD_S3_REGION`, `GOLD_S3_KEY_ID` and `GOLD_S3_SECRET`. Mark the two keys and the secret as
   sensitive. A change applies from the next deployment.
5. **Rate limit.** In **Firewall**, add a rule: if the request path equals `/v1/questions` and the
   method equals `POST`, then rate limit to **10 requests per 600 seconds**, counted by IP address,
   and answer with 429. Publish the rule.
6. **Deploy** only the packaged folder. Don't connect the repository. This makes a production
   deployment, so set the variables above for Production. The first run asks which project to use.

   ```powershell
   npx vercel deploy --prod --cwd ai_agent/runtime/public-site
   ```

Then check that Ask shows a data date, Market loads and one real question gets an answer.

### Save and read visitors' questions (D093)

For slow answers, compare `processing_ms` with `persistence_ms` in the service log.
The `ms` field covers both stages through the end of the handler. A disabled writer
reports `persistence_ms=None`. A timeout means the handler stopped waiting. Check S3
before concluding the record is missing. A worker thread may finish the write later.

Version 2 files use UTC `asked_at` for the request start and key date, and `answered_at`
for completion of processing, including failures. The old `duration_ms` field remains
an alias for `processing_ms`. Version 1 files used the save time for `asked_at`.

The site saves each question, its answer and its SQL as one file under `ask-questions/` in the S3
bucket. Without the key below it works as usual and saves nothing.

**Set it up once:**

1. **Delete old questions automatically.** In S3, open the bucket's **Management** tab and create a
   lifecycle rule. Limit it to the prefix `ask-questions/` and expire current versions after **180 days**.
   If versioning is on for the bucket, also permanently delete noncurrent versions after 1 day. Check the
   prefix before saving: a rule for the whole bucket would delete the captured data.
2. **Key for the site.** In IAM, create a user without console access. Give it only this inline policy,
   then create an access key:

   ```json
   {
     "Version": "2012-10-17",
     "Statement": [
       {
         "Effect": "Allow",
         "Action": "s3:PutObject",
         "Resource": "arn:aws:s3:::<bucket>/ask-questions/*"
       }
     ]
   }
   ```

3. **Settings.** In Vercel, add `ASK_LOG_S3_KEY_ID` and `ASK_LOG_S3_SECRET` for Production and mark both
   as sensitive. The bucket and region come from the `GOLD_S3_` settings. Then deploy.
4. **Reading on this PC.** Add `arn:aws:s3:::<bucket>/ask-questions/*` to the `s3:GetObject` resources of
   the user behind `CAPTURE_S3_ACCESS_KEY_ID`. It can already list the bucket.

**Read them:**

```powershell
.\.venv\Scripts\python.exe -m ai_agent.saved_questions
```

This prints one line per question and replaces `ai_agent/runtime/saved-questions.jsonl`, which Git
ignores. Look at declined and failed questions first. A saved answer isn't proof that it's right: check
the figures before adding a question to the evaluation set, and record a fresh answer for an example.
Remove anything personal, and don't publish a visitor's exact words.

**First checks by symptom:**

- **Nothing is saved.** Look in the Vercel logs. `Questions are not being saved` means a key setting is
  missing. `question not saved: ClientError` usually means the policy's `ask-questions/*` suffix or the
  bucket is wrong. `TimeoutError` or a connection error means S3 was slow; the visitor still got an answer.
- **The download says AccessDenied.** The reader's policy is missing the resource in step 4.

**First checks by symptom:**

- **The data date is old.** The site rechecks S3 at most every 10 minutes. After that, the date
  is the newest upload. Start the PC with Docker Desktop and wait for the hourly pipeline run. If
  the pipeline is current but the upload isn't, see
  [Set up, check or republish the Gold export](#set-up-check-or-republish-the-gold-export-d062).
- **"Live questions aren't available right now."** Open the Vercel logs and find the line starting
  `question outcome=unavailable`. `failed=service:GoldUnavailable` means S3 couldn't be read: check
  the four `GOLD_S3_` settings and the policy's `gold-export/*` suffix. `service:ValueError` means the
  model key is missing or blank. Another value names the step where the model service failed: a wrong
  key, an outage or the spend limit.
- **The spend limit is reached.** Live Ask says it isn't available until the month ends or you raise
  the limit. The examples and Market keep working.
- **Market shows an error with Try again.** Same S3 checks as above. If `/v1/data` works and only
  Market fails, look for `query tool=` lines with an error code.
- **Every question fails but Market works.** Look at `failed=` in the log. The log never holds the
  question or the SQL. Read them from the [saved questions](#save-and-read-visitors-questions-d093).

### Record the example answers on Ask again

Start the local app with its data stack running. It uses port 8010 unless you add `--port`.

```powershell
.\.venv\Scripts\python.exe -m ai_agent.public_snapshot
```

This sends **six paid questions**. Add `--only caps` (or `bitcoin`, `ranks`, `stablecoins`, `compare`,
`drops`) to record one. The site leaves out the `compare`, `drops` or `stablecoins` card until it has a recording.
A refusal is never saved. Read each answer before committing, and don't edit its wording. The
questions must match the starter questions in `ui/index.html`; a test compares them. Then package the
site again.

### Change or retest the guided tour

The invitation appears once per browser. To see it again, open a private window, or
delete `market-trace.tour.local.v1` (local app) or `market-trace.tour.public.v1`
(public site) in the browser's storage tools. The **Tour** button always works.

The local tour ends on About after three steps. Choose **Explore Data health** there
to add the calendar and row counts. Check that the right arrow advances to row
counts, Finish returns to the original view and replay starts with three steps.
The public tour adds SQL and Data health when **Technical view** is on. Check that
Data health shows coverage for 14, 60 and 180 days. On the local About page,
coverage figures load only after opening **View data coverage**.

After changing the card's text or size, check every step at 320×640. The card must not cover the
control it describes.

If a step points at a heading instead of a control, its target wasn't found. Either the
view is still loading or offline, or the selector in `local-tour.js` or `public-tour.js`
no longer matches the page.

### Inspect a local Gold export

To inspect a local copy of D062, point the reader at the folder containing
`latest.json` and `runs/<stamp>/`. That run needs `export.json` and all five
Parquet files. The reader makes no S3 requests. Keep the full export and dbt
artifacts outside the UI and version control.

```powershell
.\.venv\Scripts\python.exe -m pip install -r ai_agent/requirements-gold.txt
$gold = 'ai_agent/runtime/local/gold-export'
.\.venv\Scripts\python.exe -m ai_agent.gold_reader $gold
```

If validation fails, check the pointer, run folder and file counts together.

If Ask shows price alone, check the chosen line and the visible columns.
For example, `btc_price_usd` pairs with `btc_volume_usd_24hr`. Every row
needs a price and at least one volume must be present. A dash under the
line means that date has no volume.

### Ask the agent from the local web UI

Start MCP and the agent exactly as in the previous entry, then open
`http://127.0.0.1:8010/` in a browser on the same machine (it redirects to `/ui/`). Type a
question, choose **Fast** or **Thorough**, and press Enter. An example question only fills
the box; nothing is sent, and nothing is spent, until you press Ask. Each reply shows the
answer, or "Not answered" with the agent's reason (an outage shows as "The model service
failed" or "The data service is unreachable" instead), and an **Evidence** panel with the
caveats, checks passed, SQL and Trino stats. A partial result is flagged above
Evidence even when collapsed. Answers with two or more rows show a formatted
table and sometimes a chart (D057). Open **Evidence → Original rows and columns**
for the full returned column set, unrounded values and explicit `null` cells.
A one-row answer shows its values as large figures, with the raw row in
Evidence (D079). Saved answers use the same layout.

The newest 20 answers are saved in this browser and listed under **Earlier answers** after a
reload; **Clear** deletes them (D073). Each question goes to the agent on its own, and the agent
never sees earlier ones. **Cancel** only stops the page waiting: the agent may still finish, and
its trace shows whether it did. The **Request** line at the end of Evidence has the model and the
`request_id` to filter `ai_agent/runtime/agent-trace.jsonl` and
`query-audit.jsonl` by.

First checks:

- **"Can't reach the agent service"** in the page header, or "Something went wrong" after
  asking: the agent process isn't running or is on another port. Check Terminal 2, then
  `Invoke-RestMethod http://127.0.0.1:8010/health`.
- **"The model service failed"** under a question: the Anthropic API call failed, and the
  message says how (rejected credential, rate limit, overload, network). For a 401, fix
  `ANTHROPIC_API_KEY`, or run `ant auth login` again if you use the sign-in (D066), then
  restart Terminal 2. Otherwise wait and press **Try again**. The
  raw error is under **Technical details** and in the trace for that `request_id` (D065).
- **"The data service is unreachable"**: the agent couldn't reach the MCP server. Check
  Terminal 1 is running and `AI_MCP_URL` points at it, then press **Try again**.
- **Every question is "Not answered" with an MCP `ENGINE_ERROR`**: MCP answered, but
  Trino failed. Follow the previous entry's checks.
- **`Invalid host header` (HTTP 400)**: the page was opened through a hostname that isn't
  `127.0.0.1`, `localhost` or `[::1]`, such as a LAN name or a proxy. That is the
  DNS-rebinding guard working (D049). Use the loopback address. Don't widen the check
  without a remote-access decision.
- **The page loads unstyled or blank**: hard-refresh (Ctrl+F5) after pulling a new UI
  version. The files are served straight from `ai_agent/agent_service/ui/` with no build
  step, so what's on disk is what's served. They go out with `Cache-Control: no-cache`, so
  a stale copy should only happen with pages loaded before that header existed (I36).
- **The Ask tab empties after you ask**, leaving only the word "Ask": that was I36, a
  repeated `id` in `index.html`. `test_ui_page_ids_are_unique` should catch it; if it
  recurs, look for a new duplicate id.
- **A list answer has a table but no chart you expected**: the chart is optional and the
  model may not ask for one. If it asked and the view didn't fit the rows, the trace has a
  `result_view_rejected` event with the reason (filter `agent-trace.jsonl` by the
  `request_id`). The answer is unaffected either way.
- **Ask shows a generic summary or drops a caveat.** Filter the same trace by
  `request_id` for `answer_grounding_fallback`. The metadata fields `answer_replaced`
  and `caveats_removed` distinguish the two actions. In a full trace, compare
  ANSWER's `verified_summary` input, its draft and the terminal response. A
  correct paraphrase outside the supported wording can still trigger this event.
  If the summary only counts rows, no sentence in `summaries.py` fits those columns (D085).
  For missing rank headlines check the two dates and distinct identities, then
  inspect the before/after ranks or explicit signed change and the truncation flag.
  For a filtered top-N note, check the SQL ordering and limit. To replay the
  saved local blind drafts, run
  `.\.venv\Scripts\python.exe -m pytest ai_agent/tests/test_blind_replay.py -q`.
  Each replay skips if its ignored audit files are absent. The v7 recording
  needs both the initial and resumed files (D073 grounding).

### The Market tab shows an error or looks wrong

The **Market** tab (`http://127.0.0.1:8010/ui/#market`) runs fixed queries through MCP, with
no model (D052). The one exception is Commentary (D061), which makes one Sonnet call, under
a cent, only when you click a "Write the … overview" button (D068). The tab needs the same two processes
as Ask. You can call its data directly:

```powershell
Invoke-RestMethod "http://127.0.0.1:8010/v1/views/market?window=14" | Select-Object anchor_date, window_start, request_id
Invoke-RestMethod "http://127.0.0.1:8010/v1/views/coin?coin=bitcoin&window=60" | Select-Object -ExpandProperty trend
```

First checks:

- **"Couldn't load the market data. Couldn't reach the MCP data service…"** (HTTP 503):
  MCP isn't running, or `AI_MCP_URL` points elsewhere. Start it as Terminal 1 in "Run and
  check the owned natural-language agent". The tab keeps the last good render, dimmed,
  until a reload succeeds.
- **"…The data service refused or failed (ENGINE_ERROR)"**: MCP is up and Trino isn't.
  Check `docker compose ps trino`.
- **HTTP 422**: the window wasn't 1, 14, 60 or 180, or the coin id wasn't a lowercase
  CoinCap id. The page only sends valid values, so this means a hand-typed URL.
- **"Data as of" is older than expected**: the views read whatever Gold has. Check
  ingestion and the orchestrator, not the UI.
- **A shaded span or "19 of 20 coins"**: real gaps in the data (D032, D052). This is not
  a rendering bug. 2026-10-11 and 2026-12-03 were rebuilt from CoinCap history (D054,
  D056), so they draw like any day but have no volume.
- Each load shows up in `ai_agent/runtime/query-audit.jsonl` under a `ui-view-market-…` or
  `ui-view-coin-…` request id.
- **A stablecoin is missing from the legend**. Check its `coin_id` in the latest rows
  against `stableIds` in `ai_agent/agent_service/ui/market-data.js` (D058). The list is
  maintained manually. Everything under Latest day ignores the window.
  Check the reporting count before comparing volume with cap.
- **A coin shows an initial instead of its logo.** Check the exact Gold `coin_id`
  against `assets` in `market-data.js`, then check that its lowercase SVG filename
  loads under `/ui/coins/`. For a new listing, add the color, icon, test case and
  [artwork attribution](../ai_agent/agent_service/ui/coins/README.md) together.
- **Check the latest coin list** with `node ai_agent/tests/check-market-assets.mjs`
  from the same checkout as the running agent. Pass its port as an argument if it
  differs from 8010. This reads the latest Market rows and fetches their local
  SVGs. It flags missing icons and repeated IDs, icons or colors. No model is called.
- **A coin is missing from the snapshot table.** Clear both the search field and
  the Stablecoins toggle. Find coin jumps to those controls. They filter only the
  table and leave market totals, rankings and the share ring unchanged.
- **Commentary says "The overview wasn't shown: it quoted figures that aren't on
  this page"**: the model wrote a number that isn't one of the facts, so `check_overview`
  rejected it. The saved file `ai_agent/runtime/overviews/market-<N>d-<key>.json` has the
  text, the facts and the reason. "Try again" writes a new one (one more call). A saved
  rejection is reused until then, so reloading costs nothing.
- **"Couldn't write the overview."** followed by a reason (HTTP 503): the Claude call
  failed. When the API call itself failed, the reason says how ("rejected the
  credential (HTTP 401)", rate limit, overload, network). Otherwise it reads "The model call failed"
  (for example a refusal stop). Nothing is saved, so **Try again** makes a new call. The service log has the provider error. Reading saved overviews works without a
  credential; writing a new one needs the sign-in or `ANTHROPIC_API_KEY`, like Ask does.
- **"The saved Anthropic sign-in has expired or was revoked"**: run `ant auth login`, then
  restart the agent (Terminal 2). `/health` and `ant auth status` can both look fine while
  this is happening, because neither tries the credential (I46). If it comes back within a
  day of signing in, the renewed token isn't being saved. Check that the agent runs code with
  the I47 fix, and that `%APPDATA%\Anthropic\credentials\default.json` changes after a
  renewal. Look at its date only, never its contents.
- **Reload or a shared link opens a different window or coin than expected**: the address
  carries both, as `#market?window=60&coin=bitcoin` (D065). The window must be 1, 14, 60
  or 180, or the page keeps the one it shows. A `coin` that isn't in the latest snapshot
  is dropped from the address. The plain **Market** tab link keeps the current window.
- **An overview is from an older day**: it never is for the figures on screen, because the
  key is a hash of them. Check the "for data through" date under the text.
- **Market cap change says "same 19 coins"**: one of today's coins had no row on the first
  day with data in the window, so it is left out of both ends (D068). The trend's hover
  readout and its table show the count for each day.
  To check the browser calculations locally with Node 22.7 or later, run
  `node --test "ai_agent/tests/*.test.mjs"` from the repo root. `results-format.test.mjs`
  covers the units in tables under answers (I40).
- **No coin chart on first load**. Open a price or volume bar or an All coins
  row. The drawer opens on the page's window, or 14 days
  when that is 1 day. Its own picker changes only that coin (D069). Press Escape to return to the same row (D059).
- **The average appears immediately after a gap** because Market reads the stored
  value from `weekly_roll_avg` for each coin and date (D060). Expand the price table
  to compare both series. Gold uses up to seven snapshots including that date.
  Gaps can extend the span and missing volume readings are skipped. **Vol vs. avg**
  shows `n/a` if either value is missing or the average is zero.

### The Data health tab shows red, or a date you didn't expect

The **Data health** tab (`http://127.0.0.1:8010/ui/#health`) reads the coverage table
through MCP, with no model (D055). It needs MCP and Trino up, like the other tabs. Its data:

```powershell
Invoke-RestMethod "http://127.0.0.1:8010/v1/views/health" | Select-Object latest_date, lag_days, freshness, built_through
(Invoke-RestMethod "http://127.0.0.1:8010/v1/views/health").runs | Format-Table kind, start, end, days, explained, ref
```

First checks:

- **"Latest data" says 2+ days behind**: today's UTC date minus the newest date with data.
  One day behind is normal (the capture runs once a UTC day and can start late). More means
  the capture or the orchestrator stalled: check the GitHub capture runs, then the
  orchestrator's last run in Airflow. If the laptop was off, starting the stack is the
  catch-up (D051).
- **A red square, "Missing, no reason recorded"**: a day with no Silver rows that isn't a
  known gap. Run `python scripts/coverage_report.py` to see whether it was captured at all.
  Captured but missing downstream: rerun the orchestrator. Never captured: a single recent
  day can be rebuilt from history (see "Repair a day the capture missed"); otherwise record
  the gap in a decision or incident and add it to `KNOWN_GAPS` in
  `ai_agent/agent_service/health.py` with that reference.
- **An amber square, "Partial"**: Silver has the day but a Gold table has a different number
  of coins. The "Why" column says which table. Rerun the Gold DAGs for that date.
- **Dashed outlines at the end**: days the coverage table hasn't reached yet. It is rebuilt
  only when dbt runs, so these clear on the next pipeline run.
- **Checking one day**. Select its calendar cell or use the previous and next buttons
  to read the date and explanation below the grid. The row counts always refer to
  the latest available day.
- Each load shows up in `ai_agent/runtime/query-audit.jsonl` under a `ui-view-health-…`
  request id.

### A budgeted tool refuses with `BUDGET_EXCEEDED`, or eval efficiency numbers drift

Budgets are process-local and keyed by `request_id`; there is no "request complete" call.
The server retains the 1,024 most recently used IDs and evicts the least-recently-used entry
when a new one crosses that bound (D041). Two consequences matter to the eval harness:

- **A reused `request_id` resumes an old budget.** Driving several runs against one server
  process means a question that reuses an ID from an earlier run starts partway through — or
  already past — its token limit, so it refuses with `BUDGET_EXCEEDED` or spends fewer tokens
  than a cold request would, quietly skewing the efficiency and stability metrics. Give every
  `(question, run)` a unique `request_id`, or restart the server between runs; both make each
  question start cold.
- **A sufficiently old ID can be evicted.** Reusing it after 1,024 more recently touched IDs
  starts a fresh budget. Eval IDs must therefore identify one `(question, run)`, not be a
  recycled pool that treats retained/evicted state as meaningful.

For a single interactive question none of this applies: pick one ID, keep the profile fixed,
and let the process own it.

### Run the golden-set eval, or an eval result looks wrong

The harness (`python -m ai_agent.eval`, D044) starts its own MCP server on a free port, so
only Trino has to be up. Always run the oracle first — it costs nothing and proves the
cases, references, faults and graders against today's data:

```powershell
.venv\Scripts\python.exe -m ai_agent.eval check
.venv\Scripts\python.exe -m ai_agent.eval run --provider oracle --name oracle-check
```

Then the paid run, with the key loaded exactly as for the agent service above:

```powershell
.venv\Scripts\python.exe -m ai_agent.eval run --provider claude --profile fast --split dev --name baseline-dev-fast
```

Reports land in `ai_agent/eval/reports/<name>.md` and `.json`. When a number looks wrong:

- **Oracle below 100%.** A case is broken, not the agent. Read the "Preflight skips" and
  failing trials. An empty or all-zero reference almost always means the dates fall outside
  local Gold coverage (I22); `test_case_dates_stay_inside_local_gold_coverage` holds the range.
- **Many inconclusive trials with an `infrastructure error`.** The run measured plumbing.
  `Claude … request failed: … 401` means `ANTHROPIC_API_KEY` is invalid; an MCP session
  failure means Trino or the MCP process. Fix and rerun; never quote those numbers (I23).
- **Inconclusive with "injected fault never reached".** The agent refused or answered
  before the planted call, for example refusing at PLAN. Expected occasionally; if a case is
  always inconclusive its fault is planted in the wrong place.
- **Two runs disagree but "not directly comparable".** `compare` found different Iceberg
  snapshots, golden set, grader or allow-list. Rerun both on the same data before reading
  the delta.
- **`business_answer` fails but the answer looks right.** Check the README's grader
  limitations first (identifier choice, display rounding) before changing the agent.
- **The aggregate improved but one case flipped.** Read the per-case table in `compare`,
  then rerun that case alone with `--case <id> --trials 3` on both versions before calling it
  noise. A 0/3 against a 3/3 is a regression the average hid (I24).
- **Re-running an older commit for comparison.** Use a throwaway worktree
  (`git worktree add --detach <dir> <commit>`) and copy `dbt/artifacts/` into it: it is
  untracked, and without it the harness's MCP server exits at startup and the run dies with
  `ProcessLookupError` before the first trial. Remove the worktree afterwards.
- **"Data changed during this run" in a report, or `compare` says so.** A dbt rebuild or
  capture landed mid-run, so references and agent queries read different data (I28).
  Don't quote the run; rerun once nothing is writing to Gold.
- **`compare` says "scored cases differ".** The runs did not score the same cases: a
  `--case` subset, a different `--split`, or a preflight skip on one side. Rerun with the
  same selection before reading the delta.
- **A fast-profile retry case fails with `BUDGET_EXCEEDED`.** Expected while I25 is open:
  three engine calls cannot hold sample + EXPLAIN + EXECUTE + a retry. A pass on that case
  is also weaker than it looks, because planted faults do not charge the budget.

## Useful Operational Commands

### Infrastructure

```powershell
.\scripts\stack.ps1 up              # also starts a catch-up run (D051)
.\scripts\stack.ps1 up -Wait        # ...and follows it, then prints coverage
.\scripts\stack.ps1 up -NoCatchUp
.\scripts\stack.ps1 up -Rebuild
.\scripts\stack.ps1 coverage        # per-layer dates vs. the capture
.\scripts\stack.ps1 lab             # opt-in JupyterLab (D067)
.\scripts\stack.ps1 superset        # opt-in Superset
.\scripts\stack.ps1 down            # stops the opt-in services too (I44)
.\scripts\stack.ps1 down -Volumes   # also deletes Superset's metadata volume
.\scripts\stack.ps1 status
make build
make up
make down
make ps
```

### Logs

```powershell
make logs-scheduler
make logs-trino
make logs-lab
```

Task logs are in the `airflow-logs` volume at
`/opt/airflow/logs/dag_id=<dag>/run_id=<run>/task_id=<task>/attempt=<n>.log`. Read them in
the Airflow UI or with `docker compose exec airflow-scheduler`. See "A task failed and you
need to know why".

### Tests

```powershell
make test
make test-dag
```

### dbt

```powershell
dbt debug --project-dir dbt --profiles-dir dbt
dbt docs generate --project-dir dbt --profiles-dir dbt
dbt docs serve --project-dir dbt --profiles-dir dbt --port 8082
```

## Recovery Principles

- Always verify the date being processed.
- Replay the smallest layer that can safely fix the issue.
- Prefer rerunning one date over rebuilding everything.
- Validate Silver before blaming Gold.
- Validate data presence before comparing business logic.

## Keep the stack on this computer

Services accept connections from this computer only (D098). Containers started before that change keep
their old ports until they are recreated.

1. Open a fresh PowerShell session. If `Test-Path Env:JUPYTER_TOKEN` returns
   `True`, the shell overrides `.env`. Rotate that override at its source or use
   `Remove-Item Env:JUPYTER_TOKEN` in this session to use the file instead.
2. For a file-managed token, clear the previous value in `.env` to `JUPYTER_TOKEN=`.
3. Run `.\scripts\stack.ps1 restart` when it is safe to interrupt the stack.
   Docker volumes remain intact. This stops the optional services too, while
   `up` alone can leave old ports and tokens in use.
4. Start JupyterLab with `.\scripts\stack.ps1 lab` if needed. The launcher writes
   a new token when the file entry is blank and no shell override is set.
   Start Superset separately with `.\scripts\stack.ps1 superset` if needed.
5. Check `docker ps --format "{{.Names}} {{.Ports}}"`. Published ports for this
   project should start with `127.0.0.1` or `[::1]`. Open `http://localhost:8888/lab`
   in a private window and verify that Jupyter asks for authentication before
   showing notebooks. See the [notebook guide](table_browser.md#jupyterlab-workflow)
   for the separate Make workflow.

**A service doesn't start and Docker mentions `::1`**: IPv6 loopback is turned off on this machine.
Remove the `[::1]` lines from `docker-compose.yml`, and use `127.0.0.1` instead of `localhost`.
