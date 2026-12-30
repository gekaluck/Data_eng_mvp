# Pipeline Incidents

## How to Read This

A running log of things that actually went wrong in this pipeline, what caused them, and
what we did about it. Companion to the other docs:

- `decisions.md` — *why* the system is shaped the way it is
- `runbook.md` — *how* to operate it and debug by symptom
- `incidents.md` (this file) — *what broke*, and what the failure taught us

Most entries here produced a decision, a test, or a design change. The point is the
evolution story: nearly every structural choice in this project is a response to a
specific failure recorded below.

Status key: `fixed` | `mitigated` | `open` | `accepted`

---

## Timeline at a glance

| # | Date | Issue | Status |
|---|------|-------|--------|
| I1 | 2026-04 → 07 | Coverage depended on the laptop being on — a ~3-month Silver hole | fixed (I1 → D026/D027) |
| I2 | 2026-07-11 | One 5-day history backfill consumed ~498 of 500 monthly credits | accepted (D024) |
| I3 | 2026-07-11 | Gold produced zero rows whenever the prior day was missing | fixed (D025) |
| I4 | 2026-07-11 | Bronze retried quota-exhaustion 429s, burning credits faster | fixed (D025) |
| I5 | 2026-07-28 | Capture workflow `AccessDenied` on `PutObject` | fixed |
| I6 | 2026-07-28 | `--date` mistaken for time travel; today's prices filed under an old date | fixed (guard documented) |
| I7 | 2026-07-29 | Sync `AccessDenied` — writer key in `.env`, reader key never created | fixed |
| I8 | 2026-07-29 | Trino broke when branches were switched under a running stack | fixed |
| I9 | 2026-07-22 → 29 | **Gold DAGs paused → orchestrator hung silently for 8 days** | fixed, hardening open |
| I10 | 2026-07-22 → 28 | **Bronze objects overwritten with wrong-day prices** | mitigated (D028) |
| I11 | 2026-07-23 | Duplicated fetch produced a fake 0.00% market day | fixed (test added) |
| I12 | 2026-07-19 | Gold built out of order left a permanent null | fixed by rebuild, cause open |
| I13 | 2026-07-10 | Silver missing a date Bronze had | fixed by rebuild |
| I14 | 2026-07-29 | Orchestrator ran 30 min *before* the capture, adding 24h lag | fixed |
| I15 | 2026-07-29 | dbt Gold was single-date while Spark Gold took ranges | fixed |
| I16 | 2026-07-29 | dbt and Spark Gold disagree at gap boundaries | fixed (stored data rebuilt) |
| I17 | 2026-07-19 | A second duplicated-fetch pair, outside the I10 window | fixed (repaired from history) |
| I18 | 2026-07-30 | One coin without history aborts the whole backfill, mid-spend | fixed |
| I19 | 2026-04 → 07-30 | Two Gold serving models held 9 dates while `daily_snapshot` held 107 | fixed (backfilled, test added) |

This table covers I1–I19. From I20 on, read the entries below: each opens with its date, and its
status where one was recorded. Two entries share the number I54.

---

## I1 — Capture depended on the laptop being on
**Date**: 2026-04-08 → 2026-07-08 · **Status**: fixed

**Symptom**: A ~92-day hole in Silver (plus a 9-day hole 03-22 → 03-30). Coverage only
accrued on days the machine happened to be running.

**Root cause**: The only thing fetching CoinCap was a local Airflow DAG.

**Fix**: Moved the daily call to GitHub Actions writing to S3 (D026), then made the cloud
capture the *only* scheduled call with local Airflow syncing from the bucket (D027).

**Lesson**: The one component that must be reliable was the one most coupled to the least
reliable thing in the system. Capture and processing have opposite requirements — only the
cheap, must-not-miss half needed to leave the laptop.

**The gap itself is permanent, by decision** ([D032](decisions.md)). Buying it back would
cost ~17 months of free quota and would return only price and market cap — 3 of the 5
measure columns are null on a history-repaired day. Sparse coverage is now a documented
property of this dataset, not an open defect. Do not propose filling it without a specific
requirement that needs it.

---

## I2 — Credit exhaustion from deep backfill
**Date**: 2026-07-11 · **Status**: accepted

**Symptom**: A single 5-day, ~20-coin history backfill consumed ~498 of the 500 free
monthly credits.

**Root cause**: CoinCap's free tier bills by data volume, not call count, and the history
endpoints are per-coin.

**Fix**: None — accepted as a constraint. Strategy changed to build forward from the daily
snapshot (D024); deep backfill is now a rare manual operation.

**Lesson**: This constraint is why I1 mattered so much. If you can't buy history back, you
cannot afford to miss days.

---

## I3 — Gold emptied by a missing prior day
**Date**: 2026-07-11 · **Status**: fixed

**Symptom**: An isolated snapshot date produced zero Gold rows and tripped the count
validator, failing the whole run.

**Root cause**: `daily_snapshot` computed day-over-day change via `LAG` and then filtered
`WHERE prev_price_usd IS NOT NULL`, dropping every row when the prior day was absent.

**Fix**: Keep the row, leave `prev_price_usd` / `price_change_pct` null (D025).

**Note**: Only the Spark implementation was changed. See I16 — the dbt model still filters.

---

## I4 — Retrying an exhausted quota
**Date**: 2026-07-11 · **Status**: fixed

**Symptom**: Bronze retried HTTP 429 five times with 60s backoffs even when the monthly
quota was gone, and rejected requests still counted against it.

**Root cause**: CoinCap returns 429 for both the transient per-minute limit and a hard
quota. The retry loop couldn't tell them apart.

**Fix**: Only retry when the body indicates the per-minute limit; fail fast otherwise (D025).

---

## I5 — Capture workflow `AccessDenied` on `PutObject`
**Date**: 2026-07-28 · **Status**: fixed

**Symptom**: `s3:PutObject ... because no identity-based policy allows` — despite a policy
that appeared to grant exactly that.

**Root cause**: The IAM policy's resource ARN didn't match the real bucket. Compounded by a
red herring: IAM access key IDs in one account share a long prefix (`AKIASKVU3JRK`), so
comparing prefixes cannot distinguish two keys. Only the last 8 characters differ.

**Fix**: Correct ARN; verified identity with `sts:GetCallerIdentity` rather than by
inspecting key strings.

**Lesson**: When debugging AWS auth, ask AWS *who you are* — don't infer it from
credentials. And note the ARN shape asymmetry: `s3:PutObject`/`GetObject` need
`arn:aws:s3:::bucket/prefix/*`, while `s3:ListBucket` needs the bare `arn:aws:s3:::bucket`.

---

## I6 — `--date` mistaken for time travel
**Date**: 2026-07-28 · **Status**: fixed

**Symptom**: A manual workflow run with an explicit date produced an S3 object whose key
said one date and whose contents were from another.

**Root cause**: `/assets` is a **live** endpoint with no date parameter. The capture's
`--date` only selects the object key. Passing an old date files *current* prices under it.

**Fix**: Deleted the object; documented the trap prominently in
`autonomous-daily-capture.md`. Real history requires `/assets/{id}/history` (see I2 for why
that's expensive).

**Lesson**: This is the same defect class as I10, found earlier and by luck. Nothing in the
system could have flagged it, because Bronze records no fetch time.

---

## I7 — Sync `AccessDenied`, twice
**Date**: 2026-07-29 · **Status**: fixed

**Symptom**: `bronze_capture_sync` failed on `ListObjectsV2`, reporting the identity as
`crypto-capture-writer` — a key that is write-only by design.

**Root cause**: `.env` still held the writer's credentials. The reader IAM user existed but
had never been issued an access key (creating a user and creating its key are separate
console steps).

**Fix**: Issued a key for the reader, updated `.env`, recreated the containers. Verified
via `sts:GetCallerIdentity` before re-running.

**Lesson**: Keeping the CI key write-only is what made this failure *safe* — a leaked
workflow secret can't read or delete history. The friction was the point.

---

## I8 — Trino broke on a branch switch
**Date**: 2026-07-29 · **Status**: fixed

**Symptom**: Every Trino query failed with `Invalid JSON file '/etc/trino/access-rules.json'`,
and the container couldn't even restart.

**Root cause**: Trino was started while a branch containing `access-control.properties` and
`access-rules.json` was checked out. Switching branches removed those files from the mounted
`./config` directory beneath the running container, which reads config only at startup.

**Fix**: `docker compose up -d --force-recreate trino`, which rebuilt the container from the
current branch's service definition rather than the stale one.

**Lesson**: Bind-mounted config plus branch switching means the running stack can silently
diverge from the checkout. `restart` reuses the old definition; `up --force-recreate`
doesn't.

---

## I9 — Paused Gold DAGs hung the orchestrator for 8 days
**Date**: 2026-07-22 → 2026-07-29 · **Status**: fixed; hardening still open

**Symptom**: Superset showed a hard gap after 07-21. Bronze and Silver were complete through
07-29; both Gold implementations stopped dead at 07-21. Orchestrator runs were marked
`failed` daily with no useful error.

**Root cause**: `gold_coincap_assets` and `gold_dbt_coincap_assets` were **paused** (most
likely during Superset dashboard work). Triggering a paused DAG creates a run in `queued`
that the scheduler never picks up, and `TriggerDagRunOperator(wait_for_completion=True)`
polls it forever with no timeout. 30 orphaned queued runs accumulated, several targeting
dates with no Silver data at all.

**Fix**: Cleared the stale queued runs, unpaused both DAGs, and rebuilt Gold over the
affected range in one pass using the range support from PR #15.

**Hardened (H1)**: the orchestrator now checks every downstream DAG's paused flag before
triggering anything and fails naming the offender, and all four trigger tasks carry an
`execution_timeout` so no wait can be indefinite. `test_every_trigger_task_has_an_execution_timeout`
fails if a future trigger task is added without one. Verified against the real metadata DB
by pausing `gold_coincap_assets` and watching the guard fire.

**Lesson**: The worst failures aren't loud. Two layers stayed green and produced fresh data
for 8 days while the layer everyone actually looks at was frozen.

---

## I10 — Bronze objects overwritten with wrong-day prices
**Date**: 2026-07-22 → 2026-07-28 · **Status**: mitigated (D028)

**Symptom**: Bronze holds one identical Bitcoin price (63799.552250) on 07-22, 07-23, 07-24,
07-25 **and** 07-27, plus a second (63708.900000) on 07-26 and 07-28. Silver holds distinct,
plausible values for those same dates — Bronze and Silver disagree.

**Root cause**: Two properties of the local fetch DAG combined. It fetched **live** `/assets`
but named the object from the run's `logical_date`, and it uploaded with
`load_bytes(..., replace=True)`. So any late or repeated run for a past date overwrote that
date's object with current prices. When the machine came back after being off, several
catch-up runs fired within seconds — `scheduled__2026-07-22` and `scheduled__2026-07-23`
both started at `2026-07-24T02:08`, two seconds apart — each storing the same response under
a different date. Manual triggers and cleared runs do this identically; the result is
indistinguishable.

**Mitigation, not a fix**: The bad objects remain. Silver was built before the overwrites and
still holds the good values, so **Silver is more trustworthy than Bronze for this window**
and must not be rebuilt from it. Recorded as D028; the "immutable landing zone" claim was
removed from `architecture.md`.

**Why it can't recur**: The cloud capture resolves its date from the wall clock at fetch
time, so a delayed or retried run still writes *today's* object with today's data. The sync
only copies dates Bronze lacks, and `overwrite` is opt-in.

**Lesson**: "Raw landing zone" and "mutable in place" are incompatible. And because Bronze
stored no fetch timestamp, this was inferred from a price coincidence rather than detected.

**Hardened (H5)**: snapshots now carry `api_timestamp_ms` and `fetched_at_utc`, so an object
fetched long after the date it is labelled with is directly visible to
`scripts/audit_bronze_provenance.py` (D033). The objects from this incident predate the
columns and remain unauditable.

---

## I11 — A fabricated flat-market day
**Date**: 2026-07-23 · **Status**: fixed

**Symptom**: In the Superset "Daily Price Change" chart, every coin sat at exactly 0.00% on
one date — indistinguishable from a genuinely flat market.

**Root cause**: A consequence of I10. `price_change_pct = (price - prev_price) / prev_price`,
so two adjacent dates holding the same observation yield exactly zero for every coin at once.

**Fix**: Added `dbt/tests/daily_snapshot_no_duplicate_fetch_dates.sql`, which fails when
*every* coin on a date is unchanged from the previous day. Requiring all coins is what makes
it safe — stablecoins sit near zero daily, so a per-coin threshold would false-positive.
The test fails on 07-23 today.

**Lesson**: Twenty assets never all close exactly flat. Impossible-in-nature patterns make
excellent assertions.

**Update (2026-07-30)**: Running the same signature across all history turned up a second
instance on 07-19 (I17), outside the window D028 had recorded. Both 07-19 and 07-23 have
now been repaired from `/assets/{id}/history`, and this test passes across all 107 dates.

---

## I12 — Out-of-order Gold left a permanent null
**Date**: 2026-07-19 · **Status**: fixed by rebuild; cause open

**Symptom**: 07-19 had a Gold row with a null `price_change_pct`, even though Silver held
both 07-18 and 07-19.

**Root cause**: Gold computes the day-over-day `LAG` at run time. 07-19's Gold ran before
07-18's Silver landed, so there was no prior day to compare against. Nothing recomputes it
when the missing day later arrives — the null is permanent until someone rebuilds.

**Fix**: Rebuilt Gold across 07-10 → 07-29.

**Hardened (H2)**: `daily_snapshot_no_stale_null_change` now fails when any Gold row has a
null `price_change_pct` while Silver *does* hold that coin's previous day — the exact
signature of a date built before its predecessor landed. Gold's correctness still depends
on build order; what changed is that getting it wrong is now loud the same day instead of
permanent and invisible.

---

## I13 — Silver missing a date Bronze had
**Date**: 2026-07-10 · **Status**: fixed

**Symptom**: A chart break that survived a full Gold rebuild.

**Root cause**: 07-10 was absent from **Silver** while present in Bronze — the Silver run for
that date never happened or failed. Gold cannot build what Silver lacks, and 07-11's change
was null in turn because its prior day was missing.

**Fix**: Built Silver for 07-10 from the existing Bronze object, then rebuilt Gold across the
range. No API calls needed — the data was already local.

**Lesson**: Layer coverage drifts independently. Nothing asserted that Silver covers Bronze,
or that Gold covers Silver.

**Hardened (H2)**: `gold_covers_every_silver_date` fails when any Silver date is missing
from either Gold implementation, so a date that never got built is caught by a test rather
than by someone noticing a break in a chart.

---

## I14 — Orchestrator ran before the capture
**Date**: 2026-07-29 · **Status**: fixed

**Symptom**: Every scheduled run synced the *previous* day's snapshot.

**Root cause**: The orchestrator was on `@daily` (00:00 UTC) while the capture cron runs at
00:30 UTC — it woke up 30 minutes too early, every day.

**Fix**: Moved the orchestrator to `30 1 * * *`, an hour after the capture, which also
absorbs GitHub's scheduled-run drift. The two crons are now coupled; noted in D027.

**Lesson**: 00:30 UTC is also the *safest* capture slot available. GitHub cron drift is
always late, so from just after midnight a delay moves further into the same UTC day and can
never change the partition label. A 23:45 UTC slot would be maximally fragile.

---

## I15 — dbt Gold couldn't process a range
**Date**: 2026-07-29 · **Status**: fixed

**Symptom**: Caught in review, not in production. A 7-day catch-up would have built 7 days of
Spark Gold and 1 day of dbt Gold.

**Root cause**: Range support (`start_date`/`end_date`) was added to Spark Gold in PR #13 but
not to Silver, dbt Gold, or dbt Gold tests.

**Fix**: All four now take ranges. `test_range_capable_dags_accept_start_and_end_date` fails
if any regresses.

**Lesson**: The two Gold implementations exist to be compared. A capability added to one and
not the other silently invalidates the comparison at exactly the interesting dates.

---

## I16 — dbt and Spark Gold disagree at gap boundaries
**Date**: 2026-07-29 · **Status**: open

**Symptom**: 07-22 has 20 rows in `gold.crypto.daily_snapshot` and 19 in
`gold.crypto_dbt.daily_snapshot`.

**Root cause**: D025 changed the *Spark* model to keep rows with a missing prior day and null
the change. The dbt model still has `where prev_price_usd is not null and prev_snapshot_date
= date_add('day', -1, snapshot_date)`, so it drops them. The implementations therefore
diverge on the first day after every gap.

**Fix**: The *model* was already brought in line by `be800bc` (the Superset PR), which
replaced the `where` with `case when` guards — so by the time H4 was picked up, only the
**stored data** still diverged: those dates had been built by the older model and nothing
rebuilds a Gold date when the model changes. Rebuilt 04-07, 07-10 and 07-22 in both
engines; `gold_implementations_agree_per_date` now asserts they stay in step.

**Lesson**: A model fix and the data it produced are two different things. Changing a
transform silently leaves every previously-built partition on the old logic, and the
incident stays open in the data long after it is closed in the code.

---

## I17 — A second duplicated-fetch pair, outside the documented window
**Date**: 2026-07-19 · **Status**: mitigated

**Symptom**: The Superset "Daily Price Change" chart showed a second all-zero day besides
the known 07-23 — every coin at exactly 0.00% on **07-19**.

**Root cause**: The same defect as I10, but earlier and outside the 07-22 → 07-28 window
D028 documents. The Bronze objects for 07-18 and 07-19 are identical *and carry the same
S3 LastModified*, `2026-07-20T20:24:23Z` — one live `/assets` response written under two
date labels by catch-up runs. `change_percent_24hr` is identical too (1.2134…), which no
two real days share. Silver was built from those objects, so Gold produced an exact 0.00%
change for all 20 coins.

**Fix**: Repaired 07-19 from `/assets/{id}/history` — a single-date backfill
(`anchor_snapshot_date=2026-07-20, backfill_days=1`), which merges over the duplicated row
in place — then rebuilt Gold for 07-19 **and 07-20**, whose change had been computed
against the bad value. BTC on 07-19 went from 65280.55 (07-18's price, a 0.00% change for
all 20 coins) to 64812.7375, a real −0.72% day.

Two properties of a repaired day, both expected:
- **Lower fidelity.** `change_percent_24hr` and `vwap_24hr` are null, because the history
  endpoints do not return them (D024).
- **A wider coin universe.** The backfill covers every coin in Silver's `coins` table, so
  07-19 has 25 rows where its neighbours have 20. The five extra coins have no 07-18 row,
  so their change is correctly null.

**07-23 too**: the duplicate pair from I10 proper was repaired the same way
(`anchor_snapshot_date=2026-07-24, backfill_days=1`), then Gold rebuilt for 07-23 and
07-24. BTC went from 65060.9 (07-22's price) to 66103.17, a real +1.60% day. No date in
the 107-date history now shows every coin unchanged from the previous day.

**Note**: Both members of a duplicated pair are suspect, not just the second. The fetch
happened on 07-20, so 07-18's row is *also* really a 07-20 observation. Only the duplicate
is detectable, so only the duplicate was repaired.

**Lesson**: D028 scoped the damage to the window we happened to look at. The detectable
signature — two adjacent dates sharing a price to the last decimal — was never run across
the whole history, so a second instance sat four days outside the boundary. When you find
a data defect, search for its signature everywhere before writing down its extent.

**Hardened (H5)**: the S3 `LastModified` evidence this incident turned on is destroyed by
any copy, and the sync copies every object. The fetch time now lives *inside* the snapshot
(D033), so it survives the trip from the capture bucket into Bronze.

---

## I18 — One coin without history aborts the whole backfill, mid-spend
**Date**: 2026-07-30 · **Status**: fixed

**Symptom**: The single-date backfill for 07-19 ran for six minutes, then died on
`404 ... Asset history not found` for `gamecredits`. Nothing was written, and the credits
spent on the ~15 coins fetched before it were gone. Airflow then scheduled a retry, which
would have re-fetched all of them on the way to the same 404.

**Root cause**: Two compounding defects. The coin universe comes from Silver's `coins`
table — every coin ever seen — but CoinCap returns 404 forever for delisted or renamed
assets, and the fetch loop treated any HTTP error as fatal. Worse, the task carried
`retries: 2`, so a task that spends credits was set up to spend them again from the start.

**Fix**: A 404 on a per-coin history endpoint now raises `CoinCapHistoryNotFound`, which
the loop logs and skips, reporting the skipped coins at the end; other statuses stay fatal.
Retries on the fetch task are now `0` — the per-minute 429 backoff inside `_fetch_json`
already covers the one failure that clears on its own (I4), and anything else is a human's
call, not something to pay for twice.

**Lesson**: Retries and metered resources are a bad pair. The retry count was inherited
from a DAG default written for free operations; nobody re-derived it for the one task in
the repo where each attempt costs money.

---

## I19 — Two Gold serving models were never backfilled, and one of them could not be
**Date**: 2026-07-31 · **Status**: fixed

**Symptom**: The Superset availability dashboard showed 98 days `partial` and only 9
`available` — 46% of the calendar `missing`, the rest almost entirely `partial`. It looked
like a reporting artifact left over from the flat-day repairs.

**Root cause**: It was not an artifact. `daily_snapshot` covered all 107 Silver dates, but
`mc_rank_change` and `weekly_roll_avg` held **9** — only the dates a daily run had touched.
Both are incremental models that had never been rebuilt across history, and
`data_availability_daily` compares row counts across all three, so it correctly reported
every one of the other 98 days as short.

`mc_rank_change` could not simply be backfilled, either. Its 14- and 30-day lookback CTEs
were filtered by date *only* when the `snapshot_date` variable was set; without it they
selected every date and joined on `coin_id` alone, so a full-refresh would have crossed
every date with every other date. The model was structurally single-date, and the only way
that stayed invisible is that it was only ever run one date at a time.

**Fix**: The lookback joins now match on `coin_id` **and** the offset date, which is correct
for both a single-date run and a full history rebuild. Both models were then rebuilt with
`--full-refresh`: each went from 9 dates to 107 (2,175 rows, matching `daily_snapshot`), and
all 98 `partial` days flipped to `available`.

A new dbt test, `gold_serving_models_agree_per_date`, fails when the three dbt serving
models disagree on per-date row counts.

**Lesson**: This is I9's lesson one layer over. D029 asserted that `daily_snapshot` covers
Silver and that the two Gold *implementations* agree — but nothing asserted anything about
the other two serving models, so they drifted for months while every test stayed green. The
availability table did report it, in a colour, on a dashboard. A report nobody has to
acknowledge is not an assertion; the same fact only became actionable once a test failed on
it. Coverage assertions have to name every model that serves, not just the flagship one.

**Related**: The same investigation showed that 77 of the 107 now-`available` days carry no
`volume_usd_24hr` or `vwap_24hr` at all (28% field coverage overall) — a known consequence
of backfilled days lacking those fields, but one the dashboard never surfaced. Now reported
as `volume_coverage_pct` / `vwap_coverage_pct` rather than folded into the status (D031).

---

## I20 — Cron drift outgrew the buffer, and every layer ran a day behind
**Date**: 2026-07-30 → 07-31 · **Status**: fixed

**Symptom**: Found while checking whether the platform was ready for the AI-agent layer.
At 2026-08-01 00:30 UTC, Silver, Spark Gold and dbt Gold all ended at **2026-07-30** — one
full day stale — even though the cloud capture for 07-31 had succeeded and Bronze had
nothing missing to complain about. Every DAG run in the window was green.

**Root cause**: The capture cron is 00:30 UTC and the orchestrator ran at 01:30 UTC, an
hour later by design (D027, the fix for I14). But GitHub's scheduled runs are best-effort
and only ever late: the capture actually completed at **03:40 UTC** on 07-30 and **03:59
UTC** on 07-31 — roughly 3.5 hours of drift, well past the one-hour buffer. So the
orchestrator ran *before* the capture it was meant to follow, found nothing new, skipped,
and each day's snapshot was picked up by the following day's run.

Nothing failed, and nothing was lost. The capture-freshness check (H3) tolerates a two-day
lag on purpose, precisely so a single late capture isn't treated as a dead upstream, and a
sync with nothing to do is *supposed* to skip.

**Fix**: Moved the orchestrator to `30 5 * * *` — five hours of headroom, still inside the
same UTC day so the sync sees the capture carrying today's date label (D034). Both crons
are now stated together in the orchestrator DAG, and
`test_orchestrator_runs_well_after_the_capture_cron` fails if the gap ever drops below four
hours.

**Lesson**: This is I14 again, with the same shape and a different number — two schedules,
each defensible alone, coupled by an assumption about a third party's punctuality that
nothing checked. The first fix chose an hour of headroom against a documented drift of
"5–30 minutes"; the drift grew, and the fix silently stopped working. A buffer sized to
observed behaviour is a guess with a decimal point on it. And the consequence was invisible
by construction: the failure mode of "a day late" is a pipeline that looks perfectly
healthy, one day at a time.

---

## I21 — Quiet trace settings also hid trace-write failures
**Date**: 2026-08-10 · **Status**: fixed before release

**Symptom**: The new fail-open trace test proved that an agent answer still succeeded when
the JSONL sink raised `OSError`, but the expected `Agent trace write failed` diagnostic was
missing. This happened after another test constructed a trace sink with console logging set
to `CRITICAL`.

**Root cause**: Normal event envelopes and emergency sink-failure diagnostics used the same
named logger. `JsonlAgentTrace` configures that shared logger to the requested
`AI_LOG_LEVEL`; a quiet sink therefore suppressed the `ERROR` emitted when any later trace
write failed. The data path correctly failed open, but its evidence path could fail silently.

**Fix**: Sink-write failures now use the tracing module's independent diagnostic logger,
which is not governed by the routine event-envelope verbosity. The regression test asserts
both properties together: the terminal answer survives and the write failure is visible.

**Lesson**: A fail-open observability component needs a failure signal outside the component
whose configuration or storage just failed. Log-level controls for routine telemetry must
not be able to silence the only indication that telemetry is being lost.

---

## I22 — A third of the first golden set asked about days local Gold does not have
**Date**: 2026-11-26 · **Status**: fixed before release

**Symptom**: The first oracle run (no API, reference SQL replayed through the agent loop)
skipped 7 of 23 answer cases because their reference returned no rows, and failed a
row-cap case that returned 50 rows where about 155 were expected. Every case that did pass
looked fine, including `ho-trap-null-30d-not-zero`, whose reference was `count(*) = 0`.

**Root cause**: 22 cases were written with August dates after 2026-08-10. Cloud capture
has kept running, but local Gold stops at 2026-08-10, the last time the laptop's transforms
ran. The empty-result preflight caught lookups. It could not catch aggregates: `COUNT`
over a missing date returns one row with `0`, and `AVG` over a half-present month returns a
real-looking number. A second, independent case bug surfaced the same way: Bitcoin has no
24-hour volume on any February 2026 day (all history-repaired, D024), so the "zero-filled
volume" trap returned NULL and had nothing to trap.

**Fix**: All case dates moved inside 2026-01-14 → 2026-08-10, with August-wide ranges moved
to July. The preflight now also rejects a one-row, all-zero/NULL reference unless the case
sets `allow_degenerate_reference`. A test pins every case date inside local coverage. The
volume trap moved to July, where 7 of 28 Bitcoin days lack volume. The next oracle run:
43/43 conclusive, 43/43 pass.

**Lesson**: An "is the result empty?" guard does not work for aggregates, which always
return a row. Ground truth needs a no-cost dry run against the real data before it is
allowed to score anything; the oracle found all of this before a single paid model call.

---

## I23 — An invalid API key scored as a perfect refusal rate
**Date**: 2026-11-26 · **Status**: fixed before release (the key itself is still invalid)

**Symptom**: The first paid dev run reported a 37% pass rate, a **100% refusal catch rate**,
0% execution accuracy, and zero tokens. Every trial's refusal reason was `Agent
infrastructure failed: unhandled errors in a TaskGroup (1 sub-exception)`.

**Root cause**: Two layers each hid the real error, a 401 `invalid x-api-key` from the
Messages API. (1) The loop raises `ProviderError` inside the MCP HTTP client's session,
whose task group re-raises it wrapped in an `ExceptionGroup`. The loop's `except
ProviderError` never matched; the catch-all produced the TaskGroup message. (2) The grader
treated any refusal on a refusal case as correct, so seven crashed trials counted as the
agent correctly declining unanswerable questions.

**Fix**: `_session_within` unwraps a single-leaf exception group that carries the loop's own
exception and re-raises the original, so the refusal now reads `Claude plan request
failed: … 401 …`. A regression test runs the loop against a gateway that, like the MCP client,
yields inside a task group. Grader v2 marks trials whose refusal came from infrastructure
(`Agent infrastructure failed`, `… request failed: …`, or an MCP session that never opened)
as **inconclusive**, with the cause in the report.

**Lesson**: A refusal is only evidence of judgement if a decision produced it. Any metric
that rewards refusing will also reward crashing unless the grader can tell the two apart.
And an exception-translating `except` chain stops working the moment an async context
manager wraps what passes through it.

---

## I24 — PLAN refused answerable questions from table descriptions it could not check
**Date**: 2026-11-26 · **Status**: fixed (`agent-loop-v3`)

**Symptom**: The first valid paid dev run (fast, `agent-loop-v1`) had a 14% over-refusal
rate, and every over-refusal ended at PLAN after a single `list_tables` call. "Ethereum's
market cap on 2026-08-05" was refused because "daily_snapshot does not include a market cap
column". It does: `market_cap_usd`. "Bitcoin's average price over 2026-03-12..03-18" was
refused because "no table supports a strict calendar-day average", although
`avg(price_usd)` over `daily_snapshot` answers it. On held-out the over-refusal rate was 28%.

**Root cause**: PLAN saw only table names and descriptions, while its prompt told it to
"refuse unsupported … facts". `daily_snapshot`'s description lists "price, market-cap
rank, and the day-over-day price change", so the model read the absence of "market cap"
in prose as the absence of a column. The live schema was only fetched in EXPLORE, after
the decision to refuse had already been made.

**Fix**: PLAN reads each allow-listed table's live schema (metadata calls, which do not
charge the query budget) and gets `live_columns` next to each description. EXPLORE reuses
those schemas. The first version (`agent-loop-v2`) caused a regression of its own:
`ans-top5-mcap-names` went from 3/3 pass on v1 to 0/3 on v2, with PLAN now refusing
because 2026-08-01 "may not exist". One refusal quoted "as of 2026-07-31" from the
`mc_rank_change` description as the end of coverage. `agent-loop-v3` adds that PLAN
cannot see rows, so dates in descriptions are not coverage bounds and whether a date
has data is left to EXECUTE and CHECK; the case returned to 3/3. Reports:
`ai_agent/eval/reports/{baseline,v2,after}-*-fast`, `v{1,2,3}-top5-repeat`.

**Lesson**: A model shown prose instead of structure will treat the prose as structure.
And a fix that adds context can shift a decision somewhere unrelated: v2's aggregate
improvement hid a consistent new failure that only a per-case comparison and repeated
trials exposed.

---

## I25 — On the fast profile, one engine retry does not fit the budget
**Date**: 2026-11-26 · **Status**: open (documented; not fixed)

**Symptom**: `retry-transient-execute` failed on the v1 baseline with `BUDGET_EXCEEDED`
after 9 tool calls. On v2 it passed, but only because PLAN stopped requesting a sample.

**Root cause**: The fast budget is 3 engine calls (`sample_rows`, `explain_query`,
`execute_query` each charge one). A recovery after a transient EXECUTE error re-drafts and
re-runs EXPLAIN, even on identical SQL, so sample + EXPLAIN + EXECUTE + EXPLAIN + EXECUTE
needs 5. Without a sample it needs 4 in production, because the server charges the budget
*before* Trino fails. The eval undercounts it: the planted fault raises on the client side
without reaching the server, so it charges nothing, and the case passes on 3.

**Fix**: None yet. Skipping the second EXPLAIN for identical SQL was rejected as the fix
for this round: it would make the eval case pass while a real transient error would
still exhaust the budget. Options are a fast-profile limit of 4, or not re-validating SQL
that already passed EXPLAIN in the same request. The eval README records the undercount
as a known grader limitation.

**Lesson**: A planted fault has to cost what the real fault costs, or the eval measures a
system that does not exist.

---

## I26 — Provider failures other than "request failed" still scored as correct refusals
**Date**: 2026-11-26 · **Status**: fixed before release (grader-v3) · **Found by**: PR #31 review

**Symptom**: None observed in a run yet; found in review. Grader-v2 (I23's fix) recognized
infrastructure refusals by message text: `Agent infrastructure failed` or `… request
failed: …`. The provider raises three other messages: `stopped with reason 'max_tokens'`
(or `'refusal'`), `returned N text blocks; expected one`, and `returned an invalid
structured response`. On a refusal case each would have been graded as the agent correctly
declining, although no decision was made.

**Root cause**: The grader matched the symptom (the refusal sentence) rather than the
event. Every provider failure already writes an `llm.completed` trace event with status
`failed`; the message differs by failure kind, the event does not.

**Fix**: `_infrastructure_error` treats any failed `llm.completed` event as an
infrastructure error, naming the stage and error type. `GRADER_VERSION` is `grader-v3`, so
`compare` reports runs graded by v2 as not comparable.

**Lesson**: I23's lesson applied only halfway. Telling a crash from a decision has to use
the structured record of what happened, not the text the crash happened to print.

---

## I27 — One unavailable table schema blocked questions about every table
**Date**: 2026-11-26 · **Status**: fixed before release · **Found by**: PR #31 review

**Symptom**: None observed in a run yet; found in review. D045 made the loop read every
allow-listed table's schema before PLAN. A failed read raised `ToolCallError` to the
request's outer handler, so metadata for `weekly_roll_avg` being unavailable would have
refused a Bitcoin price lookup that only needs `daily_snapshot`. Before D045 only the
selected tables' schemas were required.

**Root cause**: Moving a read earlier also widened what it is allowed to break. The new
prefetch inherited EXPLORE's fail-the-request semantics, which were right for selected
tables and wrong for all of them.

**Fix**: `_catalog_schemas` reads table by table and records a failed read as `None`. PLAN
then sees that table with `live_columns: null` and a status note saying the schema is
temporarily unavailable, not that it has no columns. The note is in the data rather than
the prompt, so the healthy-path prompt is unchanged from `agent-loop-v3`. If PLAN still
selects that table, EXPLORE retries the read once, and that failure is fatal, as before.
Two loop tests cover both paths.

**Lesson**: When a step moves earlier in a pipeline, check what its failure now blocks.

---

## I28 — Pins and comparisons trusted more than they checked
**Date**: 2026-11-26 · **Status**: fixed before release · **Found by**: PR #31 review

**Symptom**: None observed in a run yet; found in review. Two ways a before/after report
could mislead with no warning:

1. Snapshots were pinned once, before the references and the trials. A dbt rebuild during
   a run would grade agent results against references read from different data, while the
   report still showed the starting snapshot IDs.
2. `compare` checked the golden-set hash but not which cases were scored. A full run
   compared with a `--case` subset, another split, or a run that skipped a case at
   preflight would show its delta as if it covered the same cases.

**Root cause**: Both checks inspected the *inputs* that were the same (golden set,
starting snapshots), not what the run actually *covered* (data at the end, cases scored).

**Fix**: The runner re-reads snapshots after the last trial, stores
`table_snapshots_after` and `data_changed`, and prints a warning. A changed run has a
"Data changed during this run" banner in its report, and `compare` lists it under "Not
directly comparable". `compare` also flags scored case sets that differ, naming the cases
on each side. Reports written before this change lack both fields and are read as
unchanged. Running every query at a fixed snapshot (`FOR VERSION AS OF`) was rejected: it
would mean rewriting the agent's own SQL, which changes what is being measured.

**Lesson**: A pin records what a run started from; only a check at the end shows the run
stayed there.

---

## I29 — One day the capture never ran stranded a 107-day catch-up in Bronze
**Date**: 2026-11-26 · **Status**: fixed (code); catch-up run pending

**Symptom**: Silver, both Golds and `data_availability_daily` all ended at **2026-08-10**,
3.5 months stale, while the GitHub capture reported success every day through 11-26. The
stack had been off since 08-10, which is expected. But the first catch-up run after it came
back up, on 2026-11-26, failed too. Latest date per stage at 02:06 UTC on 11-27:

| Stage | Latest | Notes |
|-------|--------|-------|
| GitHub capture | 2026-11-26 | No run at all on 2026-10-11, between run 38029945246 (10-10) and 38211947429 (10-12) |
| Bronze (MinIO) | 2026-11-26 | The sync copied 107 dates, 08-11 → 11-26, missing 10-11 |
| Silver / Spark Gold / dbt Gold | 2026-08-10 | 118 dates each |

**Root cause**: The orchestrator handed the next jobs only the first and last synced dates
(`start_date=2026-08-11`, `end_date=2026-11-26`), and `resolve_target_dates` expanded those
back into a 108-day consecutive range. Silver's `wait_for_bronze` needs every date in
its range, so it logged `Checking 108 Bronze partition(s) -> missing=2026-10-11` once a
minute, hit its 3600 s timeout, did the same on the retry, and failed the orchestrator. Both
Gold jobs and the dbt tests were `upstream_failed`. The capture gap itself is GitHub
dropping a scheduled run outright. That is a different failure from the drift in I20:
there is no failed run to see, just no run.

The failure was **sticky**. Bronze now held the whole window, so every later sync would
find only the new day and process only that. The 107 dates would have stayed in Bronze
indefinitely, and no test would have noticed: the Gold coverage tests compare Gold
against Silver, and Silver was missing the same window.

Separately, two orchestrator runs (`scheduled__2026-08-10` and `scheduled__2026-11-25`)
started together when the scheduler came back. They synced the same dates and triggered
Silver over them twice, in parallel.

**Fix**: The sync's XCom already carried the exact `synced_dates` list. The orchestrator
now passes that list, as `dates`, instead of its endpoints. `resolve_target_dates` honours
`dates` (gaps allowed, sorted, de-duplicated, same 366-date cap), and all four downstream
jobs expose it as a param. `test_orchestrator_hands_downstream_the_exact_synced_dates`
renders the real trigger conf against a gapped sync result and checks the gap survives. The
orchestrator is now `max_active_runs=1`. To recover, run the orchestrator once with
`start_date=2026-08-11`, `end_date=2026-11-26` and `overwrite=true` (no CoinCap calls; see
the runbook). 2026-10-11 stays a gap: `/assets` is live-only, and a history repair would
carry price and market cap only (D032).

**Also seen**: The capture's completion times have drifted well past the orchestrator's 05:30
UTC slot again (runs started 06:57–10:15 UTC between 11-15 and 11-26). That is the I20 failure mode
coming back: each day would be processed a day late. It's not fixed here.

**Lesson**: Passing a set of dates as its endpoints assumes the set has no holes, and the
input here was a third party's best-effort schedule. H3 asks "is the newest file recent?"
and was right to stay quiet. No check asked "is every day in between present?", and
nothing needed to, until a gap and a range met. The worst part was not the failed run but
the run after it, which would have succeeded while stranding everything before it.

---

## I30 — The five-hour buffer ran out on 09-27, and nothing noticed for two months
**Date**: 2026-09-27 → 11-26 · **Status**: fixed

**Symptom**: Found while investigating I29. The capture's start times had drifted past the
orchestrator's 05:30 UTC slot (D034): 06:57–10:15 UTC between 11-15 and 11-26. The I20
failure mode was back. Any day the stack was up at 05:30 UTC, the run would find nothing new,
skip, and leave that day's snapshot for the next day's run. Every layer would run a day
behind, all green.

**Measured** (80 scheduled runs, `gh run list --workflow=daily-capture.yml --limit 80`;
start minus the 00:30 UTC slot, and every run took under a minute):

| Window | Median drift | Max |
|--------|-------------|-----|
| Jul 2026 (I20) | ~3.5h | ~3.5h |
| Sep 2026 | 4.6h | 5.5h |
| Oct 2026 | 5.3h | 6.5h |
| Nov 2026 | 6.7h | 9.8h (11-24, started 10:15 UTC) |
| Last 7 runs | 7.5h | 9.8h |

The first capture to finish after 05:30 was **2026-09-27** (05:30:32). Since then, **46 of
the next 60** finished after the slot. The actual damage was small only by luck: the stack
was off from 08-10 to 11-26 (I29). With `catchup=False`, a stack that boots after the capture
runs once at boot and does see that day's file.

**Root cause**: The same as I14 and I20. A fixed offset was sized to observed drift, and
the drift kept growing, about an hour a month. D034 called its test a "tripwire on the assumption",
but the test compared two cron *strings*. It could only fail if someone edited a cron, never
because GitHub got slower. The runbook did say "if completion times are creeping toward 05:30
UTC, move the orchestrator later", but that depended on someone looking, and nobody did for two months.

**Fix**: The orchestrator polls hourly at :15 (D047). The sync's existing skip makes every
poll before the file lands a cheap no-op, and the first poll after it processes it, at most an
hour later, whatever the drift. `test_orchestrator_runs_well_after_the_capture_cron` now
simulates the capture landing at every minute of its UTC day and fails if any landing waits
more than 60 minutes. Against the old `30 5 * * *` it reports a 1440-minute worst case.

**Lesson**: I14 and I20 already taught "a buffer sized to observed behaviour is a guess with
a decimal point on it". The fix for I20 was still a bigger buffer. A tripwire that checks the
config can't catch a change in the world, and a runbook line that says "keep an eye on it" is
not a check. The way out wasn't a better number. It was to stop needing one: the sync could
already tell "nothing yet" from "something new", so asking often enough made the arrival time
irrelevant.

---

## I31 — Two orchestrator runs started at boot despite `max_active_runs=1`, and the logs hid why Silver failed
**Date**: 2026-12-13 · **Status**: recorded; log fix landed (D048), double start not fixed

**Symptom**: The first boot after merging PR #32 (D046, D047) started **two** orchestrator
runs at 18:29:05 UTC, `scheduled__2026-11-28T05:30` and `scheduled__2026-12-12T05:30`. Both were
on the *old* 05:30 grid, although the merged DAG said `15 * * * *` and `max_active_runs=1`. Both
synced the same 14 dates (11-29 → 12-13, 12-03 missing) and triggered Silver over them at
18:29:12. Each Silver run failed all three attempts, with 7, 6 and then 5 of the 14 dates
failing in one of them. Both orchestrators' `trigger_silver_assets` then failed with
`silver_coincap_assets failed with failed states failed`.

**Root cause**: The scheduler creates runs from what the metadata DB holds about the DAG,
not from the file on disk. The stack had been down since 11-28, so at boot the DB still held
the pre-#32 DAG: the 05:30 cron and no run limit. The scheduler created the overdue
11-28 run and the latest 12-12 run (`catchup=False`) before the DAG processor re-parsed the
changed file. `DagModel.last_parsed_time` was 18:30:09, 64 s after both runs started. From
then on the limit held: the catch-up triggered at 18:30:50 stayed `queued` until 18:58:54,
when the 12-12 run finished.

The two Silver runs failed on each other, not on the data. `silver_transform.py` runs
`MERGE INTO silver.crypto.coins` for every date, and Iceberg's conflict check rejects a
commit when another writer added files that could match the same rows:
`ValidationException: Found conflicting files that can contain records matching true`. Two
runs walking the same date list in step collided on about half the dates.

Finding that took most of the investigation. The cause was at line 1236 of a ~1600-line
attempt log, inside one WARNING block of Spark stderr. The task's own error said only which
dates failed, and the orchestrator's error named neither a date nor a cause.

**Impact**: None on data. Both Silver writes are idempotent (`MERGE INTO` + per-date
`overwritePartitions()`), and every date from 11-27 to 12-13 landed with 20 rows in at
least one run. The risk was stranding: if both orchestrators had failed, neither would have
triggered Gold for those dates, and the hourly poll would never offer them again (I29). One
manual intervention, marking the 11-28 run failed at 18:45:33, came 14 s after its retry had
already triggered a new Silver run. The second round succeeded anyway (18:45 → 18:53), and
the 12-12 run carried both Golds and the dbt tests through by 18:58. Airflow now shows the
11-28 run as `success`, because the scheduler re-evaluated it after its remaining tasks were
skipped. That is wrong, but only on the label.

**Fix**: The logging half is fixed. Every Spark and dbt subprocess now goes through
`utils.subprocess_runner.run_streaming` (D048). It streams output line by line, keeps output
written before a timeout, logs error lines at ERROR, and puts each failed date's cause in
the task's final error. Today's failure would end with
`2026-12-10: org.apache.iceberg.exceptions.ValidationException: Found conflicting files ...`.

The double start is **not fixed**. The runbook now says how to spot it after a boot. A guard
would be `max_active_runs=1` on Silver and both Gold DAGs. Those files did not change
across the downtime, so a second triggered run would have queued instead of colliding.

**Lesson**: A DAG setting is a fact about the metadata DB, not the file, until the file has
been parsed. A change merged while the stack is down takes effect about a minute *after* the
first scheduling decisions it was meant to govern. The logs made it worse: they recorded
everything and surfaced nothing. An error message that says "failed" without a cause sends
the reader to the noisiest place in the system to find it.

---

## Hardening items

None open. H1–H6 have all landed.

### Landed

| ID | Item | Addresses | How it fails now |
|----|------|-----------|------------------|
| H1 | Paused-DAG check + `execution_timeout` on every trigger task | I9 | The orchestrator task fails within seconds, naming the paused DAG |
| H2 | Coverage and cross-implementation dbt tests | I9, I12, I13 | A missing date or a stale null fails the dbt test DAG the same day |
| H6 | Per-date row-count agreement across the three dbt serving models | I19 | A serving model that stops being built fails the dbt test DAG the same day |
| H3 | Capture-freshness assertion in the sync | I1 | A bucket that stopped receiving files fails instead of skipping |
| H4 | dbt Gold reconciled with Spark Gold (data rebuilt) | I16, I3 | `gold_implementations_agree_per_date` fails on any divergence |
| H5 | Fetch provenance recorded in Bronze | I6, I10, I17 | `scripts/audit_bronze_provenance.py` names any date whose fetch time doesn't fit its label |

**On H5's limits**, because they are the interesting part. Every snapshot now carries
`api_timestamp_ms` and `fetched_at_utc`, written by one builder both writers share, so the
next mislabelled object is evidence rather than inference (D033). But it makes the *next*
instance detectable, not the past ones: the 37 dates already in Bronze have no provenance
columns and never will, so the audit reports them as unauditable rather than clean, and
I10/I17 stay historically inferred. The defect it detects is already prevented structurally
by D027 — the cloud capture takes its date from the wall clock at fetch time — so this is
the evidence layer behind that guarantee, not the guarantee itself.

---

## I32 — Today's boot runs built Gold for 11-27 → 12-13 before the catch-up filled Silver behind it
**Date**: 2026-12-13 · **Status**: cause fixed (D051); repair run pending once the catch-up finishes

**Symptom**: No task failed. A Codex review of PR #36 asked what happens to *later* Gold dates
when an earlier Silver date is repaired. Checking the live tables answered it. Both
`daily_snapshot` tables had `price_change_pct` null for **all 20 coins on 2026-11-27**. Both
rank-change tables had the 14-day comparison null for all 20 coins **every day from 11-27 to
12-10**, and the 30-day one for the whole 11-27 → 12-13 range. Silver held every predecessor
date by then.

**Root cause**: Gold computes changes against earlier Silver dates when it runs, and nothing
recomputes them later. That is the I12 signature, at a larger scale. Gold for 11-27 → 12-13
was built while Silver had nothing from 08-11 to 11-26, because I29 had stranded that window.
Most of it came from today's two boot runs (I31), which finished by 18:58 UTC. The earliest
dates may date from the 11-28 session; I did not check which run built which. The catch-up
that filled Silver started at 18:58 and finished Silver at 19:25. So 11-27's Gold saw no
11-26, and each later date's 14- and 30-day look-backs landed in the empty window. The
catch-up then rebuilt only its own window, 08-11 → 11-26.

The first draft of D051 would have repeated this. It retried a date missing from Silver, but
not the later Gold dates that had read the gap. Those dates already had rows, so the
next run would have seen every layer "current" and skipped.

**Fix**: D051's `plan_target_dates` now rebuilds every captured date up to 30 days after any
Silver date it writes (`gold_dependents`, `GOLD_LOOKBACK_DAYS = 30`, Gold's longest look-back).
It also counts a date done for Gold only when all three per-date tables hold it, so a build
that failed halfway is retried. The existing damage needs one orchestrator run over
11-27 → 12-13 with `overwrite=true` once the catch-up finishes.

**Lesson**: "Every date has rows" is not "every date is right" when a row's values depend on
other dates. A completeness check must know the dependency horizon of what it checks. A
catch-up should rebuild forward from the oldest date it touches, not only its own window.
`daily_snapshot_no_stale_null_change` catches the daily-change half, but only when it runs
on 11-27 *after* Silver has 11-26. Nothing in the pipeline schedules that run, and no test
checks the 14- and 30-day comparisons at all.

---

## I33 — The agent service accepted requests for any `Host`, so a web page could reach it by DNS rebinding
**Date**: 2026-12-13 · **Status**: fixed (D049, PR #37)

**Symptom**: Nothing failed and nothing was observed. While building the agent web UI,
comparing the two HTTP frontends showed the gap. The MCP server rejects any `Host` or
`Origin` that isn't loopback (D038). The agent's FastAPI app on `127.0.0.1:8010` checked
neither. It answered `POST /v1/questions` for any `Host` header.

**Root cause**: The agent service's threat model was "only the local user can connect", and
the loopback bind was taken to enforce it. A loopback bind stops other machines, not other
web pages. A site you visit can point its own hostname at 127.0.0.1 after the page loads
(DNS rebinding). The browser then treats the agent as that site's origin, so the page can
POST questions and read the replies. Each one spends Anthropic budget and returns Gold rows.
Same-origin rules didn't help, because after rebinding the requests *are* same-origin. The
guard existed on one frontend and was never carried to the second, because the agent was
built as an API for a terminal client, not something a browser would ever load.

**Fix**: The app now refuses any request whose `Host` hostname isn't `127.0.0.1`,
`localhost` or `::1`, with HTTP 400. It parses the header with `urlsplit`, because
Starlette's `TrustedHostMiddleware` splits on the first `:` and mangles `[::1]:8010`. Tests
cover a foreign host, `testserver`, `0.0.0.0`, and all three loopback forms, so the app
tests now use a loopback base URL.

**Lesson**: "Bound to loopback" answers which machines can connect, not which pages can.
Any local HTTP service a browser can reach needs its own `Host` check, and a guard
written for one frontend should be checked on every sibling. Adding a browser UI was what
made the risk obvious, but the exposure was the same before it.

---

## I34 — `stack.ps1` never passed `-d` or `-v` to docker, so `up` ran attached and skipped the catch-up
**Date**: 2026-12-15 · **Status**: fixed (this PR); the bug dates from 2026-07-08

**Symptom**: Running `.\scripts\stack.ps1 up` to try the agent UI printed `Attaching to
airflow-init-1, …`, then streamed every container's logs and never returned. The catch-up
run that D051 starts after `up` never started, and neither did `-Wait`'s coverage report.
Pressing Ctrl-C in that tab, the natural way to get the prompt back, would have stopped
every container.

**Root cause**: `Invoke-Docker` was an *advanced* PowerShell function. Its
`[Parameter(ValueFromRemainingArguments)]` attribute turns that on, and with it come
PowerShell's common parameters, which can be abbreviated. So `Invoke-Docker compose up -d`
bound `-d` to `-Debug`, and docker got `compose up`. A five-line check confirmed it: the
function received `[compose up]` with `Debug` bound. The same thing turned `down -v` into
`-Verbose`, so `stack.ps1 down -Volumes` has never deleted a volume, despite the README.
The Superset `up -d` also ran attached. `-T` and `-f` were unaffected, because no common
parameter starts with those letters. The wrapper has had this shape since the script was
written on 2026-07-08. Until D051 the only cost was a tab that stayed attached, which
looked like normal compose output. D051 put the catch-up *after* `compose up`, and that
made the bug matter.

The damage was smaller than it looked: the containers do run, and the hourly orchestrator
poll (D047) runs inside them. The catch-up arrives at the next `:15` instead of right away.

**Fix**: `Invoke-Docker` is now a plain function with no `param()` block, so every word
reaches docker through `$args`. The calls also use long flags (`--detach`, `--volumes`,
`--follow`) as a second guard. `tests/test_stack_script.py` takes the real function out of
the script and runs it in PowerShell against a stub `docker`, then checks that each flag
arrives. Run against the old script, the same check prints `compose up` and `compose down`.

**Lesson**: In PowerShell, a wrapper that forwards arguments to a native program must not
be an advanced function: the shell quietly takes any short flag that prefixes `-Debug`,
`-Verbose` or another common parameter. It also took the script to have an *after* step
for the bug to show. A command that does the main thing and then silently stops short is
easy to read as "working". `-Wait` existed to make the end visible, but it sat on the
step that never ran.

---

## I35 — Drift carried the capture past a whole UTC day, so 2026-12-03 was never captured
**Date**: 2026-12-15 · **Status**: fixed (this PR); the day was rebuilt from history (D054)

**Symptom**: Coverage listed **2026-12-03** as never captured, next to 2026-10-11 (I29). The
runbook filed both as "days GitHub dropped". The capture workflow showed no failure: every
run in December was green.

**Root cause**: Not a dropped run this time, but drift. The cron is `30 0 * * *`, and the run
starts (`gh run list --workflow daily-capture.yml`) had grown later every day:

| Run | Started (UTC) | Late by |
|-----|---------------|---------|
| 46691380789 | 2026-12-01 16:27 | 16.0h |
| 46979176346 | 2026-12-02 21:53 | 21.4h |
| 47242633805 | 2026-12-04 01:20 | 24.8h after the 12-03 slot |

27.5 hours passed between two runs, and no run started during 2026-12-03 UTC. The script
labels its snapshot with the UTC date *at fetch time* (`datetime.now(timezone.utc).date()`),
which is right for a live endpoint, so the 01:20 run filed its data as 12-04. Nothing ever
asked for 12-03. GitHub's run list cannot say whether the 12-03 slot ran 24.8h late or was
dropped and the 12-04 slot ran 0.8h late. Either way the outcome is the same. Drift
fell back to 7.7–15.1h by 12-05 → 12-14, but any day it passes 24h, a day goes missing.

I30 and the capture doc had already noted that drift "would only cross a day boundary past
~23.5h", and drift had been at 9.8h only nine days before. The single daily slot was the
weak point: one run per day means one chance per day, and GitHub controls the timing.

**Fix**: The workflow now fires every four hours (`17 */4 * * *`, six slots per UTC day),
and only the first run of a day captures (D053). Before any CoinCap call, the script lists
today's exact key and exits 0 if it's there, so the other five runs cost no API credits.
The upload uses `IfNoneMatch="*"`, so a run can never replace a snapshot that is already
there. The existence check needs `s3:ListBucket` on the writer key. Until the grant is in
place, the check gets AccessDenied, warns, and captures anyway (fail open). That spends
credits but never loses a day. `tests/test_capture_daily_snapshot.py` covers the skip, the
fail-open path and the conditional write.

2026-12-03 itself was rebuilt from `/assets/{id}/history` at reduced fidelity (price and
market cap only; see D054). 2026-10-11 stays as I29 left it.

**Lesson**: "Late, never early" made drift look harmless, since the date label is taken
at fetch time. But a scheduler that may start a job anywhere in the next day gives no
guarantee for any particular day. Fixing the label (a `--date` from the slot) would have
filed a live 12-04 price under 12-03, which is I10 in another form. Giving every day more
than one chance, and making the extra chances free, does fix it. Two gaps had been
written down under one cause. Only the run timestamps told them apart.

## I36 — The Ask button and the Ask view shared `id="ask"`, so every question blanked the page
**Date**: 2026-12-15 · **Status**: fixed (this PR)

**Symptom**: After asking a question in the web UI, the Ask tab emptied: the conversation,
the question box and the examples were gone, and the section showed only the word
"Asking", then "Ask". The other tabs still worked. The user reported it the same day as
"agent service broke? check after making an agent request it breaks". I looked at the
service, not the page: the request log showed questions reaching the preview server on
port 8011, whose stand-in agent refuses on purpose, so I closed it as "working as
designed". The bug turned up hours later while checking the result tables (D057) in the
browser.

**Root cause**: The Market tab PR (D052) wrapped the Ask page in
`<section class="view" id="ask">` so `main.js` could route `#ask`. The submit button was
already `<button id="ask">`. `getElementById` returns the first match, which is the
section, so `app.js` bound `askButton` to the whole view. `setBusy()` sets
`askButton.textContent = "Asking"`, which replaced everything inside the section. The
request itself still ran and answered; there was nowhere left to show it. No test loaded the
page and asked a question, and the Market and Data health checks in the browser never used
the Ask tab.

**Fix**: The button is now `id="ask-button"`. `test_ui_page_ids_are_unique` fails on any
repeated `id` in `index.html`; it fails on the old page.

Confirming the fix in the browser hit a second, smaller problem: the browser kept running
its cached `app.js` after the file changed, and only a forced refetch showed the fix. The
UI files were sent with no cache policy, so the browser guessed a lifetime. The service now
sends `Cache-Control: no-cache` on `/ui/`, so every load revalidates, which costs a 304 on
loopback.

**Lesson**: A report that "it breaks after a request" names the page, not the server. Reproduce
the user's steps in the same place before concluding it works. And a duplicate id in plain
DOM code is never an error, only the wrong element, so it is worth a test.

## I37 — Market counted a gain that looked flat

On 2026-12-15 the 14-day view counted three gainers but only two rows showed a plus
sign. USDC had risen by less than 0.005%. The count used the stored change and the
shared percentage formatter rounded it to 0.00%. USDT had the same issue in reverse.

Market now shows extra decimals for small moves and a directional bound below
0.0001%. The calculation stays at full precision. The browser calculation tests
cover both signs and a true zero. Check a chart's labels against its totals, especially
when values cluster around zero.

## I38 — The Ask composer covered the answer rows

On 2026-12-15 a browser check with a three-row fixture showed the chart and table
header but the question box covered the rows and Evidence. The sticky composer
occupied the bottom of the viewport while the page scrolled the answer into view.
The composer now follows the answer in normal flow. The same fixture showed all
three rows and the SQL disclosure. Check a populated answer at laptop height as
well as the empty form.

## I39 — The chart check dropped every chart the model asked for
**Date**: 2026-12-15 · **Status**: fixed (PR #45)

**Symptom**: The first paid dev run on `agent-loop-v4` (`ai_agent/eval/reports/v4-dev-fast.md`)
passed every conclusive case, but `advisory: result_view` was 0 of 3. No answer under the
three chart cases showed a chart, only the plain table. The run report holds no traces, so the
miss looked like the model choosing not to ask.

**Root cause**: The model had asked. Replaying the three questions with a trace sink showed a
bar for the worst-drop ranking, a line for November's Bitcoin prices and a bar for market caps,
each followed by `result_view_rejected` with "a bar view names x/y, not columns". The model
sent `columns` with every chart as well, to order the table under it. The first
`check_result_view` (D057, PR #44) accepted `columns` only on `kind="table"` and rejected the
whole view otherwise. That restriction protected nothing: a column order is harmless under a
chart. The unit tests encoded the same assumption, and the oracle's views left `columns` empty,
so the free oracle run passed 3 of 3 and could not catch it. PR #44 merged before the fix was
pushed to its branch, so `main` dropped every chart from the merge until #45.

**Fix**: `columns` is the table's reading order under any view; `x`/`y` are required for a line
or bar and ignored on a table. The prompt says so, and the tests now include a chart that sends
`columns`. A replay of the three questions kept all three views.

**Lesson**: A validator written before seeing real model output encodes a guess about its shape.
Reject only what would make the result wrong, not what is merely unexpected. And an oracle that
builds its inputs the way the validator expects can only confirm the validator, never test it.

## I40 — Ranks and counts under an answer were formatted as money
**Date**: 2026-12-15 · **Status**: fixed

**Symptom**: Found in review of #44 (D057), not by a user. A result column named
`price_change_rank` would show ranks 1, 2, 3 as `$1.00`, `$2.00`, `$3.00` in the table under
an answer and in its chart labels, and `volume_row_count` would show a row count in dollars.

**Root cause**: `columnFormat` in `ui/results.js` picks a unit from the column name, and the
money rule matched `usd|price|market_cap|volume` anywhere in it. Gold names many ranks and
counts after the measure they rank or count (`price_change_rank`, `volume_row_count`,
`mc_rank_diff_14d`), so a substring test reads them as that measure. The unit tests used only
`price_usd`-style names.

**Fix**: A name with a `rank` or `count` segment is a plain number, tested before the percent
and money rules. `columnFormat` is exported and `ai_agent/tests/results-format.test.mjs` covers
ranks, counts and the units that must stay.

**Lesson**: Inferring a unit from a name needs the whole naming scheme in mind, including the
names that mention a measure without being one. Test it against the real column list
(`dbt/models/gold/schema.yml`), not just the obvious names.

## I41 — A filtered mobile snapshot wrapped coin names one letter at a time

**2026-12-16** · Fixed in review

At 375px, searching for Solana left one result. The sticky name column shrank
to the smallest width allowed by `overflow-wrap: anywhere`, so the name ran
vertically down the screen. The label now reserves 5.5rem and the figures scroll
beside it. Check the one-row and empty states as well as the full table on mobile.

## I42 — An API outage was shown as the agent declining the question

**2026-12-20** · Found in a UI review, fixed in the same branch (D065)

With an invalid `ANTHROPIC_API_KEY`, Ask replied "Not answered" followed by
`Claude plan request failed: Error code: 401 - {'type': 'error', 'error': {'type':
'authentication_error', ...}}`. The MCP server being down read "Not answered · Agent
infrastructure failed: unhandled errors in a TaskGroup (1 sub-exception)". The loop turns
every failure into `refusal_reason`, and the UI drew every `refusal_reason` the same
way, so an outage and a considered refusal looked identical. A reader might rephrase a
question that could never have succeeded.

**Fix**: the envelope carries a separate `service_failure` with a readable message and
whether a retry can help. The UI draws it as an outage with Try again. The raw text
stays in `refusal_reason` for the grader. Verified live: an invalid key showed "The
model service failed · The Anthropic API rejected the API key (HTTP 401)". A stopped MCP
server showed "The data service is unreachable", classified through the real httpx
`ConnectError` inside its exception group.

**Lesson**: a terminal state that can mean "no" or "broken" needs a field that says
which. Test the failure path with the real failure (a wrong key, a stopped server), not
only a fake exception.

## I43 — Two merged PRs both claimed D062

**2026-12-20** · Fixed before merge

#50 (Gold export) and #49 (coin colors and logos) were written in parallel, and each
added a `D062`. #50 merged first, so #49 conflicted in `decisions.md` with two entries
under one number. #49's entries were renumbered to D063 and D064 in the merge commit,
along with the one reference in `evolution.md`. Commit messages on #49 still say
D062/D063 and can't be changed. This is the same failure CLAUDE.md records for D027.

**Lesson**: a D or I number is only reserved once it is on `main`. Re-check the highest
number against `origin/main` just before merging, not only when the branch starts.

## I44 — `stack.ps1 down` never stopped Superset

**2026-12-20** · Found while measuring container memory, fixed in the same branch (D067)

Superset and its database were up for five days, including across stack restarts.
`stack.ps1 down` runs `docker compose down`, and Compose leaves a service with a profile
out of `down` and `logs` unless that profile is named on the command line, even while the
container is running. `docker compose --dry-run down` listed every service except
`superset`, `superset-db` and `superset-init`. `compose ps` does list profiled containers,
so the status output looked normal and hid the gap. With Trino stopped, Superset kept
running against nothing, and `restart: unless-stopped` brought it back after reboots.

**Fix**: `stack.ps1` and the Makefile name `--profile serving --profile tools` on every
stop and log command. A dry run with the profiles removes all four profiled containers.
The opt-in services also use `restart: "no"` now (D067).

**Lesson**: a Compose profile changes what `down` and `logs` reach, not only what `up`
starts. Check a stop command with `--dry-run` after adding a profile.

## I45 — Market showed "+2.17%" over a 60-day window that fell 38%

**2026-12-21** · Found in a UI review, fixed in the same branch (D068)

With 60 days selected, the Market cap tile read "+2.17% since Dec 5" above a line falling
from $2.61T to $1.61T. The comparison started at the first date on which *all* of today's 20
coins had a row. One coin was missing on most earlier days, so the baseline slid from Oct 23
to Dec 5, after the fall. The date was on the tile, so it was accurate but answered a
different question. The written overview was given the same figure as a fact.

**Fix**: compare the coins that reported on the window's first day with those same coins now.
The tile reads "−38.4% since Oct 23 · same 19 coins".

**Lesson**: a strict rule for a fair comparison can quietly change what is being compared.
Restrict both sides to what they share before moving the baseline.

## I46 — A dead Anthropic sign-in was reported as "rejected the request (HTTP 400)"

**2026-12-21** · Found while testing the UI, message fixed in the same branch

Every overview failed with `user_oauth refresh failed (HTTP 400): {'error':
'invalid_grant', ...}`. The page said only "The Anthropic API rejected the request (HTTP
400)". D066 covered an expired sign-in as a 401, but the SDK renews the token before calling
the API, and the token endpoint answers a dead refresh token with 400. The agent's
`/health` was `ok` and `ant auth status` still listed the account throughout, because neither
one tries the credential.

**Fix**: `describe_api_failure` recognises this error and says to run `ant auth login` and
restart the agent. Why the saved sign-in stopped working is not known.

**Lesson**: "the service started" does not show that a sign-in works. Only a model call does.

## I47 — Every `ant auth login` sign-in died at its first renewal on Windows

**2026-12-21** · Cause of the `invalid_grant` errors in I46, fixed on
`fix/sign-in-renewal-and-sonnet-5-5`

A sign-in made on 2026-12-20 at 15:09 worked that day. The next day every model call failed
with `Refresh token not found or invalid`. The saved file still dated from the sign-in, but its
folder had changed on 2026-12-21 at 14:13.

**Root cause**: a refresh token works once, and each renewal returns a replacement. The
Anthropic SDK (0.120.2 here, and still in 0.125.0) saves it with `os.fchmod`, which Python has
on Windows only from 3.13. On 3.12 the save raised `AttributeError` after Anthropic had already
retired the old token, so the file kept a dead one. Reproduced with dummy values. The original
crash itself was not in any log; the folder's timestamp fits its temporary file being created
and removed.

**Fix**: `provider.py` supplies a do-nothing `os.fchmod` when Python has none, and a test renews
an expired dummy sign-in and checks that the new token is saved. The SDK fixed this in 2.9.0.
Moving up two major versions was not worth it for this alone.

**Lesson**: signing in again would have looked like a fix and failed at the next renewal. When a
credential dies early, check that its renewal is being saved.

## I48 — Good commentary was thrown away for saying "14 days"

**2026-12-21** · Found on the first real Sonnet 5.5 call, fixed in the same branch

The 1-day commentary came back `rejected: figures not on the page: 14`. The day before, Sonnet 5's
180-day commentary had been rejected for the same reason. Both had given the period of the rank
moves, correctly. The model knew that period only from the field name `rank_moves_14d`, and the
check that every figure is in the facts reads values, not field names. The 14-day window never
hit this, because its facts already say "last 14 days".

**Fix**: the field is now `rank_moves` with `"period": "last 14 days"` as a value.

**Lesson**: whatever the model may quote has to be where the check looks. A rejection shown to the
reader as "not shown" is worth reading: here the check was wrong, not the model.

> The two parallel branches both recorded I54. Use **I54 grounding** for counting and **I54 UI** for chart labels. Both original entries are preserved below.

## I49 — Ask refused a 45-day rank comparison before querying the data

**2026-12-21** · Reproduced in the UI, recorded for evaluation. Agent behavior unchanged.

Fast (Sonnet 5.5, agent-loop-v4) said rank changes were available only for 14 and 30 days.
The request trace ends at PLAN after schema discovery. The planner treated the two stored
changes as a limit on comparisons even though it identified daily ranks in its explanation.

A read-only query through the same Fast MCP tools matched 19 coins across Nov 6 and Dec 21.
UNUS SED LEO rose from 17 to 12 and Monero fell from 12 to 16. Cardano and Ethena USDe each
appeared on only one date. The SQL guardrail accepted the comparison.

**Status** — Open. Golden set `2026-12-21.1` adds the original wording, two fixed rank
comparisons and a price comparison. Measure the current behavior before changing the agent.

## I50 — A 44-day rank change passed the 45-day reference three times

**2026-12-21** · Found reviewing the [Sonnet 5.5 Fast baseline](../ai_agent/eval/reports/lookbacks-sonnet-5-5-fast.json)

All three `trap-rank-45d-fixed` trials passed. Replaying their SQL on the pinned snapshot
showed Nov 7 to Dec 21, 44 elapsed days. The reference compares Nov 6 to Dec 21. Two queries
excluded Nov 6 with a strict lower bound and one subtracted 44 days. All three used each
coin's first and last available rows, so a coin missing either endpoint could still qualify.

The question's wording, “over the 45 days ending”, allows a 45-date inclusive window.
The reference expects 45 elapsed days. It grades names and signed changes only. UNUS SED LEO
was 17th and Monero 12th on both Nov 6 and Nov 7, so the answers matched at +5 and −4
even though several other ranks differed.

**Status** — Open. Keep the original baseline. A future case should explicitly ask for dates
exactly 45 days apart and include both dates in the expected output, ideally on a snapshot
where moving the start date changes the winners.

## I51 — A complete leaderboard failed on row count while two prose errors went unscored

**2026-12-21** · Found in the [PLAN v5 comparison](../ai_agent/eval/reports/lookbacks-exact-dates-v4-v5.md).

The original 45-day question went from three refusals to three answers. All three
still failed with `row count 19 != reference 2`. The agent identified both extremes
and returned every matched coin. The old reference allowed only the two extremes.

**Resolution** — D071 allows a separately verified full leaderboard for this question.
Replaying the three saved queries against the same snapshots passed the new check.
All nine negative controls failed as intended.

**Still open** — Six coins held their rank. The three answers reported seven, six and
five respectively. A correct table and a mention of each winner are insufficient to
validate those counts. The original reports keep their original scores.

**Follow-up, 2026-12-23 (D072)** — Replayed the three SQL shapes with the latest
date capped at December 22. All three returned 19 rows and produced six unchanged
ranks. On each result, injected drafts reporting seven or five were replaced.
The verified summary passed through unchanged. These checks used local Trino and
scripted drafts. The original model runs retain their scores.

## I52 — Every grounding advisory failed while every main answer was correct

**2026-12-23** · [Sonnet 5.5 Fast, 15 lookback trials](../ai_agent/eval/reports/lookbacks-exact-dates-v5-v6.md).

**Symptom** — All 15 trials passed and all 15 draft grounding advisories failed.
The answer writer copied the verified summary in every case. An independent
calculation from the daily snapshots confirmed all 15 main answers.

**Cause** — The advisory combines main answer replacement with caveat removal.
The conservative quantity detector removed 25 of 38 model caveats. The word
“both” triggered 19 removals, including accurate descriptions of date coverage.
“Two” accounted for four and “45” for two. No main answer was replaced.

**Status** — The comparison separates these outcomes using trace metadata.
The agent and grader are unchanged. Report the two actions separately in future
evals and test valid coverage caveats before changing the filter. A fallback
event alone cannot establish a numerical mistake.

## I53 — Grounding replaced correct rank explanations with a row count

**2026-12-23** · [Blind Sonnet 5.5 Fast review](../ai_agent/eval/reports/lookbacks-v6-blind-review.md).

**Symptom** — Three correct drafts became “The table shows 2 rows.” All three
passed the automated checks. In the October 4 case the user lost the headline
that Chainlink rose five places and Rain fell six.

**Cause** — The drafts differed from the required numerical wording. The SQL
returned the dates, names and signed changes but omitted the individual ranks.
The renderer needs both ranks to compute moves and falls back to the row count
for a wide result. The grounding score accepts this accurate but incomplete text.

**Status** — Open. The experiment kept the fallback unchanged. A regression
check should require the final headline to retain the named extremes and their
signed changes when the result supports them. Test ties and incomplete rows
before expanding the renderer.

**Follow-up, 2026-12-23 (D073)** — The local replay retained all 15 main drafts
and 31 of 32 caveats. This includes the three lost headlines and the SQL top-ten
disclosure. The ten rows did not establish the estimate of 20 coins per date, so
the filter removed that caveat. All 45 altered answers triggered the fallback.
The incomplete ten-row comparison still failed the independent business check.

## I54 — Fresh counting drafts scored zero despite six correct totals

**2026-12-23** · [Seven-case blind review](../ai_agent/eval/reports/lookbacks-v7-blind-review.md).

All six drafts stated the correct unchanged count followed by dates and a list
of coins and ranks. The advisory failed all six because the wording fell outside
its grammar. The fallback replaced 20 of 21 drafts, once losing the winners
because the query used unfamiliar date and rank aliases. Keep these examples
for offline regression checks. The validator and original scores are unchanged.

**Follow-up (v8)** — Check the dated total, every named coin and rank, the
changed count and any example transitions against the rows. Recognize
`comparison_snapshot_date` and `past_coin_rank` when reconstructing winners.
The offline replay now recognizes all six counts. One inconsistent draft still
requires replacement. Keep the original drafts alongside altered negative
examples so accepting a paraphrase cannot silently excuse an arithmetic error.

## I54 — Chart names jumped to the right when every value was negative

**2026-12-23** · Found while reviewing the interface, fixed in the same branch

I49 to I53 are used on `feat/answer-grounding`.

An answer listing the coins that fell most drew its bars with the names on the right. With
any gain in the list, the names were on the left.

**Root cause**: each name was drawn on the opposite side of zero from its bar. A special case
for all-negative data moved zero to the right edge, and the names went with it.

**Fix**: names have their own column on the left, whatever the sign. `barLayout()` works out the
rest, and `bar-layout.test.mjs` checks negative, positive and mixed data.

**Lesson**: "which coins fell most" is an ordinary question, but the chart had only been looked at
with gains or a mix. Check a chart with every sign its data can have.

## I55 — Clear wraps inside a word on a narrow saved-answer header

**2026-12-23** · Open. At 390 CSS pixels in Chrome, the saved-answer heading
and its note squeeze the Clear button. The conversation allows breaks anywhere,
so the label splits across two lines. Let the header wrap as a group and reserve
space for the button in the next history pass. Check the longer confirmation
label too. A page can fit the viewport while individual controls still wrap.

**Follow-up, 2026-12-23** · Fixed. The heading and button can now occupy
separate lines, and the label stays together. Verified both states in Chrome
with simulated history, including the confirmation button at 390 CSS pixels.

## I56 — Bitcoin volume appeared in the table alone

**2026-12-23** · Fixed. Ask returned 46 daily prices and 45 volume readings
for Nov 9 through Dec 24. The renderer read only the selected price column.
It now pairs matching volume with the price line (D077). On Dec 3, the
readout shows $52,956 and unavailable volume. Check the returned columns
before attributing a missing chart series to a gap in the warehouse.

## I57 — A new example opened midway through the chart on a phone

**2026-12-23** · Fixed during preview. At 360 pixels wide, switching from
the expanded counting query to Bitcoin preserved the previous scroll
position. The question was above the screen. The standalone page now
brings the example controls into view when they are above the viewport.
Verified by switching from the open SQL back to the Bitcoin chart.

## I58 — Correct tables under answers that said almost nothing

**2026-12-24** · Fixed (D085). While recording four answers for the public demo, Ask returned "The table
shows 5 rows." for the five largest coins and "The first of 14 rows shows..." for Bitcoin's price. The rows
and SQL were right. The check had replaced drafts it couldn't verify, and had no better sentence for
those shapes.

One of the drafts was wrong. It said Bitcoin had 8 down days and 6 up days. The 14 rows have 10 and 4.
A second recording showed that column names vary: the 7-snapshot averages came back under new names and
lost their dollar signs, so units are now read from the words in a name.

**Lesson**: a safe fallback still has to answer the question. Read it as a visitor would, and don't loosen
the check to get nicer wording.

## I59 — Five price drops produced only a row count

**2026-12-26** · Fixed (D086). Asking for the five worst performers over 60 days
returned a chart and a table for Oct 27 to Dec 26, but the summary said only
"The table shows 5 rows." D085 covered daily prices for one coin and rank changes,
but missed endpoint returns across coins. An offline test reproduces the displayed
percentages using sample prices. Check the endpoints and bound the comparison to
the coins shown before describing a winner or loser.

## I60 — Tour controls hid keyboard focus and a chart marker

**2026-12-26** · Fixed during browser testing. Selecting Explore Data health hid the
focused button before the tour checked focus, leaving arrow keys inactive. Capture
focus before the step changes and move it to Next when its control disappears.
On the public tour at 320 × 640 the card also covered the missing-volume dash it
described. Shortening the explanation exposed the mark. Test the actual keyboard
transition and the chart underneath the card.

## I61 — The third saved Ask table showed only its heading on phones

**2026-12-26** · Fixed. At 390 px, the rank headings inherited the answer's
permission to wrap anywhere. One heading broke into single letters, making the
sticky header 386 px tall inside a 352 px scroll area. Keep words together,
group coin names with tickers and show the shared ranking date in a caption.
Check the height of the header and visibility of the first row on phones.
A page can fit the screen while its table hides every row.

## I62 — An Ask answer gave the wrong highest and lowest price for a period

**2026-12-26** · Fixed. Found by asking 10 real questions through the hosted service.
"How did Ethereum's price change between April 1 and July 10, 2026?" fetched only those two
dates. The table was right, but the sentence above it said the highest price was $2,089.44 on
April 1 and the lowest $1,820.41 on July 10. Gold has $2,140.06 on April 5 and $1,757.67 on
July 4. The sentence comes from our own code, which treated the returned rows as the whole
period. Two dates now give only the change, and a list with missing dates says "Of the N dates
shown". Matching every row with Trino did not catch this: check the sentence as well as the table.

## I63 — Three real questions got a poor reply from hosted Ask

**2026-12-26** · Fixed, and right when asked again with the real model. From the same 10 questions as I62.
"What was Bitcoin's price on May 15, 2026?" falls in the data gap and got "Couldn't answer that one":
the empty result asked for a second draft, but Fast allows three queries and the budget was spent.
"whats the biggest loser this past week" got the worst single day (Zcash, -7.60%) instead of the week
(Chainlink, -2.15%). "is eth doing better than btc lately?" got "The table shows 2 rows" above a table
that held the answer. The evaluation set has no casual wording like this. Try a feature the way a
visitor would type before calling it finished.

## I64 — A right answer hid the interesting part, and its table was cut off on a phone

**2026-12-27** · Fixed. Asked on the live site: "What was the 5 sharpest one day drops in the last 60
days?" All five figures matched Trino, and all five drops came on Dec 5. The answer said "The table
shows 5 rows" and never gave the date. No sentence covered one-day moves, so it fell back to a row
count. On a 375 px phone the table was wider than its card, because a coin and its ticker shared a
column only when the query named it `coin_name`, not `name`. Read an answer as a visitor would: right
figures can still leave out the point.

## I65 — Removing Explore broke every line chart, and all tests passed

**2026-12-27** · Fixed before merging. A cleanup removed a helper from `charts.js` but left one use of
it, so each line chart threw an error after drawing. Ask then showed "Couldn't load the examples". The
tests checked chart arithmetic but never drew a chart. `chart-draw.test.mjs` now draws both kinds and
opens and closes their readouts. Open the page after deleting shared code.

## I66 — The preview hid missing dates

**2026-12-29** · Removing five dates from a copy of the Bitcoin recording still
produced one continuous sparkline. The preview sorted by date but plotted by row
number. It now draws each consecutive run separately and keeps isolated points.
The regression test checks the positions of the SVG marks as well as the return.

## I67 — Saved questions were dated at write time

**2026-12-29** · A request spanning midnight could appear under the following
day. The writer created the timestamp, while the service stopped timing before
waiting for storage. The handler now timestamps both endpoints of processing
and measures the wait separately. A timeout leaves the write outcome unknown.

## I68 — The local stack was open to the network, with a published Jupyter token

**2026-12-29** · Fixed in code; a running stack needs its containers recreated and a new token. Compose
entries such as `"8081:8080"` publish on every network interface, so any device on the same network
could reach Trino, which has no login. JupyterLab can run code, and the token in use was in two commits
of this public repository. The December 23 review found it. No sign of misuse was looked for. A port
without an address is a public port, and a token that has been committed has to be replaced, not hidden.

## I69 — Clearing the Jupyter token did not rotate it in the same shell

**2026-12-30** · Reproduced with a temporary file. After the first launch,
clearing `JUPYTER_TOKEN=` and running the initializer again left the file
blank. The first run exported the token into the caller’s environment, and
the second treated it as an operator override. Removing that export lets the
next launch generate a fresh token. Tests now rotate twice in one shell and
check an explicit override separately. Open a fresh shell after upgrading.
