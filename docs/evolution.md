# How This Project Evolved

**Purpose**: this is the narrative spine — the story of how the system got its current
shape, written to be read start to finish. It exists because the other docs deliberately
destroy narrative. `decisions.md` is an ADR log: atomic, present-tense, self-contained
entries that are excellent reference and unreadable as a story. `incidents.md` is
per-incident. Neither records *causation between* entries, and neither keeps the things
that turned out to be wrong — good documentation hygiene actively deletes those.

This file is also the raw material for a future write-up, so it keeps the false starts,
the beliefs that were later overturned, and the order in which things were understood.
It links to `Dxxx` decisions and `Ixx` incidents rather than restating them.

**Maintenance**: append at the end of a phase of work, or whenever you change your mind
about something. Write it in your own voice; this is the one doc where that is the point.

---

## The one-sentence version

A local crypto lakehouse whose architecture was driven almost entirely by things going
wrong — a billing model reshaped the data model, a three-month gap in the commit log
became a three-month gap in the data, and the worst failure was the one where every
dashboard stayed green.

---

## Act 1 — Choosing everything on paper (2026-02-06)

Twelve decisions were recorded on the first day, before there was any code:
[D001–D012](decisions.md). CoinCap as the source, MinIO for storage, Airflow via the
official Compose file, local PySpark for compute, Iceberg as the table format, entity
modelling in Silver and dimensional in Gold.

Most of them survived. The two that didn't are the interesting ones, and both failed for
the same reason: they were chosen for *simplicity in isolation* and broke when something
else in the system needed them.

Bronze landed on 02-12 with Pydantic contracts at ingestion ([D015](decisions.md)) and
Parquet rather than JSON ([D014](decisions.md)). Silver followed on 02-17, which required a
custom Dockerfile just to get Java 17 under PySpark ([D019](decisions.md)) — the first sign
that "local PySpark" is a bigger commitment than it looks in a diagram.

### The catalog, decided three times

This is the cleanest thread in the whole project:

| When | Decision | What forced it |
|------|----------|----------------|
| 02-06 | [D003](decisions.md) — JDBC catalog on SQLite | Chosen on paper as "the simplest catalog" |
| 02-17 | [D020](decisions.md) — Hadoop catalog, supersedes D003 | SQLite was awkward across Docker containers |
| 04-01 | [D023](decisions.md) — JDBC catalog on Postgres, supersedes D020 | **Trino cannot read a Hadoop catalog** |

Eleven days from "simplest possible choice" to the first reversal. The pattern only becomes
visible in hindsight: **each catalog choice was correct until a new consumer arrived.**
SQLite was fine until there were multiple containers. Hadoop was fine until there was a
second query engine. The catalog looked like a storage detail and was actually an
integration point — the one component every engine has to agree on.

The lesson worth writing up: when you pick the simplest option, ask *simplest for whom*.
D003 was simplest for the writer and hostile to every future reader.

---

## Act 2 — The second engine, and the choice with no ADR (2026-04-01)

Spark Gold landed 03-24. A week later, dbt and Trino arrived together in a single commit,
and the project acquired **two Gold implementations of the same transformations** — one in
the PySpark DataFrame API, one in dbt SQL — deliberately kept side by side to compare.

Here is the thing worth noticing, and it is why this file exists:

> **The most consequential architectural decision in the project has no ADR.** There is no
> entry for "adopt dbt", none for "adopt Trino". They appear in `decisions.md` only as a
> *consequence* — [D023](decisions.md) exists because Trino couldn't read the catalog the
> project already had.

The decision log faithfully recorded the second-order effect and missed the cause. That is
not a discipline failure so much as a property of ADR logs: you write an entry when you
feel a choice being made, and adding a tool that "obviously" belongs doesn't feel like one.

The two-implementation setup also had a cost that took months to surface. A comparison is
only worth something if both sides stay in step, and they drifted twice:

- [I15](incidents.md) — range support was added to Spark Gold and not to dbt Gold, so a
  seven-day catch-up would have built seven days in one and one day in the other.
- [I16](incidents.md) — gap tolerance ([D025](decisions.md)) was applied to Spark Gold and
  not to dbt Gold, so they disagreed on exactly the dates the comparison was most
  interesting.

Both were invisible while each table looked fine on its own. **The comparison you build to
learn from becomes a thing you have to maintain, and it fails silently.**

---

## Act 3 — Three months of nothing (2026-04-02 → 2026-07-08)

The commit log has a hole here. So does the data.

That is not a coincidence — it is the same hole. The honest version: I built the skeleton of
the project, my priorities moved to other things, and I came back to it three months later.
Nothing failed. The only thing fetching CoinCap was a local Airflow DAG, so data accrued
only on days the laptop happened to be on — and for three months, it wasn't
([I1](incidents.md): an 87-day gap, 2026-04-08 → 07-03, plus a 4-day one in March).

For a write-up this is the strongest single image the project has: *put the git history and
the data coverage chart side by side and they are the same picture.* A side project's
coverage is a record of the author's attention, and nothing in the architecture said so
until it was too late to fix.

**The gap is staying.** It was tempting to buy the history back and present a smooth line,
and that turned out to be the wrong instinct for three separate reasons — recorded as
[D032](decisions.md). The short version: it would cost roughly 17 months of free quota, the
history endpoints return only 2 of the 5 measure columns so the "filled" region would be
mostly null anyway, and a sparse dataset is a *better* test bed than a dense one for the
agent layer being built next, whose whole design is about refusing to answer when the data
can't support it. Filling the gap would have deleted the most interesting thing to test
against, and paid for the privilege.

---

## Act 4 — A billing model reshapes the data model (2026-07-11)

One day, three incidents, two decisions, and the strategy of the project changes.

1. [I2](incidents.md) — a single five-day, ~20-coin history backfill consumed **~498 of 500**
   monthly credits. CoinCap's free tier bills by data volume, not call count.
2. [I3](incidents.md) — Gold produced **zero rows** for any date whose predecessor was
   missing, because it computed a day-over-day `LAG` and then filtered out null
   predecessors.
3. [I4](incidents.md) — Bronze retried quota-exhaustion `429`s five times with 60s backoffs,
   burning more of a quota that was already gone, because a per-minute limit and a monthly
   limit look identical from the response code.

The chain runs like this, and it is the core argument of any article about this project:

> **You cannot buy history back** (I2) → **so a missed day is permanent, not inconvenient**
> (which is what made I1 serious rather than annoying) → **so the data will be permanently
> sparse** → **so every transform must tolerate gaps instead of assuming density** (D025).

[D024](decisions.md) made building forward the strategy: the daily snapshot is the way
history accrues, and deep backfill is a rare, deliberate, human-approved operation.
[D025](decisions.md) made Gold keep rows with null change columns rather than dropping
them.

A pricing page changed the shape of the transforms. That is not how anyone draws the
architecture diagram.

---

## Act 5 — Getting the capture off the laptop (2026-07-12 → 07-29)

If a missed day is unrecoverable, the component that must never miss is the *cheapest* one:
a single API call. [D026](decisions.md) moved it to a GitHub Actions cron writing to S3;
[D027](decisions.md) made that the only scheduled call in the system, with local Airflow
syncing whatever landed and processing exactly those dates.

The insight worth keeping: **capture and processing have opposite requirements.** Capture
is cheap, must not miss, and needs to run whether or not anyone is around. Processing is
expensive, can catch up, and wants to be local for iteration speed. They had been welded
together because they started in the same DAG. Only the must-not-miss half needed to leave.

This era generated a cluster of unglamorous, very real incidents — the kind that don't make
architecture diagrams but consume entire evenings: an IAM policy whose ARN didn't match the
bucket ([I5](incidents.md)); a write-only key used for a read ([I7](incidents.md)); Trino
breaking because a branch switch removed a bind-mounted config file from under a running
container ([I8](incidents.md)); the orchestrator scheduled 30 minutes *before* the capture
it depended on, adding 24h of lag to every run ([I14](incidents.md)).

And one trap that keeps paying dividends in problems: **`/assets` is a live endpoint with
no date parameter.** A run's date label and its contents can disagree — the `--date` flag
chooses the object key, not the data ([I6](incidents.md)). That property is the seed of the
worst data corruption in the project.

---

## Act 6 — The failure where everything stayed green (2026-07-22 → 07-31)

Two Gold DAGs were paused, probably during dashboard work. Triggering a paused DAG doesn't
fail — it creates a run that sits in `queued` forever, and
`TriggerDagRunOperator(wait_for_completion=True)` polls it with no timeout. Bronze and
Silver kept producing fresh data daily. Thirty orphaned queued runs accumulated.

**It took eight days to notice, and it was noticed by a human looking at a chart**
([I9](incidents.md)).

Then, looking closely at that chart, a date where every coin showed exactly 0.00% change
([I11](incidents.md)). Twenty assets never all close exactly flat. The cause was the live-endpoint
trap from I6, now realised at scale: catch-up runs had written *one* API response under
*two* date labels, so two adjacent dates held identical prices and the day-over-day change
was mathematically zero for every coin at once ([I10](incidents.md)).

The repair pass found more than it went looking for:

- Running the duplicate signature across *all* history turned up a **second** fabricated
  flat day on 07-19, four days outside the window that had been documented as the extent of
  the damage ([I17](incidents.md)). The recorded extent had been "where we happened to look".
  Both were repaired from the history endpoints; the proof was that the two Bronze objects
  were byte-identical *and shared an S3 LastModified timestamp*.
- The repair itself failed the first time, six minutes in, on a coin CoinCap has no history
  for — after spending credits on every coin ahead of it, with retries configured to spend
  them again ([I18](incidents.md)).
- [I16](incidents.md) turned out to have been fixed in *code* weeks earlier. Only the stored
  data still diverged, because nothing rebuilds a partition when a model changes. **A
  transform fix and the data it already produced are two different things.**
- Two serving models had never been backfilled at all: they held **9 dates against
  `daily_snapshot`'s 107**, while every test stayed green ([I19](incidents.md)).
  `data_availability_daily` had been faithfully reporting it as 98 `partial` days the whole
  time — and, as that incident puts it, *a report nobody has to acknowledge is not an
  assertion.*

[D029](decisions.md) states what all of these share: **silence is a failure mode.** Waits
get timeouts, coverage gets asserted by tests rather than reported on a dashboard, a quiet
upstream is distinguished from a dead one, and operations that cost money don't retry.
[D031](decisions.md) applies the same idea to the dashboard, splitting "what the data says"
from "whether you should believe it".

---

## Things I believed that turned out to be wrong

The most perishable material in the project, and the reason this file exists: correcting a
belief usually means *deleting* it from the docs, so by the time you write anything up, the
mistakes have been tidied away.

**"Bronze is an immutable landing zone."** It says so in early architecture notes. It was
never true: Bronze was written with `replace=True` from the start, and objects for 07-19 and
07-22..07-28 were overwritten with wrong-day prices. The claim was removed from
`architecture.md` and recorded as [D028](decisions.md). *"Raw landing zone" and "mutable in
place" are incompatible, and calling something immutable does not make it so.*

**"The simplest catalog is the best catalog."** Simplicity measured at the wrong boundary
cost two migrations. See Act 1.

**"A skip is a safe default."** When the sync finds nothing new it skips, which is exactly
right when there's genuinely nothing new — and indistinguishable from the upstream being
dead. The safe-looking default hid the failure mode for months (fixed by the freshness
check in D029).

**"Two implementations give you a comparison."** They give you a comparison only while both
are maintained. Otherwise they give you something worse than one implementation: false
confidence, plus twice the surface area (I15, I16).

**"Green tests mean correct data."** I19 is the counterexample: every test passed while two
of five serving models held 8% of the dates they should have. Tests only assert what someone
thought to assert.

**"The incident is closed because the fix is merged."** I16 was fixed in code and open in
the data for weeks.

**"A catch-up is a range."** The sync returned a list of dates, and the orchestrator passed
only its first and last. That works until the list has a hole. On 2026-11-26, after three
and a half months with the laptop off, GitHub had skipped the 10-11 capture entirely. Silver
was asked for 108 consecutive days, waited an hour for the missing one, and failed. Bronze
was now current, so every later run would have quietly processed one day at a time and left
the window behind for good ([I29](incidents.md), [D046](decisions.md)). *Passing a set by
its endpoints assumes the set has no holes, and this one came from a third party's
best-effort schedule.*

**"A big enough buffer fixes cron drift."** I believed this twice. I14 got an hour, and I20
got five hours plus a test that "enforced" the gap. The test compared two cron strings, so it
could never notice GitHub getting slower, and GitHub did, by about an hour a month. The
five hours ran out on 2026-09-27 and nobody noticed for two months. When I finally measured,
the worst case was 9.8h ([I30](incidents.md)). The honest fix was already sitting in the code.
The sync skips when there is nothing new, so polling every hour costs a bucket listing,
not Spark ([D047](decisions.md)). D034 had rejected "run it more often" because it would
"double Spark work", and I never checked that against the skip. *If you can cheaply ask
"is it there yet?", ask often, and stop predicting when it will arrive.*

---

## Threads worth pulling for a write-up

- **Cost as an architectural force.** A free-tier billing model (volume-metered, 500/month)
  determined the ingestion strategy, the gap-tolerance of every transform, the decision to
  move capture to the cloud, and even the retry policy. Most architecture writing treats
  cost as a footnote.
- **Spark vs dbt, honestly.** Two implementations of the same Gold models, and what the
  comparison actually taught — including that maintaining it is a real cost, and that
  divergence is silent by default.
- **The three-month hole.** The git log and the coverage chart are the same picture.
- **Silence as the dominant failure mode.** Not one of the expensive incidents in this
  project was a crash. They were all things that looked fine: a paused DAG, a skip, a green
  test suite, a plausible-looking 0.00%.
- **What "immutable" means when nothing enforces it.**
- **Building for an LLM reader.** The Gold semantic layer exists because the next consumer
  of this data is an agent that cannot ask a follow-up question — and the things it would
  get confidently wrong are exactly the things a human would too.

---

## Where it stands (2026-08-07)

107 distinct dates over ~198 calendar days, all three serving models in step, both Gold
implementations agreeing on every date, and no fabricated flat days left. Hardening is
finished: H5 closed with D033, so every new Bronze snapshot records when it was fetched —
the thing that would have made I10 and I17 *detectable* instead of inferred from a price
coincidence. It arrives, as usual here, after the incidents rather than before them, and it
can only ever cover the dates written from now on.

The next act is the AI-agent layer: [`ai-agent-architecture.md`](ai-agent-architecture.md),
with the platform prerequisites listed in [`pre-ai-readiness.md`](historical/pre-ai-readiness.md).
The first prerequisite milestone landed on 2026-08-06: the future agent now has a
read-only, resource-bounded Trino lane over an explicit five-table dbt Gold allow-list, and
the Gold DAG publishes dbt metadata after successful builds. The platform now presents the
boundary the MCP server was designed against. Later the same day, D036 crossed the next
gate: dependencies moved into an AI-only environment and CI job, and the first executable
guardrail began rejecting anything except a single, fully qualified, allow-listed Trino
`SELECT`. D037 then added the five catalog tools without adding a network surface: dbt's
published manifest/catalog now drive the allow-listed table index, docs, tests, and bounded
lineage, while the restricted Trino identity reads live Iceberg columns, snapshots, and
file statistics through fixed query shapes. The first live reconciliation caught two kinds
of drift immediately—the weekly model's physical alias was wrong in the allow-list, and two
live coverage columns lacked dbt descriptions—and both were corrected before transport.
D038 then put one typed registry behind both intended MCP frontends: stdio for a commodity
local host and stateless streamable HTTP for the owned client path. The HTTP surface stays
on loopback with DNS-rebinding checks, and the official client smoke proves that both paths
discover and invoke the same five tools, including the same structured denial. The agent
still cannot execute an analytical query, but an MCP client can now acquire trustworthy
planning context without bypassing the allow-list.

D039 made the first caller-supplied SQL cross that boundary, but stopped deliberately at
planning. `explain_query` runs the same AST and table-scope proof before wrapping the
statement in Trino's ordinary distributed `EXPLAIN`—never `EXPLAIN ANALYZE`—and caps the
returned plan before it reaches an LLM context. A missing column is now useful typed
feedback (`valid: false`) rather than a generic server failure, while access and connection
problems remain tool errors. The tempting companion, `sample_rows`, was deferred: unlike
planning it reads business data, and the design already promises an audit record and a
budget charge for every sample. Those controls should exist before that tool does.

D040 supplied those controls and then added the sample, in that order. Planning and
sampling now spend from the same request-scoped counter—three Trino attempts in `fast`, ten
in `thorough`—so exploration cannot acquire a second hidden budget. `sample_rows` never
accepts SQL; it owns a quoted `SELECT * ... LIMIT n`, refuses more than 20 rows, and writes
the attempt to a local JSONL record before returning. The audit keeps the evidence needed
to debug a loop (request, table, verdict, timing, shape, failure) without quietly becoming
a second store of business-row values. The first live parity check used all three fast
tokens on each transport and proved the fourth call fails before Trino. The remaining query
step is deliberately larger: `execute_query` still needs arbitrary-SQL row truncation,
scan/time enforcement, execution stats, and the same fail-closed audit boundary.

D041 closed that boundary without pretending that `LIMIT` alone makes a query cheap. The
server now rewrites the top-level result bound, fetches one extra row to distinguish a
complete answer from truncation, and watches Trino's processed rows and bytes while a
separate worker owns the query. Fifteen seconds or an observed 100 MiB triggers
cancellation; every success or refusal carries the Trino query ID and measured work into
the audit, while returned values still do not. A live diagnostic made the distinction
concrete: the deliberately expensive join was `USER_CANCELED` by Trino after roughly 100
ms, while a tiny query could finish before its one-byte test cap was observed—but its final
statistics still caused the tool to refuse it. Polling is an abort mechanism, not a claim
that distributed work stops at an exact byte. With the budget map now bounded as well, the
MCP server has all eight governed tools the owned loop needs. The next uncertainty moves
up a layer: whether a pinned LLM can use this boundary accurately enough to answer rather
than merely generate plausible SQL.

D042 moved that uncertainty into executable code without weakening the boundary. The owned
service is deliberately a second local process, not a shortcut into the MCP internals: it
opens the same streamable-HTTP session an external client would and can only learn schema,
sample rows, plan SQL, or execute SQL through the eight governed tools. PLAN, DRAFT, CRITIC,
and ANSWER are structured Claude decisions, but code owns the loop's 30/120-second clocks,
two/four draft limits, sample caps, exact result-shape check, and final answer-or-refusal
envelope. `fast` pins Sonnet 5; `thorough` pins Opus 5 and adds the critic.

One paper assumption failed before the first paid call: the design's "temperature 0"
stability metric no longer fits Claude 5, which rejects non-default sampling parameters.
The implementation pins model, effort, prompt version, and eventually the eval data
snapshot instead. That is a better definition of reproducibility for an API whose internals
are not deterministic anyway. A scripted provider then exercised both profiles end to end
against the real MCP server and Trino without spending hosted-model or CoinCap quota. The
loop exists; the next honest question is empirical—how often it produces the right result,
and how often refusing is the right call. That belongs to the golden-set eval, not another
round of prompt confidence.

D043 made the loop inspectable before attempting that eval. A terminal answer and the
query audit could show what SQL ran, but not why PLAN chose a table, what schema and rows the
model saw, whether a retry corrected anything, how many tokens each decision consumed, or
how the last answer was worded from the evidence. The agent now writes those steps as one
ordered, request-correlated local JSONL trace and exposes full, metadata-only, and disabled
levels. The no-cost scripted smoke reconstructed 54 events across fast and thorough runs,
including prompts, returned rows, Trino query IDs, and terminal answers.

That completeness has a cost even without a vendor bill: full traces contain questions,
prompts, Gold values, and answers. For this one-human, loopback-only learning project the
debugging value wins, so full local tracing is the default and privacy is an accepted
consideration rather than a blocker. The boundary is written down instead of hand-waved:
credentials and transport headers are never trace inputs, the file is gitignored and not a
safe sharing artifact, and any remote, multi-user, personal-data, or central-storage future
must revisit retention, access, consent, and redaction. The enforcement audit still omits
rows and fails closed; the debugging trace fails open. Those are different records because
they serve different promises.

The eval started with a correction to my own records. The task tracker had "guardrails +
eval harness" marked done since August; the repository had a placeholder README. So D044
built the harness and the extension together: 43 cases split into a dev set I may learn
from and a held-out set I may only score, planted faults for the failures a healthy laptop
stack never produces on demand, and five scores per trial instead of one accuracy number,
because "valid SQL, wrong answer" is invisible to any score that blends the two.

Before paying for a single model call, an oracle provider replayed each case's own
reference SQL through the real loop. It should have been a formality, and it was not: a
third of the cases asked about August days that local Gold has never seen, and a volume trap
pointed at a month with no volume to trap (I22). The empty-result check had caught the
lookups; the aggregates sailed through, because `COUNT` over nothing is still a row. Then
the first paid run produced the most flattering number in the project — a 100% refusal
catch rate — from an invalid API key. The loop had buried the 401 under "unhandled errors in
a TaskGroup", and the grader had counted seven crashes as seven wise refusals (I23). Both
are fixed, and the lesson is the same one the confidence gate is built on, pointed back at
the evaluator: a refusal only means something if a decision produced it.

With a working key, the first honest numbers came in: 92% on dev, 84% on held-out, and
every over-refusal decided at PLAN after one catalog call. PLAN had been asked to refuse
"unsupported facts" while seeing only prose, so a description that listed "price, rank and
change" became a schema without a market-cap column (I24). Giving PLAN the live column names
was the obvious fix, and the first version of it was wrong in a way the average almost hid:
both splits improved, while one top-5 question went from three passes out of three to zero,
because PLAN had simply moved its suspicion from columns to dates it could not see. Only the
per-case table and three repeats on each version showed that. The second version says what
PLAN is for — structure, not data — and both splits came back clean (D045). Two things I
chose not to fix are written down instead: on the fast profile a single engine retry does
not fit three budget tokens, and the planted fault flatters that case because it costs
nothing (I25); and the stale-docs cases stopped testing anything once PLAN could see the
truth. The last held-out trials ran the account out of credit, which turned into the best
test of I23's fix the project could have asked for: four trials were scored inconclusive,
not as refusals, and the comparison now says "partial run" above the table instead of
letting a 100% stand on its own.

Review then found four places where the harness was still more trusting than it claimed
to be. The grader I had just taught to tell a crash from a decision only recognized one kind
of crash by its wording (I26). The PLAN fix had made every table's metadata a dependency of
every question (I27). Pins recorded where a run started but not whether it stayed there, and
`compare` checked that two runs used the same golden set without checking they scored the
same cases (I28). None of them had bitten a run yet, which is exactly when they are cheapest
to fix. The common thread is the one I keep relearning: check the record of what actually
happened, not the label that says what should have.

Coming back to the stack on 12-13 to run the I29 catch-up, the first boot started two
orchestrator runs that the merged code said could not coexist. The scheduler had acted on its
stored copy of the DAG a minute before reading the new one (I31). Their Silver runs collided
on the same Iceberg table, and nothing was lost: idempotent writes meant the failed half of
each run was done by the other. What cost the time was finding that out. The cause was one
line in sixteen hundred, logged as a warning, under an error that said only "failed". So the
fix that came out of the day was not about Spark or Iceberg but about the logs: stream the
output, keep it when a job times out, and make the last line of a failed task say why (D048).
It is the same lesson as I23 and I26, one level down. A failure that doesn't say what it is
gets read as noise, or not read at all.

The same day I retired five DAGs (D050). Each had been the right thing when it was
written. The laptop fetch was the whole pipeline at the start, the history backfills were the
plan for buying the gap back until D032 decided against it, and `hello_world` was how I
knew the stack worked at all. By December the daily path was the orchestrator and four
leaves, and the other five were furniture: never run, still tested, still in the README
as if they were how things worked. Two were worse than idle. A "manual one-off" fetch of a
live endpoint can only mislabel a past date, and a sync that stops at Bronze is I29 on
demand. Retiring them took less time than explaining them to a new reader would have.

Then I stopped being the retry mechanism (D051). Every catch-up I had run by hand was the
same move: work out which dates had fallen through, then hand-feed the orchestrator a window
covering them. The warehouse already knew the answer, if anything asked it. Now each run
asks Trino which captured dates Silver or either Gold is missing and processes those too,
and `stack.ps1 up` starts that run as soon as Airflow has read the current files. Coming
back after a month is meant to be one command and a coffee. The first real return will show whether it is. The one wrinkle was the March dates.
"Missing from Silver" had to mean missing *among the dates the capture produced*, or the
heal would have spent forever trying to promote files I decided in July never to promote.

Then 2026-12-03 went missing, and I had filed it under the wrong cause. Next to 10-11 it
looked like another run GitHub dropped, but the run list said otherwise: 12-02 ran at 21:53
and the next run started at 01:20 on 12-04. Drift had been "harmless" for five months,
because the label is taken at fetch time and late was never wrong. It turns out late is
wrong once it is later than a day. I had moved the orchestrator off a guessed slot in
November (D047) and left the capture on one. Now the capture has six tries a day and a
cheap way to know it's already done (D053). The lesson is the same one as D047, one step
upstream: don't fix a schedule you don't control by picking a better time.

The web UI grew from a chat box into three tabs in a day: Market (D052) and Data health
(D055) are fixed views that never touch a model, and then answers learned to show their
rows (D057). What prompted the last one was an answer that was right and hard to read: a
paragraph of twenty percentages. The rows had been in the envelope since D049, folded away
under Evidence. The fix that mattered most needed no model at all, just a table where the
reader was already looking. The model only gets to say how to arrange it, by naming
columns, and code checks that against the rows before anything is drawn. I wanted a chart
to be no more able to lie than the table under it.

The same day I closed a bug report as "working as designed" that wasn't. "It breaks after
I ask something" turned out to mean the page, not the service: the Market tab had given the
Ask view the id the Ask button already used, so every question wiped the view (I36). I had
checked the logs, found the requests answered, and stopped there. The user had described
exactly what they saw, and I didn't go and look at it.

The Market page already had enough data to answer a different question. On December 15
the four labeled stablecoins made up 15.9% of the tracked market cap and 10.7% of
reported volume. They nearly disappeared in a chart of price moves. Switching the same
legend between cap and volume made that difference visible without another query (D058).

Putting Bitcoin's line next to market totals made the coin selector look like a
page filter. Moving the coin into its own drawer clarified what changes on a click
and saved a history request on every initial Market load (D059). Ask now lists the
five Gold tables it can use. Data health puts the latest row counts next to the
calendar, with a date readout that also works on a touch screen.

On July 4, Bitcoin's first visible price after a gap was $62,573.87. Gold already
had a moving average of $66,585.40 for that row. Starting a fresh calculation at
the edge of the chart would have lost that distinction. Market now shows the
stored average beside the price and compares each coin's 24h volume with its own
snapshot average (D060).

The share ring made sense with four groups, but carrying the same colors into
the rankings made Solana and XRP look identical. Each coin now keeps its own
accent as it moves through the rankings. A local logo beside the name carries
through from the table to the open drawer (D063).

Finding one coin used to mean scanning two full rankings before reaching the
snapshot. Find coin now brings the search field into focus. Searching or showing
only stablecoins narrows those rows and leaves the charts in their market context.
The trend and share charts sit together above the written commentary.

Reviewing all three tabs side by side turned up problems no single tab showed. With a
wrong API key, Ask said "Not answered" and printed a 401 payload, as if the agent had
weighed the question and declined (I42). An outage and a refusal now arrive as different
things, without touching the raw text the eval grader depends on (D065). The same pass
pinned the masthead, and Market's window picker on wide screens, so the 2,679px Market
page no longer sends the reader back to the top to change the window. The address now
remembers the window and the open coin. One date used to appear in three formats across
the tabs; now there is one. Merging the work behind it also showed that a decision number
is only reserved once it reaches `main`: two parallel PRs had both written D062 (I43).

A key expiring forced a smaller lesson. The agent's Console key had an end date, the one
before it had already lapsed, and each expiry meant editing `.env` and restarting the agent.
The SDK can now sign in the way the Console's `ant auth login` does and renew its own token,
so the agent accepts that sign-in whenever no key is set (D066). The key still wins when it
is present, so nothing changes for a setup that already works. The new route doesn't reach
past this laptop: a container or a hosted copy can't run an interactive sign-in, and needs
its credential handed to it.

Starting the stack to test the sign-in raised a question nobody had asked: which of these
containers need to run at all? `docker stats` answered it. Superset and Jupyter had been up
for five days without being opened, and `stack.ps1 down` had never stopped Superset (I44).
Both are now opt-in and stay down after a reboot (D067). The bigger number was Trino, at
4.6 GiB with a 1 GiB heap. That one needs measuring before anything is capped, so it waits.

Market had grown one panel at a time, and the window picker stayed at the top while
panels it didn't control gathered underneath. Using the page made that obvious in a way that
reviewing each panel had not: change the window, and most of the screen stays put. The page is
now split by that question, what is true today and what changed over the window (D068). The
split also exposed a figure nobody had questioned, a small gain sitting over a 38% fall (I45).
The automatic commentary went back behind a button until it has earned its place.

The coin panel then got a period picker of its own (D069). It was meant as the last Market
feature, and it was cheap because the endpoint had taken a window from the start.

Changing “30 days ago” to “45 days ago” in Ask exposed two different problems. The
planner refused to calculate a change it could derive (I49). When given an end date, it
answered and passed three times, starting a day late every time (I50). The two coins
that mattered happened to hold the same ranks on both possible starting days. Before
changing the agent, I made the dates part of the answer the eval checks. I also found
a second example where the biggest rise is five places either way, but moving the start
from August 20 to 21 switches the winner from Chainlink to Monero.

After the planning change, the score stayed at 12/15. I nearly missed that the three
refusals had become three answers with the right movers. The grader wanted two rows
and the agent showed its work for all nineteen coins. Now the grader accepts either
the exact winners or a complete comparison it can verify independently (D071). The
next problem is in a sentence the user never asked for. How many coins held their
rank? The same data produced three different counts in prose (I51).

Seven, six and five all appeared in the table as ranks. Counting the rows where
the two ranks matched gave six. That changed where the arithmetic happens. Ask
now builds the numerical summary from the result before the model writes anything
about it. The eval records what the reader saw and whether Ask had to replace the
draft (D072). That lets a correct answer pass while keeping the correction visible.

Then I tried hiding the summary from the writer. All fifteen drafts got their
figures right. My safeguard replaced every one of them. In three cases a useful
explanation became “The table shows 2 rows.” The validator now checks which coin
moved, by how much and on which dates (D073). I also turned the old counting
mistake into a direct question. Moving a 45-day window by a day leaves nineteen
matched coins and the same winners, but the unchanged count goes from seven to six.

Wrapping up meant looking at the interface as someone seeing it for the first time. It worked, but
nothing on it said what the project was, and an answer I had paid for vanished on reload. So the
last interface work was an About page, saved answers and a sortable coin table (D073), and no new
charts.

The last blind run caught the validator being too strict. All six counting
answers were right. One other answer listed seven movers and called them six.
Replaying the same drafts offline kept the six counts and replaced the bad
headline with both winners. That was enough to stop spending on this question.
The remaining work was about reading the answer. Evidence now sits above the
table, so the reader can see how many rows and caveats came with it (D074).

I picked the tools partly to learn them. I wrote the first Spark jobs by
hand and wanted to try dbt and Trino together, even on a dataset that fits
in memory. That choice paid off again in the demo. The same tested Gold
tables can now be read locally in DuckDB, and the page can replay an actual
agent answer alongside a fixed price study without another paid request.

Sharing it raised a different question. What should someone be able to do
when my computer is off? The first standalone demo keeps the parts a visitor
can check for themselves. Move the end date by one day, see the count change
from seven to six, then inspect the rows and SQL. The examples run from
static files, while new questions still need my local setup.

Then I looked at Ask again and saw a ChatGPT clone. Each addition had been
reasonable, but together the rounded box, suggestion cards and striped replies
belonged to someone else's product. Worse, the page exists to answer questions
about prices, and the prices were the hardest thing to spot. So the numbers
became the largest thing on the page, and the recorded SQL, which had been one
unreadable line, is now laid out like a person wrote it (D079).

The interface also needed a name and a reason to exist. "Crypto lakehouse" describes how it's
built, which means little to someone who just opened it, so the page is now called Market Trace.
The About page had listed six pipeline steps. The part worth remembering is simpler. I left twice.
The first time the data stopped with me, and the second time it didn't (D081).

The public demo went too far in the safe direction. It only showed saved examples, so a visitor would
never know there was a Market page or that Ask existed. I decided to show the whole tool from saved
copies, with recorded answers in Ask, and leave live questions for later (D084).

The next test was a simple question about the five biggest price drops in 60 days.
The chart answered it, but the sentence just counted the rows. I added a comparison
that checks the prices first (D086). I also changed what visitors see on About.
Moving a 45-day window forward by one day changes the rank count from seven to six.
Readers can check that for themselves in Explore, then choose whether to look at
data coverage (D087).

Showing the project to family and showing it to another engineer call for
different introductions. The saved demo now has two links. One starts with
market questions. The other also shows the SQL, how the data got there and
which dates the charts cover. Both read the same four files (D089).

Two links still left out the main thing. A friend opening the site could read four answers but not ask
a fifth question, and nothing on the page showed that Ask was real. I had kept it local to protect a few
dollars of model credit from visitors who mostly didn't exist. A monthly cap does that job. The export I
had been uploading to S3 since D062 finally got its reader, so the site answers from the newest upload
even when my computer is off, and says how old the data is (D090).

I also took out the one-day example. It was a good lesson about date windows and a poor introduction to
the project. About now tells what happened: I started this to practice, I stopped for three months, and
the gap in the data is where I learned the most.

Then live Ask made the saved examples look old. Explore was a whole tab of answers beside a box that
could answer the same questions, and I found it confusing on my own site. I didn't mind the examples
being old, since they are there to show what you can ask. They just didn't need their own page. Ask now
starts with the question box, with a few example cards under it and one place for the answer (D092).

When I opened the site, I realised I had made it too quiet. To protect visitors, it logged how long a
question took but never what the question was, so I couldn't learn from the ones it got wrong. It now
saves each question and answer privately, says so beside the box, and saves nothing about who asked (D093).

**The first saved question paid for itself.** It asked about the stablecoin share, which Market already
showed and Ask refused to answer. The two pages had been built from the same data with different
knowledge. Ask now uses Market's list (D094). Writing the About page for a portfolio reader also made me
say plainly that the stack is bigger than 20 coins need, because learning it was the point (D095).

### December 28, 2026 — Checking the answers

The Bitcoin example now shows the prices behind the return. A visitor can open the
query and original rows, then compare two rank counts and an hourly question the
daily data could never answer. The archived cases stay separate from live Ask.

The December 29 review found two places where timing was easy to misread. The
miniature charts compressed missing days, and the question log used the write
time for the start of a request. Both now use the original event times.

On December 30, testing the notebook launcher twice in the same PowerShell
session caught a stale token that fresh-shell tests missed. The launcher now
leaves generated secrets in the file. The notebook guide covers both the
PowerShell launcher and direct Compose startup through Make.
