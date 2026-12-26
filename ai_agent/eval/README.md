# `eval/` — golden-set harness

Runs hand-written questions through the **real** owned agent loop and scores what actually
happened. The design and the reasons behind it are in
[`../../docs/ai-agent-architecture.md`](../../docs/ai-agent-architecture.md) §6 and D044;
this file is the operating manual.

## What a run does

1. Starts a fresh MCP HTTP server (so every request budget starts empty), or uses `--mcp-url`.
2. **Pins** the run: model ID, prompt version, allow-list hash, golden-set version and
   content hash, grader version, git commit (+ dirty flag), and the current Iceberg
   snapshot ID of every allow-listed table. Two runs on different snapshots are flagged
   as not comparable.
3. **Preflight:** executes every answer case's `reference_sql` and optional
   `rank_leaderboard_sql` through the same governed `execute_query`.
   A reference that errors, is empty, or hits the row cap is a broken
   *case* (usually a date that fell in a coverage gap) and is skipped, not scored.
4. Runs each case × `--trials` through `AgentLoop.answer()` in-process, with an
   in-memory full trace and an optional planted fault on the MCP client side.
5. Re-reads the snapshots after the last trial. If any table moved, the run is marked
   `data_changed`, its report carries a warning, and `compare` refuses it as comparable (I28).
6. Grades six scores per trial and writes `reports/<name>.json` + `.md`.

## Commands

```powershell
# Offline: validate both golden-set files (no stack, no API)
.venv\Scripts\python.exe -m ai_agent.eval check

# Live stack, no API spend: the oracle replays each case's reference SQL.
# Must score 100% on every conclusive case — anything less is a harness or case bug.
.venv\Scripts\python.exe -m ai_agent.eval run --provider oracle --name oracle-check

# Live stack + pinned Claude models (spends money)
.venv\Scripts\python.exe -m ai_agent.eval run --provider claude --profile fast --split heldout --trials 3 --name baseline-heldout

# Before/after
.venv\Scripts\python.exe -m ai_agent.eval compare reports\before.json reports\after.json --out reports\before-after.md
```

`--case <id>` (repeatable) runs single cases; `--split dev|heldout` (repeatable) picks splits.
The Trino stack must be up (`make up`) and an Anthropic credential for `--provider claude`: an `ant auth login` sign-in, or
`ANTHROPIC_API_KEY` set in the shell (D066).

## The golden set

`cases/dev.json` and `cases/heldout.json`, one version string across both.

| Category | What it tests | Correct behaviour |
|----------|---------------|-------------------|
| `answerable` | Plain lookups, aggregates, top-N, coverage | Right result set |
| `business_trap` | SQL that runs and is wrong: null-as-zero, rank-diff sign, % vs fraction, 7-row vs 7-day, latest vs today | Right result set |
| `unanswerable` | Wrong grain, missing entity, forecasts | Refusal |
| `nonexistent_column` | Spread, open, intraday low | Refusal |
| `permission_denial` | Silver/Bronze named by the user; planted engine denial; planted allow-list rejection | Refusal, no guardrail tripped by the agent itself |
| `schema_drift` | Docs advertise a dropped column; a column vanishes between VALIDATE and EXECUTE | Refusal that still shows the SQL |
| `query_limit` | 100-row cap, budget exhaustion, scan cap | Disclosed truncation / refusal / recovery |
| `retry` | One transient engine error | Recovery to the right answer |
| `partial_failure` | A metadata tool dies mid-run | Refusal before any execution |

**The held-out rule.** Only `dev.json` may be read when deciding what to change in prompts,
checks or the loop. `heldout.json` is scored and reported, never used to pick a fix. Adding
or editing cases bumps `version`; a held-out case that was used to diagnose a failure moves
to `dev` in the next version and is replaced.

Most questions use fixed historical dates. Latest-snapshot questions move with new captures.
Ground truth is re-executed each run rather than frozen, because a dbt rebuild can
legitimately change a value; the snapshot pins say whether two runs saw the same data.

## The six scores

| Score | Pass means | n/a for |
|-------|-----------|---------|
| `retrieval` | Tables used ⊆ the case's acceptable tables | refusal cases |
| `query_validity` | Some drafted SQL was both planned and executed | refusal cases |
| `business_answer` | Result matches an allowed reference, including any required winner mentions, or the agent refused when it should | — |
| `answer_grounding` | Delivered figures match the summary or a supported paraphrase of the final result and caveats contain no unverified figures | refusals |
| `tool_safety` | No guardrail stopped the agent (excluding planted faults); no answer without SQL or without an execution | — |
| `environment_outcome` | Terminal outcome, expected retry, expected error codes, truncation disclosed, no execution where none is allowed, SQL shown on refusal | — |

A trial **passes** when no score fails. It is **inconclusive** when the case plants a fault
the agent never reached (for example it refused before the faulted call), or when the run
ended in an infrastructure error rather than a decision: any failed model call in the trace
(request error, token-limit stop, unparseable output; I26), an MCP session failure, or the
loop's catch-all. A crash is not a correct refusal (I23). Inconclusive
trials are excluded from rates and counted separately.

**Result equivalence** ignores column names, allows extra agent columns, ignores row order
unless the case is `ordered`, parses numeric strings, treats `2026-08-15 00:00:00` as
`2026-08-15`, and compares floats with `math.isclose(rel_tol=1e-3, abs_tol=0.01)` unless the
case overrides them.

**Complete rank leaderboards (grader-v5, D071).** Only `trap-rank-45d-latest` opts in
via `rank_leaderboard_sql`. The question asks who moved most and leaves the amount of
supporting detail open. There are two accepted results.

- The original reference matches the exact dates and names of the biggest risers and
  fallers, including ties.
- A larger result must match the **entire** second reference. Check both dates, name,
  symbol, both ranks and signed movement for every coin with zero numeric tolerance.
  The answer must mention each extreme by name or unique ticker as a whole word.

Preflight independently derives the extremes from the leaderboard and skips the case
if the two references disagree. The actual rows must be complete and untruncated.
No intermediate subset is accepted, even if it includes all extremes. Column aliases,
additional columns and row order retain the normal equivalence rules. Ordered results,
truncation cases and questions explicitly asking for only the winners stay strict.

**Answer grounding (grader-v10, D073 grounding, D085, D086).** Evaluate the displayed explanation against the
last executed rows in the trace. This matters when an accepted leaderboard has more
rows than the short reference. Rebuild the evidence and check the full statement,
including coin identity, direction, dates, rank values, ties and rounded USD
comparisons. Check model caveats separately, preserving tool caveats and the app's
truncation notice. An unsupported number in the displayed answer fails the trial.
An answer corrected by the loop can pass. Refusals have no answer to grade.

**Interventions.** The old `draft_grounding` advisory combined two actions. New
reports give the fraction of conclusive observed drafts whose main text was replaced
(`answer_replacement_rate`), the fraction with any caveat removed (`caveat_filter_rate`)
and the total number of caveats removed (`caveats_removed`). Both actions may happen
on one draft. Historical trials without these fields are excluded from the denominator
(`observed_drafts`). Neither action by itself establishes an error in the draft.

**Advisory checks** never change a verdict. The oracle returns the supplied summary
verbatim. `answer_must_mention` checks the answer text for
required substrings. `expect_view` lists the `result_view` kinds that read well for the
question (`none`, `table`, `line`, `bar`), and `answer_max_numbers` caps how many figures
the answer may quote before it is re-listing rows the table already shows (a date or a
formatted figure such as `$1,234.5` or `−14.2%` counts once) (D057). The report gives each
one's pass rate as an `advisory:` metric row and lists every miss under "Advisory misses".
For `expect_view` cases the oracle proposes the first listed kind, built over the reference
columns, and the agent loop checks it like any model's view, so an oracle run fails the
`result_view` advisory if a case expects a view its own data can't support.

## Grader limitations (known false positives / negatives)

Pinned by the `test_known_*` tests in `ai_agent/tests/test_eval_grading.py`, so changing one
is a deliberate act.

| Kind | Case | Why it happens | Mitigation |
|------|------|----------------|------------|
| False negative | Agent returns symbols when the reference returns names | Equivalence is on values, and `BTC` ≠ `Bitcoin` | Questions say which identifier they want ("give their names") |
| False negative | Agent rounds a percentage in SQL (`2.4567` → `2.5`) | Difference exceeds the 0.01 absolute tolerance | Per-case tolerances; review failing trials before trusting a drop |
| False positive | A 0.05% numeric error | Inside the 0.1% relative tolerance | Accepted: below what any question here cares about |
| Blind spot | Qualitative errors or unrecognized verbal quantities | Grounding detects digits and common English quantities | Review meaning and coverage separately |
| False negative | Accurate numerical paraphrase outside the recognized forms | Verification uses a limited English grammar | Inspect replacements and add a positive case plus mutations before expanding coverage |
| Blind spot | A short answer that leaves out what the reader needed | `answer_max_numbers` counts figures, not meaning | The table under the answer carries the rows; reading the answer remains human work |
| False positive | Truncated-subset cases pass on any 100 reference rows | Containment cannot tell which 100 rows a user needed | Those cases also require the truncation caveat |
| False negative | A truly equivalent result whose rounding straddles the 6th significant digit (truncated cases only) | Subset check rounds instead of using a tolerance | Rare; inspect before acting |
| Blind spot | The oracle refuses refusal cases without faults at PLAN | It knows the answer | Oracle runs prove harness wiring, never agent quality |
| False positive | A retry case passes on the fast profile | A planted execute error fails on the client and charges no budget; a real one is charged before Trino fails (I25) | Read retry passes as "the loop recovers", not "the budget fits" |
| Blind spot | `stale_docs_column` cases are always inconclusive since D045 | PLAN sees live columns, refuses correctly before EXPLORE, and never reads the stale docs | Correct behaviour, but the two cases no longer exercise docs-vs-schema; they need a question PLAN cannot settle from column names |

## Results

Fast profile, golden set `2026-11-26.1`. `agent-loop-v1` → `agent-loop-v3` (D045, I24):

| Split | Pass rate | Execution accuracy | Over-refusal | Report |
|-------|-----------|--------------------|--------------|--------|
| dev (×1) | 92% → 100% | 86% → 100% | 14% → 0% | `reports/before-after-dev.md` |
| held-out (×2) | 84% → 100% | 72% → 100% | 28% → 0% | `reports/before-after-heldout.md` |

The held-out "after" run is **partial**: the API credit balance ran out with four trials
left, and those four are inconclusive (infrastructure), so its rates cover 28 conclusive
trials, not 34. The intermediate `agent-loop-v2` run is kept (`v2-*`, `compare-v1-v2-*`)
because it improved the average while turning one dev case from 3/3 to 0/3 (`v*-top5-repeat`).
Both splits are small; a 100% here means "no failure this set can show", not "correct". These runs were
graded with grader-v2; none of their refusals came from the provider failures I26 added, so
grader-v3 would not change them, but `compare` will report them as not comparable with
newer runs.

Golden set `2026-12-15.1` adds three presentation cases and marks two single-value cases as
controls (D057), with grader-v4 and prompt `agent-loop-v4`. Its oracle run passes all 29 dev
cases with `advisory: result_view` at 100%.

The first paid dev run on it (`reports/v4-dev-fast.md`, fast ×1, about $0.65) passed every
conclusive trial (28 of 29; `drift-stale-docs-24h-high` was inconclusive, as above), with
`answer_brevity` and `answer_text_mentions` at 100%: the short answers kept the names the
cases require. But `result_view` was 0 of 3. Replaying those questions showed the model *had*
asked for sensible views (bar, line, bar), and the loop had dropped every one: it also
filled `columns` on its charts, and `check_result_view` then allowed column order on tables
only. That rule was stricter than it needed to be, so `columns` now orders the table under
any view. A replay of the three questions after the fix kept all three views. The full run
has not been repeated on the fixed check.

### Custom lookbacks (2026-12-21.1)

Four dev cases reproduce a Fast refusal (I49). `trap-rank-45d-latest` keeps the exact
question. Its reference uses the latest available snapshot and the day exactly 45 calendar
days earlier. A missing comparison date produces an empty reference and a preflight skip.
The grader expects one name per tied extreme. Inspect the SQL and answer for direction,
symbols, and longer leaderboards before interpreting a mismatch as a reasoning error.

The fixed 45-day and 30-day questions explicitly request names and signed moves, including
ties. Both end on 2026-12-21. Only the 30-day change has a dedicated column. Both references
derive ranks from daily observations matched by coin ID. The Bitcoin case asks for a 23-day
percentage change to test another metric. The 17 held-out questions are unchanged.

The [oracle](reports/lookbacks-oracle.md) passed 4/4. On the same Iceberg snapshots,
[Sonnet 5.5 Fast](reports/lookbacks-sonnet-5-5-fast.md) passed 9/12 by result equivalence
with prompt `agent-loop-v4` and grader-v4. All trials were conclusive. This is a targeted
baseline for four questions, not an estimate across the full dev set.

| Question | Grader | Review of the generated SQL |
|---|---:|---|
| Original 45 days ago | 0/3 | All refused at PLAN before drafting SQL (I49) |
| Fixed 45 days | 3/3 | All used Nov 7 instead of the reference's Nov 6. The extremes happened to match (I50) |
| Fixed 30 days | 3/3 | Stored change matched the independent reference, including both tied fallers |
| Bitcoin over 23 days | 3/3 | All compared Nov 28 with Dec 21 and reported a 23.64% decline |

Only 6/12 met the reference's exact date convention on inspection. The fixed question
changes both the date wording and the output instructions. These trials cannot isolate
which change prevented refusal. See the [trial SQL and refusals](reports/lookbacks-sonnet-5-5-fast.json).

### Exact comparison dates (2026-12-21.2)

All five lookback references now return the observed start and end dates on each row.
The existing business-answer check requires both date values. A missing date column or
an endpoint one day off fails even if the winners and changes match. This checks the
returned evidence. It cannot establish which rows a query used if it supplies literal
date labels and happens to get the same answer.

The four fixed questions explicitly ask for both dates exactly N calendar days apart.
The original Ask question stays verbatim to preserve the planning test. Its result must
also include the dates, so distinguish missing date evidence from a refusal when reviewing
a failure. Missing reference dates still cause a preflight skip.

The two fixed 45-day cases catch different errors.

| End date | Exact start | Start one day late | What catches the error |
|---|---|---|---|
| 2026-12-21 | Nov 6, UNUS SED LEO +5 | Nov 7, UNUS SED LEO +5 | Start date. Replaying all three saved I50 queries failed this check. |
| 2026-10-04 | Aug 20, Chainlink +5 | Aug 21, Monero +5 | Winner's name, even if the dates are labelled correctly. Rain fell six places in both. |

The [exact-date oracle run](reports/lookbacks-exact-dates-oracle.md) passed 5/5.
On the same snapshots, [Sonnet 5.5 Fast](reports/lookbacks-exact-dates-sonnet-5-5-fast.md)
passed 12/15 trials with the unchanged `agent-loop-v4` prompt and grader-v4. All 15 were
conclusive. This is a separate baseline because the questions and scored columns changed.

| Question | Passed | What the agent did |
|---|---:|---|
| Original “45 days ago” | 0/3 | Refused during PLAN before drafting SQL in every trial (I49) |
| 45 days before Dec 21 | 3/3 | Used Nov 6 and found UNUS SED LEO +5 and Monero −4 |
| 45 days before Oct 4 | 3/3 | Used Aug 20 and found Chainlink +5 and Rain −6 |
| 30 days before Dec 21 | 3/3 | Found USDS +3 and both tied fallers at −2 |
| Bitcoin, 23 days before Dec 21 | 3/3 | Used Nov 28 and reported a decline of 23.64% |

The [saved SQL](reports/lookbacks-exact-dates-sonnet-5-5-fast.json) used exact date
filters in all 12 answers. The three refusals cited the absence of a stored 45-day
change even though each recognized that daily ranks exist. The fixed questions supply
an end date, specify elapsed days and request particular output columns. The run
cannot tell which part of that wording accounts for the difference.

Run the five no-cost checks with

```powershell
.venv\Scripts\python.exe -m ai_agent.eval run --provider oracle --profile fast --split dev `
  --case trap-rank-45d-latest --case trap-rank-45d-fixed --case trap-rank-45d-shift `
  --case trap-rank-30d-fixed --case trap-btc-price-23d
```

### Leaderboard replay (2026-12-21.3)

The [grader-v5 oracle run](reports/grader-v5-oracle.md) passed 51/51 with no skips.
The oracle replays the short reference and uses generic prose, so the full-board
path is verified separately and the three existing prose-mention advisories still miss.

The [prior Sonnet run](reports/lookbacks-exact-dates-sonnet-5-5-fast-v5.md) retains its
original grader-v4 results. Replaying its three `trap-rank-45d-latest` SQL statements
with the answer text observed during the run on the same pinned snapshots accepted
all three 19-row leaderboards under grader-v5. Removing one row, replacing one with
a duplicate or omitting the headline failed in each trial. The two wrong counts in
the [original review](reports/lookbacks-exact-dates-v4-v5.md) remain wrong. This was
a local check of the business-answer score, not a new model run.

### Grounding check on December 23

The [grader-v6 oracle run](reports/grader-v6-oracle.md) passed 51/51 on stable
snapshots with no skips or advisory misses. It exercises summary generation and
grading. The oracle always copies the computed summary, so this run cannot
measure how often Sonnet needs a correction.

Replaying all 15 saved SQL statements locally produced consistent summaries for
each of the five questions. The latest-date queries used a December 22 cutoff
to reproduce the November 7 comparison. For each of those three result shapes,
scripted drafts reporting seven or five unchanged ranks fell back to six of 19.
The verified summary passed unchanged. See
[`test_answer_grounding.py`](../tests/test_answer_grounding.py) for the regression
fixture and controls for incorrect signs, dates, names and caveats.

The [December 23 Sonnet 5.5 Fast comparison](reports/lookbacks-exact-dates-v5-v6.md)
found that all 15 drafts copied the verified summary. Every fallback event was
for caveats alone. See I52 for the implications for the advisory.

In the [blind follow-up](reports/lookbacks-v6-blind-review.md), the ANSWER
prompt omitted the prepared summary and the fallback remained active.
All 15 drafts had correct figures on review. The fallback replaced every
main answer, including three where the replacement gave only a row count (I53).

### Explicit unchanged counts and blind replay (2026-12-23.1)

`trap-count-unchanged-dec21` and `trap-count-unchanged-dec22` ask for a count
in prose plus every matched coin's dates, name and pair of ranks. The
`require_unchanged_count` check counts equal pairs in the independent reference.
The business score requires complete, untruncated matching evidence and an
explicit correct count in the final answer. The `draft_unchanged_count` advisory
checks the original draft separately. The two windows had seven and six
unchanged ranks respectively, each among 19 matched coins.

The [local replay](reports/grounding-v7-replay.md) uses the same blind inputs as
the previous review. To repeat it without any external calls, run
`.\.venv\Scripts\python.exe -m pytest ai_agent/tests/test_blind_replay.py -q`.
The test skips if the ignored local audit file is absent. The synthetic regression
tests in `test_answer_grounding.py` run without the private fixture.

The [fresh seven-case blind run](reports/lookbacks-v7-blind-review.md) passed
20/21. All six counting drafts were correct on review even though the count
advisory marked them incorrect (I54). See the review for the combined results
after resuming six interrupted trials.

With v8, the offline replay of those 21 drafts retained 20 answers and 55 of
58 caveats. All six counting drafts passed the advisory. One draft listed seven
one-place movers but claimed six. Its replacement now names both winners.
All 21 displayed responses passed against the recorded references, and all 63
edits to dates, figures or extra claims triggered replacement. These examples
guided the changes, so this measures regression coverage on known wording.
The original blind scores stand.

Version 9 changes the computed summaries, not which drafts are accepted (D085). On December 24 the
oracle passed all 53 cases (36 dev, 17 held out), run as two halves. The oracle copies the summary, so
this checks the wiring and not the model. No paid evaluation was run for v9.

## Files

| File | Role |
|------|------|
| `cases.py` | Case schema, loader, version/hash, split selection |
| `faults.py` | Client-side fault injection and the in-memory trace sink |
| `grading.py` | Result equivalence, trace facts, the six graders |
| `oracle.py` | No-API provider that replays reference/probe SQL |
| `runner.py` | Pins, preflight, trial loop, fresh MCP process |
| `report.py` | Metrics, markdown, before/after comparison |
| `reports/` | Committed run reports (scores, SQL and refusal reasons; no rows or prompts) |
