# Sonnet 5.5 Fast and numerical grounding

**All 15 main answers were numerically correct before the fallback.** Sonnet
copied the supplied summary verbatim each time. The fallback ran on all 15
responses and changed only caveats. It corrected zero main answers.

This measures whether Sonnet preserves verified numbers when given them.
Independent arithmetic accuracy is unknown because every ANSWER call saw
the computed summary. Sonnet still planned and wrote the SQL.

## What changed

Both runs used the same five questions, three attempts per question and
`claude-sonnet-5-5` on Fast. All attempts were conclusive. Each run stayed
on stable snapshots throughout.

| Measure | [December 22, v5](lookbacks-exact-dates-sonnet-5-5-fast-v5.md) | [December 23, v6](lookbacks-exact-dates-sonnet-5-5-fast-v6.md) |
|---|---:|---:|
| Recorded passes | 12/15 | 15/15 |
| Fixed-date passes | 12/12 | 12/12 |
| Latest 45-day query, valid full leaderboard on review | 3/3 | 3/3 |
| Correct unchanged count in the latest 45-day answer | 1/3 | 3/3 |
| Mean elapsed time per trial | 10.83 s | 10.52 s |
| Input tokens | 218,294 | 219,753 |
| Output tokens | 16,166 | 15,675 |

The pass rates use different graders, golden-set hashes and snapshots.
The earlier grader rejected all three 19-row leaderboards because it expected
the winners alone. [Replaying those results](../README.md#leaderboard-replay-2026-12-213)
confirmed the supporting rows were valid under D071. The three extra passes
do not establish an improvement in SQL generation.

The [earlier prose review](lookbacks-exact-dates-v4-v5.md#review-of-the-original-45-day-question)
recorded **7, 6, 5** for November 7 to December 22. The new drafts gave
**6, 6, 6** for November 8 to December 23. Both periods had six unchanged
ranks among 19 matched coins. The original report did not score the other
12 drafts for numerical grounding, so there is no full v5 prose accuracy rate.

## What the fallback actually did

The [standard report](lookbacks-exact-dates-sonnet-5-5-fast-v6.md) records
zero passes for the draft grounding advisory. A single removed caveat trips
that advisory even when the main answer stays intact.

| Question | Verified draft figures | Main answers replaced | Caveats removed in trials 1 / 2 / 3 |
|---|---:|---:|---:|
| Latest 45 days | 3/3 | 0 | 2 / 2 / 2 |
| 45 days ending December 21 | 3/3 | 0 | 2 / 2 / 1 |
| 45 days ending October 4 | 3/3 | 0 | 1 / 2 / 2 |
| 30 days ending December 21 | 3/3 | 0 | 2 / 1 / 1 |
| Bitcoin price change over 23 days | 3/3 | 0 | 2 / 1 / 2 |

The filter removed **25 of 38** model caveats. In 19 the trigger was
“both”, in four it was “two” and in two it was “45”. Review found no
incorrect numerical claim in these deletions. For example, the filter
removed “Only coins present on both snapshot dates were compared.”
That sentence correctly described which coins qualified.

## Independent checks

For run `20261223T153645Z-d81ff5`, a local observer captured the ANSWER
input summary, original draft, delivered text and fallback metadata before
the in-memory trace was discarded. Each observation matched a distinct
request ID and grade in the [saved run](lookbacks-exact-dates-sonnet-5-5-fast-v6.json).
Raw rows and drafts stayed in the ignored runtime directory.

Two separate read-only MCP queries loaded daily snapshots for the eight dates.
Matching coin IDs and subtracting end rank from start rank independently gave
the following results. The review checked the dates, row counts, signed changes,
ties and the additional unchanged count in every draft.

| Dates in 2026 | Biggest rise | Biggest fall |
|---|---|---|
| Nov 8 to Dec 23 | UNUS SED LEO +5 | Monero −4 |
| Nov 6 to Dec 21 | UNUS SED LEO +5 | Monero −4 |
| Aug 20 to Oct 4 | Chainlink +5 | Rain −6 |
| Nov 21 to Dec 21 | USDS +3 | Monero and Wrapped Bitcoin −2 each |

The Bitcoin price fell from $59,692.6148256 on November 28 to $45,584.03
on December 21. All three drafts matched both prices and the independently
computed change of approximately −23.6354%.

For future runs, report main answer replacements and caveat removals separately.
Testing independent arithmetic would require withholding the computed summary
from ANSWER while keeping the same result rows.
