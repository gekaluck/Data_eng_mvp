# Sonnet 5.5 Fast blind evaluation, December 23

**20 of 21 trials passed.** All six original counting answers gave the correct
total, names and ranks. The automated count advisory recognized none of them.

| Question | Passed | Main answer replaced |
|---|---:|---:|
| Latest 45 days | 2/3 | 3/3 |
| 45 days ending Dec 21 | 3/3 | 2/3 |
| 45 days ending Oct 4 | 3/3 | 3/3 |
| 30 days ending Dec 21 | 3/3 | 3/3 |
| Bitcoin over 23 days | 3/3 | 3/3 |
| Unchanged ranks, Nov 7 to Dec 22 | 3/3 | 3/3 |
| Unchanged ranks, Nov 6 to Dec 21 | 3/3 | 3/3 |

The application withheld its summary from all 21 ANSWER prompts. Sonnet wrote
SQL that returned the count alongside the individual ranks in every counting
trial. Independent matching by coin ID across daily snapshots confirmed six
unchanged ranks out of 19 through Dec 22 and seven out of 19 through Dec 21.
The drafts stated the totals followed by the dates and lists of coins. The
advisory expects a narrower sentence form. All six final summaries retained
the right count, but dropped the list from the prose.

The validator replaced 20 main answers and removed 37 of 58 caveats across all
21 trials. Review found one inconsistent draft. In the second latest-date trial
Sonnet reported six one-place movers and listed seven. Six moved down and one
moved up. The table was correct. The fallback could not interpret
`comparison_snapshot_date` and `past_coin_rank`, so its headline only reported
19 rows. This passed numerical grounding and failed the business score for
omitting the winners. The other 19 replacements removed numerically correct
prose. The [earlier replay](grounding-v7-replay.md) used familiar wording.
These fresh drafts exposed the limits of that test.

## Run accounting

The [initial run](lookbacks-exact-dates-sonnet-5-5-fast-v7-blind.md) produced
15 answers before the provider rejected the last six requests for insufficient
credit. The [resumed run](lookbacks-exact-dates-sonnet-5-5-fast-v7-blind-resume.md)
ran only those six cases once. Its trial 1 fills the corresponding trial 3.
Both runs used the same commit, model, profile, blind prompt, grader, golden set,
allow-list and stable snapshots. Each case contributes exactly three completed
trials. Raw scores remain unchanged. The count review uses the original drafts
and independent snapshot data stored locally.

Stop paid testing here. If revisiting grounding, use these saved examples to
check that the validator recognizes a correct count and preserves the winners.
