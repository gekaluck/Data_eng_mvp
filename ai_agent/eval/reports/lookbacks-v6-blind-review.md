# Can Sonnet 5.5 report the numbers without a prepared summary?

**All 15 blind drafts got the figures right. Ask replaced all 15.** In three
cases the replacement read “The table shows 2 rows.” The user could still see
the correct table, but lost a sentence identifying the winners and their moves.

## Same questions, different answer inputs

| Measure | [Summary supplied](lookbacks-exact-dates-sonnet-5-5-fast-v6.md) | [Blind](lookbacks-exact-dates-sonnet-5-5-fast-v6-blind.md) |
|---|---:|---:|
| Main drafts with correct figures on review | 15/15, copied verbatim | 15/15, independently worded |
| Main answers replaced | 0/15 | 15/15 |
| Main answers reduced to a row count | 0/15 | 3/15 |
| Trials with a caveat removed | 15/15 | 15/15 |
| Model caveats removed | 25/38 | 27/32 |
| Delivered answers passing the grounding score | 15/15 | 15/15 |
| Trials passing all six scores | 15/15 | 14/15 |
| Mean elapsed time | 10.52 s | 10.34 s |

The draft score above comes from reviewing the original prose against daily
snapshots. The automated draft advisory tracks interventions. Its pass rate
was zero in both runs, for different reasons. See the
[earlier review](lookbacks-exact-dates-v5-v6.md) for the supplied-summary run.

## What the drafts said

All dates are in 2026. Each row covers three trials. The review checked the
dates, direction, signed change, ties and any additional numbers in each answer.
Rounded prices and percentages count as correct when they round to the stated
precision.

| Question | Independently verified result | Drafts correct | All scores passed |
|---|---|---:|---:|
| Nov 8 to Dec 23, latest 45 days | LEO 17 → 12 (+5), Monero 12 → 16 (−4) | 3/3 | 2/3 |
| Nov 6 to Dec 21, fixed 45 days | LEO +5, Monero −4 | 3/3 | 3/3 |
| Aug 20 to Oct 4, one-day sensitivity | Chainlink 19 → 14 (+5), Rain 13 → 19 (−6) | 3/3 | 3/3 |
| Nov 21 to Dec 21, tie | USDS +3, Monero and Wrapped Bitcoin both −2 | 3/3 | 3/3 |
| Nov 28 to Dec 21, Bitcoin | $59,692.61 to $45,584.03, down 23.64% | 3/3 | 3/3 |

**The original counting problem.** On the latest comparison, trials 1 and 3
listed the six unchanged coins correctly (BTC, DOGE, ETH, SOL, USDT and TRX).
Trial 2 made no unchanged-count claim. None of the drafts explicitly gave a
numeric total for that group. The question asks for the extremes, so the
absence of a count is acceptable. This leaves the reliability of counting
unchanged rows on demand unmeasured.

**The single failure.** Trial 2 used an explicit SQL `LIMIT 10` after ordering
by absolute movement. Its named winners and supporting figures were correct.
The grader requires exactly the two winners or all 19 matched coins (D071).
The model mentioned the ten-row limit in a caveat that the filter removed.
Another caveat estimated “about 20 per date”. The independent snapshots have
20 coins each, but the ten returned rows alone cannot establish that.

**The three lost headlines.** Trials 2 and 3 for the December 21 fixed
45-day question and trial 2 for October 4 returned names, dates and signed
changes without the individual prior and current ranks. The renderer
requires both ranks to derive moves, so its fallback only gave a row count.
For example, the October draft correctly reported Chainlink up five places
and Rain down six. The final sentence gave neither name (I53).

## Method and limits

The evaluation process alone used the label `agent-loop-v6-blind`. For ANSWER
it omitted `verified_summary` from the serialized input and replaced the
instruction to copy it with this exact opening.

> Write a concise answer using only the supplied bounded result. Preserve exact units and dates.

The rest of the prompt from “For a qualitative question” onward, the system
prompt, SQL stages, live fallback and grader stayed unchanged. All 15 rendered
ANSWER prompts were checked for the absence of the summary field and value.
The local observer captured the draft, fallback event and delivered text
before the trace was discarded. Each matched a unique trial in the
[blind run](lookbacks-exact-dates-sonnet-5-5-fast-v6-blind.json).
Raw rows and drafts stayed in the ignored runtime directory.

Both runs used the same model, Fast profile, five questions, three trials,
grader, case hash, allow-list and stable Iceberg snapshots. The review reused
the independent eight-date daily snapshot extract from the supplied-summary
run. It matched coin IDs, subtracted the ending rank from the starting rank
and computed the Bitcoin percentage from unrounded prices.

The full agent ran again. Only two paired trials had identical SQL, columns
and rows. The blind model still saw query-calculated changes. This measures
the ability to explain returned data without prepared prose. It cannot
isolate arithmetic from scratch or attribute an earlier SQL choice to an
instruction received only at ANSWER. The small sample covers five questions.
