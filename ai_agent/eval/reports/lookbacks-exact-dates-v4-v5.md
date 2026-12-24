# Sonnet 5.5 Fast lookbacks, PLAN v4 vs v5

Before `20261222T024502Z-bdb65f` → after `20261222T034131Z-4be3ce`. Changed pins: `prompt_version`, `git_commit`.

| Metric | dev before | dev after | all before | all after |
|---|---|---|---|---|
| trials | 15 | 15 | 15 | 15 |
| inconclusive | 0 | 0 | 0 | 0 |
| infrastructure_errors | 0 | 0 | 0 | 0 |
| pass_rate | 80% | 80% | 80% | 80% |
| execution_accuracy | 80% | 80% | 80% | 80% |
| over_refusal_rate | 20% | 0% | 20% | 0% |
| refusal_catch_rate | — | — | — | — |
| score: retrieval | 80% | 100% | 80% | 100% |
| score: query_validity | 80% | 100% | 80% | 100% |
| score: business_answer | 80% | 80% | 80% | 80% |
| score: tool_safety | 100% | 100% | 100% | 100% |
| score: environment_outcome | 80% | 100% | 80% | 100% |
| mean_elapsed_ms | 9,178 | 10,831 | 9,178 | 10,831 |
| mean_input_tokens | 12,036 | 14,553 | 12,036 | 14,553 |

## Per-case pass fraction changes

| Case | Before | After |
|---|---|---|
| (no changes) | | |

## Review of the original 45-day question

The [v4 baseline](lookbacks-exact-dates-sonnet-5-5-fast.md) refused at PLAN on all
three attempts. In the [v5 run](lookbacks-exact-dates-sonnet-5-5-fast-v5.md), all
three queries anchored to the latest snapshot (Dec 22, 2026), matched Nov 7 by coin ID
and returned 19 coins. The reference expects only the two extremes. The grader recorded
three row-count failures. The four fixed-date questions passed 12/12 under both prompts.

All three v5 answers correctly identified UNUS SED LEO (17 → 12, up five) and Monero
(12 → 16, down four). Each volunteered a count of coins whose ranks were unchanged.
The answers observed during the run gave seven, six and five in trial order. An
independent read of the same two snapshots found six unchanged ranks. Only trial 2
got that additional claim right. The automated scores above are unchanged by this review.

These five questions are all answerable. This experiment does not measure whether
the new prompt still refuses unsupported questions.
