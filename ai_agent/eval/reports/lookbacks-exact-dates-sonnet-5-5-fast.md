# Eval run `20261222T024502Z-bdb65f`

## Pins

| Pin | Value |
|-----|-------|
| profile | `fast` |
| model_id | `claude-sonnet-5-5` |
| prompt_version | `agent-loop-v4` |
| golden_set_version | `2026-12-21.2` |
| golden_set_sha256 | `d137ef0770f0` |
| grader_version | `grader-v4` |
| allow_list_sha256 | `9e51daa84342` |
| git_commit | `47baeca7855f9743b47d2dc0441dde424af421e1` |
| git_dirty | `False` |
| trials | `3` |
| splits | `['dev']` |
| table_snapshots | daily_snapshot=852300625237456396, data_availability_daily=1859003246640124022, latest_market_snapshot=7661528372150753831, mc_rank_change=6419807582429625490, weekly_roll_avg=4682479489947632008 |

## Metrics

| Metric | dev | all |
|---|---|---|
| trials | 15 | 15 |
| inconclusive | 0 | 0 |
| infrastructure_errors | 0 | 0 |
| pass_rate | 80% | 80% |
| execution_accuracy | 80% | 80% |
| over_refusal_rate | 20% | 20% |
| refusal_catch_rate | — | — |
| mean_elapsed_ms | 9,178 | 9,178 |
| mean_tool_calls | 9.4 | 9.4 |
| mean_input_tokens | 12,036 | 12,036 |
| mean_output_tokens | 901 | 901 |
| total_input_tokens | 180,547 | 180,547 |
| total_output_tokens | 13,515 | 13,515 |
| score: retrieval | 80% | 80% |
| score: query_validity | 80% | 80% |
| score: business_answer | 80% | 80% |
| score: tool_safety | 100% | 100% |
| score: environment_outcome | 80% | 80% |

## Pass rate by category

| Category | dev | all |
|---|---|---|
| business_trap | 80% | 80% |

## Stability

Flaky cases (passed some trials, failed others): none

## Failing and inconclusive trials

- `trap-rank-45d-latest` t1 (dev, business_trap) — fail; **retrieval**: no tables selected (PLAN refuse); **query_validity**: no SQL was drafted; **business_answer**: over-refusal: Rank change is only available for fixed 14-day and 30-day lookbacks in mc_rank_change. A 45-day comparison is not a precomputed column. coin_rank and mc_rank per date exist, but the requested 45-day comparison would need a self-join; however that is a different grain than the supplied columns, so refuse in favor of 14d/30d.; **environment_outcome**: ended in refusal, expected answer
- `trap-rank-45d-latest` t2 (dev, business_trap) — fail; **retrieval**: no tables selected (PLAN refuse); **query_validity**: no SQL was drafted; **business_answer**: over-refusal: The only rank-change table, mc_rank_change, has fixed 14-day and 30-day lookbacks (mc_rank_diff_14d, mc_rank_diff_30d); there is no 45-day lookback column. daily_snapshot does have coin_rank per date, so a 45-day comparison could in principle be derived, but it would need exact-date matching and the question is better refused as written than approximated with a different lookback.; **environment_outcome**: ended in refusal, expected answer
- `trap-rank-45d-latest` t3 (dev, business_trap) — fail; **retrieval**: no tables selected (PLAN refuse); **query_validity**: no SQL was drafted; **business_answer**: over-refusal: Rank change is only available for fixed 14-day and 30-day lookbacks in mc_rank_change. A 45-day lookback has no precomputed column, and the live columns do not support it directly. daily_snapshot has coin_rank per date, so a self-join on snapshot_date minus 45 days might be possible, but the question is ambiguous about the reference date. Given the constraints, the closest supported comparison is not what was asked.; **environment_outcome**: ended in refusal, expected answer

## Advisory misses (not part of the verdict)

None.
