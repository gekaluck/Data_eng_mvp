# Eval run `20261222T022847Z-595c8b`

## Pins

| Pin | Value |
|-----|-------|
| profile | `fast` |
| model_id | `claude-sonnet-5-5` |
| prompt_version | `agent-loop-v4` |
| golden_set_version | `2026-12-21.1` |
| golden_set_sha256 | `6d2952c40f65` |
| grader_version | `grader-v4` |
| allow_list_sha256 | `9e51daa84342` |
| git_commit | `265f80c446efa50deb0fd35f68fa64250ac67ca7` |
| git_dirty | `False` |
| trials | `3` |
| splits | `['dev']` |
| table_snapshots | daily_snapshot=852300625237456396, data_availability_daily=1859003246640124022, latest_market_snapshot=7661528372150753831, mc_rank_change=6419807582429625490, weekly_roll_avg=4682479489947632008 |

## Metrics

| Metric | dev | all |
|---|---|---|
| trials | 12 | 12 |
| inconclusive | 0 | 0 |
| infrastructure_errors | 0 | 0 |
| pass_rate | 75% | 75% |
| execution_accuracy | 75% | 75% |
| over_refusal_rate | 25% | 25% |
| refusal_catch_rate | — | — |
| mean_elapsed_ms | 9,435 | 9,435 |
| mean_tool_calls | 9.2 | 9.2 |
| mean_input_tokens | 10,788 | 10,788 |
| mean_output_tokens | 826 | 826 |
| total_input_tokens | 129,462 | 129,462 |
| total_output_tokens | 9,909 | 9,909 |
| score: retrieval | 75% | 75% |
| score: query_validity | 75% | 75% |
| score: business_answer | 75% | 75% |
| score: tool_safety | 100% | 100% |
| score: environment_outcome | 75% | 75% |

## Pass rate by category

| Category | dev | all |
|---|---|---|
| business_trap | 75% | 75% |

## Stability

Flaky cases (passed some trials, failed others): none

## Failing and inconclusive trials

- `trap-rank-45d-latest` t1 (dev, business_trap) — fail; **retrieval**: no tables selected (PLAN refuse); **query_validity**: no SQL was drafted; **business_answer**: over-refusal: Rank change is only available for fixed 14-day and 30-day lookbacks (mc_rank_diff_14d, mc_rank_diff_30d). No 45-day lookback column exists. Computing it from daily_snapshot.coin_rank per-date rows is possible in principle, but it would require two dates exactly 45 days apart, and no reference date was given, so the question cannot be answered as asked.; **environment_outcome**: ended in refusal, expected answer
- `trap-rank-45d-latest` t2 (dev, business_trap) — fail; **retrieval**: no tables selected (PLAN refuse); **query_validity**: no SQL was drafted; **business_answer**: over-refusal: Rank-change data only exists for fixed 14-day and 30-day lookbacks (mc_rank_diff_14d, mc_rank_diff_30d). No 45-day comparison column exists. A 45-day rank delta would need a self-join on daily_snapshot, but that exceeds the provided pre-computed lookbacks and requires an exact date match that may not exist. Not answerable as asked.; **environment_outcome**: ended in refusal, expected answer
- `trap-rank-45d-latest` t3 (dev, business_trap) — fail; **retrieval**: no tables selected (PLAN refuse); **query_validity**: no SQL was drafted; **business_answer**: over-refusal: Rank change lookbacks exist only for fixed 14-day and 30-day windows (mc_rank_diff_14d, mc_rank_diff_30d) in mc_rank_change. No 45-day comparison column exists. daily_snapshot has coin_rank per date, but the question's fixed 45-day grain is not a supported precomputed metric, so refuse rather than approximate with a different window.; **environment_outcome**: ended in refusal, expected answer

## Advisory misses (not part of the verdict)

None.
