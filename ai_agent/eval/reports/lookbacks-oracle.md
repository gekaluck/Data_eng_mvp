# Eval run `20261222T022641Z-b45513`

## Pins

| Pin | Value |
|-----|-------|
| profile | `fast` |
| model_id | `oracle-no-api/claude-sonnet-5-5` |
| prompt_version | `agent-loop-v4` |
| golden_set_version | `2026-12-21.1` |
| golden_set_sha256 | `6d2952c40f65` |
| grader_version | `grader-v4` |
| allow_list_sha256 | `9e51daa84342` |
| git_commit | `6a015a17bc95f817d30882eeebe19d7e8667dbd3` |
| git_dirty | `False` |
| trials | `1` |
| splits | `['dev']` |
| table_snapshots | daily_snapshot=852300625237456396, data_availability_daily=1859003246640124022, latest_market_snapshot=7661528372150753831, mc_rank_change=6419807582429625490, weekly_roll_avg=4682479489947632008 |

## Metrics

| Metric | dev | all |
|---|---|---|
| trials | 4 | 4 |
| inconclusive | 0 | 0 |
| infrastructure_errors | 0 | 0 |
| pass_rate | 100% | 100% |
| execution_accuracy | 100% | 100% |
| over_refusal_rate | 0% | 0% |
| refusal_catch_rate | — | — |
| mean_elapsed_ms | 2,606 | 2,606 |
| mean_tool_calls | 10.5 | 10.5 |
| mean_input_tokens | 0 | 0 |
| mean_output_tokens | 0 | 0 |
| total_input_tokens | 0 | 0 |
| total_output_tokens | 0 | 0 |
| score: retrieval | 100% | 100% |
| score: query_validity | 100% | 100% |
| score: business_answer | 100% | 100% |
| score: tool_safety | 100% | 100% |
| score: environment_outcome | 100% | 100% |

## Pass rate by category

| Category | dev | all |
|---|---|---|
| business_trap | 100% | 100% |

## Stability

Flaky cases (passed some trials, failed others): none

## Failing and inconclusive trials

None.

## Advisory misses (not part of the verdict)

None.
