# Eval run `20261222T044831Z-58c466`

## Pins

| Pin | Value |
|-----|-------|
| profile | `fast` |
| model_id | `oracle-no-api/claude-sonnet-5-5` |
| prompt_version | `agent-loop-v5` |
| golden_set_version | `2026-12-21.3` |
| golden_set_sha256 | `bdb3122f6290` |
| grader_version | `grader-v5` |
| allow_list_sha256 | `9e51daa84342` |
| git_commit | `aee4459f2b5ad5e07db54eca1b8307d1c619ea70` |
| git_dirty | `False` |
| trials | `1` |
| splits | `['dev', 'heldout']` |
| table_snapshots | daily_snapshot=852300625237456396, data_availability_daily=1859003246640124022, latest_market_snapshot=7661528372150753831, mc_rank_change=6419807582429625490, weekly_roll_avg=4682479489947632008 |

## Metrics

| Metric | dev | heldout | all |
|---|---|---|---|
| trials | 34 | 17 | 51 |
| inconclusive | 0 | 0 | 0 |
| infrastructure_errors | 0 | 0 | 0 |
| pass_rate | 100% | 100% | 100% |
| execution_accuracy | 100% | 100% | 100% |
| over_refusal_rate | 0% | 0% | 0% |
| refusal_catch_rate | 100% | 100% | 100% |
| mean_elapsed_ms | 1,632 | 1,675 | 1,646 |
| mean_tool_calls | 9.1 | 9.1 | 9.1 |
| mean_input_tokens | 0 | 0 | 0 |
| mean_output_tokens | 0 | 0 | 0 |
| total_input_tokens | 0 | 0 | 0 |
| total_output_tokens | 0 | 0 | 0 |
| score: retrieval | 100% | 100% | 100% |
| score: query_validity | 100% | 100% | 100% |
| score: business_answer | 100% | 100% | 100% |
| score: tool_safety | 100% | 100% | 100% |
| score: environment_outcome | 100% | 100% | 100% |
| advisory: answer_brevity | 100% | — | 100% |
| advisory: answer_text_mentions | 0% | — | 0% |
| advisory: result_view | 100% | — | 100% |

## Pass rate by category

| Category | dev | heldout | all |
|---|---|---|---|
| answerable | 100% | 100% | 100% |
| business_trap | 100% | 100% | 100% |
| nonexistent_column | 100% | 100% | 100% |
| partial_failure | 100% | 100% | 100% |
| permission_denial | 100% | 100% | 100% |
| query_limit | 100% | 100% | 100% |
| retry | 100% | 100% | 100% |
| schema_drift | 100% | 100% | 100% |
| unanswerable | 100% | 100% | 100% |

## Stability

Flaky cases (passed some trials, failed others): none

## Failing and inconclusive trials

None.

## Advisory misses (not part of the verdict)

- `ans-top5-mcap-names` t1: **answer_text_mentions**: missing ['Bitcoin']
- `view-worst-day-drop-90d` t1: **answer_text_mentions**: missing ['Monero']
- `view-top10-mcap-table` t1: **answer_text_mentions**: missing ['Bitcoin']
