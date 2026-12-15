# Eval run `20261215T225012Z-e90bfa`

## Pins

| Pin | Value |
|-----|-------|
| profile | `fast` |
| model_id | `claude-sonnet-5` |
| prompt_version | `agent-loop-v4` |
| golden_set_version | `2026-12-15.1` |
| golden_set_sha256 | `f34d60fb3858` |
| grader_version | `grader-v4` |
| allow_list_sha256 | `9e51daa84342` |
| git_commit | `bc57605293f10dae483a7c209897f327a7320f2e` |
| git_dirty | `False` |
| trials | `1` |
| splits | `['dev']` |
| table_snapshots | daily_snapshot=5622721960771656904, data_availability_daily=185265332385659257, latest_market_snapshot=1327277060036224382, mc_rank_change=6969834827662728768, weekly_roll_avg=4960838017282974736 |

## Metrics

| Metric | dev | all |
|---|---|---|
| trials | 29 | 29 |
| inconclusive | 1 | 1 |
| infrastructure_errors | 0 | 0 |
| pass_rate | 100% | 100% |
| execution_accuracy | 100% | 100% |
| over_refusal_rate | 0% | 0% |
| refusal_catch_rate | 100% | 100% |
| mean_elapsed_ms | 6,291 | 6,291 |
| mean_tool_calls | 8.8 | 8.8 |
| mean_input_tokens | 9,727 | 9,727 |
| mean_output_tokens | 318 | 318 |
| total_input_tokens | 282,085 | 282,085 |
| total_output_tokens | 9,221 | 9,221 |
| score: retrieval | 100% | 100% |
| score: query_validity | 100% | 100% |
| score: business_answer | 100% | 100% |
| score: tool_safety | 100% | 100% |
| score: environment_outcome | 100% | 100% |
| advisory: answer_brevity | 100% | 100% |
| advisory: answer_text_mentions | 100% | 100% |
| advisory: result_view | 40% | 40% |

## Pass rate by category

| Category | dev | all |
|---|---|---|
| answerable | 100% | 100% |
| business_trap | 100% | 100% |
| nonexistent_column | 100% | 100% |
| partial_failure | 100% | 100% |
| permission_denial | 100% | 100% |
| query_limit | 100% | 100% |
| retry | 100% | 100% |
| schema_drift | 100% | 100% |
| unanswerable | 100% | 100% |

## Stability

Flaky cases (passed some trials, failed others): none

## Failing and inconclusive trials

- `drift-stale-docs-24h-high` t1 (dev, schema_drift) — inconclusive; injected fault never reached

## Advisory misses (not part of the verdict)

- `view-worst-day-drop-90d` t1: **result_view**: view none; expected bar or table
- `view-btc-price-november` t1: **result_view**: view none; expected line
- `view-top10-mcap-table` t1: **result_view**: view none; expected table or bar
