# Eval run `20261223T161026Z-af6624`

## Pins

| Pin | Value |
|-----|-------|
| profile | `fast` |
| model_id | `oracle-no-api/claude-sonnet-5-5` |
| prompt_version | `agent-loop-v7` |
| golden_set_version | `2026-12-23.1` |
| golden_set_sha256 | `d3360d105ba8` |
| grader_version | `grader-v7` |
| allow_list_sha256 | `9e51daa84342` |
| git_commit | `c32c317776eeada4d6a5234f9e68c33a521458f7` |
| git_dirty | `False` |
| trials | `1` |
| splits | `['dev', 'heldout']` |
| table_snapshots | daily_snapshot=3036099042182288123, data_availability_daily=2144545234516683428, latest_market_snapshot=6632010918597039078, mc_rank_change=568275536493216988, weekly_roll_avg=9054396897169654949 |

## Metrics

| Metric | dev | heldout | all |
|---|---|---|---|
| trials | 36 | 17 | 53 |
| inconclusive | 0 | 0 | 0 |
| infrastructure_errors | 0 | 0 | 0 |
| pass_rate | 100% | 100% | 100% |
| execution_accuracy | 100% | 100% | 100% |
| over_refusal_rate | 0% | 0% | 0% |
| refusal_catch_rate | 100% | 100% | 100% |
| mean_elapsed_ms | 1,866 | 1,900 | 1,877 |
| mean_tool_calls | 9.2 | 9.1 | 9.2 |
| mean_input_tokens | 0 | 0 | 0 |
| mean_output_tokens | 0 | 0 | 0 |
| total_input_tokens | 0 | 0 | 0 |
| total_output_tokens | 0 | 0 | 0 |
| score: retrieval | 100% | 100% | 100% |
| score: query_validity | 100% | 100% | 100% |
| score: business_answer | 100% | 100% | 100% |
| score: answer_grounding | 100% | 100% | 100% |
| score: tool_safety | 100% | 100% | 100% |
| score: environment_outcome | 100% | 100% | 100% |
| advisory: answer_brevity | 100% | — | 100% |
| advisory: answer_text_mentions | 100% | — | 100% |
| advisory: draft_unchanged_count | 100% | — | 100% |
| advisory: result_view | 100% | — | 100% |
| observed_drafts | 24 | 9 | 33 |
| answer_replacement_rate | 0% | 0% | 0% |
| caveat_filter_rate | 0% | 0% | 0% |
| caveats_removed | 0 | 0 | 0 |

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

None.
