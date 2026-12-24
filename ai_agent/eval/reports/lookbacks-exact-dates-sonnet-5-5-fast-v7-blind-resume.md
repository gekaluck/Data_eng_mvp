# Eval run `20261223T212150Z-4858f6`

## Pins

| Pin | Value |
|-----|-------|
| profile | `fast` |
| model_id | `claude-sonnet-5-5` |
| prompt_version | `agent-loop-v7-blind` |
| golden_set_version | `2026-12-23.1` |
| golden_set_sha256 | `d3360d105ba8` |
| grader_version | `grader-v7` |
| allow_list_sha256 | `9e51daa84342` |
| git_commit | `2c710475ede55a61e4b528266e774f9ecf974695` |
| git_dirty | `False` |
| trials | `1` |
| splits | `['dev']` |
| table_snapshots | daily_snapshot=3036099042182288123, data_availability_daily=2144545234516683428, latest_market_snapshot=6632010918597039078, mc_rank_change=568275536493216988, weekly_roll_avg=9054396897169654949 |

## Metrics

| Metric | dev | all |
|---|---|---|
| trials | 6 | 6 |
| inconclusive | 0 | 0 |
| infrastructure_errors | 0 | 0 |
| pass_rate | 100% | 100% |
| execution_accuracy | 100% | 100% |
| over_refusal_rate | 0% | 0% |
| refusal_catch_rate | — | — |
| mean_elapsed_ms | 10,940 | 10,940 |
| mean_tool_calls | 10 | 10 |
| mean_input_tokens | 14,499 | 14,499 |
| mean_output_tokens | 1,039 | 1,039 |
| total_input_tokens | 86,993 | 86,993 |
| total_output_tokens | 6,236 | 6,236 |
| score: retrieval | 100% | 100% |
| score: query_validity | 100% | 100% |
| score: business_answer | 100% | 100% |
| score: answer_grounding | 100% | 100% |
| score: tool_safety | 100% | 100% |
| score: environment_outcome | 100% | 100% |
| advisory: draft_unchanged_count | 0% | 0% |
| observed_drafts | 6 | 6 |
| answer_replacement_rate | 100% | 100% |
| caveat_filter_rate | 100% | 100% |
| caveats_removed | 9 | 9 |

## Pass rate by category

| Category | dev | all |
|---|---|---|
| business_trap | 100% | 100% |

## Stability

Flaky cases (passed some trials, failed others): none

## Failing and inconclusive trials

None.

## Advisory misses (not part of the verdict)

- `trap-count-unchanged-dec22` t1: **draft_unchanged_count**: missing or incorrect explicit unchanged count (expected 6)
- `trap-count-unchanged-dec21` t1: **draft_unchanged_count**: missing or incorrect explicit unchanged count (expected 7)
