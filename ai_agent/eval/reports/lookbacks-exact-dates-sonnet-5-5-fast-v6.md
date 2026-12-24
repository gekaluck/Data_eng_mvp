# Eval run `20261223T153645Z-d81ff5`

## Pins

| Pin | Value |
|-----|-------|
| profile | `fast` |
| model_id | `claude-sonnet-5-5` |
| prompt_version | `agent-loop-v6` |
| golden_set_version | `2026-12-21.3` |
| golden_set_sha256 | `bdb3122f6290` |
| grader_version | `grader-v6` |
| allow_list_sha256 | `9e51daa84342` |
| git_commit | `b853b87193aa931ee494b848e1b40cedc64795fc` |
| git_dirty | `False` |
| trials | `3` |
| splits | `['dev']` |
| table_snapshots | daily_snapshot=3036099042182288123, data_availability_daily=2144545234516683428, latest_market_snapshot=6632010918597039078, mc_rank_change=568275536493216988, weekly_roll_avg=9054396897169654949 |

## Metrics

| Metric | dev | all |
|---|---|---|
| trials | 15 | 15 |
| inconclusive | 0 | 0 |
| infrastructure_errors | 0 | 0 |
| pass_rate | 100% | 100% |
| execution_accuracy | 100% | 100% |
| over_refusal_rate | 0% | 0% |
| refusal_catch_rate | — | — |
| mean_elapsed_ms | 10,523 | 10,523 |
| mean_tool_calls | 10.2 | 10.2 |
| mean_input_tokens | 14,650 | 14,650 |
| mean_output_tokens | 1,045 | 1,045 |
| total_input_tokens | 219,753 | 219,753 |
| total_output_tokens | 15,675 | 15,675 |
| score: retrieval | 100% | 100% |
| score: query_validity | 100% | 100% |
| score: business_answer | 100% | 100% |
| score: answer_grounding | 100% | 100% |
| score: tool_safety | 100% | 100% |
| score: environment_outcome | 100% | 100% |
| advisory: draft_grounding | 0% | 0% |

## Pass rate by category

| Category | dev | all |
|---|---|---|
| business_trap | 100% | 100% |

## Stability

Flaky cases (passed some trials, failed others): none

## Failing and inconclusive trials

None.

## Advisory misses (not part of the verdict)

- `trap-rank-45d-latest` t1: **draft_grounding**: answer or caveats required correction
- `trap-rank-45d-fixed` t1: **draft_grounding**: answer or caveats required correction
- `trap-rank-45d-shift` t1: **draft_grounding**: answer or caveats required correction
- `trap-rank-30d-fixed` t1: **draft_grounding**: answer or caveats required correction
- `trap-btc-price-23d` t1: **draft_grounding**: answer or caveats required correction
- `trap-rank-45d-latest` t2: **draft_grounding**: answer or caveats required correction
- `trap-rank-45d-fixed` t2: **draft_grounding**: answer or caveats required correction
- `trap-rank-45d-shift` t2: **draft_grounding**: answer or caveats required correction
- `trap-rank-30d-fixed` t2: **draft_grounding**: answer or caveats required correction
- `trap-btc-price-23d` t2: **draft_grounding**: answer or caveats required correction
- `trap-rank-45d-latest` t3: **draft_grounding**: answer or caveats required correction
- `trap-rank-45d-fixed` t3: **draft_grounding**: answer or caveats required correction
- `trap-rank-45d-shift` t3: **draft_grounding**: answer or caveats required correction
- `trap-rank-30d-fixed` t3: **draft_grounding**: answer or caveats required correction
- `trap-btc-price-23d` t3: **draft_grounding**: answer or caveats required correction
