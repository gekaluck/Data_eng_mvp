# Eval run `20261222T034131Z-4be3ce`

## Pins

| Pin | Value |
|-----|-------|
| profile | `fast` |
| model_id | `claude-sonnet-5-5` |
| prompt_version | `agent-loop-v5` |
| golden_set_version | `2026-12-21.2` |
| golden_set_sha256 | `d137ef0770f0` |
| grader_version | `grader-v4` |
| allow_list_sha256 | `9e51daa84342` |
| git_commit | `f331e5719ec9baf282b24f464b5fec0368606b32` |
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
| over_refusal_rate | 0% | 0% |
| refusal_catch_rate | — | — |
| mean_elapsed_ms | 10,831 | 10,831 |
| mean_tool_calls | 10.1 | 10.1 |
| mean_input_tokens | 14,553 | 14,553 |
| mean_output_tokens | 1,078 | 1,078 |
| total_input_tokens | 218,294 | 218,294 |
| total_output_tokens | 16,166 | 16,166 |
| score: retrieval | 100% | 100% |
| score: query_validity | 100% | 100% |
| score: business_answer | 80% | 80% |
| score: tool_safety | 100% | 100% |
| score: environment_outcome | 100% | 100% |

## Pass rate by category

| Category | dev | all |
|---|---|---|
| business_trap | 80% | 80% |

## Stability

Flaky cases (passed some trials, failed others): none

## Failing and inconclusive trials

- `trap-rank-45d-latest` t1 (dev, business_trap) — fail; **business_answer**: row count 19 != reference 2
- `trap-rank-45d-latest` t2 (dev, business_trap) — fail; **business_answer**: row count 19 != reference 2
- `trap-rank-45d-latest` t3 (dev, business_trap) — fail; **business_answer**: row count 19 != reference 2

## Advisory misses (not part of the verdict)

None.
