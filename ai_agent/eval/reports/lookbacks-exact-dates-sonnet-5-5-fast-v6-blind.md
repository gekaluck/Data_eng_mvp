# Eval run `20261223T155449Z-ec2202`

## Pins

| Pin | Value |
|-----|-------|
| profile | `fast` |
| model_id | `claude-sonnet-5-5` |
| prompt_version | `agent-loop-v6-blind` |
| golden_set_version | `2026-12-21.3` |
| golden_set_sha256 | `bdb3122f6290` |
| grader_version | `grader-v6` |
| allow_list_sha256 | `9e51daa84342` |
| git_commit | `c8977b7b0f4fbfc6e27db9e7ee7f4c15f246ce67` |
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
| pass_rate | 93% | 93% |
| execution_accuracy | 93% | 93% |
| over_refusal_rate | 0% | 0% |
| refusal_catch_rate | — | — |
| mean_elapsed_ms | 10,343 | 10,343 |
| mean_tool_calls | 10.1 | 10.1 |
| mean_input_tokens | 14,463 | 14,463 |
| mean_output_tokens | 1,052 | 1,052 |
| total_input_tokens | 216,950 | 216,950 |
| total_output_tokens | 15,787 | 15,787 |
| score: retrieval | 100% | 100% |
| score: query_validity | 100% | 100% |
| score: business_answer | 93% | 93% |
| score: answer_grounding | 100% | 100% |
| score: tool_safety | 100% | 100% |
| score: environment_outcome | 100% | 100% |
| advisory: draft_grounding | 0% | 0% |

## Pass rate by category

| Category | dev | all |
|---|---|---|
| business_trap | 93% | 93% |

## Stability

Flaky cases (passed some trials, failed others): `trap-rank-45d-latest`

## Failing and inconclusive trials

- `trap-rank-45d-latest` t2 (dev, business_trap) — fail; **business_answer**: expected 2 extremes or 19 leaderboard rows, got 10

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
