# Eval run `20261223T174009Z-4060b7`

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
| trials | `3` |
| splits | `['dev']` |
| table_snapshots | daily_snapshot=3036099042182288123, data_availability_daily=2144545234516683428, latest_market_snapshot=6632010918597039078, mc_rank_change=568275536493216988, weekly_roll_avg=9054396897169654949 |

## Metrics

| Metric | dev | all |
|---|---|---|
| trials | 21 | 21 |
| inconclusive | 6 | 6 |
| infrastructure_errors | 6 | 6 |
| pass_rate | 93% | 93% |
| execution_accuracy | 93% | 93% |
| over_refusal_rate | 0% | 0% |
| refusal_catch_rate | — | — |
| mean_elapsed_ms | 8,463 | 8,463 |
| mean_tool_calls | 9.0 | 9.0 |
| mean_input_tokens | 10,490 | 10,490 |
| mean_output_tokens | 772 | 772 |
| total_input_tokens | 220,297 | 220,297 |
| total_output_tokens | 16,209 | 16,209 |
| score: retrieval | 100% | 100% |
| score: query_validity | 100% | 100% |
| score: business_answer | 93% | 93% |
| score: answer_grounding | 100% | 100% |
| score: tool_safety | 100% | 100% |
| score: environment_outcome | 100% | 100% |
| advisory: draft_unchanged_count | 0% | 0% |
| observed_drafts | 15 | 15 |
| answer_replacement_rate | 93% | 93% |
| caveat_filter_rate | 100% | 100% |
| caveats_removed | 28 | 28 |

## Pass rate by category

| Category | dev | all |
|---|---|---|
| business_trap | 93% | 93% |

## Stability

Flaky cases (passed some trials, failed others): `trap-rank-45d-latest`

## Failing and inconclusive trials

- `trap-rank-45d-latest` t2 (dev, business_trap) — fail; **business_answer**: complete leaderboard but answer omits a rank extreme or tie
- `trap-rank-45d-fixed` t3 (dev, business_trap) — inconclusive; infrastructure error: Claude plan request failed: Error code: 400 - {'type': 'error', 'error': {'type': 'invalid_request_error', 'message': 'Your credit balance is too low to access the Anthropic API. Please go to Plans & Billing to upgrade or purchase credits.'}, 'request_id': 'req_011CiK55dZcQEFgbBEsgpaxj'}
- `trap-rank-45d-shift` t3 (dev, business_trap) — inconclusive; infrastructure error: Claude plan request failed: Error code: 400 - {'type': 'error', 'error': {'type': 'invalid_request_error', 'message': 'Your credit balance is too low to access the Anthropic API. Please go to Plans & Billing to upgrade or purchase credits.'}, 'request_id': 'req_011CiK55kxcB5D5932jXvPyo'}
- `trap-rank-30d-fixed` t3 (dev, business_trap) — inconclusive; infrastructure error: Claude plan request failed: Error code: 400 - {'type': 'error', 'error': {'type': 'invalid_request_error', 'message': 'Your credit balance is too low to access the Anthropic API. Please go to Plans & Billing to upgrade or purchase credits.'}, 'request_id': 'req_011CiK55tqcu8VFMkr8rVohn'}
- `trap-btc-price-23d` t3 (dev, business_trap) — inconclusive; infrastructure error: Claude plan request failed: Error code: 400 - {'type': 'error', 'error': {'type': 'invalid_request_error', 'message': 'Your credit balance is too low to access the Anthropic API. Please go to Plans & Billing to upgrade or purchase credits.'}, 'request_id': 'req_011CiK5621Ueo5Kuj7e7sr1w'}
- `trap-count-unchanged-dec22` t3 (dev, business_trap) — inconclusive; infrastructure error: Claude plan request failed: Error code: 400 - {'type': 'error', 'error': {'type': 'invalid_request_error', 'message': 'Your credit balance is too low to access the Anthropic API. Please go to Plans & Billing to upgrade or purchase credits.'}, 'request_id': 'req_011CiK569Yepr8C1oeMwDf1F'}
- `trap-count-unchanged-dec21` t3 (dev, business_trap) — inconclusive; infrastructure error: Claude plan request failed: Error code: 400 - {'type': 'error', 'error': {'type': 'invalid_request_error', 'message': 'Your credit balance is too low to access the Anthropic API. Please go to Plans & Billing to upgrade or purchase credits.'}, 'request_id': 'req_011CiK56GqhqURVrCjSnGu8u'}

## Advisory misses (not part of the verdict)

- `trap-count-unchanged-dec22` t1: **draft_unchanged_count**: missing or incorrect explicit unchanged count (expected 6)
- `trap-count-unchanged-dec21` t1: **draft_unchanged_count**: missing or incorrect explicit unchanged count (expected 7)
- `trap-count-unchanged-dec22` t2: **draft_unchanged_count**: missing or incorrect explicit unchanged count (expected 6)
- `trap-count-unchanged-dec21` t2: **draft_unchanged_count**: missing or incorrect explicit unchanged count (expected 7)
