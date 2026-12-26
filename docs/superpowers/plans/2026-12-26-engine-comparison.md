# DuckDB compared with Trino, December 26, 2026

Same data on both sides: a fresh export of all five Gold tables, through December 26.
Row counts and latest dates were checked before comparing.

## Saved queries

`python -m ai_agent.hosted.compare_engines ai_agent/runtime/local/gold-export-compare`
ran 271 queries: 184 saved from evaluations and recorded answers, and 87 from the Market
page (every window, every coin).

| Result | Queries |
|---|---:|
| Same rows, same order | 269 |
| Rejected by both engines | 2 |

The two rejected queries ask for `high_24h_usd` and `price_eur`, which don't exist.

## Functions the agent might use next

A separate one-off probe ran 139 other expressions. These were wrong without an error, so
`to_duckdb` now translates them, with tests:

| Trino | Without the fix, DuckDB |
|---|---|
| `5/7` gives 0 | gave 0.714 |
| `date + INTERVAL '1' DAY` is a date | gave a timestamp |
| `extract(dow FROM a Sunday)` gives 7 | gave 0 |
| `format('%.2f', x)` gives a number | gave the text `%.2f` |
| `approx_percentile` estimates | estimated differently; it now returns the exact percentile |

Remaining differences:

- **Rejected before running, so the agent can rewrite the query:** `format_datetime`,
  `format_number`, `width_bucket`, `human_readable_seconds`, and `sequence` over dates
  without a step.
- **Same meaning, different form:** one date minus another gives a number of days instead of
  an interval; a price cast to text reads `60733.01` instead of `6.073301E4`; `1/3.0` keeps
  more decimals; type names are uppercase; dates convert to Unix time in UTC.
- **Different formula:** `skewness` corrects for sample size in DuckDB only.
- **Division by zero** gives an empty value. Trino fails, or returns infinity for doubles.
