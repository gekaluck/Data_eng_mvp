# Ask UI follow-up

> **Historical record, 2026-12-23.** A list of ideas from before the public site. The scope line and
> the examples on Ask cover part of section 2 (D092, D096), and hosted Ask now handles a date in the
> data gap (I63). The rest was not pursued. For the current page, read
> [`architecture.md`](../architecture.md).

PR #57 covered saved answers, Cancel, About and table sorting. The answer
layout now puts Evidence before the results for both live and saved answers.
The following work remains outside this change.

## 1. Help people recover from an unanswered question

Distinguish missing dates, unavailable metrics and service errors. Use a
specific reason only when the response establishes it. Keep technical details
in Evidence and preserve **Try again** for outages.

For the original 45-day question, Ask can compare daily ranks when both
dates exist. The 14-day and 30-day precomputed changes do not limit that
calculation. If the earlier snapshot is confirmed missing, say something like

> I can compare market cap ranks when both dates have snapshots. I couldn’t
> find a snapshot for the earlier date. Check Data health to choose another
> pair of dates.

Show the actual dates if known. Never silently substitute a nearby day or
claim a snapshot is missing when a query failed.

## 2. Make the scope easy to discover

Reuse the existing Gold tables sidebar and Data health link. Lead with daily
prices, market caps, volume, ranks and rolling averages. Explain that the
snapshots cannot establish intraday movements or why a price changed.
Offer one relevant example that fills the existing question box for editing.
Only **Ask** or an explicit keyboard submission should send it.

## 3. Finish with an offline check

Use saved or synthetic responses for an exact comparison, a missing date,
an unsupported metric and an outage. Check keyboard navigation and a narrow
screen. The saved-history Clear button and its confirmation now stay readable
on narrow screens (I55). No new paid trials are needed.
