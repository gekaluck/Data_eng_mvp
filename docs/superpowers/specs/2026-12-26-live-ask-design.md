# Live Ask on the hosted site

**Date**: 2026-12-26 · **Status**: draft, waiting for Yevhenii's approval
**Branch**: `feat/live-ask`, on top of `feat/demo-views` (#63)

Items marked **(my call)** were chosen by the agent who wrote this, not by Yevhenii.

## Why

Ask is the main feature of Market Trace, and the hosted site can only replay recorded
answers. A friend, or someone who finds the link on a resume, can't tell what the project
does. This change lets them ask a real question. It is also meant to finish the project, so
the result has to run without attention.

Traffic will be a handful of people. Yevhenii isn't promoting the site.

## Goals

- Anyone with the link can ask their own question. No login, code or account.
- Recorded answers come first. The question box opens when the visitor chooses to try it.
- Ask and Market work with Yevhenii's PC off, from the newest Gold upload in S3.
- Both pages say which date their data runs to.
- The bill has a hard ceiling, and the site is still useful when it is reached.
- About tells the real story of the project.

## Non-goals

- User accounts, sessions, saved history for visitors, or usage dashboards.
- Hosting Airflow, Spark, dbt or Trino. The pipeline stays local (D026, D062).
- Changing the local app's query engine. It stays on Trino and MCP.
- Thorough mode or written Market commentary on the hosted site.
- Removing the everyday and technical views from #63. They stay as they are.

## What would make this a failure

- A bill above the cap, or a leaked key.
- A hosted answer that differs from the local answer for the same data and SQL.
- A site that needs regular care, or that looks broken when live Ask is unavailable.
- Two separate apps to maintain.

## Approaches

| Approach | Trade-off |
|---|---|
| **A. Run Ask inside the Vercel site, reading Gold from S3 (picked)** | Works with the PC off at no extra hosting cost. Needs a second query engine, DuckDB, and proof that it agrees with Trino |
| B. Tunnel from the site to the PC | Least new code and always current. Fails whenever the PC is off and opens a path into the PC |
| C. Rent a server for the full stack | Closest to local. About €21 a month (D062) plus upkeep |

Yevhenii picked A. An earlier version packed a fixed copy of the data into the site. He
corrected it to read the S3 export, which was the plan in D062.

## How it works

```
GitHub job ─> S3 raw files ─> PC: Airflow, Spark, dbt ─> S3 gold-export/     (exists today)
                                                              │ read-only key
                                                              v
Browser ──> Vercel: static pages + one Python service ──> DuckDB in memory
                              └──> Anthropic API (capped key)
```

The upload already works. It succeeded once a day from Dec 21 to Dec 26, 2026.

### Reading the data

- On first use, the service reads `gold-export/latest.json`, downloads that run and loads it
  with the checks in `ai_agent/gold_reader.py`. A run is about 1.4 MB.
- A warm service checks `latest.json` again at most every 10 minutes **(my call)**. A new run
  is loaded completely before it replaces the old one. If loading fails, keep the old one.
- One question uses one run from start to finish.
- If no run can be loaded, live Ask and Market report that data is unavailable. Recorded
  answers, Explore and About still work.

### Answering a question

- Reuse the existing `AgentLoop`, prompts, answer checks, SQL validator, table allow-list,
  row limits and per-question query budget. Do not fork them.
- The loop already takes its tools through the `AgentTools` / `ToolGateway` interface. The
  hosted service supplies an in-process version backed by DuckDB in place of the MCP client.
- The model still writes Trino SQL and Evidence still shows it. Validate the Trino SQL first,
  then translate it with sqlglot and run it on DuckDB.
- Table descriptions come from the dbt `manifest.json` and `catalog.json` in the same run.
  Types and row counts come from `export.json`. That file has no Iceberg history, so use its
  `exported_at` as the update time, the Parquet file size as the table size, and an empty
  snapshot list. Never invent snapshot values, because they go into the model's prompt. The
  exporter doesn't change **(my call)**.
- Evidence names the engine that ran the query. Recorded answers keep "Trino" and live hosted
  answers say "DuckDB". Today those labels are fixed text in `answer.js`.
- Fast profile only. The server sets it and ignores anything the browser sends.
- Questions are limited to 300 characters **(my call)**.

### Matching Trino

Checked on 2026-12-26 with the Dec 24 export: of 184 distinct queries saved in this repository
(the evaluation reports, reference cases and recorded answers), 182 ran on DuckDB after
translation. The other two ask for columns that don't exist. Running isn't the same as
agreeing, so:

- Integer division differs. `5 / 7` is 0 in Trino and 0.71 in DuckDB. Set DuckDB's
  `integer_division` option and test it.
- Before release, run the saved queries on Trino and DuckDB over the same export and compare
  the rows. Every difference is fixed or explained in the PR. This needs no model calls.

### Limits and safety

| Risk | Protection |
|---|---|
| Cost | A separate Anthropic workspace and key with a $5 monthly spend limit. A Fast question costs about $0.03 (10,490 input and 772 output tokens on average), so about 170 questions |
| One visitor using it all | A Vercel firewall rule: 10 questions per IP address per 10 minutes. The free plan allows one such rule. It slows someone down but doesn't stop them; the cap does |
| Harmful SQL | Existing validator and allow-list, then DuckDB with external access off and configuration locked. A probe confirmed that file reads and environment variables are out of reach |
| Heavy SQL | A time limit that interrupts the query, plus DuckDB memory and thread limits. Three joined copies of a table pass today's validator, so the time limit needs a test |
| Leaked keys | Keys exist only as Vercel environment variables. The S3 key can only read `gold-export/*`. Errors shown to visitors never include raw exceptions |
| Other sites using the endpoint | Same-origin requests only, no CORS headers |

Log the outcome, duration and token counts of each question. Don't store its text
**(my call)**. A short line by the box says questions are processed by Anthropic's Claude.

The local app keeps its loopback-only rule. The hosted service is a separate entry point
that exposes only: ask a question, read Market, read one coin, and read the data date.

## What visitors see

### Ask

```
Ask about the data                                   Data as of Dec 26, 2026
Choose a recorded question to see how it works.
[Largest market caps] [Bitcoin over 14 days] [Rank changes] [Solana averages]

  Which five coins have the largest market cap in the latest snapshot?
  ...answer, chart or table...                          Recorded Dec 24, 2026

  Want to try your own?   [Ask a question]
```

After the click, the box opens in place and takes focus:

```
  [ Which coin gained the most over the last 30 days?            ]  [Ask]
  Answers usually take about 10 seconds. Questions are processed by Claude.
```

- The box stays open for the rest of the visit. A live answer replaces the one on screen and
  is drawn by the same code as recorded answers. It says "Live answer, data as of <date>".
- While waiting, the button is disabled and the page shows that it is working.
- What a visitor sees when there is no answer **(my call)**:

  | What happened | Message |
  |---|---|
  | The agent decided the data can't answer the question | "Not answered", with its reason |
  | It tried and failed: time limit, rejected SQL, a failed check or unusable model output | "Couldn't answer that one. Try rewording it or asking something simpler." |
  | The model or data service is unavailable, or the cap is reached | "Live questions aren't available right now. The recorded answers still work." |

  Today the loop returns the first two the same way, with technical text in the second. Add a
  field to the shared response that says which kind it is. The hosted service uses it to choose
  the message and removes raw error text before replying. The local app looks the same.
- Rate limited: "You've asked a lot of questions in a short time. Try again in 10 minutes."

### Market

Market reads the same S3 data through the fixed queries in `views.py` and shows "Data as of
<date>". `market-snapshot.json` and the code that captures it are removed. If the service
fails, Market shows its existing error and Try again button **(my call)**.

### Order of the pages **(my call)**

The site opens on Ask. Tabs become Ask, Explore, Market, About, with Data health still only
in the technical view. The tour follows the same order and points at the "Ask a question"
button without sending anything.

### Explore

Remove the "How much does one day matter?" example, both of its recordings and the code only
it used. Old links to it open the first example. The other examples stay fixed and dated.

### About

Remove the "One day makes a difference" panel. Both tours have a step that points at it, so
point that step at the story instead. The story is shared with the local app and
changes in both:

> **Why I built Market Trace**
>
> I started Market Trace in February 2026 to practice data engineering. Crypto prices change
> every day, so there was always new data to work with. The first job just fetched prices.
> By April it had grown into a full pipeline.
>
> Then I stopped for three months, and so did the data. It only arrived when my laptop was
> on. Fixing that taught me more than the original plan: collection now runs in the cloud,
> and a missed day shows up as a gap instead of a guess.
>
> With data I could trust, I added an AI agent. You can ask it questions in plain English
> and check its answers against the data.

"About this demo" becomes: recorded answers and Explore examples are fixed; Market and live
Ask read the latest upload, which is refreshed when Yevhenii's PC is on. The footer changes
to match.

## Freshness

There is no new startup script. The containers restart with Docker Desktop, and the hourly
Airflow run catches up and uploads. If the PC is off for a week, the data is a week old and
the date says so. Restarting the PC once and confirming an upload is part of the release check.

## Yevhenii's setup steps

The PR includes click-by-click instructions. He enters the keys himself.

1. Anthropic: create a workspace, set its monthly limit to $5 and create a key in it.
2. AWS: create a user that can only read `gold-export/*`.
3. Vercel: add both keys and the bucket settings, then add the firewall rule.

## Access and CoinCap

The site stays behind Vercel's login until Yevhenii decides to open it. CoinCap hasn't replied
about display rights. Live Market and Ask show the same kind of data as today's saved copy, so
the open question doesn't change. Deploying and opening the site each need his explicit yes.

## Testing

- Free: unit tests with a small export and a fake model, the Trino comparison, probes for
  unsafe SQL, the existing Python and Node suites, and browser checks at phone and desktop
  widths for every state in "What visitors see".
- Paid: about 10 live questions, roughly $0.30. Ask Yevhenii first.
- On the private deployment: a cold start, a real question, the rate limit, and a missing or
  invalid model key.

## Constraints

- The open PRs merge first: #61, then #63, then #62. Rebase before opening this PR.
- Python 3.12 or later on Vercel. The bundle limit is 500 MB and the measured packages are
  under 100 MB. Nothing has been deployed yet, so try a deployment early.
- New to the hosted service, but already used in the repository: `duckdb` and `boto3`.
- Keep the reviewed list of files in `public_demo.py`. The repository isn't linked to Vercel,
  and no local folder, trace or `.env` is uploaded.
- Add decision D090: live questions on the hosted site, superseding the "no live calls" rule
  in D078 and D084. Update `architecture.md`, `runbook.md` and `evolution.md`.

## Left to the builder

Module names, how static files and the service share the Vercel project, the exact query time
and memory limits, the wording of small labels, and how tests are organised.
