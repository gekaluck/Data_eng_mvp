# Crypto Lakehouse

**[Try the live site: Market Trace](https://market-trace-lac.vercel.app)**

A small data platform that collects daily prices for the 20 largest coins, refines them through
Bronze, Silver and Gold layers, and answers questions about them in plain English. The pipeline runs on
one computer with Docker Compose. Daily collection and the public site run in the cloud, so both keep
working while that computer is off.

I started it in February 2026 to learn modern data tools by building something real.
[How it grew from there](docs/journey.md).

**Market Trace** is the project's interface: ask about crypto prices in plain English, then check the
answer against the rows and SQL. The [public site](https://market-trace-lac.vercel.app) shows recorded
answers and takes new questions, using the newest copy of the Gold tables in S3. Choose **Technical
view** there to see the SQL behind a live answer and which days have data.

![The Ask page: a question box, six recorded examples and an answer about the stablecoin share](docs/images/ask.png)

![The Market page: total value, trading volume, market share and the coins with the most trading](docs/images/market.png)

## What's in it

- **Collection that doesn't depend on my laptop.** A scheduled GitHub Actions job saves each day's
  prices to S3. When the local stack starts, it catches up on every day it missed.
- **A layered pipeline.** Airflow runs it, Spark cleans the data into Iceberg tables, and dbt and
  Spark each build the Gold tables.
- **An AI agent with limits enforced in code.** It can read five Gold tables through a server that caps
  rows, time and data scanned. Every answer shows its SQL, and the agent declines when its checks fail.
- **A web interface.** Ask questions, browse the market, and see which days have data. Missing days
  stay visible instead of being filled in.
- **A test set for the agent's answers.** It scores the figures and also whether the agent refuses
  when it should.

## Architecture

```mermaid
flowchart TB
    API["CoinCap API"]

    subgraph CLOUD["Cloud"]
        CAPTURE["GitHub Actions<br/>one snapshot a day"]
        S3["S3 bucket"]
    end

    subgraph LOCAL["Local, in Docker, run by Airflow"]
        BRONZE["Bronze<br/>Parquet"]
        SILVER["Silver<br/>Iceberg"]
        GOLD["Gold<br/>Iceberg"]
        TRINO["Trino<br/>SQL engine"]
        SUPERSET["Superset<br/>optional"]
    end

    subgraph HOST["Local Python services"]
        MCP["MCP server<br/>allowed tables, limits, audit log"]
        APP["Agent and web interface"]
    end

    SITE["Public site on Vercel<br/>DuckDB, same agent"]
    CLAUDE["Claude API"]

    API --> CAPTURE --> S3
    S3 -->|hourly sync| BRONZE
    BRONZE -->|Spark| SILVER
    SILVER -->|"Spark, and dbt through Trino"| GOLD
    GOLD --> TRINO
    TRINO --> MCP --> APP
    TRINO --> SUPERSET
    APP <--> CLAUDE
    GOLD -->|daily export| S3
    S3 -->|newest export| SITE
    SITE <--> CLAUDE
```

| Layer | Format | Built by | What it holds |
|---|---|---|---|
| Bronze | Parquet, one folder per day | Airflow | Snapshots close to how they arrived |
| Silver | Iceberg | Spark | Clean, typed coins and daily prices |
| Gold | Iceberg | Spark and dbt | Tables ready for analysis |

Gold is built twice on purpose, to compare the two approaches on the same input: Spark writes
`gold.crypto.*` and dbt writes `gold.crypto_dbt.*`. The agent and the web interface read the dbt
version.

MinIO stores all three layers. Postgres holds the Iceberg catalog and Airflow's own data. The reasons
behind each choice are in [architecture.md](docs/architecture.md) and
[decisions.md](docs/decisions.md).

## Quick start

A full run from a fresh clone hasn't been tested yet.

### You need

- Docker Desktop with Compose v2.
- A CoinCap API key.
- An S3 bucket that the capture job fills. The pipeline gets its data only from there, so set it up
  first: [one-time setup](docs/autonomous-daily-capture.md#one-time-setup-you). The scheduled job
  runs in your own copy of the repository, with Actions turned on.
- For the web interface: Python 3.12 and an Anthropic sign-in or API key. It won't start without one,
  even if you only want the pages that don't use a model. Each question in Ask is a paid model call.

The commands below are for PowerShell. The `Makefile` covers the Docker ones elsewhere.

### 1. Start the stack

```powershell
.\scripts\stack.ps1 up
```

The first time, this creates `.env` and stops. Replace every `REPLACE_WITH_...` value in it, then run
the same command again. `.env` is ignored by Git.

Once Airflow is ready, `up` also starts one pipeline run that fetches every captured day you don't
have yet. To see how far each layer has got:

```powershell
.\scripts\stack.ps1 coverage
```

### 2. Start the web interface

Wait for the first pipeline run to finish. Then install the Python packages once:

```powershell
py -3.12 -m venv .venv
```

```powershell
.venv\Scripts\python.exe -m pip install -r ai_agent/requirements.txt
```

Start the data service, and leave it running:

```powershell
.venv\Scripts\python.exe -m ai_agent.mcp_server --transport streamable-http
```

Sign in to Anthropic once with the `ant` command-line tool. The
[runbook](docs/runbook.md#run-and-check-the-owned-natural-language-agent) covers installing it, or
using an API key instead:

```powershell
ant auth login
```

In a second terminal, start the agent and its web page:

```powershell
.venv\Scripts\python.exe -m ai_agent.agent_service
```

Open http://127.0.0.1:8010. Only Ask, and writing a new Market commentary, call the model.

### Services

| Service | Address | Starts with `up` |
|---|---|---|
| Web interface | http://127.0.0.1:8010 | No, see step 2 |
| Airflow | http://localhost:8080 | Yes |
| MinIO console | http://localhost:9001 | Yes |
| Trino | http://localhost:8081 | Yes |
| JupyterLab | http://localhost:8888 | No: `.\scripts\stack.ps1 lab` |
| Superset | http://localhost:8088 | No: `.\scripts\stack.ps1 superset` |

These are meant for one trusted computer. Docker publishes its ports on every network interface, and
Trino has no login, so don't run the stack on a network you don't trust.

### Stop

```powershell
.\scripts\stack.ps1 down
```

Your data is kept. Adding `-Volumes` deletes it.

## How the pipeline runs

`coincap_regular_orchestrator` runs every hour and triggers the other four DAGs:

1. Copy any newly captured days from S3 into Bronze, then add earlier days that Silver or Gold still
   lacks. A failed day is retried this way.
2. Build Silver for exactly those days.
3. Build Spark Gold and dbt Gold in parallel.
4. Run the dbt tests.

If there is nothing new, the run skips. The [runbook](docs/runbook.md) covers replays, checks and
debugging. [dbt/README.md](dbt/README.md) covers running dbt by hand.

## What to know about the data

- **There are gaps.** Data starts on January 14, 2026, and 91 of the first 344 days are missing. The
  longest gap, April 8 to July 3, dates from when collection ran on a laptop. Filling the gaps would
  recover only price and market cap, so they [stay as they are](docs/decisions.md).
- **Some repaired days have less detail.** A few were rebuilt from price history and have no volume.
- **Bronze isn't always the best copy.** For a few days in July, Silver holds better values, so don't
  rebuild those days from Bronze (D028).

## How the agent is tested

The [evaluation harness](ai_agent/eval/README.md) runs hand-written questions through the real agent
and compares the results with reference queries. Some questions can't be answered from the data, and
there the right result is a refusal.

On questions kept out of prompt tuning, the last recorded run (November 2026) passed 94% of 34 trials
and refused every question it should have. That was measured on Claude Sonnet 5. Fast mode has since
moved to Sonnet 5.5, which these numbers don't describe.

## Tests

```powershell
.venv\Scripts\python.exe -m pip install -r ai_agent/requirements-dev.txt
```

```powershell
.venv\Scripts\python.exe -m pytest ai_agent/tests
```

```powershell
node --test "ai_agent/tests/*.test.mjs"
```

```powershell
docker compose exec airflow-scheduler python -m pytest tests
```

The last one covers the pipeline and needs the stack running. The JavaScript tests need Node 22.7 or
later. GitHub runs the agent tests, linting and a dbt check on every pull request, but not the
pipeline or JavaScript tests.

## Where things are

| Folder | Contents |
|---|---|
| [`dags/`](dags) | The Airflow orchestrator and the four DAGs it triggers |
| [`spark/`](spark) | Spark transforms for Silver and Gold |
| [`dbt/`](dbt) | dbt models and data tests for Gold |
| [`ai_agent/`](ai_agent) | MCP server, agent, web interface, evaluation and tests |
| [`scripts/`](scripts) | Stack commands, the capture job and repair tools |
| [`config/`](config) | Trino settings and the agent's table allow-list |
| [`tests/`](tests) | Pipeline tests |
| [`superset/`](superset) | Optional dashboards |
| [`notebooks/`](notebooks) | Optional JupyterLab exploration |
| [`docs/`](docs) | Everything below |

## Documentation

[docs/README.md](docs/README.md) says which document to trust for what. Good places to start:

- [journey.md](docs/journey.md): how the project grew and what I learned
- [architecture.md](docs/architecture.md): how it works now
- [decisions.md](docs/decisions.md): why it was built this way
- [incidents.md](docs/incidents.md): what broke, and what fixed it
- [runbook.md](docs/runbook.md): how to run and debug it
- [ai-agent-architecture.md](docs/ai-agent-architecture.md): the agent's design
- [project-assessment.md](docs/project-assessment.md): what's still rough, as of December 2026

## Designed but not built

The [agent design](docs/ai-agent-architecture.md) also sketches document search over the data catalog
and a feature store for machine learning. Neither has been started.

## License

[MIT](LICENSE)
