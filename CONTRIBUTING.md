# Contributing & Repo Conventions

A short map of how this repo is organized and how to work in it, so any session — human
or agent — has the context it needs. This is a personal learning/portfolio project;
conventions favor clarity over ceremony.

## Golden rule for the AI-agent layer

The existing Bronze/Silver/Gold pipeline is **stable and off-limits** to the new work.
When building the [`ai_agent/`](ai_agent) module, do **not** change DAGs, PySpark
transforms, or dbt models. The agent layer extends the platform through read-only access
and configuration only. Design authority is [`docs/ai-agent-architecture.md`](docs/ai-agent-architecture.md).

## Where things live

| Path         | What                                                          |
|--------------|--------------------------------------------------------------|
| `dags/`      | Airflow DAGs — orchestrator and the four DAGs it triggers    |
| `spark/`     | PySpark transforms and helpers                               |
| `dbt/`       | dbt project (SQL Gold path + data tests)                     |
| `config/`    | Trino catalog/service config                                 |
| `tests/`     | pytest suite (DAG integrity, schemas, transforms)           |
| `scripts/`   | PowerShell helpers to run the stack                          |
| `docs/`      | Current docs — start at `docs/README.md`                      |
| `docs/historical/` | Superseded docs, kept for the reasoning. Never authoritative |
| `ai_agent/`  | MCP server, agent, web interface, public site, evaluation   |

## Branching & commits

- **Never commit to `main`.** Branch per feature: `feat/<short-name>` or `chore/<short-name>`.
- Commit incrementally with clear, scoped messages; keep unrelated changes in separate commits.
- When a feature is done, open a PR with a short summary.
- Before starting new work, confirm the previous PR is merged.

## Documentation after action

The full rules — which document to update and what triggers each — live in
[`CLAUDE.md`](CLAUDE.md), because that is the file every agent session loads automatically.
In short: [`architecture.md`](docs/architecture.md) when the shape changes,
[`decisions.md`](docs/decisions.md) when a choice was made,
[`incidents.md`](docs/incidents.md) when something broke, and
[`evolution.md`](docs/evolution.md) for the narrative.

The decision log is **append-only**: record reversals as a new superseding entry
(e.g., `D023 supersedes D020`) rather than rewriting history. Never reuse a D or I number —
check the highest existing one first, since parallel PRs have collided before (see the note
on D030).

## Secrets

Real credentials live only in `.env` (gitignored). Only `.env.example` is committed, with
`REPLACE_WITH_...` placeholders. Never commit real keys, tokens, or passwords; config and
notebooks reference secrets via `${ENV:...}` / `os.environ[...]`, never inline literals.

## Running the stack & checks

```powershell
.\scripts\stack.ps1 up            # start (creates .env from template on first run)
.\scripts\stack.ps1 status        # container status + service URLs
.\scripts\stack.ps1 lab           # opt-in JupyterLab (Superset: stack.ps1 superset)
.\scripts\stack.ps1 down          # stop (add -Volumes to wipe local data)

make test                         # full pytest suite inside the scheduler container
make test-dag                     # DAG-integrity tests only
```

dbt runs against Trino; see [`dbt/README.md`](dbt/README.md). CI
([`.github/workflows/ci.yml`](.github/workflows/ci.yml)) runs the Python agent tests, error-lint +
`compileall`, and `dbt parse`. It never starts the stack, and it doesn't run the pipeline or
JavaScript tests, so run those locally.

## Style

- Prefer explicit, readable code over cleverness; comment where it aids a learner.
- Match the conventions of the surrounding code.
- Keep the project runnable locally and local-first unless a change explicitly says otherwise.
