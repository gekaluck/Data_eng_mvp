# Pre-AI-Layer Readiness

> **Historical record, 2026-08-07.** The checklist that led up to the AI agent. Everything on it is
> done: the evaluation harness it lists as remaining was built in November 2026. For how the agent
> works and scores now, read [`architecture.md`](../architecture.md) and the
> [evaluation README](../../ai_agent/eval/README.md).

The platform prerequisites and implementation gates for Phase A of the AI-agent layer.
[`ai-agent-architecture.md`](../ai-agent-architecture.md) is the design authority; this one is
the completion trail and remaining punch list against the *running system*, checked on
2026-08-07.

The design's own boundary (§2.2) is that the agent layer **extends, never modifies** the
pipeline, and that the only platform-side additions are configuration. The §B additions are
complete; this document now records the remaining operational and implementation gates.

---

## A. Settled — no action needed

| Item | Evidence |
|------|----------|
| Hardening complete | H1–H6 all landed; the open-items table in [`incidents.md`](../incidents.md) is empty |
| Test suite green | 128 tests pass in Docker (`make test`), including the AI platform configuration checks |
| Gold semantic layer exists | All five dbt Gold models and their columns carry descriptions in `dbt/models/gold/schema.yml` — the source behind `list_tables` / `get_model_docs` |
| Read-only Trino access has a precedent | `config/trino/access-rules.json` already restricts the `superset` user to `SELECT` on `gold.crypto_dbt` (D030). The agent user is a copy of that block |
| Bronze provenance | Snapshots record when they were fetched (D033), so the I10/I17 class of defect is detectable rather than inferred |
| Data caveats are written down | Sparse coverage, by-design nulls, and lower-fidelity repaired days are documented in `schema.yml`, [`README.md`](../README.md) and D032 |

**Fixed while checking**: the Trino container was reporting `unhealthy` for days while serving
queries normally. It predated the healthcheck in `docker-compose.yml` and was still running
the image's own (broken) `health-check` script — incident I8's stale-container trap.
`docker compose up -d --force-recreate trino` fixed it. Worth knowing before the agent layer
depends on Trino's health signal for anything.

---

## B. Platform configuration — complete (2026-08-06)

All four gaps below are now closed by D035:

| Control | Completion evidence |
|---------|---------------------|
| Read-only Trino identity | `config/trino/access-rules.json` limits `agent` to `SELECT` on `gold.crypto_dbt` |
| Resource group | `config/trino/resource-groups.json` gives `agent` a bounded lane and preserves a fallback for existing users |
| dbt artifacts | `gold_dbt_coincap_assets.publish_dbt_artifacts` writes fresh metadata to `dbt/artifacts/` after a successful build |
| Explicit allow-list | `config/ai-agent/allowed-tables.json` enumerates the five current dbt Gold relations |

---

## C. Operational

5. ~~**The pipeline is running a day behind, structurally.**~~ **Fixed** — the orchestrator
   moved from 01:30 to 05:30 UTC (D034, incident I20). GitHub's cron drift had grown to
   ~3.5h, so the orchestrator ran before the capture it was meant to follow and every layer
   trailed by a day with nothing failing. The first run on the new schedule should land two
   dates at once (07-31 and 08-01) and bring all three layers current; worth confirming
   before any agent answers a "latest price" question.

6. **Pin the eval dataset.** The golden set (§6) scores execution accuracy against expected
   results, but the tables it queries gain a row set every day, so any aggregate expectation
   silently rots. Iceberg time travel is available on this stack — record a snapshot id per
   golden-set version and query `FOR VERSION AS OF`, alongside the five pins the design
   already requires (model ID, prompt version, allow-list hash, golden-set version, profile).

---

## D. Implementation decisions

7. ~~**Approve and isolate new dependencies.**~~ **Complete (D036).** MCP, Anthropic,
   Pydantic, SQLGlot, and Trino client constraints live in `ai_agent/requirements.txt`,
   with test tools in `requirements-dev.txt`. Neither file is installed in the Airflow
   image; a dedicated runtime container comes with the runnable server rather than with an
   empty entry point.
8. ~~**Put the guardrail tests in CI.**~~ **Complete.** The isolated Python 3.12 job installs
   only the AI requirements and runs Ruff, `compileall`, and `pytest ai_agent/tests`. The
   current 190 cases cover the allow-list, statement type (including read-only set
   operations refused without being mislabelled as writes), CTE resolution, table scope,
   time travel, structured errors, dbt docs/lineage, live-metadata query shapes, schema
   drift, bounded shared/concurrent budgets, capped sampling/execution, cancellation,
   audit records, MCP contracts, structured hosted-model decisions, state transitions,
   retries, confidence checks, terminal envelopes, and the FastAPI boundary without
   contacting Trino or a hosted model. They also cover full/basic/off request tracing,
   ordered timing, prompts, token usage, tool rows/query IDs, terminal answers, and
   fail-open trace-write errors.
9. ~~**Pin the model IDs, and say where the key lives.**~~ **Complete (D042).** `fast` pins
   `claude-sonnet-5`; `thorough` pins `claude-opus-5`. Every terminal envelope records the
   selected model and `agent-loop-v1` prompt version. `ANTHROPIC_API_KEY` has only a
   placeholder in `.env.example`; the real value belongs in gitignored `.env` and must be
   exposed to the agent process explicitly.
10. ~~**Carry the data caveats into tool output, not just the prompt.**~~ **Complete
    (D041).** Every `execute_query` result carries conservative sparse-coverage and
    by-design-null caveats alongside exact truncation and Trino statistics;
    `get_table_snapshots` supplies the table-specific freshness evidence.
11. ~~**Make complete loop behavior inspectable without a new monitoring service.**~~
    **Complete (D043).** The agent writes ordered, request-correlated JSONL traces locally.
    Full content is the trusted-local default; metadata-only and disabled modes are
    available. Privacy remains an explicit boundary because full traces contain questions,
    prompts, Gold rows, and answers even though credentials and transport headers are never
    recorded.

---

## Suggested order

**Current position (2026-08-07): B1-B4 and D7-D10 are complete; the strict guardrail core,
all five metadata adapters/tools, their MCP stdio plus loopback streamable-HTTP frontends,
budgeted scan-free `explain_query`, capped/audited `sample_rows`, and governed
`execute_query` with row/scan/time caps, cancellation, Trino stats, audit, and data caveats
are implemented (D036–D041). The owned one-shot agent loop, pinned Claude 5 provider,
deterministic confidence gate, thorough-mode critic, terminal envelope, and loopback FastAPI
service are implemented in D042, and D043 adds full local request tracing as the evidence
source for debugging and future eval efficiency.** The remaining Phase A slice is the golden-set eval
harness; C6's Iceberg snapshot pin belongs there.

The ordering below is retained as the original plan and completion trail.

B4 (allow-list) → B1/B2 (Trino user + resource group) → B3 (artifacts) → D7/D8 (deps + CI)
→ then Phase A code, with C6 and D9/D10 handled inside the eval and tool work respectively.

B1–B3 are configuration and can be done in one small PR before any agent code exists, which
also means the MCP server's first commit can be written against a platform that already
looks the way its design assumes.
