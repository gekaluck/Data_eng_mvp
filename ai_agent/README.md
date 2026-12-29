# `ai_agent/` — AI-Agent Layer (Phase A)

> **Status: runnable governed MCP query layer and owned agent loop.** Five catalog tools, budgeted scan-free
> `explain_query`, capped/audited `sample_rows`, and row/scan/time-bounded `execute_query`
> are exposed over MCP stdio and loopback streamable HTTP. A separate loopback FastAPI
> service turns one natural-language question into an answer or visible refusal. It also
> writes a complete ordered local trace by default. A golden-set eval harness (`eval/`)
> scores the loop on 34 dev and 17 held-out cases, including planted faults. See `eval/README.md`.

## Purpose

Add a **text-to-analytics** capability on top of the existing lakehouse: ask a
natural-language question, get a validated SQL answer over the **Gold layer** — with a
confidence gate that refuses rather than guessing when checks fail.

This module **extends, never modifies** the running Bronze/Silver/Gold platform. Its Python
dependencies live in `ai_agent/requirements.txt`, outside the Airflow image. The required
platform configuration is already present (D035).

## Source of truth

The full design — requirements, tool contracts, guardrail spec, agent loop, eval harness,
failure modes, and decision log — lives in
[`../docs/ai-agent-architecture.md`](../docs/ai-agent-architecture.md). **That document is
authoritative.** This README is a signpost; do not paraphrase the design here (it drifts).

## Structure (Phase A)

Mirrors the component boundaries in `ai-agent-architecture.md §2.2`:

| Subdir            | Responsibility                                                                 |
|-------------------|--------------------------------------------------------------------------------|
| `mcp_server/`     | Transport-agnostic MCP server: tool router (stdio + HTTP), guardrail layer (AST validation, allow-list, caps, budget, audit), and Trino / Iceberg / dbt adapters. LLM-agnostic. |
| `agent_service/`  | The owned agent loop: bounded state machine, budget manager, critic pass, and the pinned LLM provider client. Holds no enforcement power. |
| `hosted/`         | The public site's service: the same agent loop over the S3 Gold export in DuckDB (D090). |
| `public/`         | The public site's own page, scripts and recorded answers. |
| `eval/`           | Golden-set eval harness driving the agent service API; execution-accuracy scoring, pinned model IDs, versioned reports. |

Phases B (RAG over catalog docs) and C (Feast feature-store bridge) are sketches in the
design doc and remain **out of scope**.

## Test the current core

Use an isolated Python 3.12 environment rather than the Airflow image:

```bash
python -m pip install -r ai_agent/requirements-dev.txt
python -m pytest ai_agent/tests -v
ruff check --select E9,F63,F7,F82 ai_agent
```

The `AI guardrail tests` CI job runs the same dependency install, lint, compile, and pytest
checks with fixture-backed metadata adapters, without starting Docker services or contacting
Trino or an LLM provider. Separate opt-in live MCP and fake-provider end-to-end agent smoke
commands are documented in the runbook; the latter never contacts a hosted model.

## Run the MCP server

The default is MCP stdio, suitable for a local MCP host:

```bash
python -m ai_agent.mcp_server
```

For a local HTTP client, start the same tool registry over streamable HTTP:

```bash
python -m ai_agent.mcp_server --transport streamable-http
```

The endpoint is `http://127.0.0.1:8000/mcp`. The HTTP frontend deliberately rejects
non-loopback binds; remote or multi-user exposure requires a separate authentication and
threat-model decision. `explain_query`, `sample_rows`, and `execute_query` require one stable
`request_id` and a fixed `fast` or `thorough` profile; they share a three- or ten-call
process-local budget. Samples are limited to 20 rows. Analytical results default to 100 and
never exceed 500 rows, cancel after 15 seconds or above an observed 100 MiB scan, and carry
Trino work stats plus data caveats. Business reads audit to the gitignored
`ai_agent/runtime/query-audit.jsonl` by default. See the runbook for the official-client
parity smoke check and audit/limit troubleshooting.

## Run the owned agent service

Start the MCP HTTP frontend first, then the agent on its separate loopback port. The
agent uses this machine's `ant auth login` sign-in, or `ANTHROPIC_API_KEY` when that is set
in its shell (D066; the runbook has the loading snippet):

```powershell
python -m ai_agent.mcp_server --transport streamable-http
# In another PowerShell session, after `ant auth login` once (or loading ANTHROPIC_API_KEY):
python -m ai_agent.agent_service
```

Open `http://127.0.0.1:8010/` for the local web UI: ask a question and see the answer or
refusal with its SQL, rows and caveats (D049). Its **Market** tab shows the latest
snapshot and 14/60/180-day moves from fixed queries through MCP, with no model (D052).
Its **Data health** tab shows freshness and which days are thin or missing, and why (D055).
The agent endpoint is
`POST http://127.0.0.1:8010/v1/questions`; it connects only to the MCP
endpoint at `http://127.0.0.1:8000/mcp`. `fast` pins `claude-sonnet-5-5` with low effort and a
30-second loop deadline; `thorough` pins `claude-opus-5` with high effort, a critic pass,
and a 120-second deadline. Neither service may be bound remotely under the current trusted-
local-user threat model. Exact environment loading and request commands are in the runbook.
Its default `full` trace is `ai_agent/runtime/agent-trace.jsonl` (gitignored) and includes
questions, prompts, model decisions/token counts, tool inputs/results, SQL, returned rows,
checks, retries, query IDs, and terminal answers. Set `AI_TRACE_LEVEL=basic` for event
metadata without content or `off` to disable it. Full traces may contain sensitive user or
Gold data even though credentials and transport headers are never recorded; keep them local.

## Building here

See [`../CONTRIBUTING.md`](../CONTRIBUTING.md) for repo conventions (branching, commits,
and the rule that the existing pipeline stays untouched).
