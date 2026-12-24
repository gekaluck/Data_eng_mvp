# `agent_service/` — owned natural-language agent

The implemented agent loop is a bounded state machine (PLAN → EXPLORE → DRAFT → VALIDATE →
EXECUTE → CHECK → CRITIC → ANSWER/REFUSE) with fixed retry, sampling, and wall-clock limits.
It holds no enforcement power: every schema read, sample, plan, and analytical query goes
through the loopback MCP HTTP service.

`fast` uses pinned `claude-sonnet-5-5` with low effort, at most two drafts, one sampled table,
and no critic. `thorough` uses pinned `claude-opus-5` with high effort, at most four drafts,
two sampled tables, and a semantic critic. Structured model outputs are validated with
Pydantic; deterministic checks then require the exact declared result shape, only planned
tables, a non-empty result when promised, and explicit truncation disclosure.

On both profiles, ANSWER receives a summary rendered from the final rows (D072).
Ask also accepts supported English paraphrases of rank movements, unchanged
counts and USD price comparisons (D073). It verifies the complete numerical
claim, including any dates, units, direction, endpoints and ties. A draft with
an unsupported figure falls back to the computed summary. Caveats are checked
individually so a supported coverage note can survive an answer replacement.
The loop preserves tool caveats, truncation notice, SQL, rows and valid views.
This adds no query or model call. New phrasings may still trigger replacements,
and qualitative statements and SQL semantics need separate review.

The loop is served locally by FastAPI at `POST /v1/questions`. Every call ends in the same
typed envelope with exactly one of `answer` or `refusal_reason`, plus visible SQL, tables,
Trino statistics, caveats, passed checks, profile, request ID, model ID, and prompt version.
The envelope also carries the returned `result_columns`/`result_rows`,
`result_truncated`, and an optional `result_view`: a table order or one line/bar chart the
model asked for, which `check_result_view` has checked against the rows (D057). The same app serves a static web UI from `ui/` at `/ui/` that
renders all of it, and rejects non-loopback `Host` headers against DNS rebinding
(D049). The UI's Market tab reads `GET /v1/views/market` and `/v1/views/coin`. These run
the fixed queries in `views.py` through MCP, with no model (D052). Its Overview panel reads
and writes `/v1/views/overview` (`overview.py`): a short overview Claude writes from those
same figures, checked so it quotes only them, and saved under `ai_agent/runtime/overviews/`
(D061). Its Data health tab reads `GET /v1/views/health` from `health.py` the same way
(D055). The About tab reuses it for its coverage figures. Answers are saved only in the browser
(D073).
See [`../../docs/runbook.md`](../../docs/runbook.md) for startup and manual checks, and
[`../../docs/ai-agent-architecture.md`](../../docs/ai-agent-architecture.md) §5 for the
authoritative design.

Production requests also emit ordered JSONL events to
`ai_agent/runtime/agent-trace.jsonl`. The default `full` level captures complete local
debug/eval evidence, including prompts, structured decisions, token usage, MCP inputs and
outputs, SQL, returned rows, checks, retries, query IDs, and the terminal envelope. Use
`AI_TRACE_LEVEL=basic` to omit event content or `off` to disable tracing. This file is
gitignored but can contain questions and Gold values; it is not a credential or header log
and should remain local. Trace write failures are logged and fail open, while the MCP
query audit remains a separate fail-closed enforcement record.
