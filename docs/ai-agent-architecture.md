# AI-Agent Layer on the Lakehouse — Architecture

**Status (2026-12-29):** Phase A is built and evaluated ([results](../ai_agent/eval/README.md)). Phases B and C were not started. Where this design and [`architecture.md`](architecture.md) differ, the latter describes what runs · **Scope:** New module in the existing lakehouse repo. Extends (never modifies) the running Bronze/Silver/Gold platform: Airflow, PySpark, Iceberg, dbt, Trino on Docker.

One track, three phases. Phase A is designed in full depth; Phases B and C are sketches with open questions.

---

## 1. Requirements & Constraints (locked positions)

These were interrogated and fixed before design. Each maps to Decision Log entries (§8).

| # | Position |
|---|----------|
| R1 | Two clients, staged: **A1** = commodity MCP host (Claude Desktop/Code) over stdio; **A2** = custom agent service over HTTP. Same server, transport-agnostic core. |
| R2 | Threat model: **fallible LLM, single trusted human**. Guardrails cap blast radius of bad generated SQL — no adversarial-user assumptions. (Revisit triggers in §8, D11.) |
| R3 | Wrongness posture: **confidence-gated — refuse rather than answer when checks fail**. Refusals always show best-effort SQL and the reason. |
| R4 | **One loop, two budget profiles** (`fast` ⊆ `thorough`), not two designs. `fast`: ≤3 queries, 1 retry, deterministic checks only, ~30 s. `thorough`: ~10 queries, ≤3 retries, + critic pass, ~2 min. |
| R5 | Confidence is manufactured by **deterministic checks + LLM critic pass** (thorough profile). |
| R6 | Data scope: **Gold layer only**, via explicit allow-list. Silver/Bronze invisible to the agent. |
| R7 | Eval ground truth: **hand-written golden set of NL→SQL→result triples**, scored on execution accuracy. Thorough-profile accuracy is the headline number; fast is reported as a speed/accuracy delta. |
| R8 | LLM runtime: **hosted API** (Claude), model IDs pinned and recorded in every eval report. Thin provider interface for smoke-testing with a local model — eval infrastructure, not speculative generality. |
| R9 | Agent is **one-shot and stateless** per question. Conversational follow-ups are explicitly out of scope for Phase A. |
| R10 | Guardrail placement: **tool layer is primary enforcement; Trino engine is a dumb backstop; prompt layer is advisory only** and documented as non-enforcing. |

---

## 2. Phase A — System Overview

### 2.1 Component diagram

```mermaid
flowchart TB
    subgraph Clients
        HOST["MCP host (Claude Desktop/Code)<br/>A1 — interactive dev use"]
        subgraph AGENT["Agent service (A2 — owned loop)"]
            LOOP["Loop controller<br/>(bounded state machine)"]
            BUDGET["Budget manager<br/>(query tokens, wall clock)"]
            CRITIC["Critic (2nd LLM pass,<br/>thorough profile only)"]
            LLMC["LLM provider client<br/>(pinned model IDs)"]
            TRACE["Local ordered trace<br/>(JSONL, gitignored)"]
        end
        EVAL["Eval harness<br/>(drives agent service API)"]
    end

    subgraph MCPS["MCP server (new module, transport-agnostic core)"]
        ROUTER["Tool router<br/>stdio + streamable-HTTP frontends"]
        GUARD["Guardrail layer<br/>AST validation · allow-list ·<br/>caps · budget accounting · audit log"]
        TADP["Trino adapter"]
        IADP["Iceberg metadata adapter"]
        DADP["dbt artifacts adapter<br/>(manifest.json / catalog.json)"]
    end

    subgraph Platform["Existing platform (unchanged)"]
        TRINO["Trino<br/>read-only user · resource group"]
        ICE["Iceberg catalog + tables"]
        DBT["dbt artifacts<br/>(refreshed by Airflow)"]
    end

    HOST -- stdio --> ROUTER
    LOOP -- HTTP --> ROUTER
    EVAL --> LOOP
    LOOP <--> LLMC
    LOOP <--> CRITIC
    LOOP <--> BUDGET
    LOOP --> TRACE
    ROUTER --> GUARD
    GUARD --> TADP --> TRINO
    GUARD --> IADP --> ICE
    GUARD --> DADP --> DBT
    TRINO --> ICE
```

### 2.2 Boundaries

- **MCP server** owns everything between "tool call arrives" and "governed result returns": validation, caps, budget accounting, audit. It is LLM-agnostic and knows nothing about questions or answers.
- **Agent service** owns question understanding, the loop, SQL drafting, the confidence gate, and the final answer. It holds no enforcement power — it can only ask the server nicely.
- **Existing platform** is a dependency, never a subject of change. Its prerequisite configuration is now present (D035): a read-only Trino user, a resource group backstop, an explicit table allow-list, and an Airflow step that publishes fresh dbt artifacts to `dbt/artifacts/`.
- **Schema truth:** live Iceberg metadata is authoritative for structure; dbt docs are annotation. When they disagree (stale manifest), the agent trusts Iceberg and the disagreement is surfaced as a warning, not an error.

---

## 3. Phase A — Tool Inventory & Contracts

All tools return either a typed result or a **structured error**: `{code, message, retryable, hint}`. Error codes: `PARSE_ERROR`, `NOT_READ_ONLY`, `TABLE_NOT_ALLOWED`, `BUDGET_EXCEEDED`, `TIMEOUT`, `SCAN_LIMIT_EXCEEDED`, `ENGINE_ERROR`. The agent loop's reflect/retry behavior keys off `code` and `retryable` — this contract is what makes the loop designable at all.

Cost classes: **free** (dbt or engine metadata only, no business-data scan and no budget
charge), **cheap** (engine planning, small budget charge), **expensive** (engine scan, full
budget charge + full guardrail path).

| Tool | Input | Output | Cost |
|------|-------|--------|------|
| `list_tables` | optional tag/schema filter | `[{table, description, tags, approx_rows}]` — allow-listed Gold tables only; descriptions from dbt docs | free |
| `get_table_schema` | `table` | columns `{name, type, comment, nullable}`, partition spec, sort order, stats `{row_count, size_bytes, last_updated}` — from live Iceberg metadata | free |
| `get_table_snapshots` | `table, limit` | snapshot history `{snapshot_id, committed_at, operation, summary}` — powers freshness caveats in answers | free |
| `get_lineage` | `model, direction, depth` | upstream/downstream models and sources from dbt manifest | free |
| `get_model_docs` | `model` | dbt description, column docs, tests defined | free |
| `sample_rows` | `table, n (≤20), request_id, profile` | `n` rows — exploration sugar with a hard cap, so the guardrails can treat it more cheaply than arbitrary SQL | cheap |
| `explain_query` | `sql, request_id, profile` | plan summary + validation verdict, **no scan** — the loop's pre-execution validity check | cheap |
| `execute_query` | `sql, request_id, profile, max_rows? (default 100, ≤500)` | `{columns, rows, truncated, tables, stats: {rows_read, bytes_read, elapsed_ms}, query_id, caveats}` | expensive |

Contract notes that matter:

- The five metadata tools are implemented as transport-neutral Python methods (D037) and
  registered once for MCP stdio and streamable HTTP (D038). Both frontends advertise the
  same bounded input/typed output schemas. Success payloads and exact structured errors are
  present in `structuredContent`; errors also set MCP `isError: true` so a client can
  distinguish a recoverable tool denial from a successful result.
  `list_tables`, `get_model_docs`, and `get_lineage` fail closed over the published dbt
  artifact pair and expose only allow-listed Gold models as queryable. `get_table_schema`
  and `get_table_snapshots` issue adapter-owned, fixed-shape statements as the restricted
  Trino `agent`; they do not accept SQL from a caller.
- `explain_query` is implemented as the first caller-SQL MCP tool (D039). It accepts at most
  20,000 characters, applies the same single-`SELECT` AST and physical-table allow-list
  before Trino, and then requests `EXPLAIN (TYPE DISTRIBUTED)` as the restricted `agent`.
  Successful planning returns at most 12,000 plan characters plus an explicit truncation
  flag. A Trino semantic error is a successful validation operation with `valid: false` and
  a typed diagnostic; access/connection failures remain structured tool errors. Neither the
  tool nor its live smoke check constructs `EXPLAIN ANALYZE` or scans business rows.
- `sample_rows` is implemented as a deliberately smaller surface than arbitrary SQL (D040).
  It accepts one allow-listed table and `n` from 1 through 20, then constructs its own fully
  quoted `SELECT * ... LIMIT n`; callers cannot add SQL, filters, expressions, or ordering.
  Every accepted attempt is written to the local JSONL audit before returning. Audit
  records include generated SQL, verdict, timing, columns/row count, and failure code, but
  never raw business-row values; an unwritable audit fails the call closed.
- `explain_query` and `sample_rows` require one stable `request_id` plus `fast` or
  `thorough`. Their shared process-local budget charges immediately before each Trino call:
  three tokens for `fast`, ten for `thorough`, with no profile switching. Local validation
  denials and all five metadata tools are free; engine failures consume their attempted
  token. `execute_query` uses the same counter. Restarting the server resets this in-memory
  state; a 1,024-entry LRU bound evicts the oldest request state on a long-lived process.
- Iceberg remains schema truth. dbt descriptions fill otherwise-empty live comments, and
  column-set disagreement is returned in `warnings`. `nullable` is `null` when Trino does
  not report a constraint; an empty partition/sort order means the live metadata exposes no
  such layout. No semantic field is guessed to make the response look complete.
- `approx_rows` is nullable because dbt's Trino catalog currently reports no row-count
  statistic. Current-snapshot `row_count` and `size_bytes` remain available from Iceberg's
  `$files` metadata through `get_table_schema`; logical rows subtract active position and
  equality delete records from physical data-file records.
- `execute_query` is implemented in D041. The existing validator runs first, then the server
  preserves a smaller literal limit or injects `max_rows + 1`, fetches at most that amount,
  and returns no more than `max_rows` (default 100, hard maximum 500). The extra row makes
  tool-level `truncated` exact. A monitored Trino worker polls protocol stats, cancels at 15
  seconds or above 100 MiB processed, and reports the query ID, processed rows/bytes, and
  elapsed time. Every result also carries the conservative sparse-coverage/null caveats
  required by D10. Truncation must reach the final answer—a truncated result presented as
  complete is a silent-wrongness failure mode (§7, F9).
- Every `execute_query`/`sample_rows` call is written to an **audit log** (SQL, validation verdict, stats, timestamp, client) before results return. Under R2 this is a debugging/eval instrument, not a compliance one — but it becomes the compliance instrument if R2 ever changes.
- The server is stateless per call except budget accounting, which is scoped to a client-supplied `request_id` (one NL question = one request_id = one budget).

---

## 4. Phase A — Guardrail Spec

Three layers with explicitly different jobs (Decision D4). The tool layer is rich and semantic; the engine layer is dumb and unbypassable; the prompt layer steers but enforces nothing.

| Control | Layer | Mechanism | What it stops |
|---------|-------|-----------|---------------|
| Read-only SQL | Tool | AST parse (Trino dialect); statement-type whitelist: single `SELECT` only. No DDL/DML, no `EXECUTE`, no `SET SESSION`, no multi-statement | Writes, session tampering, stacked statements |
| Table allow-list | Tool | Require fully qualified physical tables, resolve CTE shadowing in the AST, normalize names, and require every dependency in the Gold allow-list | Access to Silver/Bronze/system tables and ambient catalog/schema defaults |
| Row cap | Tool | Preserve a smaller caller limit or inject `max_rows + 1`; return at most `max_rows` (≤500) and set exact `truncated` | Result floods into the LLM context |
| Scan/cost cap | Tool | 15 s wall clock; cancel above observed 100 MiB via query-stat polling | Runaway scans on a laptop-class stack |
| Query budget | Tool | Token bucket per `request_id`; `fast`=3, `thorough`=10; exhaustion → `BUDGET_EXCEEDED` | Unbounded agent loops |
| Read-only user | Engine | Trino user with SELECT-only grants on Gold catalog/schema | Anything a tool-layer parser bug lets through |
| Resource group | Engine | Trino resource group: soft memory, concurrency/queue, hourly physical-scan quota | Repeated or concurrent scans that dodge tool-layer caps; the tool layer still owns per-query timeout |
| Behavioral steering | Prompt | System-prompt scope rules ("only answer from available tables", "always cite SQL") | Nothing — advisory only, and the doc says so |

**Implementation status (2026-08-10, D036–D043).** The Phase A query boundary is live:
single-statement Trino parsing, a root-`SELECT` whitelist, explicit `SELECT INTO` denial,
CTE-aware fully qualified physical-table extraction, exact allow-list checks, and structured
errors. The five catalog metadata tools are live over both MCP stdio and loopback
streamable HTTP, including allow-list-filtered dbt docs/lineage and fixed-shape Iceberg
schema, file-stat, and snapshot reads. Scan-free `explain_query`, capped `sample_rows`, and
row/scan/time-bounded `execute_query` share the request budget. Both business-data tools
audit before return without retaining row values; execution includes Trino work stats and
data caveats. The owned one-shot agent loop is also live as a separate loopback FastAPI
process and consumes only the MCP HTTP boundary; D035's engine controls still independently
backstop every query tool. D043 adds the ordered local request trace used to reconstruct
that loop and supply eval evidence. D044 adds the golden-set eval harness (§6); what remains
is running it against the pinned models and acting on the dev-split results.

Design stance worth defending: the AST validator is the **primary** control because it is deterministic, unit-testable, and LLM-independent — you can prove properties about it that you cannot prove about a prompt. The engine backstop exists because the validator is code and code has bugs; a `CREATE TABLE` that somehow survives parsing dies at the grant check. Defense in depth, with each layer catching a different failure class.

---

## 5. Phase A — Agent Loop Design

A **bounded state machine with LLM decisions inside states** — not a fixed DAG, not a free-running ReAct loop (Decision D3).

**Implementation status (D042–D043).** `ai_agent.agent_service` implements this state machine and
serves `POST /v1/questions` on loopback. PLAN, DRAFT, CRITIC, and ANSWER are constrained
Pydantic decisions from a thin Claude provider; EXPLORE, VALIDATE, and EXECUTE use a real MCP
client session. The service does not import or call the MCP core's Trino/metadata adapters.

```mermaid
stateDiagram-v2
    [*] --> PLAN
    PLAN --> EXPLORE : tables shortlisted
    EXPLORE --> DRAFT : schema/context sufficient
    DRAFT --> VALIDATE : SQL drafted
    VALIDATE --> DRAFT : PARSE/validation error (retry, budget left)
    VALIDATE --> EXECUTE : explain OK
    EXECUTE --> DRAFT : engine error (reflect + retry, budget left)
    EXECUTE --> CHECK : result returned
    CHECK --> CRITIC : deterministic checks pass (thorough)
    CHECK --> ANSWER : checks pass (fast)
    CHECK --> DRAFT : checks fail (retry, budget left)
    CRITIC --> ANSWER : verdict pass
    CRITIC --> DRAFT : verdict fail (1 refinement)
    ANSWER --> GROUND
    GROUND --> [*]
    PLAN --> REFUSE : question out of scope
    VALIDATE --> REFUSE : budget exhausted
    EXECUTE --> REFUSE : budget exhausted
    CHECK --> REFUSE : budget exhausted
    CRITIC --> REFUSE : refinement also fails
    REFUSE --> [*]
```

**States.** `PLAN`: classify the question, shortlist tables via `list_tables` plus every allow-listed table's live column names from `get_table_schema` (free; I24 — descriptions alone made PLAN refuse columns that exist; a table whose read fails is shown as unavailable rather than failing the request, I27); refuse immediately if Gold can't plausibly answer it, but never over whether a date has data, which PLAN cannot see. `EXPLORE`: `get_model_docs`, the already-loaded schema, `sample_rows` only when value formats are genuinely ambiguous. `DRAFT`: generate SQL with schema + docs in context. `VALIDATE`: `explain_query` — catches syntax/semantic errors without spending a scan. `EXECUTE`: `execute_query`. `CHECK` (deterministic): execution succeeded; result non-empty when the question implies data should exist; column count/types plausible for the question shape; truncation noted. `CRITIC` (thorough only): second LLM call with `{question, sql, result_sample, schemas_used}` → `{verdict: pass|fail, reason}`; a fail buys exactly one refinement attempt, then refusal.

**ANSWER and grounding (D072, D073).** The loop builds `verified_summary` from
the last successful result and gives it to ANSWER. It accepts the summary,
qualitative headlines and supported numerical paraphrases. The local validator
checks rank moves, dates, counts, ties and rounded USD comparisons. It inspects
the executed SQL for the coin filter or an explicit top-N ordering when needed.
An unsupported numerical answer falls back to the summary. The validator
checks each model caveat independently. Both profiles preserve execution
evidence, system caveats and the view check without another model call.

**Terminal contract.** Every terminal state emits the same envelope: `{answer | refusal_reason, sql, tables_used, result_stats, result_columns[], result_rows[], result_truncated, result_view?, caveats[], confidence: passed_checks[], service_failure?, profile, request_id, model_id, prompt_version}`. Exactly one of answer/refusal is non-blank. Best-effort SQL is shown whenever drafting reached SQL, including refusal (R3) — the user is never asked to trust an invisible query or a fabricated placeholder. The rows the last execution returned travel with the envelope (already capped by `execute_query`), so a caller can show the evidence without reading the trace; they are empty when no execution's result belongs to the final SQL (D049). `result_view` is the answer stage's optional presentation hint (`table` with a column order, or one `line`/`bar` with `x`/`y` columns); the loop drops it, with a `result_view_rejected` trace event, unless it fits the returned rows, and the answer never depends on it (D057). `service_failure` (`{service: model | data | agent, message, retryable}`) is set only on a refusal caused by an outage: the model API call failed, MCP never answered, or an unexpected error escaped the loop. `refusal_reason` keeps the raw error, which the eval grader matches on (D065).

**Budget profiles (R4).** One code path; `thorough` is a strict superset (adds critic + more retry tokens). `fast` has a 30-second agent deadline, at most two drafts, at most one sampled table, and the MCP server's three engine-call tokens. `thorough` has a 120-second deadline, at most four drafts, at most two sampled tables, a critic after deterministic checks, and ten MCP engine-call tokens. The state machine, not the LLM, decides when the loop stops: deadline, retry, or MCP budget exhaustion forces a terminal refusal.

**Pinned provider.** `fast` uses `claude-sonnet-5-5` (D070) with adaptive thinking and low effort;
`thorough` uses `claude-opus-5` with adaptive thinking and high effort. Model IDs are pinned
in code and returned in the envelope. Claude 5 rejects non-default sampling parameters, so
the old "temperature 0" stability detail is superseded by exact model, effort, prompt, and
golden-set pins (D042).

**Deterministic CHECK.** A successful execution must return exactly the columns DRAFT
declared, report at least one physical table and no table outside PLAN, contain rows when
DRAFT said rows should exist, and propagate truncation. This gate is deliberately narrower
than semantic correctness; thorough adds the critic, while the golden-set eval will measure
what both still miss.

**Observability (D043).** Every production request has a monotonic sequence of structured
events carrying `request_id`, profile, model ID, prompt version, stage, attempt, elapsed
time, and operation duration. The default `full` local trace additionally retains the
question; rendered system/user prompts and output schemas; structured model decisions,
provider response IDs, stop reasons, and token usage; MCP tool arguments/results; SQL and
returned rows; retry feedback; deterministic/critic checks; Trino query IDs; and the final
answer or refusal. `basic` removes all event `content` while keeping metadata and timings;
`off` writes nothing. Concise event envelopes also go to stderr at the configured log level.

The trace and the MCP query audit have deliberately different guarantees. The audit is an
enforcement-boundary record, omits business rows, and fails the tool closed if it cannot be
written. The request trace is debugging/eval evidence, includes rows in `full`, and fails
open with an error log so monitoring cannot suppress an otherwise governed answer. Neither
sink records credentials, environment variables, or transport headers. Privacy still
matters: questions, prompts, rows, and answers may contain sensitive values, so the file is
gitignored/local and must not be shared as an ordinary log. This is accepted for the current
single trusted human and Gold-only learning project; remote or multi-user use requires a
new retention, access, redaction, and consent decision.

**Statelessness (R9).** Each question starts cold. Schema exploration results are cacheable server-side (they're deterministic reads), so "cold" costs metadata calls, not scans.

---

## 6. Phase A — Eval Harness

**Ground truth (R7).** A hand-written golden set (target 30–50 cases) over the actual Gold tables. Two subsets, both essential:

- **Answerable**: `{question, reference_sql, expected_result}` — scored on **execution accuracy**: result-set equivalence under normalization (order-insensitive unless the question demands ordering, float tolerance, column-name-insensitive). Never SQL string match — many SQLs are correct.
- **Unanswerable**: questions Gold cannot answer (missing entity, wrong grain, data that lives only in Silver). Correct behavior is **refusal**. Without this subset the confidence gate is untested in the direction that matters.

**Metrics.**

| Metric | Definition | Role |
|--------|-----------|------|
| Execution accuracy (thorough) | correct results / answerable set | Headline number |
| Fast-mode delta | thorough accuracy − fast accuracy, and latency ratio | The price of speed — a result in itself |
| Over-refusal rate | refusals / answerable set | The cost of the gate |
| Refusal catch rate | refusals / unanswerable set | The value of the gate |
| Efficiency | queries, wall time, tokens per question | Budget realism check |
| Stability | accuracy variance across 3 runs with pinned model, effort, prompt, and data snapshot | Separates model noise from architecture |

**Mechanics.** The harness drives the **owned agent loop** directly (not through an MCP host — A1's loop is a black box, which is exactly why A2 exists). Every report records: model ID, prompt version, allow-list hash, golden-set version, profile. A result that can't be tied to those five pins is not a result.

**Implementation (2026-11-26, D044).** `ai_agent.eval` is live. It calls `AgentLoop.answer()`
in-process — the method behind `POST /v1/questions` — because the grader needs the executed
rows (only the full trace carries them) and fault injection needs the MCP client boundary.
What it adds beyond the plan above:

- **Split.** 53 cases in `dev.json` (36, may inform changes) and `heldout.json` (17, scored only),
  one version string. Besides answerable/unanswerable they cover valid-SQL business traps,
  nonexistent columns, permission denial, schema drift, query limits, retries and partial
  failures.
- **Planted faults** on the client side of MCP: structured tool errors on chosen calls, dbt
  docs advertising a column the live schema lacks, a column vanishing between VALIDATE and
  EXECUTE. The server and its guardrails are untouched.
- **Ground truth re-executed** each run through governed `execute_query`; extra pins for
  Iceberg snapshot IDs per table, golden-set content hash, grader version and git commit.
  Runs over different snapshots are reported as not comparable.
- **Six scores per trial** cover retrieval, query validity, business answer, answer grounding,
  tool safety and environment outcome. Reports separate main answer replacements
  from caveat filtering and track the original count on explicit counting cases.
  Trials that never reached their planted fault, or that ended
  in an infrastructure error, are *inconclusive* rather than pass/fail (I23).
- **Oracle provider.** Replays reference SQL with no API calls; it must score 100% before a
  paid run counts. It found I22.

Grader limitations and the held-out rule live in [`../ai_agent/eval/README.md`](../ai_agent/eval/README.md).

**Rejected alternative:** LLM-as-judge as the primary scorer — judge bias makes the accuracy number indefensible in review. A judge may later *extend* coverage over unlabeled questions, but the golden set remains the metric of record.

---

## 7. Phase A — Failure Modes

| # | Failure | Effect | Detection | Mitigation |
|---|---------|--------|-----------|------------|
| F1 | Plausible-but-wrong SQL executes fine | Silent wrong answer — the headline risk | Critic pass; golden-set accuracy; SQL always shown | Confidence gate (R3/R5); refusal over guessing |
| F2 | Critic false-pass | Wrong answer sails through the gate | Only visible in evals | Track critic precision on golden set; caveats + SQL shown remain the last line |
| F3 | Critic false-fail | Over-refusal, wasted budget | Over-refusal rate metric | One refinement attempt before refusing; tune critic prompt against eval data |
| F4 | Runaway/expensive query | Local stack starved | Scan-stats polling; timeout | Tool-layer caps; Trino resource group backstop |
| F5 | Allow-list bypass via AST parser bug | Agent reads outside Gold / attempts write | Engine grant denial in audit log | Read-only Trino user (D4); parser unit tests as gate |
| F6 | Stale dbt artifacts vs live schema | Agent drafts SQL against a column that moved | Schema mismatch at VALIDATE | Iceberg is schema truth (§2.2); Airflow refreshes artifacts post-run |
| F7 | Trino / MCP server down | No answers possible | Structured `ENGINE_ERROR`, non-retryable | Agent refuses with infrastructure reason — never fabricates from memory |
| F8 | LLM provider outage or model drift | Loop stalls; eval numbers shift silently | Pinned model IDs; eval re-baseline on any change | Provider interface allows fallback; drift is re-baselined, never averaged over |
| F9 | Truncated result read as complete | Subtly wrong aggregates/answers | `truncated` flag in contract | Flag propagates to answer caveats, mandatorily |
| F10 | Budget exhausted mid-loop | No answer produced | `BUDGET_EXCEEDED` | Forced terminal state: refusal with partial work shown |
| F11 | Prompt injection via dbt docs / table contents | Hijacked agent behavior | Not defended today | **Accepted risk under R2** — becomes real the moment free-text retrieval lands (Phase B). Revisit trigger in D11 |

---

## 8. Decision Log

Format: **Decision → Alternatives considered → Why → Revisit when.**

**D1 — Expose the lakehouse via MCP, not a bespoke API.**
Alternatives: custom REST/gRPC service; direct LLM function-calling against ad-hoc endpoints.
Why: MCP gives a standardized tool-discovery and invocation contract, so one server serves both a commodity host (A1) and the custom agent (A2) with zero client glue; a bespoke API reinvents tool schemas and buys nothing at this scale.
Revisit when: the agent needs streaming partial results or bulk data movement beyond MCP's request/response sweet spot.

**D2 — Transport: stdio for A1, streamable HTTP for A2; transport-agnostic core.**
Alternatives: HTTP-only from day one; SSE transport.
Why: stdio is zero-infra for a local desktop host and ships A1 fastest; HTTP is required for service-to-service concurrency in A2. Keeping the core transport-agnostic makes this a frontend concern, not a fork. SSE is superseded in the MCP spec direction.
Revisit when: A1 is retired, or a remote/multi-user deployment makes stdio irrelevant.

**D3 — Agent loop: bounded state machine, not fixed DAG, not free ReAct.**
Alternatives: static pipeline (classify → generate → execute → answer); unconstrained tool-calling loop.
Why: a fixed DAG can't adapt exploration depth to question difficulty; a free loop can't be budgeted, evaled, or reasoned about — its termination is a hope. The state machine keeps LLM judgment inside states while the budget manager owns termination.
Revisit when: eval data shows question types needing plan shapes the state machine can't express (e.g., multi-query decomposition as a first-class plan).

**D4 — Guardrails: tool layer primary, engine backstop, prompt advisory.**
Alternatives: prompt-only ("please only SELECT"); engine-only (grants + resource groups, no server validation); tool-layer-only (original position, revised in review).
Why: the tool layer is deterministic, unit-testable, and gives the agent *structured, actionable* errors — the engine just says "denied." But the validator is code with bugs, so the engine's read-only user is the unbypassable floor. Prompts steer; they do not enforce, and the doc says so explicitly.
Revisit when: multi-user access arrives (engine layer must grow per-user authz), or the validator's language coverage is proven complete enough to argue the backstop is redundant (it won't be).

**D5 — Confidence gate: deterministic checks + LLM critic; refuse on failure.**
Alternatives: always answer with caveats; self-consistency voting (N candidates, compare results); deterministic checks only.
Why: silent wrongness is the failure mode that matters (F1); deterministic checks catch structural wrongness cheaply, the critic catches semantic mismatch. Self-consistency was rejected on cost (N× executions per question) and murky disagreement semantics. Pure always-answer was rejected as the posture, but its honesty survives in the contract: refusals still show SQL and reasoning.
Revisit when: eval shows critic precision too low to justify its latency/cost (fold back to checks-only), or over-refusal rate exceeds what a working analyst would tolerate (~10%+).

**D6 — One loop, two budget profiles (`fast` ⊆ `thorough`), not two modes.**
Alternatives: two independently designed paths; single profile.
Why: a superset relationship keeps one code path, one eval story, and turns the profile difference into a measurable speed/accuracy delta instead of a maintenance fork.
Revisit when: the delta measured in evals is negligible (kill `fast`) or enormous (question whether `fast` is fit for any use).

**D7 — Data scope: Gold only, explicit allow-list.**
Alternatives: Gold + Silver; everything readable with a deny-list.
Why: Gold is curated, documented, and business-grain — a small schema surface is the single cheapest accuracy lever in text-to-SQL. Allow-lists fail closed; deny-lists fail open.
Revisit when: golden-set analysis shows a class of legitimate questions Gold structurally cannot answer — the fix may be a new Gold model, not a wider agent scope.

**D8 — Eval: golden-set execution accuracy as metric of record.**
Alternatives: LLM-as-judge primary; SQL string/AST match.
Why: execution accuracy is objective and defensible cold; string match punishes correct SQL written differently; judge-primary makes the headline number a function of judge bias. Unanswerable cases are first-class — they are the only way to eval the refusal gate in the direction that matters.
Revisit when: golden-set maintenance cost outgrows its value, or question volume justifies judge-extended coverage on top (never instead).

**D9 — LLM runtime: hosted API, pinned models, thin provider interface.**
Alternatives: local model (all-Docker purity); hard-wired single provider.
Why: SQL-generation quality dominates every metric this project reports; a weak local model would make the evals measure the model, not the architecture. Pinning model IDs, effort, prompt, and data snapshot in eval reports is what keeps numbers comparable. The provider interface exists for cheap smoke tests, justified as eval infrastructure. D042 implements the hosted profiles as `claude-sonnet-5`/low and `claude-opus-5`/high with adaptive thinking; Claude 5 rejects the earlier temperature-zero assumption.
Revisit when: local models reach near-parity on SQL benchmarks, or API cost of eval runs becomes the binding constraint.

**D10 — Stateless one-shot agent.**
Alternatives: conversational with dialog history from day one.
Why: statelessness keeps the answer envelope self-contained, the evals single-turn, and eliminates the "wrong because of stale context" failure class entirely. Follow-ups are a backlog item with a clean insertion point (context becomes an input to `PLAN`).
Revisit when: real usage shows a majority of questions are refinements of the previous one.

**D11 — Threat model: fallible LLM, single trusted user.**
Alternatives: assume prompt injection via data; assume untrusted users.
Why: honest scoping — hardening against adversaries who don't exist buys complexity, not safety. The blast-radius controls (D4) are what this threat model actually requires.
Revisit when — explicit triggers: (a) any tool starts returning free-text retrieved at runtime (Phase B RAG chunks, richer dbt-doc surfacing) → injection-via-data becomes real; (b) a second human user → authz, per-user audit, and the engine layer grows teeth; (c) write-capable tools of any kind → full redesign of the guardrail spec, not an amendment.

---

## 9. Phase B — Sketch: RAG over Catalog & Lineage Docs

RAG here is a **pipeline, not a service bolted on**: an Airflow DAG (same orchestrator, same repo idiom) that chunks dbt docs, model/column descriptions, lineage relationships, and Iceberg table metadata; embeds them; and loads a vector store — exposed to the agent as one new MCP tool (`search_catalog(query, k)`) that feeds the `PLAN` state, replacing brute-force `list_tables` scans when the catalog outgrows the context window. Storage trade-off as currently seen: **pgvector** wins on ops (Postgres already runs for Airflow; catalog-scale corpora are thousands of chunks, not millions — ANN sophistication is wasted here); a **dedicated vector DB** (Qdrant et al.) is capability the corpus doesn't justify; **embeddings-in-Iceberg** is philosophically attractive (one storage layer, versioned corpus) but Trino has no credible ANN story, so retrieval would be brute-force scans — plausible at this scale, worth a spike before dismissing.

Top 3 open questions:
1. **Does retrieval beat context-stuffing at all at this catalog size?** If the full Gold schema + docs fits in the model context, RAG adds a retrieval-miss failure mode and buys nothing. Measure before building.
2. **Chunk granularity and refresh semantics** — model-level vs column-level chunks; full rebuild vs incremental on each dbt run; how staleness is detected and surfaced.
3. **Injection surface** — retrieved free text enters the prompt verbatim; this is the D11(a) trigger firing. What sanitization/quoting discipline applies before Phase B ships?

## 10. Phase C — Sketch: Feature-Store Bridge (Feast)

A thin bridge, not a platform: Feast repo defined alongside dbt, with the **offline store reading Gold Iceberg tables through Trino** (community Trino offline-store support exists — its maturity is the load-bearing question), a minimal online store, and feature definitions deliberately derived from existing Gold models rather than a parallel transformation path — dbt stays the single place transformations live. The bridge connects to prior SageMaker inference work: training reads point-in-time-correct features offline; the endpoint reads the same definitions online. Agent-facing surface is small: MCP tools for feature metadata ("what features exist for entity X, from which models, how fresh") and possibly governed point lookups — the agent explains and audits the feature store; it does not serve production inference traffic.

Top 3 open questions:
1. **Is Feast's Trino/Iceberg offline path production-grade**, or does it quietly force a Spark dependency that duplicates the existing PySpark layer?
2. **Definition ownership** — features defined in Feast vs derived from dbt models: where is the single source of truth, and what prevents drift between the two repos?
3. **Does the online store earn its ops cost** for this use case, or is offline + batch scoring (the existing SageMaker pattern) sufficient — and what does training/serving skew monitoring look like either way?

---

## Appendix — Defense Crib (one-liners for review)

- *Why MCP and not a REST API?* One standardized contract, two clients for free; REST buys nothing but glue code. (D1)
- *Why a state machine and not "just let the agent loop"?* Because termination and budget must be properties of the system, not hopes about the model. (D3)
- *Why don't prompts count as guardrails?* Prompts steer a fallible component; enforcement must sit where the fallible component can't reach it. (D4)
- *Why refuse instead of always answering?* Silent wrongness is the failure mode; refusal-with-SQL-shown converts it into a visible, evaluable event. (D5)
- *Why is the eval trustworthy?* Execution accuracy on a pinned, versioned golden set — including unanswerable cases that test the gate in the direction that matters. (D8)
