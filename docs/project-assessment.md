# Project Assessment

**Checked 2026-12-23** against `main` at `2056925` and the running stack. The evaluation
work on `feat/answer-grounding` was read, not rerun. This is a dated review: once its list
is done, move it to `historical/`. The story of how the project got here is in
[`journey.md`](journey.md).

## Verdict

**The system is ready to wrap up. Its packaging isn't.** The pipeline is current, every test
that ran passed, and the main design choices hold up. What's left is mostly what a new reader
meets first: an out-of-date README, a UI that takes two extra terminals to start, and CI that
skips the pipeline tests.

## Since this review (updated 2026-12-30)

The rest of this document is unchanged from December 23, apart from this section. Numbers refer to
[the list at the end](#before-calling-it-finished).

| Item | Now |
|---|---|
| 1. Merge the answer-grounding work | Done |
| 2. Update the README | Done, with a link to the live site |
| 3. Start the UI with one command | Open |
| 4. Run the pipeline and JavaScript tests in CI | Open |
| 5. Follow the README on a fresh clone | Open |
| 6. Change the Jupyter token and keep services local | Done in code ([D098](decisions.md)). A running stack needs the steps in the [runbook](runbook.md#keep-the-stack-on-this-computer) |
| 7. Refresh the status docs | Done |
| 8. Decide on the hosted copy | Done. The [public site](https://market-trace-lac.vercel.app) reads the Gold export (D090) |
| 9. Tidy the workspace | Older worktrees cleaned up. The sign-in startup branch at `8baf1b8` still needs a decision. |
| 10. Stop tracking `.claude/settings.local.json` | Removed from tracking and ignored. Preserve local edits before pulling this change. |
| 11. Give the repository a description and topics | Pending verification on GitHub |

## What was checked

| Check | Result |
|---|---|
| Data freshness | Dec 23 present, 20 of 20 coins in Silver and all three per-date Gold tables |
| Coverage since Jan 14 | 253 of 344 days have data; 174 have every field; no unexplained gaps |
| Orchestrator | The last 7 hourly runs succeeded |
| Cloud capture | The last 5 scheduled runs succeeded |
| Last dbt run on record | 52 of 52 results succeeded |
| Pipeline tests, in Docker | 180 passed, 5 skipped |
| AI and UI service tests | 359 passed |
| JavaScript tests | 18 passed |
| Web UI | All three tabs load with no console errors; nothing overflows sideways on Market at 375 px |
| Credentials in Git history | No Anthropic, AWS or GitHub key patterns, but the current Jupyter token is there. A `.env` with default local passwords was committed on Feb 6 and removed on Feb 11 |

The interface gaps found in this review were fixed the same day on `feat/ui-wrap-up`: saved
answers, Cancel, chart names, a sortable coin table and an About tab ([D073](decisions.md)).

Not checked: a fresh clone on a clean machine, Superset, and live model answers. Ask's
layout was checked with a saved answer.

## Architectural decisions

### Choices that held up

| Decision | Why it worked |
|---|---|
| Capture in the cloud, process locally ([D026, D027](decisions.md)) | The best decision in the project. No commits landed between Aug 10 and Nov 26. Capture missed one day in that stretch. The previous long break lost 87 |
| Keep the gap ([D032](decisions.md)) | Refilling it would cost about 17 months of free quota and return only price and market cap |
| Gold accepts missing days ([D025](decisions.md)) | One missing day no longer empties the next one |
| Ask the warehouse what's missing ([D046, D051](decisions.md)) | Replaced hand-built catch-up runs with a check on every run |
| One governed path to the data ([D035 to D041](decisions.md)) | The agent, Market and Data health all go through the same allow-list, limits and audit |
| Rules in code, judgement in the model ([D042](decisions.md)) | Time limits, retries and checks don't depend on the model behaving |
| A static page with no build step ([D049](decisions.md)) | Three views and no frontend toolchain to maintain |

### Choices that cost more than they look

| Decision | Cost | Recommendation |
|---|---|---|
| Two Gold builds, Spark and dbt | They drifted apart twice (I15, I16), and every Gold change is made twice | Keep both as a finished comparison. Name dbt as the one that serves data. Add nothing new to Spark Gold |
| Trino for a few thousand rows | 5.3 GiB of memory when checked, the largest container by far | Fine for learning, and worth saying plainly: the data doesn't need it |
| Separate MCP and agent processes | A real safety boundary, but two terminals to open the UI | Keep the boundary and hide the startup behind one command |
| Superset beside the custom UI | Two places to look at the same data | Leave it opt-in and call the web UI the main one |
| Known gaps listed in Python ([D055](decisions.md)) | A new explained gap needs a code change | Leave it. The list is short |
| Gold export for a hosted copy ([D062](decisions.md)) | Export credentials are set, but nothing reads the files | Decide: build the host, or record it as out of scope |

### What the decision log misses

- **Adopting dbt and Trino has no entry.** [`evolution.md`](evolution.md) already says so.
  A short retrospective entry would close the biggest hole in the log.
- **D and I numbers collide across branches.** It has happened at least twice (I43). An
  unmerged commit, `8baf1b8`, reuses D066 and I44 as well.

## Evaluation work, as it stands

The harness is one of the stronger parts of the project. It separates failures by layer,
keeps a held-out set, and runs a free oracle check before paid trials. The latest trials show
an open trade-off. In 15 blind trials the model's figures were all correct, yet the
answer-grounding step replaced all 15. Three replacements lost the headline and only gave a
row count (I53, on the evaluation branch).

That is a reasonable place to stop measuring and choose. Before merging, either fix I53 or
write it down as a known limit.

## Before calling it finished

**Needed**

1. **Merge or park `feat/answer-grounding`**, with a decision on I53.
2. **Update the README.** *Done 2026-12-23.* It said the eval harness was next, though it was
   built in November. It didn't mention the web UI, had no screenshots, and called Bronze
   immutable, which D028 corrected. It also said no cloud account was needed, but the pipeline
   gets its data only from the capture bucket.
3. **Start the UI with one command.** `stack.ps1 up` doesn't start MCP or the agent, and its
   list of URLs leaves the UI out.
4. **Run the pipeline and JavaScript tests in CI.** CI runs only the AI tests. The `tests/`
   folder gets linting and a compile check.
5. **Follow the README on a fresh clone once.** The README itself says a full run from
   scratch isn't verified.
6. **Change the Jupyter token and keep local services local.** The token in use appears in
   two commits from March and April, and this repository is public. `docker-compose.yml` also
   publishes its ports on every network interface, including Jupyter, which can run code, and
   Trino, which has no login. Binding them to `127.0.0.1` closes both.

**Worth doing**

7. Refresh the status docs. The incident summary table stops at I19, the doc map says
   I1 to I20 and 107 dates, and `pre-ai-readiness.md` still lists the eval harness as
   remaining. That last file now belongs in `historical/`.
8. Decide on the hosted copy (D062).
9. Tidy the workspace. Nine older worktrees have nothing unmerged and no local changes.
   One more holds only `8baf1b8`, the start-at-sign-in feature, to merge or drop.
10. Stop tracking `.claude/settings.local.json`. No secrets were found in it, but it's a
   personal file in a public repository.
11. Give the GitHub repository a description and topics.

**Leave alone**: the 87-day gap, deeper backfills, replacing Trino, and the feature-store and
catalog-search phases. List those phases as ideas not pursued, so the roadmap doesn't make a
finished project look unfinished.
