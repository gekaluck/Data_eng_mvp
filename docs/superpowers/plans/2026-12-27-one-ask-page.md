# One Ask Page Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Make Ask the only place to see examples and ask questions, and remove Explore from both apps.

**Architecture:** The public Ask page keeps its shared answer area (`public-ask.js`, `live-ask.js`). The recorded question links become six picture cards under an open question box. Explore's files go. Two small fixes improve every answer: a sentence for one-day moves and a table that fits a phone.

**Tech Stack:** Plain JavaScript modules, CSS, Python 3.12, pytest, `node --test`.

**Spec:** `docs/superpowers/specs/2026-12-27-one-ask-page-design.md`

## Global Constraints

- No new dependencies. Never call the model from a card, the tour or a test.
- Tabs: public **Ask, Market, About** (plus Data health in the technical view); local **Ask, Market, Data health, About**.
- Exact copy: heading "Ask about the crypto market"; examples heading "New here? See what you can get back"; labels "Example, recorded Dec 24, 2026" and "Live answer, data as of Dec 27, 2026".
- Card order: `bitcoin`, `compare`, `drops`, `ranks`, `caps`, `solana`.
- Append D092; never edit older decisions. Work on `feat/one-ask-page`, never `main`.
- Paid recordings and deployment each need Yevhenii's own yes.

## Review Focus

1. An old link such as `#demo?example=bitcoin` opens Ask, not a blank page. (Task 3)
2. A visitor opens an example while their question is running: the example stays, and "Show your answer" brings theirs back. (Task 2)
3. A one-day result with the same coin on two dates still gets a correct sentence. (Task 1)
4. The recordings file fails to load: the question box still works. (Task 2)
5. A long coin name with a ticker wraps on a phone instead of widening the table. (Task 1)

---

### Task 1: Better answers for one-day moves

**Files:** Modify `ai_agent/agent_service/summaries.py`, `prompts.py`, `contracts.py`, `ui/results.js`, `ui/styles.css`. Test `ai_agent/tests/test_answer_summaries.py`, `test_agent_loop.py`, `results-format.test.mjs`.

**Produces:** `_one_day_moves(records: list[Record]) -> str | None`, tried last in `describe_rows`.

- [ ] **Step 1: Write failing tests** for rows with `snapshot_date`, `name`, `prev_price_usd`, `price_usd`, `price_change_pct`:
  - Monero to Bitcoin, all on 2026-12-05 → `"The largest one-day drop shown was Monero's, -26.00% on 2026-12-05. All 5 were on that date."`
  - Rows on different dates, including one coin twice → the first sentence only.
  - All rises → "gain" and a plus sign.
  - Mixed directions, a tie for largest, a missing date, or a change that doesn't match its two prices → `None`.
- [ ] **Step 2: Write failing table tests:** `resultTable` joins `symbol` to `name` as it does to `coin_name`, under the heading "Coin".
- [ ] **Step 3:** Run both files. Expected: the new tests fail.
- [ ] **Step 4:** Implement both. In the draft prompt, ask for `snapshot_date` with every one-day change. Set `PROMPT_VERSION = "agent-loop-v12"`.
- [ ] **Step 5:** At 375 px, check in the browser that the five-row, five-column answer from the screenshot fits without sideways scrolling. Adjust only the phone rules for `.result-view`.
- [ ] **Step 6:** Run the tests. Expected: pass. Commit.

### Task 2: The new Ask page

**Files:** Modify `ai_agent/public/index.html`, `public-ask.js`, `live-ask.js`, `public.css`, `ai_agent/public_snapshot.py`, `agent_service/ui/index.html` (two starter buttons). Create `ai_agent/public/example-cards.js` and `ai_agent/tests/example-cards.test.mjs`. Test `live-ask.test.mjs`, `test_public_demo.py`.

**Produces:**
- `cardPicture(data) -> {kind: "line" | "bars" | "figures", values: number[]}`, taken only from `data.result_view`, `result_columns` and `result_rows`.
- `drawCards(list, saved, choose)`, which skips any example missing from `saved`.
- `QUESTIONS["compare"]` and `QUESTIONS["drops"]`, with the questions in the spec.

- [ ] **Step 1: Write failing tests:** `cardPicture` returns 14 prices for `bitcoin`, bars for a ranking and figures for `solana`. A missing example gives no card. The box is visible in the HTML and comes before the examples, which come before the answer. `validate_recordings` accepts a missing `compare` or `drops` and still rejects unknown keys.
- [ ] **Step 2:** Run them. Expected: fail.
- [ ] **Step 3:** Implement. Cards are links to `#ask?question=<key>` with `aria-current` on the open one. They form three columns on a wide screen and two on a phone. Remove the invitation. After a card or a question, scroll the answer's heading into view below the sticky header, but not on first load.
- [ ] **Step 4:** Run the tests. Expected: pass. Commit.

### Task 3: Remove Explore

**Files:** Delete `agent_service/ui/demo.js`, `demo-data.js`, `demo.css`, `demo-prices.json`, `demo-recordings.json`, `ai_agent/demo_prices.py` and `tests/demo.test.mjs`. Modify both `index.html` files, `ui/main.js`, `public/public.js`, `public_demo.py`, and the tests that name those files. Keep `gold_reader.py`, which the hosted service uses.

- [ ] **Step 1:** Search for every use of the files and of each `demo.css` class. Move any rule that is still used into `styles.css`.
- [ ] **Step 2: Write failing tests:** neither page contains `id="demo"` or "Explore". The package holds no `demo` file. `#demo?example=bitcoin` opens Ask on its default example.
- [ ] **Step 3:** Delete and update. Remove "Copy example link" and `validate_examples`.
- [ ] **Step 4:** Run all Python and JavaScript tests. Expected: pass, except the six local gaps that need Java or a newer Airflow. Commit.

### Task 4: Shorten the tours

**Files:** Modify `public/public-tour.js`, `ui/local-tour.js`. Test `tour.test.mjs`.

- [ ] **Step 1: Write failing tests** for the step titles. Public: "Ask your own question", "See what you can get back", "Compare coins", "How it started"; the technical view adds "Check the SQL" after the examples and keeps "Check the dates". Local: "Ask a question", "Compare coins", "How it started", then Data health.
- [ ] **Step 2:** Implement, run, commit.

### Task 5: Record two answers (paid, needs a yes)

- [ ] **Step 1:** Ask Yevhenii. Cost: about 8 cents.
- [ ] **Step 2:** Start this branch's app on port 8020. Run `python -m ai_agent.public_snapshot --port 8020 --only compare`, then `--only drops`. Stop the app.
- [ ] **Step 3:** Compare every figure with Trino and read both answers. Leave out a card whose answer reads badly.
- [ ] **Step 4:** Run the tests. Commit.

### Task 6: Browser check, documents and package

- [ ] **Step 1:** Rebuild with `python -m ai_agent.public_demo`. Run the local preview with `--fake-answers`.
- [ ] **Step 2:** Check both apps at 1280 px and 375×812, by mouse and keyboard: every card, an own question, moving to an example and back, both tours, an old `#demo` link and a failed recordings file. On the phone, with the invitation closed, the box and first card row show without scrolling.
- [ ] **Step 3:** Write D092 and I64 (the uninformative answer and cut-off table). Update `architecture.md`, `runbook.md` and `evolution.md`.
- [ ] **Step 4:** Run all tests. Commit. Ask before pushing, and separately before deploying.
