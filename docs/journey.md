# The Journey of This Project

I started this project in February 2026 to learn by building. I wanted hands-on time with modern
data tools, and I didn't have a finished product in mind. What it became, I found out along the way.

It turned into practice in four things:

- **Data engineering:** Airflow, Spark, Iceberg, dbt and Trino, working together on real data.
- **Working with coding agents:** using Claude Code and Codex on the same project, and checking one
  against the other.
- **Building an AI agent:** giving it tools and limits, then finding out whether its answers are right.
- **Designing for a user:** working out what someone would want to ask, and how to show the answer.

This is the short version. [`evolution.md`](evolution.md) is the longer working journal, and
[`project-assessment.md`](project-assessment.md) judges the result.

| When | What the project was |
|---|---|
| February to April | A three-layer data platform on my laptop |
| April to July | Paused |
| July | A pipeline that could run without me |
| August | A governed way for an AI agent to read the data, and the first agent |
| August to November | No commits, but the data kept arriving |
| November to December | Evaluation, an interface and a public site |

## 1. Tinkering

I picked crypto prices because CoinCap had a free API and the data changed every day. For a learning
project, free mattered.

Everything ran on my laptop, and at that stage that was fine. I was trying tools and asking "what can
I do with this?", not designing something that had to stay up. By early April I had raw data in Bronze,
cleaned tables in Silver and analysis tables in Gold. I built Gold twice on purpose, in Spark and in
dbt, to compare them.

Then I moved on to other things, and the next commit is from July 8. When I came back, 87 days were
missing. **The gap in the Git history and the gap in the data are the same gap.** By then I wanted the
history to keep growing, so running only on a laptop had become a real limit.

## 2. Learning what a backfill costs

The obvious fix was to download the missing history. Nearly everything about it went wrong.

- **It was expensive.** Five days of history used about 498 of the month's 500 free credits.
- **It was incomplete.** The history has prices and market caps, but no trading volume.
- **It could be wrong without failing.** CoinCap's daily endpoint only returns *now*. Catch-up runs
  saved one response under two dates, so every coin showed a change of exactly 0.00%.
- **It could be silent.** Two paused jobs left Gold stale for eight days while the earlier layers
  stayed green. I found out by looking at a chart.

The 87 days are still missing. Filling them would have taken about 17 months of free quota, and a
visible gap is more honest than a patched one.

## 3. Moving collection to the cloud

Collecting a day's data is tiny and can't be late. Processing is heavy and can wait. So I moved only
collection to a scheduled GitHub job that writes to cloud storage, and kept processing at home.

Then the design got an accidental test: about three and a half months without a commit.

| Break | Days without commits | Days of data lost |
|---|---:|---:|
| April to July | 96 | 87 |
| August to November | 107 | 1, later repaired |

That one missing day still blocked a catch-up of more than a hundred others. Since then, each run asks
the warehouse which dates are missing instead of relying on me to work it out.

## 4. Learning to work with coding agents

This was a goal of its own. The tools changed quickly during 2026, and the project let me keep trying
them on something real. The commits co-written with Claude go from Opus 4.6 in February to Opus 5.6 in
December, and other branches came from Codex.

Early sessions were about getting one transform right. By December, agents were working in parallel on
separate copies of the repository. I used one to review the other's work, wrote shared rules for both,
and learned what a good handoff needs. My part moved toward deciding what to build, setting limits and
checking results.

It also brought new kinds of mistakes. Two parallel branches claimed the same decision number. A bug
report was closed as "working as designed" because the logs looked fine and nobody had opened the page.

## 5. Putting an agent on top

The next question was whether an AI could answer questions about the data safely. The limits came
first: a read-only identity, five allowed tables, a strict SQL check, and caps on rows, time and data
scanned. Only then did a model get to write queries. It has to show its SQL and its rows, and it's
allowed to refuse.

This is where I learned how the pieces fit: an MCP server and its client, the agent loop, and
evaluation around them.

**Some of it came with me to work.** Around the same time, my team started a proof of concept with an
agent in it. I could bring in what I had just practiced here, especially the agent loop and how much
evaluation matters. For a project I started to learn from, that's the biggest win.

## 6. Finding out whether it was right

Testing the agent was harder than building it. The first perfect score for refusing bad questions came
from an invalid API key: every request had crashed, and the grader counted the crashes as refusals.
Later, a 45-day comparison passed three times while starting on the wrong day.

I read more about how to evaluate agents and kept refining the tests. Much of what I learned came from
finding out that the *evaluator* was wrong.

## 7. Giving it a face

The main functionality was in place by mid-December. From there I worked mostly on the interface, and
the question changed from "does it work?" to "what would someone want to see, and what's the easiest
way to show it?" I'd been exploring the same question in Duet, another project of mine.

There was no shortcut. I tried something, used it, and refined it, again and again. It was the 80/20
rule in practice: the last stretch took most of the effort.

- **Ask** answers questions and shows the evidence.
- **Market** draws the figures directly, without a model.
- **Data health** shows the full calendar and gap explanations locally. On the public site,
  **Technical view** shows how many dates appear in the 14-, 60- and 180-day Market charts.

In late December I put it [online](https://market-trace-lac.vercel.app). The first version showed only
recorded answers, to protect a few dollars of model credit. A monthly spending cap does that job, so
now it takes real questions. The first one it saved asked about the stablecoin share, which Market
showed and Ask refused to answer. Now both use the same list.

## What I took from it

The goal was the process, so I wouldn't trade the detours for a cleaner start. These are the lessons I
kept:

1. **Start small and let the project show you what it needs.** The cloud, the agent and the interface
   each came when there was a reason for them.
2. **Be suspicious of green.** The expensive problems here all looked fine.
3. **Give an agent limits before you give it access.**
4. **Test the test.**
5. **Have a second agent check the first, and still open the page yourself.**
6. **Working is the halfway point.** Making it clear to someone else takes as long again.
7. **Write down what went wrong.** It's the first thing you forget, and the most useful.
