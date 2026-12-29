# The Journey of This Project

I started this project in February 2026 to learn how to build a data platform from end to end.
By December I could ask a question in plain English and trace the answer back to the market
data behind it.

This is the short version, meant to be read in one sitting. [`evolution.md`](evolution.md)
is the longer working journal, and [`project-assessment.md`](project-assessment.md) judges
the result.

| When | What the project was |
|---|---|
| February | A local Airflow setup fetching crypto prices |
| March to April | A three-layer data platform |
| April to July | Paused |
| July | A pipeline that could run without me |
| August | A governed way for an AI agent to read the data |
| August to November | No commits, but the data kept arriving |
| November to December | An agent with an evaluation suite, an interface and a public site |

## 1. Tinkering with Airflow

The first DAG was `hello_world`. It proved the scheduler ran. Within a week a second one was
fetching the top coins from CoinCap and storing them as files. Twelve design decisions were
written down on the first day, before any of it existed.

Then came the classic layers: raw data in Bronze, cleaned tables in Silver, analysis tables
in Gold. Gold was built twice on purpose, in Spark and in dbt, to compare them. By early
April it all worked.

It had one flaw that I hadn't noticed. The data only arrived when my computer was on.

## 2. The project stopped, and so did the data

After April 2 I moved on to other things. The next commit is from July 8.

When I came back, 87 days were missing. Nothing had crashed. The only thing collecting data
was a scheduled job on a laptop that wasn't running. **The gap in the Git history and the gap
in the data are the same gap.**

## 3. Learning what a backfill costs

The obvious fix was to download the missing history. That became the most realistic part of
the project, because nearly everything about it went wrong.

- **It was expensive.** Five days of history used about 498 of the month's 500 free credits.
- **It was incomplete.** The history has prices and market caps, but no trading volume.
- **It could be wrong without failing.** CoinCap's daily endpoint only returns *now*.
  Catch-up runs saved one response under two dates, so every coin showed a change of
  exactly 0.00%.
- **It could be silent.** Two paused jobs left Gold stale for eight days while the earlier
  layers stayed green. I found out by looking at a chart.

Two lessons came from this. A missed day is effectively permanent, so collecting it has to be
the most reliable part. And a system that fails quietly is worse than one that crashes.

The 87 days are still missing. Filling them would have taken about 17 months of free quota,
and a visible gap is more honest than a patched one.

## 4. Getting my laptop out of the way

The fix was to split one job in two. Collecting a day's data is tiny and can't be late.
Processing is heavy and can wait. So collection moved to a scheduled GitHub job that writes to
cloud storage, and processing stayed on my machine.

Then the project got an accidental test. There were no commits from August 11 to November 25,
about three and a half months.

| Break | Days without commits | Days of data lost |
|---|---:|---:|
| April to July | 96 | 87 |
| August to November | 107 | 1, later repaired |

That table is the best evidence I have that the design works.

Coming back still wasn't smooth. The single missing day blocked a catch-up of more than a
hundred others. After that, each run learned to ask the warehouse which dates were missing
instead of relying on me to work it out.

## 5. The tools changed while I was building

The commit history also records a change in how I worked. Commits co-written with Claude go
from Opus 4.6 in February to Opus 5.5 in December, and several branches came from Codex. The
early sessions were about getting one DAG or one transform right. By August, nine pull requests
covering the agent's whole data boundary were merged in two days. By December, agents were
working in parallel on separate copies of the repository.

That shifted my part of the work toward deciding what to build, setting limits and checking
results. It also brought new kinds of mistakes. Two parallel branches claimed the same decision
number. A bug report was closed as "working as designed" when it wasn't, because the logs
looked fine and nobody had looked at the page.

## 6. Putting an agent on top

With clean tables in place, the next question was whether an AI could answer questions about
them safely.

The order mattered. The limits came first: a read-only identity, a list of five allowed
tables, a strict SQL check, and caps on rows, time and data scanned. Only then did a model get
to write queries. It has to show its SQL and its rows, and it's allowed to refuse.

The months of missing data turned out to be useful here. A question about May has no good
answer, and the agent needs to say so.

## 7. Finding out whether it was right

Testing the agent was harder than building it. The first perfect score for refusing bad
questions came from an invalid API key: every request had crashed, and the grader counted the
crashes as refusals.

A third of the first test questions asked about days my local data didn't have. Later, a
45-day comparison passed three times while starting on the wrong day. Most of what I learned
about evaluation came from finding out that the *evaluator* was wrong.

## 8. Giving it a face

The interface began on December 13 as a box to type questions into. Two days later it had
three tabs:

- **Ask** answers questions and shows the evidence.
- **Market** draws the figures directly. A model is only involved if you ask for commentary.
- **Data health** shows every day collected, every gap, and the reason for it.

Data health is the page I'd show first. It puts the missing spring of 2026 on the screen and
explains it.

## 9. Putting it online

The first public version showed only recorded answers, because I was protecting a few dollars of
model credit. A monthly spending cap does that job. Since late December the
[live site](https://market-trace-lac.vercel.app) takes real questions. It reads the newest copy of
the analysis tables from cloud storage, so it works while my computer is off, and it shows the date
its data runs to.

It also saves each question privately, with nothing about who asked. The first one it saved asked
about the stablecoin share. Market already showed that figure and Ask refused to answer. Now both
use the same list.

## What I'd tell someone starting the same project

1. **Make collection reliable before anything else.** You can always reprocess. You often
   can't recollect.
2. **Read the pricing page before designing the pipeline.** Mine changed the data model.
3. **Be suspicious of green.** The expensive problems here all looked fine.
4. **Pick the simple option, but ask who it's simple for.** The table catalog was replaced
   twice because each choice suited one tool and blocked the next.
5. **Give an agent limits before you give it access.**
6. **Test the test.**
7. **Write down what you got wrong.** It's the first thing to disappear, and the most useful.
