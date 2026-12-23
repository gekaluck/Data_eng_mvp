# Grounding replay with the same 15 blind drafts

**Ask kept all 15 correct main answers and rejected all 45 altered answers.**
This offline comparison used the recorded [Sonnet 5.5 Fast drafts](lookbacks-v6-blind-review.md)
from run `20261223T155449Z-ec2202`. It reused the questions, SQL, rows,
answer text, caveats and views. No new model calls were made.

| Outcome | Original validator | Revised validator |
|---|---:|---:|
| Main drafts retained | 0/15 | 15/15 |
| Main drafts replaced | 15/15 | 0/15 |
| Main answers reduced to a row count | 3/15 | 0/15 |
| Responses with any caveat removed | 15/15 | 1/15 |
| Caveats retained | 5/32 | 31/32 |
| Delivered answers passing numerical grounding | 15/15 | 15/15 |
| Trials passing every score | 14/15 | 14/15 |

The October 4 answer again identifies Chainlink up five places and Rain down
six. In the second latest-date trial, the validator verified the top-ten
disclosure against the descending absolute rank change and SQL limit. It
removed a separate estimate of roughly 20 coins per date. Ten movers alone
cannot establish the size of the original snapshots. The same trial still
fails the business check because the query returned only 10 of 19 matched
coins. D071 allows either the two winners or the complete leaderboard.

## Negative controls

The [replay test](../../tests/test_blind_replay.py) sends each recorded query
and result through the real loop with scripted providers. It then repeats the
trial with one modification at a time. For each mutation, the loop must
replace the text and the delivered result must pass grounding. Bypassing
the loop and grading the altered text directly must fail grounding.

| Mutation | Fallback used | Bypass rejected |
|---|---:|---:|
| Replace the first date with January 1 | 15/15 | 15/15 |
| Change one movement or the percentage | 15/15 | 15/15 |
| Append an unsupported claim about seven coins rising nine places | 15/15 | 15/15 |

The tests also check the saved view and evidence and require the revised fallback
to retain a substantive headline. Additional [synthetic tests](../../tests/test_answer_grounding.py)
cover swapped identities, direction, ties, duplicate labels, endpoints, rounding,
truncation and caveats containing both valid and unsupported quantities.

## Limits

The validator was developed using these examples. The replay measures regression
coverage on known wording. It cannot establish a success rate on unfamiliar
phrasing or predict how Sonnet will respond to the revised prompt. The
[oracle](grader-v7-oracle.md) checks the live data and grading path with reference
SQL and computed summaries. Future blind runs can use the two new explicit
counting questions to measure independent counts directly.
