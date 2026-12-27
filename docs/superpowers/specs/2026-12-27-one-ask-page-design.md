# One Ask page: fold Explore into Ask

**2026-12-27** · Small change to the public site and the local app.

## Why

Explore sounds like live exploration but opens saved answers, and it looks like the main page.
Ask has its own saved answers, and its question box sits below a long answer. A visitor can't
tell which page to use or that they can ask something themselves.

Recorded answers are fine. Their job is to show a new visitor what they can ask and what comes
back, without spending tokens.

## What a visitor sees

The tabs are **Ask, Market, About**. Ask is the first page, from top to bottom:

1. **The question box**, open from the start, with the date of the data.
2. **"New here? See what you can get back"** and six cards. Each has a short title, a small
   picture of its result and a line saying what it shows.
3. **One answer area**, shared by examples and live answers. The Bitcoin example is open on arrival.

Rules:

- A card shows its saved answer at once and never calls the model.
- Every answer says what it is: "Example, recorded Dec 24, 2026" or "Live answer, data as of
  Dec 27, 2026".
- Choosing a card or asking a question brings the answer into view, also on a phone.
- On a phone the cards form two columns.
- "Show your answer" still returns a visitor to their own answer after they open an example.
- If live questions are unavailable, the examples keep working.

## The six examples

All six are real Ask answers, drawn by the code that draws live ones.

| Card | Question | Recording |
|---|---|---|
| Bitcoin over 14 days | How did Bitcoin's daily price change over the last 14 days of data? | Have it |
| Ethereum vs Bitcoin | How did Ethereum compare with Bitcoin over 60 days? | **New** |
| Biggest drops | What were the five sharpest one-day drops in the last 60 days? | **New** |
| Rank movers | Which coins moved up the most in market cap rank compared with 30 days ago? | Have it |
| Largest coins | Which five coins have the largest market cap in the latest snapshot? | Have it |
| Solana averages | What are the latest 7-snapshot averages for Solana's price and volume? | Have it |

"Biggest drops" uses a question Yevhenii asked on the live site. The two recordings cost about 8 cents and need a separate yes. If either answer
reads badly, the page launches without that card.

The card pictures are drawn from the recorded rows, so they can't disagree with the answer.

### Two fixes from that live answer

The five figures matched Trino, but the answer read "The table shows 5 rows", never said that all
five drops came on Dec 5, and its table was cut off on a phone.

- An answer listing one-day gains or drops names the largest one and its date.
- A coin and its ticker share one column whichever name the query gives the coin, and a five-column
  table fits a 375-pixel phone.

## What goes away

- The Explore tab in both apps, with its code, styles, three calculated price charts and saved
  files. Git keeps them. Before deleting a file, check that nothing else uses it.
- The "Want to try your own?" button, because the box is already open.
- "Copy example link". Each example already has its own address in the address bar.

Old `#demo` links open Ask.

## The local app

Its Ask page already has the box first and examples under it, so only Explore goes. An example
there still fills the box rather than opening a saved answer, because the local app is for asking
the current data. It gains the two new example questions.

## The tour

- **Public:** the question box, the examples, Market, About. The technical view keeps its SQL step.
- **Local:** Ask, Market, About, then the optional Data health steps.

## Approaches

1. **Merge, box first, with visual example cards (picked).** Shows that visitors can ask, and what
   they get. Needs new cards and two recordings.
2. **Merge, examples first.** Explains before asking, but on a phone six cards can push the box
   off the first screen.
3. **Merge and rerun the examples on new data.** Always current at no model cost, but it needs
   another service endpoint. Not needed for an introduction.
4. **Remove Explore only.** Quickest, but leaves the box under a long answer.

## Not included

Changes to Market, About, the question service or its limits. Live answers change only as described
above.

## Done when

- The Python and JavaScript tests pass, including new ones for the cards, `#demo` links and labels.
- Both apps are checked in a browser at desktop and phone width, by mouse and by keyboard.
- On a 375×812 phone, the box and the first row of cards are visible without scrolling when the
  tour invitation is closed.
- D092 records the decision, and the architecture, runbook and evolution documents match.
- Deploying is a separate step with its own yes.

## Left to the builder

Exact card captions and spacing, how the small pictures are drawn, and file names.
