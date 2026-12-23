# UI wrap-up: design

**Status**: approved 2026-12-23

**Why**: the project is being wrapped up. The interface is solid, but nothing in it explains
the project, paid answers vanish on reload, and a few states are blank or awkward.

## What changes

- **About tab**: how data flows from source to answer, a short timeline, live coverage
  figures. Ask stays the landing page and links to it.
- **Ask**: answers survive a reload; Cancel; a clearer waiting state; examples stay available
  after the first answer; model name and request ID move into Evidence.
- **Answer charts**: names always on the left, including when every value is negative.
- **Market**: sortable coin table without an inner scrollbar, commentary below the table,
  placeholders during the first load.
- **Mobile**: controls and "Show as table" links at least 44 px tall.

**Not in scope**: dark mode, new charts, how answers are generated, any framework or build step.

## Approaches

| Approach | Trade-off |
|---|---|
| **Fix specific gaps in the current page (picked)** | Small and low risk; keeps D049's no-build page |
| Redesign the look | Large, and the current look isn't the problem |
| Move to a framework | Adds a toolchain to a project that is finishing |

## The builder's calls

- Saved answers live in this browser's `localStorage`, newest 20. Saving them on the server
  would need a new store. Outages and cancelled questions aren't saved.
- The question box moves above the answers, newest first. With saved answers above it, the
  box would open far down the page.
- Cancel stops waiting. It can't stop work the service has already started, and says so.
- The waiting state shows elapsed time against the mode's limit. It names no stages,
  because the service doesn't report any.
