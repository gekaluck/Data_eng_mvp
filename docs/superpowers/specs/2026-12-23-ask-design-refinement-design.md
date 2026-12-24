# Ask design refinement: design

**Status**: approved 2026-12-23 (from a sketch)

**Why**: Ask had picked up the look of a chat app (rounded composer, suggestion cards and
pills, a striped card per reply), and prices and percentages read like the words around them.

## What changes

- **Ask**: a plain question field, examples as links, and the question as the heading of its
  result. The Gold table guide moves below the answers.
- **Figures**: a one-row answer shows its values as large figures, taken from the returned
  row. Inside a sentence, prices and percentages are heavier and never split across lines.
  They turn blue or red only when a sign or a word such as "down" gives the direction.
- **Every page**: Archivo (bundled, OFL), one type scale, aligned digits, squarer corners, no
  shadows, fewer boxes, no tab icons or dot-separated captions.

**Not in scope**: Market's charts and layout, how answers are generated, dark mode, the
public demo's own shell.

## Approaches

| Approach | Trade-off |
|---|---|
| **Restyle the existing page, bundle one font (picked)** | Adds a 90 KB file; keeps the no-build page (D049) |
| Same design in system fonts | Nothing to add, but large figures have less character |
| Ask the model to mark up its figures | Changes the checked answer contract for a display concern |

## The builder's calls

- Text is only wrapped for display. The words of an answer are never changed.
- Shared helpers live in `format.js` and `dom.js`, which the public demo already copies.
