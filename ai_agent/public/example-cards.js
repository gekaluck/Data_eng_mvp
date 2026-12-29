// The example cards on the public Ask page. Each picture comes from the rows of the recorded
// answer it opens, so the two can't disagree (D092).
import { el } from "./dom.js";
import { longDate, money, pct } from "./format.js";
import { headlineFigures } from "./results.js";

export const CARDS = [
  { id: "bitcoin", title: "How did Bitcoin move over 14 days?" },
  { id: "compare", title: "How did Ethereum and Bitcoin compare over 60 days?" },
  { id: "drops", title: "What were the sharpest one-day drops?" },
  { id: "ranks", title: "Who climbed the ranks in 30 days?" },
  { id: "caps", title: "Which coins are the largest?" },
  { id: "stablecoins", title: "How has the stablecoin share changed?" },
];
const MAX_ROWS = 4;
const WIDTH = 120;
const HEIGHT = 40;
const SVG_NS = "http://www.w3.org/2000/svg";

export const shownCards = (saved) => CARDS.filter((card) => saved[card.id]);

/** Says whether an answer is a recorded example or live, and which day it belongs to. */
export function answerLabel({ recorded, seconds, dataAsOf }) {
  if (dataAsOf) return `Live answer, data as of ${longDate(dataAsOf)}`;
  const timing = seconds === undefined ? "" : ` and answered in ${seconds.toFixed(1)} s`;
  return `Example, recorded ${longDate(recorded)}${timing}`;
}

const tone = (change) => (change > 0 ? "gain" : change < 0 ? "loss" : null);

// "↑ 4" for rank moves, a signed percentage for changes, otherwise dollars.
function rowValue(name, value) {
  if (/improvement|diff/.test(name)) return `${value < 0 ? "↓" : "↑"} ${Math.abs(value)}`;
  return /pct|change/.test(name) ? pct(value) : money(value);
}

/**
 * What to draw for an answer, always with its own numbers:
 * { kind: "line", values, headline, note, tone }, { kind: "rows", rows } or { kind: "figures" }.
 */
export function cardPicture({ result_view: view, result_columns: columns, result_rows: rows }) {
  const column = (name) => rows.map((row) => row[columns.indexOf(name)]);
  // Trino decimals arrive as text. A null must not become a zero.
  const numbers = (name) => column(name).map((value) => (value === null ? NaN : Number(value)));
  const usable = (values) => values.length > 1 && values.every(Number.isFinite);

  if (view?.kind === "line" && new Set(column(view.x)).size === rows.length) {
    const days = column(view.x);
    const found = numbers(view.y);
    const values = days.map((day, i) => [String(day), found[i]])
      .sort(([a], [b]) => a.localeCompare(b)).map(([, value]) => value);
    if (usable(values) && values[0] > 0) {
      const [first, last] = [values[0], values.at(-1)];
      if (/share/.test(view.y)) {
        return { kind: "line", values, headline: `${last.toFixed(1)}%`, note: `from ${first.toFixed(1)}%`, tone: "share" };
      }
      const change = (last / first - 1) * 100;
      return { kind: "line", values, headline: pct(change), note: `to ${money(last)}`, tone: tone(change) };
    }
  }
  const ranked = view?.kind === "bar" ? view.y
    : view?.columns.find((name) => /change|improvement|diff/.test(name));
  const names = columns.includes("symbol") ? column("symbol") : [];
  if (ranked && names.length && names.every(Boolean)) {
    const values = numbers(ranked);
    if (usable(values)) {
      // Coins that didn't move have nothing to show.
      const shown = values.map((value, i) => ({ label: names[i], amount: value }))
        .filter(({ amount }) => amount !== 0).slice(0, MAX_ROWS);
      const largest = Math.max(...shown.map(({ amount }) => Math.abs(amount)));
      if (shown.length) {
        return { kind: "rows", rows: shown.map(({ label, amount }) => ({
          label, value: rowValue(ranked, amount), size: Math.abs(amount) / largest,
          tone: /cap|price_usd|volume/.test(ranked) ? null : tone(amount),
        })) };
      }
    }
  }
  return { kind: "figures" };
}

function shape(tag, attributes) {
  const node = document.createElementNS(SVG_NS, tag);
  for (const [name, value] of Object.entries(attributes)) node.setAttribute(name, value);
  return node;
}

function drawPicture(data) {
  const picture = cardPicture(data);
  const box = el("span", `card-picture ${picture.kind}`);
  if (picture.kind === "figures") {
    const figures = headlineFigures(data.result_columns, data.result_rows, data.result_view);
    for (const { value } of figures.slice(0, 2)) box.append(el("span", "card-figure", value));
    return box;
  }
  if (picture.kind === "rows") {
    for (const { label, value, size, tone: direction } of picture.rows) {
      const row = el("span", "card-row");
      const track = el("span", "card-track");
      const bar = el("span", "card-bar");
      bar.style.width = `${Math.max(2, size * 100).toFixed(1)}%`;
      track.append(bar);
      row.append(el("span", null, label), track, el("span", "card-value", value));
      if (direction) row.dataset.tone = direction;
      box.append(row);
    }
    return box;
  }
  const { values, headline, note, tone: direction } = picture;
  if (direction) box.dataset.tone = direction;
  const lead = el("span", "card-lead");
  lead.append(el("span", "card-figure", headline), " ", el("span", "card-note", note));
  const svg = shape("svg", { viewBox: `0 0 ${WIDTH} ${HEIGHT}`, preserveAspectRatio: "none", "aria-hidden": "true" });
  const [low, high] = [Math.min(...values), Math.max(...values)];
  const points = values.map((value, i) => [
    (i * WIDTH) / (values.length - 1),
    HEIGHT - 3 - ((value - low) / (high - low || 1)) * (HEIGHT - 6),
  ].map((n) => n.toFixed(1)).join(","));
  svg.append(shape("polyline", { points: points.join(" "), "vector-effect": "non-scaling-stroke" }));
  box.append(lead, svg);
  return box;
}

/** Fill the list with one link per recorded example. choose(id) runs when one is opened. */
export function drawCards(list, saved, choose) {
  list.replaceChildren(...shownCards(saved).map(({ id, title }) => {
    const card = el("a");
    card.href = `#ask?question=${id}`;
    card.dataset.example = id;
    card.append(el("strong", null, title), " ", drawPicture(saved[id].data));
    card.addEventListener("click", () => choose(id));
    return card;
  }));
}
