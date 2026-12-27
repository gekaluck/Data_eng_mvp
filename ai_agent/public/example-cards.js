// The example cards on the public Ask page. Each picture comes from the rows of the recorded
// answer it opens, so the two can't disagree (D092).
import { el } from "./dom.js";
import { longDate } from "./format.js";
import { headlineFigures } from "./results.js";

export const CARDS = [
  { id: "bitcoin", title: "Bitcoin over 14 days", line: "A daily price chart" },
  { id: "compare", title: "Ethereum vs Bitcoin", line: "Two coins, same 60 days" },
  { id: "drops", title: "Biggest drops", line: "The sharpest one-day falls" },
  { id: "ranks", title: "Rank movers", line: "Who climbed in 30 days" },
  { id: "caps", title: "Largest coins", line: "The top five by market cap" },
  { id: "solana", title: "Solana averages", line: "Recent price and volume" },
];
const MAX_BARS = 6;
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

/** What to draw for an answer: { kind: "line" | "bars" | "figures", values }. */
export function cardPicture({ result_view: view, result_columns: columns, result_rows: rows }) {
  const column = (name) => rows.map((row) => row[columns.indexOf(name)]);
  // Trino decimals arrive as text. A null must not become a zero.
  const numbers = (name) => column(name).map((value) => (value === null ? NaN : Number(value)));
  const usable = (values) => values.length > 1 && values.every(Number.isFinite);

  if (view?.kind === "line" && new Set(column(view.x)).size === rows.length) {
    const values = numbers(view.y);
    if (usable(values)) return { kind: "line", values };
  }
  const ranked = view?.kind === "bar" ? view.y
    : view?.columns.find((name) => /change|improvement|diff/.test(name));
  if (ranked) {
    const values = numbers(ranked);
    // Bars show size only, so gains and drops can't share one picture.
    if (usable(values) && (values.every((v) => v >= 0) || values.every((v) => v <= 0))) {
      return { kind: "bars", values: values.slice(0, MAX_BARS).map(Math.abs) };
    }
  }
  return { kind: "figures", values: [] };
}

function shape(tag, attributes) {
  const node = document.createElementNS(SVG_NS, tag);
  for (const [name, value] of Object.entries(attributes)) node.setAttribute(name, value);
  return node;
}

function drawPicture(data) {
  const { kind, values } = cardPicture(data);
  const box = el("span", `card-picture ${kind}`);
  box.setAttribute("aria-hidden", "true"); // the title and line say the same thing in words
  if (kind === "figures") {
    const figures = headlineFigures(data.result_columns, data.result_rows, data.result_view);
    for (const { value } of figures.slice(0, 2)) box.append(el("span", null, value));
    return box;
  }
  const svg = shape("svg", { viewBox: `0 0 ${WIDTH} ${HEIGHT}`, preserveAspectRatio: "none" });
  const high = Math.max(...values);
  if (kind === "line") {
    const low = Math.min(...values);
    const points = values.map((value, i) => [
      (i * WIDTH) / (values.length - 1),
      HEIGHT - 3 - ((value - low) / (high - low || 1)) * (HEIGHT - 6),
    ].map((n) => n.toFixed(1)).join(","));
    svg.append(shape("polyline", { points: points.join(" "), "vector-effect": "non-scaling-stroke" }));
  } else {
    const step = WIDTH / values.length;
    values.forEach((value, i) => {
      const height = Math.max(1, (value / (high || 1)) * HEIGHT);
      svg.append(shape("rect", {
        x: (i * step + step * 0.12).toFixed(1), width: (step * 0.76).toFixed(1),
        y: (HEIGHT - height).toFixed(1), height: height.toFixed(1),
      }));
    });
  }
  box.append(svg);
  return box;
}

/** Fill the list with one link per recorded example. choose(id) runs when one is opened. */
export function drawCards(list, saved, choose) {
  list.replaceChildren(...shownCards(saved).map(({ id, title, line }) => {
    const card = el("a");
    card.href = `#ask?question=${id}`;
    card.dataset.example = id;
    card.append(drawPicture(saved[id].data), el("strong", null, title), el("span", "card-line", line));
    card.addEventListener("click", () => choose(id));
    return card;
  }));
}
