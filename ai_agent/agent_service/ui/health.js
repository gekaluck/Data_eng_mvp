// Data health page (D055): how fresh the data is and which days are thin or missing.
//
// The server sends runs of consecutive days in one state (see health.py); this file
// expands them back into days and draws one square per day, one row per month. A
// month-per-row calendar keeps every single day big enough to point at, which a
// year-long strip would not: one missing day would be under 3px wide.
//
// Colour encodes how much data a day has. Filled blue is data (lighter blue: price and
// market cap only), an empty outline is a gap we know about, and the status colours
// are kept for what needs a look: amber for a partial day, red for an unexplained gap.
// Every state is also named in the legend, the readout and the table below.

import { makeTooltip, shortDate } from "./charts.js";
import { dataTable, el, fetchJson, panel } from "./dom.js";

const SVG_NS = "http://www.w3.org/2000/svg";
const DAY_MS = 86_400_000;

// Fills validated with the dataviz palette checker (blue pair, warning, critical).
const STATES = {
  complete: { label: "Full detail", fill: "#257de0" },
  reduced: { label: "Price and market cap only", fill: "#7aaeed" },
  partial: { label: "Partial", fill: "#fbb315", attention: true },
  missing: { label: "Missing, reason known", fill: "#ffffff", stroke: "#9aa6b4" },
  unexplained: { label: "Missing, no reason recorded", fill: "#dc3c3d", attention: true },
  pending: { label: "Not processed yet", fill: "#ffffff", stroke: "#5b6675", dash: "3 2" },
};

const FRESHNESS = {
  current: { icon: "✓", tone: "good" },
  behind: { icon: "!", tone: "warning" },
  stale: { icon: "✕", tone: "critical" },
  empty: { icon: "✕", tone: "critical" },
};

const LAYERS = [
  ["Silver price snapshots", "silver"],
  ["Silver rows with 24h volume", "with_volume"],
  ["Gold daily snapshot", "daily_snapshot"],
  ["Gold rank change", "rank_change"],
  ["Gold weekly average", "weekly_average"],
];

const state = { view: null, loading: false };
const root = document.getElementById("health");
const panels = root.querySelector(".panels");
const statusLine = root.querySelector(".view-status");

// --- dates -------------------------------------------------------------------------

const dayNumber = (iso) => Math.round(Date.parse(`${iso}T00:00:00Z`) / DAY_MS);
const isoFromDay = (day) => new Date(day * DAY_MS).toISOString().slice(0, 10);

function longDate(iso) {
  return `${shortDate(iso)} ${iso.slice(0, 4)}`;
}

function dateRange(start, end) {
  if (start === end) return longDate(start);
  if (start.slice(0, 4) === end.slice(0, 4)) return `${shortDate(start)} – ${longDate(end)}`;
  return `${longDate(start)} – ${longDate(end)}`;
}

function plural(count, word) {
  return `${count} ${word}${count === 1 ? "" : "s"}`;
}

// --- runs -> days ------------------------------------------------------------------

function stateOf(run) {
  return run.kind === "missing" && !run.explained ? "unexplained" : run.kind;
}

function needsLook(run) {
  return STATES[stateOf(run)].attention === true;
}

// Every date from the first row of the table to today, each with its run. Days after
// the table was last built have no run yet, so they read as not processed.
function expandDays(view) {
  const days = new Map();
  for (const run of view.runs) {
    for (let d = dayNumber(run.start); d <= dayNumber(run.end); d += 1) days.set(isoFromDay(d), run);
  }
  if (view.runs.length) {
    const after = { kind: "pending", note: "The coverage table hasn't been rebuilt since this day began.", ref: null, explained: true };
    for (let d = dayNumber(view.runs.at(-1).end) + 1; d <= dayNumber(view.today); d += 1) {
      days.set(isoFromDay(d), after);
    }
  }
  return days;
}

// --- data --------------------------------------------------------------------------

async function load() {
  state.loading = true;
  panels.classList.add("refreshing");
  statusLine.textContent = "Loading…";
  delete statusLine.dataset.state;
  try {
    state.view = await fetchJson("/v1/views/health");
    render();
    const view = state.view;
    statusLine.textContent = view.built_through
      ? `Coverage table built through ${longDate(view.built_through)}. Dates are UTC capture dates.`
      : "The coverage table is empty.";
  } catch (error) {
    statusLine.textContent = `Couldn't load the data health view. ${error.message}`;
    statusLine.dataset.state = "error";
  } finally {
    state.loading = false;
    panels.classList.remove("refreshing");
  }
}

// --- rendering ---------------------------------------------------------------------

function render() {
  const view = state.view;
  panels.replaceChildren();
  panels.appendChild(renderTiles(view));
  if (!view.runs.length) return;
  panels.appendChild(renderCalendar(view));
  panels.appendChild(renderNotes(view));
  if (view.latest_day) panels.appendChild(renderLayers(view.latest_day));
}

function statusMark(tone, icon, text) {
  const line = el("p", "tile-delta status-line");
  const mark = el("span", `status-icon ${tone}`, icon);
  mark.setAttribute("aria-hidden", "true");
  line.append(mark, document.createTextNode(text));
  return line;
}

function freshnessText(view) {
  if (view.freshness === "empty") return "No data yet";
  if (view.lag_days === 0) return "Up to date";
  if (view.freshness === "current") return "Up to date. Today's capture isn't in yet.";
  const behind = `${plural(view.lag_days, "day")} behind`;
  return view.freshness === "stale" ? `${behind}. Check the capture and the orchestrator.` : behind;
}

function renderTiles(view) {
  const tiles = el("div", "tiles tiles-four");
  const tile = (label, value, ...below) => {
    const box = el("div", "tile");
    box.append(el("p", "tile-label", label), el("p", "tile-value", value), ...below);
    tiles.appendChild(box);
  };

  const fresh = FRESHNESS[view.freshness];
  tile("Latest data", view.latest_date ? shortDate(view.latest_date) : "None",
    statusMark(fresh.tone, fresh.icon, freshnessText(view)));

  const day = view.latest_day;
  if (day) {
    const gold = [day.daily_snapshot, day.rank_change, day.weekly_average];
    const whole = day.silver >= day.expected_coins && gold.every((n) => n === day.silver);
    tile("Latest day", `${day.silver} of ${day.expected_coins} coins`,
      whole
        ? statusMark("good", "✓", "In Silver and all three Gold tables")
        : statusMark("warning", "!", "A layer is short; see the table below"));
  }

  const totals = view.totals;
  const total = Object.values(totals).reduce((a, b) => a + b, 0);
  const withData = (totals.complete || 0) + (totals.reduced || 0) + (totals.partial || 0);
  if (view.first_date) {
    tile("Days with data", `${withData} of ${total}`,
      el("p", "tile-delta", `Since ${longDate(view.first_date)}. ${totals.reduced || 0} have price and market cap only.`));
  }

  const flagged = view.runs.filter(needsLook);
  tile("Needs a look", flagged.length === 1 ? "1 stretch" : flagged.length ? `${flagged.length} stretches` : "Nothing",
    flagged.length
      ? statusMark("critical", "!", "Partial or unexplained days below")
      : statusMark("good", "✓", "Every gap has a recorded reason"));
  return tiles;
}

function legend(present) {
  const list = el("ul", "legend");
  for (const [key, spec] of Object.entries(STATES)) {
    if (!present.has(key)) continue;
    const item = el("li");
    const swatch = el("span", "swatch");
    swatch.style.background = spec.fill;
    if (spec.stroke) swatch.style.border = `1px ${spec.dash ? "dashed" : "solid"} ${spec.stroke}`;
    item.append(swatch, document.createTextNode(spec.label));
    list.appendChild(item);
  }
  return list;
}

function svgEl(tag, attrs = {}, text) {
  const node = document.createElementNS(SVG_NS, tag);
  for (const [key, value] of Object.entries(attrs)) node.setAttribute(key, String(value));
  if (text !== undefined) node.textContent = String(text);
  return node;
}

function renderCalendar(view) {
  const section = panel(
    "Coverage by day",
    "One square per capture date, one row per month. Hover a day, or focus the calendar and use the arrow keys."
  );
  const days = expandDays(view);
  section.appendChild(legend(new Set([...days.values()].map(stateOf))));
  const chart = el("div", "chart calendar");
  section.appendChild(chart);
  requestAnimationFrame(() => drawCalendar(chart, view, days));
  return section;
}

function drawCalendar(container, view, days) {
  container.replaceChildren();
  const width = container.clientWidth;
  const narrow = width < 520;
  const labelW = narrow ? 48 : 64;
  // Squares never shrink below 13px; on a phone the calendar scrolls sideways instead.
  const pitch = Math.max(13, Math.min(22, Math.floor((width - labelW) / 31)));
  container.classList.toggle("scrolls", labelW + 31 * pitch > width);
  const cell = pitch - 3; // a 3px surface gap keeps neighbouring days apart
  const top = 18;

  const first = new Date(`${view.first_date}T00:00:00Z`);
  const last = new Date(`${view.today}T00:00:00Z`);
  const months = [];
  for (let y = first.getUTCFullYear(), m = first.getUTCMonth(); y < last.getUTCFullYear() || (y === last.getUTCFullYear() && m <= last.getUTCMonth()); m === 11 ? (y += 1, m = 0) : (m += 1)) {
    months.push([y, m]);
  }
  const height = top + months.length * pitch;
  const svg = svgEl("svg", {
    width: labelW + 31 * pitch,
    height,
    viewBox: `0 0 ${labelW + 31 * pitch} ${height}`,
    role: "img",
    "aria-label": `Coverage calendar, ${dateRange(view.first_date, view.today)}. The table below lists every day that isn't full detail.`,
  });

  for (const dayOfMonth of [1, 10, 20, 31]) {
    svg.appendChild(svgEl("text", {
      x: labelW + (dayOfMonth - 1) * pitch + cell / 2,
      y: 11,
      "text-anchor": "middle",
      class: "cal-axis",
    }, dayOfMonth));
  }

  const order = [];
  months.forEach(([year, month], row) => {
    const y = top + row * pitch;
    const name = new Date(Date.UTC(year, month, 1)).toLocaleDateString("en-US", { month: "short", timeZone: "UTC" });
    svg.appendChild(svgEl("text", { x: 0, y: y + cell - 2, class: "cal-axis" }, narrow ? `${name} ’${String(year).slice(2)}` : `${name} ${year}`));
    const inMonth = new Date(Date.UTC(year, month + 1, 0)).getUTCDate();
    for (let d = 1; d <= inMonth; d += 1) {
      const iso = isoFromDay(Math.round(Date.UTC(year, month, d) / DAY_MS));
      const run = days.get(iso);
      if (!run) continue; // before the first date, or after today
      const spec = STATES[stateOf(run)];
      const rect = svgEl("rect", {
        x: labelW + (d - 1) * pitch + (spec.stroke ? 0.5 : 0),
        y: y + (spec.stroke ? 0.5 : 0),
        width: cell - (spec.stroke ? 1 : 0),
        height: cell - (spec.stroke ? 1 : 0),
        rx: 3,
        fill: spec.fill,
        "data-date": iso,
      });
      if (spec.stroke) rect.setAttribute("stroke", spec.stroke);
      if (spec.dash) rect.setAttribute("stroke-dasharray", spec.dash);
      svg.appendChild(rect);
      order.push(iso);
    }
  });

  const ring = svgEl("rect", { width: cell + 4, height: cell + 4, rx: 4, class: "cal-ring", visibility: "hidden" });
  svg.appendChild(ring);
  container.appendChild(svg);
  const tip = makeTooltip(container);

  function show(iso) {
    const rect = svg.querySelector(`rect[data-date="${iso}"]`);
    if (!rect) return;
    const run = days.get(iso);
    const x = Number(rect.getAttribute("x"));
    const y = Number(rect.getAttribute("y"));
    ring.setAttribute("x", x - 2);
    ring.setAttribute("y", y - 2);
    ring.setAttribute("visibility", "visible");
    const rows = [{ text: longDate(iso), strong: true }, { text: STATES[stateOf(run)].label }];
    if (run.note) rows.push({ text: run.ref ? `${run.note} (${run.ref})` : run.note });
    tip.show(rows, x, y);
  }

  function hide() {
    ring.setAttribute("visibility", "hidden");
    tip.hide();
  }

  svg.addEventListener("mouseover", (event) => {
    const iso = event.target.getAttribute?.("data-date");
    if (iso) show(iso);
  });
  svg.addEventListener("mouseleave", hide);

  // Keyboard: left/right step a day, up/down a week, Home/End jump to the ends.
  let active = order.length - 1;
  container.tabIndex = 0;
  container.onfocus = () => show(order[active]);
  container.onblur = hide;
  container.onkeydown = (event) => {
    const step = { ArrowLeft: -1, ArrowRight: 1, ArrowUp: -7, ArrowDown: 7 }[event.key];
    if (step) active = Math.min(Math.max(active + step, 0), order.length - 1);
    else if (event.key === "Home") active = 0;
    else if (event.key === "End") active = order.length - 1;
    else return;
    event.preventDefault();
    show(order[active]);
  };
}

function renderNotes(view) {
  const notable = view.runs.filter((r) => r.kind !== "complete").reverse(); // newest first
  const section = panel(
    "Days without full detail",
    notable.length
      ? "Newest first. Known gaps cite the decision or incident that explains them."
      : "Every day since the first capture has full detail."
  );
  if (!notable.length) return section;
  section.appendChild(
    dataTable(
      [
        { label: "Dates", value: (r) => dateRange(r.start, r.end) },
        { label: "Days", value: (r) => r.days, num: true },
        { label: "State", value: (r) => `${needsLook(r) ? "! " : ""}${STATES[stateOf(r)].label}` },
        { label: "Why", wrap: true, value: (r) => (r.ref ? `${r.note} (${r.ref})` : r.note || r.reason || "") },
      ],
      notable
    )
  );
  if (view.runs_truncated) {
    section.appendChild(el("p", "panel-note", "The list was cut off at the row cap, so the oldest stretches are missing from it."));
  }
  return section;
}

function renderLayers(day) {
  const section = panel(
    `Latest day by table, ${longDate(day.snapshot_date)}`,
    `Each layer should hold the same coins as Silver, which expects at least ${day.expected_coins}.`
  );
  section.appendChild(
    dataTable(
      [
        { label: "Table", value: (r) => r[0] },
        { label: "Rows", value: (r) => day[r[1]], num: true },
      ],
      LAYERS
    )
  );
  return section;
}

// --- wiring ------------------------------------------------------------------------

root.querySelector("[data-refresh]").addEventListener("click", () => load());

let lastWidth = 0;
new ResizeObserver(() => {
  const width = panels.clientWidth;
  if (state.view && !state.loading && Math.abs(width - lastWidth) > 24) {
    lastWidth = width;
    render();
  }
}).observe(panels);

let loaded = false;
export function showHealth() {
  if (!loaded) {
    loaded = true;
    load();
  }
}
