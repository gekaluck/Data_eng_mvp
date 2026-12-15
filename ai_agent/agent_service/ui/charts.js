// Small hand-written SVG charts for the web UI (D052): a time-series line and a
// diverging bar chart. No library: about what the Market page needs and no more.
//
// Rules this follows (from the project's chart guidance):
// - Missing days are never bridged. A line breaks where dates jump, and the missing
//   range is shaded and named in the tooltip. Coverage gaps are a fact of this data.
// - One series per line chart, one y-axis. 2px lines, hairline solid grid.
// - Every chart has a hover/focus readout and a table twin (built by the caller), so a
//   tooltip never gates a value. All text goes in with textContent.

const SVG_NS = "http://www.w3.org/2000/svg";
const DAY_MS = 86_400_000;

// Validated pair (dataviz validator: every check passes on white). Up is blue, down is
// red; labels also carry a +/- sign so colour is never the only cue.
export const COLORS = {
  series: "#257de0",
  up: "#257de0",
  down: "#ec4647",
  grid: "#e3e8ee",
  axis: "#c9d1da",
  text: "#5b6675",
  gap: "#eef1f4",
  surface: "#ffffff",
};

function svgEl(tag, attrs = {}, text) {
  const node = document.createElementNS(SVG_NS, tag);
  for (const [key, value] of Object.entries(attrs)) node.setAttribute(key, String(value));
  if (text !== undefined) node.textContent = String(text);
  return node;
}

export function dayNumber(isoDate) {
  return Math.round(Date.parse(`${isoDate}T00:00:00Z`) / DAY_MS);
}

export function isoFromDay(day) {
  return new Date(day * DAY_MS).toISOString().slice(0, 10);
}

export function shortDate(isoDate) {
  return new Date(`${isoDate}T00:00:00Z`).toLocaleDateString("en-US", {
    month: "short",
    day: "numeric",
    timeZone: "UTC",
  });
}

// Round, readable tick values covering [min, max].
function niceTicks(min, max, count = 4) {
  if (min === max) {
    const pad = Math.abs(min) * 0.05 || 1;
    min -= pad;
    max += pad;
  }
  const rough = (max - min) / count;
  const magnitude = 10 ** Math.floor(Math.log10(rough));
  const step = [1, 2, 2.5, 5, 10].map((m) => m * magnitude).find((s) => s >= rough);
  const start = Math.floor(min / step) * step;
  const end = Math.ceil(max / step) * step;
  const ticks = [];
  for (let value = start; value <= end + step / 2; value += step) ticks.push(value);
  return ticks;
}

// A positioned readout box inside the chart's container.
export function makeTooltip(container) {
  const tip = document.createElement("div");
  tip.className = "chart-tip";
  tip.hidden = true;
  container.appendChild(tip);
  return {
    show(rows, x, y) {
      tip.replaceChildren();
      for (const row of rows) {
        const line = document.createElement("div");
        line.className = row.strong ? "tip-value" : "tip-label";
        line.textContent = row.text;
        tip.appendChild(line);
      }
      tip.hidden = false;
      const box = container.getBoundingClientRect();
      const left = Math.min(Math.max(x + 12, 0), box.width - tip.offsetWidth - 4);
      tip.style.left = `${left}px`;
      tip.style.top = `${Math.max(y - tip.offsetHeight - 10, 0)}px`;
    },
    hide() {
      tip.hidden = true;
    },
  };
}

/**
 * Time-series line over a calendar window.
 *
 * points: [{date: "YYYY-MM-DD", value: number, note?: string}] sorted by date
 * domain: [startIso, endIso] - the whole window, so gaps at either edge show too
 * format: value -> string; label: what the line is (for the tooltip and aria)
 */
export function lineChart(container, { points, domain, format, label, height = 220, areaId }) {
  container.replaceChildren();
  container.classList.add("chart");
  const width = Math.max(container.clientWidth, areaId ? 200 : 280);
  const margin = { top: 12, right: areaId ? 12 : 72, bottom: 28, left: 64 };
  const plotW = width - margin.left - margin.right;
  const plotH = height - margin.top - margin.bottom;

  const startDay = dayNumber(domain[0]);
  const endDay = dayNumber(domain[1]);
  const span = Math.max(endDay - startDay, 1);
  const x = (day) => margin.left + ((day - startDay) / span) * plotW;
  const values = points.map((p) => p.value);
  const ticks = niceTicks(Math.min(...values), Math.max(...values));
  const yMin = ticks[0];
  const yMax = ticks[ticks.length - 1];
  const y = (value) => margin.top + plotH - ((value - yMin) / (yMax - yMin || 1)) * plotH;

  const svg = svgEl("svg", {
    width,
    height,
    viewBox: `0 0 ${width} ${height}`,
    role: "img",
    "aria-label": `${label}, ${shortDate(domain[0])} to ${shortDate(domain[1])}`,
  });

  // Missing-day bands: inside the window, between dates that are not consecutive,
  // and before the first / after the last point.
  const days = points.map((p) => dayNumber(p.date));
  const gaps = [];
  let previous = startDay - 1;
  for (const day of [...days, endDay + 1]) {
    if (day - previous > 1) gaps.push([previous + 1, day - 1]);
    previous = day;
  }
  for (const [from, to] of gaps) {
    svg.appendChild(
      svgEl("rect", {
        x: x(from - 0.5),
        y: margin.top,
        width: Math.max(x(to + 0.5) - x(from - 0.5), 1),
        height: plotH,
        fill: COLORS.gap,
      })
    );
  }

  // Hairline grid + y ticks.
  for (const tick of ticks) {
    svg.appendChild(
      svgEl("line", {
        x1: margin.left, x2: margin.left + plotW, y1: y(tick), y2: y(tick),
        stroke: COLORS.grid, "stroke-width": 1,
      })
    );
    svg.appendChild(
      svgEl("text", {
        x: margin.left - 8, y: y(tick), "text-anchor": "end",
        "dominant-baseline": "middle", class: "tick",
      }, format(tick, { axis: true }))
    );
  }

  // X ticks: about five dates, always including both window ends.
  const xTickCount = Math.min(plotW < 165 ? 2 : plotW < 320 ? 3 : 5, span + 1);
  for (let i = 0; i < xTickCount; i += 1) {
    const day = Math.round(startDay + (span * i) / Math.max(xTickCount - 1, 1));
    svg.appendChild(
      svgEl("text", {
        x: x(day), y: height - 8,
        "text-anchor": i === 0 ? "start" : i === xTickCount - 1 ? "end" : "middle",
        class: "tick",
      }, shortDate(isoFromDay(day)))
    );
  }

  // The line, broken into runs of consecutive days. A lone day becomes a dot.
  if (areaId) {
    const gradient = svgEl("linearGradient", { id: areaId, x2: 0, y2: 1 });
    for (const [offset, opacity] of [[0, 0.2], [1, 0.015]]) {
      gradient.append(svgEl("stop", { offset, "stop-color": "currentColor", "stop-opacity": opacity }));
    }
    svg.appendChild(svgEl("defs")).append(gradient);
  }
  const runs = [];
  points.forEach((point, index) => {
    if (index === 0 || days[index] - days[index - 1] > 1) runs.push([]);
    runs[runs.length - 1].push(point);
  });
  for (const run of runs) {
    if (run.length === 1) {
      const [p] = run;
      svg.appendChild(
        svgEl("circle", { cx: x(dayNumber(p.date)), cy: y(p.value), r: 3, fill: COLORS.series })
      );
      continue;
    }
    const d = run
      .map((p, i) => `${i ? "L" : "M"}${x(dayNumber(p.date)).toFixed(1)},${y(p.value).toFixed(1)}`)
      .join("");
    if (areaId) {
      const baseline = y(yMin);
      const left = x(dayNumber(run[0].date));
      svg.append(svgEl("path", { d: `${d}V${baseline}H${left}Z`, fill: `url(#${areaId})` }));
    }
    svg.appendChild(
      svgEl("path", {
        d, fill: "none", stroke: areaId ? "currentColor" : COLORS.series, "stroke-width": 2,
        "stroke-linejoin": "round", "stroke-linecap": "round",
      })
    );
  }

  // Market puts the end value in the heading. Hollow dots flag partial coverage.
  if (areaId) {
    const radius = Math.max(1.6, Math.min(3, plotW / span / 2));
    for (const p of points.filter((p) => p.note)) {
      svg.append(svgEl("circle", {
        cx: x(dayNumber(p.date)), cy: y(p.value), r: radius,
        fill: COLORS.surface, stroke: "currentColor", "stroke-width": radius / 2,
      }));
    }
  }
  const last = points[points.length - 1];
  svg.appendChild(
    svgEl("circle", {
      cx: x(dayNumber(last.date)), cy: y(last.value), r: 4,
      fill: areaId ? "currentColor" : COLORS.series, stroke: COLORS.surface, "stroke-width": 2,
    })
  );
  if (!areaId) svg.appendChild(
    svgEl("text", {
      x: x(dayNumber(last.date)) + 8, y: y(last.value), "dominant-baseline": "middle",
      class: "end-label",
    }, format(last.value))
  );

  // Crosshair readout: snaps to the nearest date with data; gaps name themselves.
  const crosshair = svgEl("line", {
    y1: margin.top, y2: margin.top + plotH, stroke: COLORS.text,
    "stroke-width": 1, visibility: "hidden",
  });
  const focusDot = svgEl("circle", {
    r: 4, fill: COLORS.series, stroke: COLORS.surface, "stroke-width": 2, visibility: "hidden",
  });
  svg.append(crosshair, focusDot);
  container.appendChild(svg);
  const tooltip = makeTooltip(container);

  let active = points.length - 1;
  function showIndex(index, pointerDay) {
    active = index;
    const p = points[index];
    const px = x(dayNumber(p.date));
    crosshair.setAttribute("x1", px);
    crosshair.setAttribute("x2", px);
    crosshair.setAttribute("visibility", "visible");
    focusDot.setAttribute("cx", px);
    focusDot.setAttribute("cy", y(p.value));
    focusDot.setAttribute("visibility", "visible");
    const rows = [{ text: format(p.value), strong: true }, { text: `${label}, ${shortDate(p.date)}` }];
    if (p.note) rows.push({ text: p.note });
    const gap = pointerDay !== undefined && gaps.find(([a, b]) => pointerDay >= a && pointerDay <= b);
    if (gap) {
      const from = shortDate(isoFromDay(gap[0]));
      const to = shortDate(isoFromDay(gap[1]));
      rows.unshift({ text: gap[0] === gap[1] ? `No data on ${from}` : `No data ${from} to ${to}`, strong: true });
    }
    tooltip.show(rows, px, y(p.value));
  }
  function hide() {
    crosshair.setAttribute("visibility", "hidden");
    focusDot.setAttribute("visibility", "hidden");
    tooltip.hide();
  }

  svg.addEventListener("pointermove", (event) => {
    const box = svg.getBoundingClientRect();
    const pointerDay = startDay + ((event.clientX - box.left - margin.left) / plotW) * span;
    let best = 0;
    days.forEach((day, i) => {
      if (Math.abs(day - pointerDay) < Math.abs(days[best] - pointerDay)) best = i;
    });
    showIndex(best, Math.round(pointerDay));
  });
  svg.addEventListener("pointerleave", hide);

  // Keyboard: the chart is focusable; arrows step through dates.
  container.tabIndex = 0;
  container.setAttribute("aria-label", `${label}. Use left and right arrows to read values.`);
  container.onfocus = () => showIndex(active);
  container.onblur = hide;
  container.onkeydown = (event) => {
    if (event.key === "ArrowLeft") showIndex(Math.max(active - 1, 0));
    else if (event.key === "ArrowRight") showIndex(Math.min(active + 1, points.length - 1));
    else return;
    event.preventDefault();
  };
}

/**
 * Horizontal bars around zero, one per item, sorted by the caller.
 *
 * items: [{key, label, value, detail?: string}]
 * format: value -> signed string; onSelect(item): optional click/Enter handler
 * labelWidth: room for the names left of zero (wider for names than for symbols)
 */
export function divergingBars(
  container,
  { items, format, label, onSelect, selectedKey, labelWidth = 64 }
) {
  container.replaceChildren();
  container.classList.add("chart");
  const width = Math.max(container.clientWidth, 280);
  const rowH = 26;
  const barH = 16;
  // Names sit on the far side of zero, so when every bar is negative they need the room
  // on the right instead.
  const allNegative = items.every((i) => i.value < 0);
  const margin = {
    top: 6, bottom: 6,
    left: allNegative ? 64 : labelWidth,
    right: allNegative ? Math.max(64, labelWidth) : 64,
  };
  const height = margin.top + margin.bottom + items.length * rowH;
  const plotW = width - margin.left - margin.right;

  const values = items.map((i) => i.value);
  // Zero sits where the data puts it: the plot spans the most negative to the most
  // positive value, so one long tail doesn't leave half the chart empty.
  const maxPos = Math.max(0, ...values);
  const maxNeg = Math.max(0, ...values.map((v) => -v));
  const scale = plotW / Math.max(maxPos + maxNeg, 1e-9);
  const zeroX = margin.left + maxNeg * scale;

  const svg = svgEl("svg", {
    width, height, viewBox: `0 0 ${width} ${height}`, role: "img", "aria-label": label,
  });
  svg.appendChild(
    svgEl("line", {
      x1: zeroX, x2: zeroX, y1: margin.top, y2: height - margin.bottom,
      stroke: COLORS.axis, "stroke-width": 1,
    })
  );
  container.appendChild(svg);
  const tooltip = makeTooltip(container);

  items.forEach((item, index) => {
    const cy = margin.top + index * rowH + rowH / 2;
    const length = Math.abs(item.value) * scale;
    const positive = item.value >= 0;
    const group = svgEl("g", { class: "bar-row", tabindex: 0, role: "button" });
    group.setAttribute("aria-label", `${item.label}: ${format(item.value)}`);
    if (item.key === selectedKey) group.classList.add("selected");

    // Hit target: the whole row, bigger than the mark.
    group.appendChild(
      svgEl("rect", { x: 0, y: cy - rowH / 2, width, height: rowH, fill: "transparent" })
    );
    // 4px rounded data end, square at the baseline.
    const r = Math.min(4, length / 2);
    const x0 = zeroX;
    const x1 = positive ? zeroX + length : zeroX - length;
    const top = cy - barH / 2;
    const bottom = cy + barH / 2;
    const d = positive
      ? `M${x0},${top}H${x1 - r}Q${x1},${top} ${x1},${top + r}V${bottom - r}Q${x1},${bottom} ${x1 - r},${bottom}H${x0}Z`
      : `M${x0},${top}H${x1 + r}Q${x1},${top} ${x1},${top + r}V${bottom - r}Q${x1},${bottom} ${x1 + r},${bottom}H${x0}Z`;
    group.appendChild(svgEl("path", { d, fill: positive ? COLORS.up : COLORS.down, class: "bar" }));

    // Name on the far side of zero from the bar; value just past the bar tip.
    group.appendChild(
      svgEl("text", {
        x: positive ? zeroX - 6 : zeroX + 6, y: cy, "dominant-baseline": "middle",
        "text-anchor": positive ? "end" : "start", class: "bar-name",
      }, item.label)
    );
    group.appendChild(
      svgEl("text", {
        x: positive ? x1 + 6 : x1 - 6, y: cy, "dominant-baseline": "middle",
        "text-anchor": positive ? "start" : "end", class: "bar-value",
      }, format(item.value))
    );

    const show = () => {
      const rows = [{ text: format(item.value), strong: true }, { text: item.label }];
      if (item.detail) rows.push({ text: item.detail });
      tooltip.show(rows, x1, cy - barH / 2);
    };
    group.addEventListener("pointerenter", show);
    group.addEventListener("pointerleave", () => tooltip.hide());
    group.addEventListener("focus", show);
    group.addEventListener("blur", () => tooltip.hide());
    if (onSelect) {
      group.addEventListener("click", () => onSelect(item));
      group.addEventListener("keydown", (event) => {
        if (event.key === "Enter" || event.key === " ") {
          event.preventDefault();
          onSelect(item);
        }
      });
    }
    svg.appendChild(group);
  });
}
