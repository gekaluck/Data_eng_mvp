// DOM helpers shared by the Market and Data health views. Every piece of text goes in
// with textContent; nothing here parses HTML.

import { figureParts, formatSql } from "./format.js";

export function el(tag, className, text) {
  const node = document.createElement(tag);
  if (className) node.className = className;
  if (text !== undefined && text !== null) node.textContent = String(text);
  return node;
}

// Answer text with its prices and percentages set apart (D079). The words don't change.
export function figureText(className, text) {
  const node = el("p", className);
  for (const part of figureParts(text)) {
    if (part.kind) {
      node.append(el("span", part.kind + (part.tone ? ` ${part.tone}` : ""), part.text));
    } else node.append(part.text);
  }
  return node;
}

// The large figures above an answer (D079): [{ label, value, tone }], most important first.
export function headlineList(figures) {
  const list = el("dl", "headline");
  for (const { label, value, tone } of figures) {
    const item = el("div");
    item.append(el("dt", null, label), el("dd", tone, value));
    list.append(item);
  }
  return list;
}

// A query laid out for reading. Long lines scroll, so the indentation survives on a phone.
export function sqlBlock(sql) {
  const block = el("pre", "sql query", formatSql(sql));
  block.tabIndex = 0; // scrollable region must be keyboard-reachable
  return block;
}

export function records(table) {
  return table.rows.map((row) => Object.fromEntries(table.columns.map((c, i) => [c, row[i]])));
}

export async function fetchJson(url) {
  const response = await fetch(url, { cache: "no-store" })
    .catch(() => { throw new Error("The service can’t be reached."); });
  const payload = await response.json().catch(() => null);
  if (!response.ok) {
    throw new Error(payload?.detail || `The service returned HTTP ${response.status}.`);
  }
  return payload;
}

// level: "h3" for a panel inside a titled section, so headings nest properly.
export function panel(title, note, level = "h2") {
  const section = el("section", "panel");
  section.appendChild(el(level, "panel-title", title));
  if (note) section.appendChild(el("p", "panel-note", note));
  return section;
}

export function tableTwin(columns, rows) {
  const details = el("details", "table-twin");
  details.appendChild(el("summary", null, "Show as table"));
  details.appendChild(dataTable(columns, rows));
  return details;
}

// Grey blocks in the shape of what is loading. Decorative: the status line says "Loading".
export function skeleton(...heights) {
  const box = el("div", "skeleton");
  box.setAttribute("aria-hidden", "true");
  for (const height of heights) {
    const block = el("div");
    block.style.height = `${height}px`;
    box.append(block);
  }
  return box;
}

// sorting: { key, descending, onSort(key) }. A column with a "key" gets a header button.
export function dataTable(columns, rows, onRow, sorting) {
  const wrap = el("div", "table-wrap");
  wrap.tabIndex = 0;
  const table = el("table");
  const head = el("tr");
  // A column is "num" (right-aligned figures) or "wrap" (prose that may break lines).
  // "className" adds a column-wide style on top.
  const cellClass = (column) =>
    [column.num ? "num" : column.wrap ? "wrap" : null, column.className].filter(Boolean).join(" ") || null;
  for (const column of columns) {
    const th = el("th", cellClass(column));
    if (sorting && column.key) {
      const active = sorting.key === column.key;
      if (active) th.setAttribute("aria-sort", sorting.descending ? "descending" : "ascending");
      const button = el("button", "sort", column.label);
      button.type = "button";
      button.dataset.sort = column.key;
      button.addEventListener("click", () => sorting.onSort(column.key));
      th.append(button);
    } else th.textContent = column.label;
    head.appendChild(th);
  }
  table.appendChild(el("thead")).appendChild(head);
  const body = el("tbody");
  for (const row of rows) {
    const tr = el("tr");
    if (onRow) {
      tr.classList.add("clickable");
      tr.tabIndex = 0;
      tr.addEventListener("click", () => onRow(row));
      tr.addEventListener("keydown", (event) => {
        if (event.key === "Enter") onRow(row);
      });
    }
    columns.forEach((column) => {
      const value = column.value(row);
      const cell = el("td", cellClass(column));
      if (value != null) cell.append(value);
      tr.appendChild(cell);
    });
    body.appendChild(tr);
  }
  table.appendChild(body);
  wrap.appendChild(table);
  return wrap;
}
