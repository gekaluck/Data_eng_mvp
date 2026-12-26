// Number and date formats shared by every view.
//
// Dates: "Dec 20" where the year is obvious (chart ticks, recent moves), "Dec 20, 2026"
// everywhere else. Gold dates are UTC calendar days, so they are formatted in UTC and
// never shift with the reader's time zone.

const MINUS = "−";

export function money(value, { axis = false } = {}) {
  if (value === null || value === undefined) return "n/a";
  const abs = Math.abs(value);
  const sign = value < 0 ? MINUS : "";
  if (abs >= 1e12) return `${sign}$${(abs / 1e12).toFixed(axis ? 1 : 2)}T`;
  if (abs >= 1e9) return `${sign}$${(abs / 1e9).toFixed(axis ? 0 : 1)}B`;
  if (abs >= 1e6) return `${sign}$${(abs / 1e6).toFixed(1)}M`;
  if (abs >= 1000) return `${sign}$${Math.round(abs).toLocaleString("en-US")}`;
  if (abs >= 1) return `${sign}$${abs.toFixed(2)}`;
  return `${sign}$${abs.toPrecision(axis ? 2 : 4)}`;
}

export function pct(value) {
  if (value === null || value === undefined) return "n/a";
  const digits = Math.abs(value) < 10 ? 2 : 1;
  const shown = Math.abs(value).toFixed(digits);
  // No sign on a value that rounds to zero, so it never reads "-0.00%".
  const sign = Number(shown) === 0 ? "" : value > 0 ? "+" : MINUS;
  return `${sign}${shown}%`;
}

export function shortDate(isoDate) {
  return new Date(`${isoDate}T00:00:00Z`).toLocaleDateString("en-US", {
    month: "short",
    day: "numeric",
    timeZone: "UTC",
  });
}

export function longDate(isoDate) {
  return `${shortDate(isoDate)}, ${isoDate.slice(0, 4)}`;
}

// "Mar 15 – 18, 2026" would be shorter but harder to scan in a column; keep both months.
export function dateRange(start, end) {
  if (start === end) return longDate(start);
  if (start.slice(0, 4) === end.slice(0, 4)) return `${shortDate(start)} – ${longDate(end)}`;
  return `${longDate(start)} – ${longDate(end)}`;
}

// --- figures inside a sentence ------------------------------------------------------

// A money amount, a percentage or a signed rank move, or an ISO date to keep on one line.
// The sign counts only after a space or bracket, so "5-10%" is a range, not minus ten.
const FIGURE = new RegExp(
  [
    String.raw`(?<date>\b\d{4}-\d{2}-\d{2}\b)`,
    String.raw`(?:(?<=^|[\s(])[+\-−])?\$\d[\d,]*(?:\.\d+)?(?:\s?(?:trillion|billion|million|thousand)\b|[TBMK]\b)?`,
    String.raw`(?:(?<=^|[\s(])[+\-−])?\d[\d,]*(?:\.\d+)?(?:\s?%|\s(?:percentage points?|percent)\b)`,
    String.raw`(?<=^|[\s(])[+\-−]\d+\splaces?\b`,
  ].join("|"),
  "g"
);
const HEDGE = String.raw`(?:\s+by)?(?:\s+(?:about|around|roughly|nearly|almost|over|just))*\s+$`;
const RISING = new RegExp(String.raw`\b(?:up|rose|gained|increased|climbed)${HEDGE}`, "i");
const FALLING = new RegExp(String.raw`\b(?:down|fell|lost|decreased|declined|dropped)${HEDGE}`, "i");

function direction(figure, before) {
  if (figure.startsWith("+")) return "gain";
  if (/^[-−]/.test(figure)) return "loss";
  // "Up $87,412" could be a level or a move, so an unsigned amount gets no direction.
  if (figure.includes("$")) return null;
  if (RISING.test(before)) return "gain";
  return FALLING.test(before) ? "loss" : null;
}

// Split an answer into plain text, figures and dates. Joined back, the parts are exactly
// the original text: this only decides how it looks.
export function figureParts(text) {
  const parts = [];
  let end = 0;
  for (const match of text.matchAll(FIGURE)) {
    if (match.index > end) parts.push({ text: text.slice(end, match.index), kind: null, tone: null });
    const isDate = Boolean(match.groups.date);
    parts.push({
      text: match[0],
      kind: isDate ? "date" : "figure",
      tone: isDate ? null : direction(match[0], text.slice(0, match.index)),
    });
    end = match.index + match[0].length;
  }
  if (end < text.length) parts.push({ text: text.slice(end), kind: null, tone: null });
  return parts;
}

// --- SQL layout ---------------------------------------------------------------------

// Strings, quoted names and comments are single tokens, so nothing inside them moves.
const SQL_TOKEN = /'(?:[^']|'')*'|"(?:[^"]|"")*"|--[^\n]*|\/\*[\s\S]*?\*\/|\s+|\w+|[\s\S]/g;
const JOIN_START = /^(join|cross|inner|left|right|full|natural)$/i;

// Lay a query out for reading: a line per clause, selected column and condition, with
// subqueries indented. Only whitespace changes, so the copied query runs the same.
export function formatSql(sql) {
  const tokens = [];
  let spaced = false;
  for (const [text] of sql.trim().matchAll(SQL_TOKEN)) {
    if (/^\s/.test(text)) spaced = true;
    else {
      tokens.push({ text, spaced });
      spaced = false;
    }
  }
  const word = (i) => tokens[i]?.text.toLowerCase();

  // A clause that starts a line, or null. "left(x)" is a function; "LEFT JOIN" is not.
  function clauseAt(i) {
    const text = word(i);
    if (/^(with|select|from|where|having|limit|offset|union|except|intersect)$/.test(text)) return text;
    if (/^(group|order)$/.test(text) && word(i + 1) === "by") return text;
    if (JOIN_START.test(text) && !/^(cross|inner|left|right|full|natural|outer)$/.test(word(i - 1) ?? "")) {
      let next = i;
      while (/^(cross|inner|left|right|full|natural|outer)$/.test(word(next) ?? "")) next += 1;
      if (word(next) === "join") return "join";
    }
    return null;
  }

  // Does the SELECT at i list more than one column?
  function hasSeveralColumns(i) {
    let depth = 0;
    for (let j = i + 1; j < tokens.length; j += 1) {
      if (word(j) === "(") depth += 1;
      else if (word(j) === ")") depth -= 1;
      if (depth < 0 || (depth === 0 && word(j) === "from")) return false;
      if (depth === 0 && word(j) === ",") return true;
    }
    return false;
  }

  let out = "";
  const newline = (level) => { out = `${out.trimEnd()}\n${"  ".repeat(level)}`; };
  // One frame per open bracket. Only a query frame breaks lines; "(a + b)" stays inline.
  const frames = [{ query: true, level: 0, clause: null }];
  let fresh = true; // at the start of a line, where no space is needed

  tokens.forEach(({ text, spaced: gap }, i) => {
    let frame = frames.at(-1);
    if (text === ")" && frames.length > 1) {
      frames.pop();
      if (frame.query) {
        newline(frame.level - 1);
        fresh = true;
      }
      frame = null;
    }
    if (frame?.query) {
      const clause = clauseAt(i);
      if (clause) {
        if (out && !fresh) {
          newline(frame.level);
          fresh = true;
        }
        frame.clause = clause;
        frame.list = clause === "select" && hasSeveralColumns(i);
      } else if (/^(case|between)$/i.test(text)) {
        frame[text.toLowerCase()] = (frame[text.toLowerCase()] ?? 0) + 1;
      } else if (/^end$/i.test(text) && frame.case) {
        frame.case -= 1;
      } else if (/^(and|or)$/i.test(text) && !frame.case) {
        if (/^and$/i.test(text) && frame.between) frame.between -= 1;
        else if (/^(where|having|join)$/.test(frame.clause)) {
          newline(frame.level + 1);
          fresh = true;
        }
      }
    }

    out += (gap && !fresh ? " " : "") + text;
    fresh = false;

    if (text === "(") {
      const query = /^(select|with)$/.test(word(i + 1) ?? "");
      const parent = frames.findLast((f) => f.query);
      const level = query ? parent.level + (parent.list ? 2 : 1) : 0;
      frames.push({ query, level, clause: null });
      if (query) {
        newline(level);
        fresh = true;
      }
    } else if (text.startsWith("--")) {
      newline(frames.findLast((f) => f.query).level);
      fresh = true;
    } else if (frame?.query && frame.list && (/^(select|,)$/i.test(text))
      && !/^(distinct|all)$/.test(word(i + 1) ?? "")) {
      newline(frame.level + 1);
      fresh = true;
    } else if (frame?.query && frame.clause === "with" && text === ",") {
      newline(frame.level);
      fresh = true;
    }
  });
  return out.trimEnd();
}
