// Number formats shared by the Market page and the tables under agent answers.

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
